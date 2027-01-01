/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The auto force-plan bot (#2138): after each scheduled analysis pass it re-judges the force-plan targets through the policy
/// gate the MCP surfaces show (<see cref="FactRemediation.ForcePlanBlockers(ForcePlanTarget, ForcePlanTargetState?)"/>,
/// <see cref="ForcePlanBotPolicy.Evaluate"/>) and journals every decision to <c>collect.plan_force_actions</c>. Current forcing state is
/// read once per pass in one statement (#3652, #3654).
///
/// <para>It records what it would have forced and forces nothing: it has no route to a monitored server
/// (<c>PlanForceNoWritePathTests</c>). Agent-made plan changes have their own path and review (<c>AgentChangeUndo</c>).</para>
///
/// <para>Off by default. A journal fault is logged and never takes down a pass or sweep.</para>
/// </summary>
public sealed class PlanForceBot
{
    /* Belt over the extractor's per-finding cap: the pass evaluates at most this many targets, so a
       pathological drill-down can never turn one analysis pass into a journal flood.

       It counts targets EVALUATED, not rows journaled, and that is the load-bearing choice: each
       evaluated target costs a store round trip (GetQueryHistoryAsync) whatever the verdict turns out
       to be — plus, since #3654, the pass costs ONE more for all of them together (the batched state
       read, sized by this same cap) — so the cap bounds the WORK a pass can do, not just its output.
       Counting only journaled rows would let a pass whose targets are all inside their cooldown spend
       an unbounded number of history reads for an empty journal — the one shape the budget exists to
       stop. The cost is that
       a suppressed target can occupy a slot a later actionable one wanted; that is acceptable because
       FactRemediation.ExtractPlanRegressionTargets already caps each finding at 5 targets ordered
       worst-regression-first, so the actionable ones are at the front of the list by construction. If
       that per-finding cap ever rises, revisit this ordering assumption rather than this number. */
    internal const int MaxTargetsPerPass = 10;

    private readonly IPlanForceActionStore _store;
    private readonly ForcePlanBotSettings _settings;
    private readonly ILogger _logger;

    public PlanForceBot(
        IPlanForceActionStore store,
        ForcePlanBotSettings settings,
        ILogger logger)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _settings = (settings ?? throw new ArgumentNullException(nameof(settings))).Normalize();
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>Whether the evaluation pass runs at all.</summary>
    public bool Enabled => _settings.Enabled;

    /// <summary>
    /// One post-analysis bot pass for one server: evaluate the pass's force-plan targets and journal the verdicts.
    /// <paramref name="currentConfig"/> is the server's current registry view (the reload-swapped
    /// <c>ServerLoopState.Config</c>, not the connect-time snapshot), so revoking the per-server opt-in takes effect on the
    /// next pass.
    /// </summary>
    public async Task RunAfterAnalysisAsync(
        ServerRuntime runtime,
        MonitoredServer currentConfig,
        IReadOnlyList<AnalysisFinding> findings,
        CancellationToken ct)
    {
        if (runtime is null || currentConfig is null)
        {
            return;
        }

        if (!_settings.Enabled)
        {
            return;
        }

        /* The engine seam (#2213's lesson): this bot reasons about Query Store plan forcing, which is
           a SQL Server concept, and its journal rows claim a SQL Server (database, query_id, plan_id)
           identity. The gate lives HERE rather than relying on PLAN_REGRESSION never firing for a
           PostgreSQL target. */
        if (currentConfig.IsPostgres || runtime.Config.IsPostgres)
        {
            return;
        }

        try
        {
            await EvaluateTargetsAsync(runtime, currentConfig, findings, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                ex,
                "[{Server}] Force-plan bot evaluation pass failed: {Message}",
                runtime.Config.DisplayName, ex.Message);
        }
    }

    private async Task EvaluateTargetsAsync(
        ServerRuntime runtime,
        MonitoredServer currentConfig,
        IReadOnlyList<AnalysisFinding> findings,
        CancellationToken ct)
    {
        if (findings is not { Count: > 0 })
        {
            return;
        }

        var nowUtc = DateTime.UtcNow;
        var candidates = CollectCandidates(findings);
        if (candidates.Count == 0)
        {
            return;
        }

        /* The gate's STATE half, read once for the whole pass (#3654). One read for every candidate
           rather than one per target — the read is one server's day of query_store_stats hashed on the
           targets, and ten of those where one would do is the shape the per-pass cap exists to prevent.
           Read BEFORE the per-target loop so every target in the pass is judged against the same snapshot;
           a failure comes back as a reason, never an exception, because for this caller an unreadable
           state is a verdict (below), not a fault to log and skip past. */
        var (states, stateUnavailableReason) = await _store.TryGetTargetStatesAsync(
            runtime.ServerId, candidates, nowUtc, ct);

        /* #4770: does the plan_correction collector run for this server? Asked of the runner's own gate with the
           runtime's target, never a copied version number, so the answer moves with the collector. */
        var enablementIsCollected = CollectorCatalog.AppliesTo(PlanCorrectionCollector.Instance, runtime.Target);

        foreach (var target in candidates)
        {
            ForcePlanTargetState? state = null;
            if (states is not null)
            {
                states.TryGetValue(ForcePlanTargetKey.Of(target), out state);
            }

            /* THE shared gate, whole: the same two-argument FactRemediation.ForcePlanBlockers that fills
               structured_remediation's blockers and blocker_evidence on the MCP surfaces (#3652), never
               recomputed locally, so advise and act cannot drift — plus the two blockers only a bot
               needs, which ForcePlanBotPolicy.Blockers adds on top.

               This caller fails CLOSED where the advice only notes (#3654): every #3652 blocker fires on an
               OBSERVED value, so an unread state would journal a would_force row nothing checked. With
               FORCE_LAST_GOOD_PLAN on, the bot stands down for the whole database. */
            var blockers = ForcePlanBotPolicy.Blockers(
                target, state, states is null ? stateUnavailableReason : null, enablementIsCollected);
            var history = await _store.GetQueryHistoryAsync(
                runtime.ServerId, target.Database, target.QueryId, _settings, nowUtc, ct);

            var decision = ForcePlanBotPolicy.Evaluate(
                target, ForcePlanBotPolicy.Names(blockers), currentConfig.PlanForceBotEnabled, _settings,
                history, nowUtc);

            switch (decision.Kind)
            {
                case ForcePlanBotDecisionKind.Suppressed:
                    continue;

                case ForcePlanBotDecisionKind.Blocked:
                    /* reasons = the blocker NAMES (the consumer API, comma-joined as ever); detail = each
                       name with the evidence it was built from, one per line, so a blocked row is
                       auditable against the snapshot it was judged on (#3654). The policy returns the
                       blocker list as its reasons whenever the list is non-empty; when it is empty the
                       Blocked came from the bot's own history gates (failed-force memory, daily budget),
                       which carry no evidence beyond their name, and detail stays null as before. */
                    await _store.JournalAsync(BuildRecord(
                        runtime, target, PgPlanForceActionStore.ActionBlocked, decision.Reasons,
                        PgPlanForceActionStore.OutcomeLogged,
                        detail: ForcePlanBotPolicy.Evidence(blockers), nowUtc), ct);
                    continue;

                case ForcePlanBotDecisionKind.WouldForce:
                    await _store.JournalAsync(BuildRecord(
                        runtime, target, PgPlanForceActionStore.ActionWouldForce, decision.Reasons,
                        PgPlanForceActionStore.OutcomeLogged, detail: null, nowUtc), ct);
                    continue;

                case ForcePlanBotDecisionKind.Force:
                    await JournalWithheldForceAsync(runtime, target, nowUtc, ct);
                    continue;
            }
        }
    }

    /// <summary>
    /// The pass's candidate list: PLAN_REGRESSION targets in finding order, one per (database, query) across findings,
    /// cut at <see cref="MaxTargetsPerPass"/>. Materialized up front (#3654) so the state read is one statement over the
    /// whole list. The worst-regression-first assumption the cap rests on holds.
    /// </summary>
    private static List<ForcePlanTarget> CollectCandidates(IReadOnlyList<AnalysisFinding> findings)
    {
        var seen = new HashSet<(string Database, long QueryId)>();
        var candidates = new List<ForcePlanTarget>(MaxTargetsPerPass);

        foreach (var finding in findings)
        {
            if (finding?.Remediation is not { FactKey: "PLAN_REGRESSION" } remediation ||
                remediation.Targets is not { Count: > 0 } targets)
            {
                continue;
            }

            foreach (var target in targets)
            {
                if (candidates.Count >= MaxTargetsPerPass)
                {
                    return candidates;
                }

                if (!seen.Add((target.Database, target.QueryId)))
                {
                    continue;
                }

                candidates.Add(target);
            }
        }

        return candidates;
    }

    /// <summary>
    /// Both switches are open, and the bot still forces nothing, so the decision is journaled as WITHHELD, not would_force: an
    /// operator who opened them learns that nothing was forced. It spends the daily budget and per-query cooldown.
    /// </summary>
    private async Task JournalWithheldForceAsync(
        ServerRuntime runtime, ForcePlanTarget target, DateTime nowUtc, CancellationToken ct)
    {
        await _store.JournalAsync(BuildRecord(
            runtime, target, PgPlanForceActionStore.ActionForce, Array.Empty<string>(),
            PgPlanForceActionStore.OutcomeWithheld,
            detail: "nothing was forced: the force-plan bot only records what it would have forced",
            nowUtc), ct);

        _logger.LogWarning(
            /* The statement an operator would run is deliberately NOT rendered here. The analysis
               finding's own remediation script already carries it (FactRemediation, which is where
               hand-run T-SQL belongs), and keeping every force/unforce statement out of the service
               assembly is what PlanForceNoWritePathTests pins — a log-line copy would defeat the pin
               for the sake of duplicating text the operator already has. */
            "[{Server}] Force-plan bot would have FORCED plan {PlanId} for query {QueryId} in {Database} (regression {Factor:F1}x) with every gate open. Nothing was forced: the bot only records what it would have forced. The finding's remediation script has the statement if you mean to run it by hand.",
            runtime.Config.DisplayName, target.PlanId, target.QueryId, target.Database,
            target.RegressionFactor);
    }

    private PlanForceActionRecord BuildRecord(
        ServerRuntime runtime,
        ForcePlanTarget target,
        string action,
        IReadOnlyList<string> reasons,
        string outcome,
        string? detail,
        DateTime nowUtc) => new(
            ActionId: 0,
            ActionTimeUtc: nowUtc,
            ServerId: runtime.ServerId,
            ServerName: runtime.StorageName,
            DatabaseName: target.Database,
            QueryId: target.QueryId,
            PlanId: target.PlanId,
            Action: action,
            Mode: _settings.DryRun ? PgPlanForceActionStore.ModeDryRun : PgPlanForceActionStore.ModeLive,
            /* Always the bot: this class IS the bot, and it has no operator-driven arm. Stamped as a
               constant rather than passed in so there is no argument to get wrong. */
            Actor: PgPlanForceActionStore.ActorBot,
            Decision: action,
            Reasons: string.Join(",", reasons),
            RegressionFactor: target.RegressionFactor,
            LatestCpuPerExecUs: target.LatestCpuPerExecUs,
            BestCpuPerExecUs: target.BestCpuPerExecUs,
            ReplicaRole: target.ReplicaRole,
            ParameterSensitivityCoFired: target.ParameterSensitivityCoFired,
            Outcome: outcome,
            Detail: detail,
            RelatedActionId: null);
}
