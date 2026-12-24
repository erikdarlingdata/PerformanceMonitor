/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The auto force-plan bot's knobs (#2138). Defaults are safe: off, and dry-run when enabled. A live write also needs
/// the per-server opt-in passed to <see cref="ForcePlanBotPolicy.Evaluate"/>. Dry-run is live mode with the journal in
/// place of the executor. The write path is #2731.
/// </summary>
public sealed record ForcePlanBotSettings
{
    /// <summary>Global gate 1. False (the default) means the bot evaluates nothing at all — no
    /// journal rows, no store reads, no cost.</summary>
    public bool Enabled { get; init; }

    /// <summary>Global gate 2, default TRUE: even an enabled bot only journals would-force
    /// decisions. A live write requires this false AND the per-server opt-in.</summary>
    public bool DryRun { get; init; } = true;

    /// <summary>
    /// The bot's own action floor on <c>regression_factor</c>, a second knob on top of the detection threshold (the fact
    /// fires at >= 2), so detection can stay sensitive while the bot acts only on egregious regressions.
    /// </summary>
    public double MinRegressionFactor { get; init; } = 2.0;

    /// <summary>One journaled decision per (server, database, query) per this window — the per-query
    /// blast-radius cap, and what keeps shadow mode from re-journaling the same verdict on every
    /// analysis pass.</summary>
    public int QueryCooldownHours { get; init; } = 24;

    /// <summary>
    /// #4769: how long a journaled row whose blocker is <c>state_unavailable</c> holds its candidate, instead of
    /// <see cref="QueryCooldownHours"/>. That row says the bot could not see the engine state, not that it judged the
    /// plan, so a day-long hold would hide the real verdict after the read recovers. A constant, not a setting.
    /// </summary>
    public const int StateUnavailableCooldownHours = 1;

    /// <summary>Rolling 24h cap on actionable decisions per server (would-force rows count too, so
    /// the dry run rehearses the same budget the live bot spends).</summary>
    public int MaxActionsPerServerPerDay { get; init; } = 3;

    /// <summary>How many failed forces (a force that would not stick, or one the self-review had to
    /// take back) within <see cref="FailedForceCooldownHours"/> block the query from further forcing.</summary>
    public int FailedForceThreshold { get; init; } = 2;

    /// <summary>
    /// The failure-memory window, in hours (default one week). A cooldown and not a permanent flag: the history read counts
    /// failures within this window, so the query becomes eligible again when it slides past them, with no reset step
    /// (#2677: a "gave up" latch that is never re-probed turns a transient failure into a restart-only outage).
    /// </summary>
    public int FailedForceCooldownHours { get; init; } = 168;

    /// <summary>First self-review checkpoint after a live force, in minutes (default 1 hour).</summary>
    public int FirstReviewMinutes { get; init; } = 60;

    /// <summary>Final self-review checkpoint, in minutes (default 24 hours). At this point the review
    /// reaches a terminal verdict either way.</summary>
    public int FinalReviewMinutes { get; init; } = 1440;

    /// <summary>Executions the forced query must accumulate before a checkpoint judges cost, the same floor detection uses.
    /// <para>Also the executions limb of the operator flow's post-eviction observation window
    /// (<see cref="OperatorRemediationFlow.Observe"/>), which takes it as a parameter, so an evict-then-observe verdict and
    /// the self-review cannot rule on different amounts of evidence.</para></summary>
    public int MinReviewExecutions { get; init; } = 25;

    /// <summary>
    /// The elapsed limb of the post-eviction observation window, in minutes: observe until
    /// <see cref="MinReviewExecutions"/> executions or this.
    /// <para>A timeout, not a measurement: a window it closed supports no cost verdict
    /// (<see cref="ObservationWindowLimb"/>). One knob for operator and bot.</para>
    /// </summary>
    public int ObservationWindowMinutes { get; init; } = 30;

    /// <summary>
    /// The net-benefit bar: post-force cpu/exec must be at or below this fraction of the regressed baseline (default 0.75)
    /// or the self-review unforces. "No worse" is not enough, since a force that buys nothing still pins a plan against
    /// future data change.
    /// </summary>
    public double NetBenefitRatio { get; init; } = 0.75;

    public static ForcePlanBotSettings Default { get; } = new();

    /// <summary>
    /// Clamps hand-edited values into sane ranges rather than failing the load. The floors matter more than the ceilings:
    /// a zero or negative cooldown would let the bot journal (or force) the same query every analysis pass.
    /// </summary>
    public ForcePlanBotSettings Normalize() => this with
    {
        MinRegressionFactor = double.IsFinite(MinRegressionFactor) ? Math.Max(1.0, MinRegressionFactor) : 2.0,
        QueryCooldownHours = Math.Clamp(QueryCooldownHours, 1, 720),
        MaxActionsPerServerPerDay = Math.Clamp(MaxActionsPerServerPerDay, 1, 50),
        FailedForceThreshold = Math.Clamp(FailedForceThreshold, 1, 10),
        FailedForceCooldownHours = Math.Clamp(FailedForceCooldownHours, 1, 8760),
        FirstReviewMinutes = Math.Clamp(FirstReviewMinutes, 5, 1440),
        FinalReviewMinutes = Math.Clamp(FinalReviewMinutes, Math.Clamp(FirstReviewMinutes, 5, 1440), 10080),
        MinReviewExecutions = Math.Clamp(MinReviewExecutions, 1, 100000),
        /* Floor of 1 minute: a zero or negative window would close the observation on the same pass the
           eviction ran, so every eviction would be judged before the optimizer had compiled anything —
           the elapsed limb's whole job is to be a bound, and an instant bound is not one. */
        ObservationWindowMinutes = Math.Clamp(ObservationWindowMinutes, 1, 1440),
        NetBenefitRatio = double.IsFinite(NetBenefitRatio) ? Math.Clamp(NetBenefitRatio, 0.05, 1.0) : 0.75,
    };
}

/// <summary>What the bot decided for one target — see <see cref="ForcePlanBotPolicy.Evaluate"/>.</summary>
public enum ForcePlanBotDecisionKind
{
    /// <summary>Nothing to record: the bot is off, the target is below its action floor, or this
    /// query's decision was already journaled inside the cooldown window. Deliberately NOT journaled —
    /// the audit trail records decisions, and a repeat inside the cooldown is the same decision.</summary>
    Suppressed,

    /// <summary>Journaled, no action: a named gate says this target must not be forced without a
    /// human. The reasons carry the gate names.</summary>
    Blocked,

    /// <summary>Every gate passed and the bot would force — journaled with the evidence, executed
    /// against nothing. The reasons say which of the two write gates kept it advisory
    /// (dry_run and/or server_not_opted_in).</summary>
    WouldForce,

    /// <summary>Every gate passed AND both write gates are open — the verdict that authorizes a
    /// live force. Phase 1 ships no write path, so its caller journals the decision as WITHHELD; the
    /// arm that executes it is #2731. The verdict is produced here either way so the decision table
    /// is one table, reviewed once, rather than something the write path adds a branch to.</summary>
    Force,
}

/// <summary>
/// One evaluation's whole answer as a single value, so a caller cannot take the verdict and drop
/// the reasons (the record-return discipline the alert gates use).
/// </summary>
public sealed record ForcePlanBotDecision(
    ForcePlanBotDecisionKind Kind,
    IReadOnlyList<string> Reasons);

/// <summary>
/// The store-derived history the policy judges against, fetched by the caller. Fields are windowed by the read, so
/// eligibility returns as failures slide out.
/// </summary>
/// <param name="LastJournaledForQueryUtc">Last journaled decision for this (server, database, query), or null.</param>
/// <param name="ServerActionsLast24h">Would-force/force decisions for this server in 24 hours.</param>
/// <param name="RecentFailedForces">Failed or self-review-unforced forces within
/// <see cref="ForcePlanBotSettings.FailedForceCooldownHours"/>.</param>
/// <param name="LastJournalWasStateUnavailable">Newest row is blocked on <c>state_unavailable</c> (#4769), so
/// <see cref="ForcePlanBotSettings.StateUnavailableCooldownHours"/> applies.</param>
public sealed record ForcePlanBotHistory(
    DateTime? LastJournaledForQueryUtc,
    int ServerActionsLast24h,
    int RecentFailedForces,
    bool LastJournalWasStateUnavailable = false)
{
    public static ForcePlanBotHistory Empty { get; } = new(null, 0, 0);
}

/// <summary>
/// The #2138 policy: whether the bot may act on one force-plan target. Pure (the caller passes <c>nowUtc</c>). The
/// caller passes <see cref="FactRemediation.ForcePlanBlockers"/>' output through, so the bot enforces what agents
/// read on MCP (#2146).
/// </summary>
public static class ForcePlanBotPolicy
{
    /// <summary>Reason strings are a consumer API (agents key on them like alert fact names): add
    /// new ones freely, never redefine what an existing one means.</summary>
    public const string ReasonBotDisabled = "bot_disabled";
    public const string ReasonBelowRegressionFloor = "below_regression_floor";
    public const string ReasonQueryCooldownActive = "query_cooldown_active";
    public const string ReasonFailedForceCooldown = "failed_force_cooldown";
    public const string ReasonServerDailyBudgetExhausted = "server_daily_budget_exhausted";
    public const string ReasonDryRun = "dry_run";
    public const string ReasonServerNotOptedIn = "server_not_opted_in";

    /// <summary>
    /// #3953: the target's best plan last ran more than <see cref="MaxBestPlanAgeDays"/> before the pass. The advisory
    /// surface shows such a plan with its age, and the unattended bot does not act on it.
    /// </summary>
    public const string ReasonBestPlanStale = "best_plan_stale";

    /// <summary>
    /// #3953: the oldest best plan the unattended bot will consider, in days before the pass. Four is raw Query Store's
    /// retention (<c>TimescaleSupport.RawRetentionInterval</c>), the regime the would-force journal is scored in, so the
    /// ledger does not mix two regimes. It narrows automation only, and widening it is a decision on the scored ledger.
    /// </summary>
    public const int MaxBestPlanAgeDays = 4;

    /* The bot's OWN two blockers (#3654) — on the policy, not in FactRemediation's shared vocabulary,
       because only an unattended actor needs them. The advisory surface can say "unknown" and hand
       the decision to a human who will cross-reference; a bot has no one to hand it to. */

    /// <summary>The store's forcing and automatic-plan-correction state for the target could not be
    /// read, or was read and held nothing. For the bot that is a blocker, not a note: see
    /// <see cref="Blockers"/>.</summary>
    public const string ReasonStateUnavailable = "state_unavailable";

    /// <summary>FORCE_LAST_GOOD_PLAN is ON for the target's database — the engine's own bot is the
    /// forcer there, and this one stands down for the whole database. See <see cref="Blockers"/>.</summary>
    public const string ReasonApcEnabledForDatabase = "apc_enabled_for_database";

    /// <summary>
    /// #4736: the engine's own open (<c>Active</c>) recommendation for the query names the target's plan as the regressed,
    /// worse one. The advisory surface says so and leaves the decision to the person. The unattended bot has no one to hand
    /// it to, so it does not force the plan automatic plan correction wants replaced. Reverted and Expired do not block.
    /// See <see cref="Blockers"/>.
    /// </summary>
    public const string ReasonApcNamesPlanAsRegressed = "apc_names_this_plan_as_regressed";

    /// <summary>
    /// #4770: the target's database has no <c>plan_correction</c> row inside the state read's lookback on a server where
    /// that collector runs, so whether automatic plan correction owns plan forcing there is unknown. A database can be
    /// missing for ordinary reasons (a capture lands one database at a time, or the collector is off), and reading that
    /// as "off" would let an unattended force through on a database APC may own.
    /// </summary>
    public const string ReasonApcEnablementUnknown = "apc_enablement_unknown";

    /// <summary>
    /// The bot's blocker list for one target (#3654): the shared gate
    /// (<see cref="FactRemediation.ForcePlanBlockers(ForcePlanTarget, ForcePlanTargetState?)"/>, #2146, #3652), then the
    /// bot's own. Pure.
    /// <para><c>apc_enabled_for_database</c>: with automatic plan correction ON, a manual force converts <c>AUTO</c> to
    /// <c>MANUAL</c> and deletes the engine's revert path (#3652), so every target in that database is blocked. The
    /// advisory surface only changes its verb.</para>
    /// <para><c>apc_names_this_plan_as_regressed</c>: the newest APC row is <c>Active</c> and names the target's plan
    /// (#4736).</para>
    /// <para><c>state_unavailable</c> fails closed: unknown is "no". It applies to a null state (read failed or no row)
    /// and to an empty one with no enablement row, since APC cannot then be judged. It also applies when the forced-plan
    /// capture could not be read (#13012), because a stats row that says "not forced" can be older than a force.</para>
    /// <para>Order: shared blockers first. The journal keeps them all.</para>
    /// </summary>
    /// <param name="state">What the store knows about the target, or null when the read failed or returned nothing.</param>
    /// <param name="enablementIsCollected">True when plan_correction runs for this server (its <c>AppliesTo</c>), so a
    /// missing enablement row is blocked (#4770). False leaves it unblocked.</param>
    /// <param name="stateUnavailableReason">Why the read failed, quoted into the evidence.</param>
    public static IReadOnlyList<ForcePlanBlocker> Blockers(
        ForcePlanTarget target,
        ForcePlanTargetState? state,
        string? stateUnavailableReason,
        bool enablementIsCollected = false)
    {
        if (target is null)
        {
            throw new ArgumentNullException(nameof(target));
        }

        var blockers = new List<ForcePlanBlocker>(FactRemediation.ForcePlanBlockers(target, state));

        if (state is { ApcIsOn: true })
        {
            blockers.Add(new ForcePlanBlocker(
                ReasonApcEnabledForDatabase,
                $"plan_correction: force_last_good_plan_actual_state = {state.ForceLastGoodPlanActualState} for {target.Database} at {FactRemediation.Stamp(state.EnablementObservedAtUtc)}: automatic plan correction owns plan forcing on this database, so forcing stands down here rather than be a second forcer. A manual force on a plan the engine is verifying replaces AUTO forcing and removes its revert path."));
        }

        if (state is not null && FactRemediation.ApcNamesPlanAsRegressed(target, state))
        {
            var lastGood = state.ApcLastGoodPlanId is long good ? good.ToString(CultureInfo.InvariantCulture) : "(none recorded)";
            var reason = string.IsNullOrEmpty(state.ApcStateReason) ? string.Empty : $" / {state.ApcStateReason}";
            blockers.Add(new ForcePlanBlocker(
                ReasonApcNamesPlanAsRegressed,
                $"plan_correction: recommendation state {state.ApcState}{reason} with regressed_plan_id = {state.ApcRegressedPlanId} (the plan proposed here, {target.PlanId}) and last_good_plan_id = {lastGood} at {FactRemediation.Stamp(state.ApcObservedAtUtc)}. The engine's own open recommendation calls this plan the worse one; an unattended force would pin the plan automatic plan correction wants replaced"));
        }

        if (state is null)
        {
            blockers.Add(new ForcePlanBlocker(
                ReasonStateUnavailable,
                string.IsNullOrWhiteSpace(stateUnavailableReason)
                    ? $"the forcing and automatic-plan-correction state read returned no row for plan {target.PlanId} of query {target.QueryId} in {target.Database}; an unattended force cannot proceed on an unknown engine state"
                    : $"{stateUnavailableReason.Trim()}. An unattended force cannot proceed on an unknown engine state"));
        }
        else if (state.IsEmpty || OnlyACaptureSaysUnforced(state))
        {
            blockers.Add(new ForcePlanBlocker(
                ReasonStateUnavailable,
                $"the forcing and automatic-plan-correction state read ran and observed nothing for this target inside the last {ForcePlanTargetState.Lookback.TotalHours:0} hours: no query_store_stats row for plan {target.PlanId}, no forced sibling plan of query {target.QueryId}, no plan_correction recommendation, and no plan_correction capture for {target.Database} at all. FORCE_LAST_GOOD_PLAN enablement is unknown for this database, and an unattended force cannot proceed on unknown"));
        }
        else if (enablementIsCollected && state.EnablementObservedAtUtc is null)
        {
            /* #4770: the state has other halves, so it is not empty, but the database has no plan_correction row
               inside the lookback. The collector writes one for EVERY database it enumerates on every capture, so
               the row is missing because a capture skipped the database or the collector is off, not because
               automatic plan correction is off. Only where the collector runs (the caller decides, with the
               collector's own AppliesTo): on a server it never collects from, nothing was ever going to be there. */
            blockers.Add(new ForcePlanBlocker(
                ReasonApcEnablementUnknown,
                $"plan_correction: no force_last_good_plan_actual_state row for {target.Database} in the last {ForcePlanTargetState.Lookback.TotalHours:0} hours, so whether automatic plan correction owns plan forcing on this database is unknown (its captures skipped it, or the collector is off), and an unattended force cannot proceed on unknown"));
        }

        /* Last, and in the failed read's own sentence: the journal's audit read keeps no other text on a state_unavailable line. */
        if (state is { IsEmpty: false, ForcedPlansCaptureFailure: { } captureFailure })
        {
            blockers.Add(new ForcePlanBlocker(
                ReasonStateUnavailable,
                $"the forcing and automatic-plan-correction state read failed ({captureFailure}). An unattended force cannot proceed on an unknown engine state"));
        }

        return blockers;
    }

    /// <summary>#13012: a forced-plan capture shows neither this plan nor another one forced, and nothing else was observed. Whether a force of this
    /// plan failed before is then as unknown as with an empty state.</summary>
    private static bool OnlyACaptureSaysUnforced(ForcePlanTargetState state) =>
        state is { ForcedPlansCapturedAtUtc: not null, PlanIsForced: false, ForceFailureCount: null, OtherForcedPlanObservedAtUtc: null, ApcObservedAtUtc: null, EnablementObservedAtUtc: null };

    /// <summary>The blocker names, in order, for <see cref="Evaluate"/>'s <c>policyBlockers</c> — and
    /// the journal's <c>reasons</c> column. The evidence travels separately (<see cref="Evidence"/>) so
    /// the names stay the comma-joinable consumer API they have always been.</summary>
    public static IReadOnlyList<string> Names(IReadOnlyList<ForcePlanBlocker> blockers)
    {
        /* Block-bodied, not an expression body: the T-SQL convention guard's member walk mis-reads the
           range of an expression-bodied member whose body holds a `{ }` property pattern (the #3607
           precedent), and a member the walk reads short is a member no census can see into. */
        if (blockers is not { Count: > 0 })
        {
            return Array.Empty<string>();
        }

        return blockers.Select(b => b.Name).ToList();
    }

    /// <summary>The journal's <c>detail</c> for a blocked decision: one line per blocker,
    /// <c>name: evidence</c>, so the row can be read against the snapshot it was judged on without a
    /// second query. Null when there is nothing to quote.</summary>
    public static string? Evidence(IReadOnlyList<ForcePlanBlocker> blockers)
    {
        /* Block-bodied for the same reason as Names. */
        if (blockers is not { Count: > 0 })
        {
            return null;
        }

        return string.Join("\n", blockers.Select(b => $"{b.Name}: {b.Evidence}"));
    }

    public static ForcePlanBotDecision Evaluate(
        ForcePlanTarget target,
        IReadOnlyList<string> policyBlockers,
        bool serverOptedIn,
        ForcePlanBotSettings settings,
        ForcePlanBotHistory history,
        DateTime nowUtc)
    {
        if (target is null)
        {
            throw new ArgumentNullException(nameof(target));
        }

        if (settings is null)
        {
            throw new ArgumentNullException(nameof(settings));
        }

        history ??= ForcePlanBotHistory.Empty;

        /* Total on purpose: callers short-circuit a disabled bot before ever fetching history, but
           the policy still answers correctly if one forgets, so "disabled means nothing happens" is
           a property of the decision function rather than of call-site discipline. */
        if (!settings.Enabled)
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Suppressed, new[] { ReasonBotDisabled });
        }

        if (target.RegressionFactor < settings.MinRegressionFactor)
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Suppressed, new[] { ReasonBelowRegressionFloor });
        }

        /* The cooldown is checked BEFORE the blockers, deliberately: a blocked target is journaled
           once per window too. Analysis runs every few minutes, and a PSP-flagged query that stays
           regressed would otherwise write an identical 'blocked' row on every pass — an audit trail
           that repeats itself into noise stops being read. The order stays; only the window differs (#4769):
           a state_unavailable row holds for an hour, not the configured cooldown, so a failed state read does
           not hide the real verdict for a day. */
        var cooldownHours = history.LastJournalWasStateUnavailable
            ? ForcePlanBotSettings.StateUnavailableCooldownHours
            : settings.QueryCooldownHours;
        if (history.LastJournaledForQueryUtc is DateTime last &&
            last > nowUtc.AddHours(-cooldownHours))
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Suppressed, new[] { ReasonQueryCooldownActive });
        }

        if (policyBlockers is { Count: > 0 })
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Blocked, policyBlockers);
        }

        /* #3953: after the cooldown (a stale target is journaled once per window, like any blocked one) and the
           shared blockers. A null age is a finding from before the column existed, when raw's 4-day retention
           already bounded it, so it is not gated. */
        if (target.BestPlanLastSeenUtc is DateTime bestLastSeen && bestLastSeen < nowUtc.AddDays(-MaxBestPlanAgeDays))
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Blocked, new[] { ReasonBestPlanStale });
        }

        /* Failure memory. RecentFailedForces is already windowed by the caller's read (see
           ForcePlanBotHistory), so there is no expiry arithmetic here and nothing latches: two weeks
           after the second failed force, the same read returns 0 and the query is simply eligible. */
        if (history.RecentFailedForces >= settings.FailedForceThreshold)
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Blocked, new[] { ReasonFailedForceCooldown });
        }

        if (history.ServerActionsLast24h >= settings.MaxActionsPerServerPerDay)
        {
            return new ForcePlanBotDecision(ForcePlanBotDecisionKind.Blocked, new[] { ReasonServerDailyBudgetExhausted });
        }

        /* Actionable. The two write gates are evaluated LAST and independently, and BOTH of their
           names land in the reasons when they hold the action back — so a shadow-mode journal row
           says exactly which switch(es) stand between this decision and a live force. */
        var advisory = new List<string>(2);
        if (settings.DryRun)
        {
            advisory.Add(ReasonDryRun);
        }

        if (!serverOptedIn)
        {
            advisory.Add(ReasonServerNotOptedIn);
        }

        return advisory.Count > 0
            ? new ForcePlanBotDecision(ForcePlanBotDecisionKind.WouldForce, advisory)
            : new ForcePlanBotDecision(ForcePlanBotDecisionKind.Force, Array.Empty<string>());
    }
}
