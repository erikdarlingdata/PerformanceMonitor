/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The six diagnostic-analysis MCP tools — the SAME tool surface Lite and the Dashboard expose
/// (analyze_server, get_analysis_facts, compare_analysis, audit_config, get_analysis_findings,
/// mute_analysis_finding), served over Darling's Postgres store. Each tool body mirrors Lite's
/// <c>McpAnalysisTools</c> field-for-field (same response envelopes, the #1224 miss vocabulary
/// via <see cref="McpHelpers.Status"/>, the shared <see cref="FactAdvice"/> /
/// <see cref="CoFiredSummary"/> composition and the per-app <see cref="ToolRecommendations"/>
/// copy) so an MCP client sees one consistent product across all three SKUs; the two seam
/// differences are the service dependencies — <see cref="DarlingAnalysisService"/> instead of
/// Lite's AnalysisService, and server resolution through the Postgres servers registry
/// (<see cref="DarlingServerResolver"/>) instead of Lite's in-memory ServerManager.
/// A response-shape change here must land in BOTH apps' McpAnalysisTools too, and vice versa.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpTools
{
    /// <summary>
    /// The <c>source</c> parameter's description on both SKUs' <c>get_analysis_facts</c>, built from
    /// <see cref="FactScorer.KnownSources"/> so the documented set IS the accepted set (#3541 A13). The old
    /// text named four sources of fifteen; a caller who typed any of the other eleven got an empty list.
    /// </summary>
    internal const string FactSourceFilterDescription =
        "Filter to one source category from the engine's full registry; an unrecognized value is refused with the accepted list. "
        + "Omit for all. pg_ sources apply only to a PostgreSQL target.";

    /// <summary>
    /// #10446: work a test runs on the call's own async flow between the tool's entry work (server resolution and window
    /// check) and the pass, standing in for a slow store route. Null outside a test, and an <see cref="AsyncLocal{T}"/> so
    /// one test's step never reaches another test's call.
    /// </summary>
    internal static readonly AsyncLocal<Func<Task>?> BeforeThePassForTests = new();

    /// <summary>
    /// #10446: findings a test hands the reply in place of the pass's own, so the work the reply does after the pass (the
    /// force-plan state read, its pass-end token and the left-out sentence) runs end to end without seeding a whole regression
    /// through the engine. Null outside a test, and an <see cref="AsyncLocal{T}"/> like <see cref="BeforeThePassForTests"/>.
    /// </summary>
    internal static readonly AsyncLocal<Func<Task<List<AnalysisFinding>>>?> FindingsForTests = new();

    /// <summary>#11246: an analyze_server call over this long logs its phase split. The same two seconds Lite's slow read line uses.</summary>
    private static readonly TimeSpan SlowCallThreshold = TimeSpan.FromSeconds(2);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_server"),Description("Inference engine: scores wait, blocking, memory and config facts into evidence-scored findings; confidence is evidence, not probability or diagnosis. Needs 24h+ history, else insufficient_data. Window ends at as_of (default now), length hours_back; anomaly baseline: rolling 30-day hour-of-day x day-of-week buckets. unavailable: window unobserved (dead collector), no verdict either way. empty: window observed, nothing fired (a true all-clear). Unanchored runs persist findings to the store; as_of runs are exploratory, not saved. remediation_command is advisory, never auto-executed. <<GUIDE>> Runs the diagnostic inference engine against a server's collected data. Scores wait stats, blocking, memory, config, and other facts, then traverses a relationship graph to build evidence-backed stories about what's wrong and why. Anomaly detection compares the analysis window against 30-day time-bucketed baselines (hour-of-day x day-of-week) to identify deviations that are unusual for this specific time slot, not just unusual overall. Returns structured findings with severity scores, evidence chains, baseline context for anomalies, and recommended next tools to call. Each finding's confidence is an EVIDENCE score, not a probability: 0.20 for the fired symptom alone, plus up to 0.48 for the share of the root fact's amplifier checks (its expected companions) that matched and up to 0.32 for the depth of the evidence chain, so a lone uncorroborated symptom reads 0.20 and a fully corroborated deep chain approaches 1.0; confidence_basis says in words what each value rests on. Rank by severity for impact and by confidence for how much of the engine's own corroboration showed up; do not multiply them. A remediable finding also carries remediation_command: the full copy-paste T-SQL remediation (identical to the viewer card), including a two-sided risk-disclosure comment header on destructive changes; it is advisory only and never executed. A force-plan remediation_command follows the store's forcing and automatic-plan-correction state read at the moment of the call: a target that state blocks is absent from it as a statement and is named in comment lines with its blockers (a NOT ELIGIBLE line), a target the read found no row for keeps its statement under a NOT CHECKED comment line saying its state is unknown and to check before forcing, and when the whole read failed the command opens with one NOT CHECKED line and keeps every statement; parameter_sensitivity_cofired and secondary_replica_evidence alone keep the statement under their caution. A force-plan remediation additionally carries structured_remediation: the same decision as machine-readable fields, eligible, named blockers (parameter_sensitivity_cofired, secondary_replica_evidence, and from the store's forcing and automatic-plan-correction state read at the moment of the call: apc_owns_it, already_forced, forcing_failed_on_this_plan, apc_withdrew_it, apc_resolved_differently, each with blocker_evidence quoting the values and snapshot time), the raw forcing_state, apc_mode/guidance when FORCE_LAST_GOOD_PLAN is on for the database (the engine is doing this; intervene only if it reverts or expires, and once it has reverted or expired the guidance says the engine has backed out and a manual force is yours to decide), a state_note whenever that state could not be read (eligible is then the finding-only verdict, not a clearance), evidence numbers, and split force_sql/unforce_sql/verify_sql artifacts, so agents consume the verdict as data instead of parsing comment prose. Set as_of to analyze a PAST window instead of the present: hours_back stays the window's LENGTH, and the anomaly baseline moves with it, so the findings are the ones that window deserves rather than today's findings over older rows. An anchored run is EXPLORATORY: its findings are deliberately NOT written to the store, because a finding row is stamped with the time the analysis RAN and would then be read as this server's current state by get_analysis_findings and by the viewer. The result says so in persisted / persistence_note, and when the response budget cuts an anchored reply the findings left off are not in the store either: truncation_note then names hours_back, not get_analysis_findings. When one or more fact families could not be read this pass (a timed-out, cancelled or failed collector read), the payload carries collection_caveats (families_failed, families_total, entries[{family, read, outcome, message}]) and the status prose says so; the field is absent on a clean pass, and an empty result over unread families is not an all-clear. The empty envelope also states fact_count (facts the scorer saw) and facts_scored (those graded above zero), so scored-but-nothing-fired is told apart from no-fact-emitted. When an on-demand pass runs out of its time before a read it cannot answer without, the status is timed_out: nothing is wrong with collection (unavailable is the word for an unobserved window), the reply names the read that ended the pass and carries no finding, and calling again may answer. A finding whose root fact ranked several objects (the autovacuum-disabled and vacuum-backlog cards, the bloat and growth trends, the spilled-queries and parameter-sensitivity cards) carries root_fact.ranked: the top objects the card's prose names, worst first, as [{object_name, database_name, value, figures}] with each family's own figures under its own metadata names - so an agent reads which tables instead of parsing them out of the advice sentence. The field is ABSENT unless two or more objects ride (a card about one object already says so in object_name), and it is capped at three because a card is a summary - Darling's get_pg_autovacuum_health and get_pg_table_bloat are the full lists. A finding read back from the store (get_analysis_findings) does not carry it: the rank is a projection of the pass that scored the fact, and the names that persist are the ones the advice text states. SIZE: the reply fits the shared 32 KB response budget. When every finding does not fit, the most severe stay (the findings are severity-first), truncated is true, findings_returned says how many of finding_count ride, and truncation_note points at get_analysis_findings (limit) for the rest; finding_count always counts every finding, and an unanchored run persisted them all before the cut. Accepts task mode (MCP Tasks): a client that sends the Tasks extension gets a task handle at once and reads this same result with tasks/get, or stops the work with tasks/cancel. Any other client gets the result in the call.")]
    public static async Task<string> AnalyzeServer(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of data to analyze. Default 4. Longer windows give more stable results but may miss recent spikes.")] int hours_back = 4,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        /* DI-resolved like postgres (no [Description]); trailing rather than beside postgres like
           get_sweep_reports's (#3473 review) because every Darling.Tests call site passes args positionally
           through as_of. Threaded into the force-plan state read so its failure logs instead of only riding
           along, unlabelled, in a payload note (#4316). */
        ILogger? logger = null,
        /* #9563: the task's token. tasks/cancel and a stopping host cancel it, and the pass stops. Last, so the positional call sites are unchanged. */
        CancellationToken cancellationToken = default)
    {
        /* #10446: the pass's stage instants count from here, the tool's entry, so the server resolution and the store route
           ahead of the pass, and the force-plan state read, the ranking and the response fit after it, come out of the same
           time as the stages. */
        var passClock = AnalysisPassClock.Start();

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        /* Null when the caller sent no anchor, and that distinction is load-bearing here rather than
           cosmetic: ValidateWindow hands back "now" for an absent as_of, and passing THAT through would
           make every ordinary run look anchored to the engine — which is exactly the set of runs that
           must still persist. AnalysisContext.AsOfUtc means "anchored", not "the window ends somewhere". */
        var anchor = string.IsNullOrWhiteSpace(as_of) ? (DateTime?)null : windowEnd;

        var callStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        /* #11246: this call's own splits. The service is shared, so a split kept on it would show whichever pass ended last. They are
           made here so the finally below logs the slow call on every way out: findings, empty, insufficient data, an error. */
        var pass = new AnalysisPhaseSplit();
        var tail = new AnalysisPhaseSplit();
        try
        {
            if (BeforeThePassForTests.Value is { } beforeThePass)
                await beforeThePass();

            var findings = await analysisService.AnalyzeAsync(
                resolved.ServerId, resolved.ServerName, hours_back, cancellationToken: cancellationToken, asOfUtc: anchor, passClock: passClock, phases: pass);
            /* #11246: the tail is timed from the pass's return, so the pass is counted once, in the pass's own phases. */
            tail.Restart();
            if (FindingsForTests.Value is { } findingsForTest)
                findings = await findingsForTest();

            if (analysisService.InsufficientDataMessage != null)
            {
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    status = "insufficient_data",
                    message = analysisService.InsufficientDataMessage
                }, McpHelpers.JsonOptions);
            }

            /* #5558: databases left to the primary because this node holds only a secondary copy of them in an
               availability group; the set THIS pass used. Null when none, and then the field is simply null. */
            var secondaryReplicaNote = analysisService.LastSecondaryReplicaNote;
            /* #11994: how this pass ended early, read with the pass's other answers. Null when it ran through. */
            var endedEarlyAs = analysisService.EndedEarlyAs;

            /* #2506: whether this run's findings reached the store, and why not when they did not.
               Reported rather than left to the documentation because the caller cannot otherwise tell:
               an anchored run returns a complete, correct set of findings that simply does not exist in
               analysis_findings, and an agent that assumed otherwise would tell someone to "check the
               persisted findings" for a run that never wrote any. */
            /* #9879: a current pass that left anything out for time (a family, an anomaly detector, a compare, a finding's
               drill-down or a read no stage owns) stored no findings either, so the stored latest batch is still the last
               whole pass. The reply says so in persisted and persistence_note, and once more after the sentences that name
               what was left out. */
            var leftOutForTime = analysisService.LastPassLeftOutForTime;
            if (leftOutForTime)
            {
                /* #9879: this is the one place a reply says a pass left something out for time (a family, a detector, a compare, a
                   drill-down, a read no stage owns, or no answer at all). The call ends under the slow-read threshold by design, so the
                   scope is marked and the record keeps it, with its statements. analyze_server has no web read
                   (DarlingWebEndpoints.ExcludedToolNames), so this is the one reply path. */
                ReadScope.NoteLeftOutForTime();
            }

            var storedFindings = anchor is null && !leftOutForTime;
            var persistenceNote = anchor is null
                ? leftOutForTime ? StageTimeBudget.NotStored : null
                : "as_of was supplied, so this analysis ran over a PAST window and is exploratory: the findings below are complete but were NOT written to the store. A finding row carries the time the analysis RAN, and the reads that consume those rows (get_analysis_findings, the viewer's Recommendations tab) treat the newest analysis_time as this server's CURRENT state, so persisting a backdated run would make last week's findings today's headline and would inflate the occurrence stats of any live incident sharing a story path. Re-run without as_of to analyze and persist the present.";

            /* #9879: a family the pass's time budget stopped is not a failed read, so it is said beside the collection
               caveat and listed in families_left_out, never counted in collection_caveats. The collector runs every family on
               every on-demand pass, an unobserved window included, so the unavailable reply below names a cut family too.
               Null and absent when every read finished, so such a reply keeps its bytes. */
            var familiesLeftOut = analysisService.LastFamiliesLeftOutForTime;
            var familyBudget = analysisService.LastFamilyBudget;
            var readTimeline = analysisService.LastReadTimeline; /* #11356 */

            /* #9879: the same for an anomaly detector or a finding's drill-down the pass's time budget stopped. A detector
               left out is a missing finding and is said like a family. A drill-down left out leaves its finding in the
               answer without its detail, and a configuration change's compare left out leaves the CONFIG_CHANGED finding
               with the change and no verdict. A read no stage owns that the pass's last instant stopped is named in
               reads_left_out. Each list is its own field after families_left_out, absent when empty. */
            var stageCuts = analysisService.LastStageCuts;
            var timeBudgetCaveat = CollectionCaveats.Compose(
                CollectionCaveats.Compose(FamilyTimeBudget.Describe(familiesLeftOut, familyBudget), StageTimeBudget.Describe(stageCuts)),
                leftOutForTime ? StageTimeBudget.NotStored : null);

            if (stageCuts.EndedWithoutAnAnswer)
            {
                /* #9879: the pass could not finish a read it cannot answer without (its opening reads, or the mute rules)
                   by its last instant, so it returned no finding. That is neither an all-clear nor an unobserved window, so
                   the status is timed_out (the word the store reads use for a read their deadline stopped), not unavailable,
                   which sends a caller to collection health: the reply says which read ended it and carries no other claim. */
                var noAnswer = new
                {
                    analysis_time = analysisService.LastAnalysisTime?.ToString("o"),
                    persisted = storedFindings,
                    persistence_note = persistenceNote,
                    secondary_replica_note = secondaryReplicaNote
                };
                return McpHelpers.Status(
                    "timed_out",
                    timeBudgetCaveat + (secondaryReplicaNote is null ? string.Empty : " " + secondaryReplicaNote),
                    StageTimeBudget.Attach(
                        FamilyTimeBudget.Attach(noAnswer, familiesLeftOut, familyBudget, McpHelpers.JsonOptions, readTimeline), stageCuts, McpHelpers.JsonOptions));
            }

            if (analysisService.WindowEmptyMessage != null)
            {
                /* #3524: an UNOBSERVED window is a DEAD-COLLECTOR shape, not a clean bill of
                   health — the data-span gate passes on lifetime history, so a server whose
                   collection broke last week lands here, and the "empty" all-clear below would tell
                   the caller in prose that all metrics are normal when nothing was measured at all.
                   Since #3653 the service sets this message on the coverage witness alone: an observed
                   window that produced no fact is a measurement, and takes the `empty` arm below.
                   Same miss vocabulary as get_analysis_facts' zero-facts case; same hints block as
                   the all-clear, because an anchored empty-window run still owes the caller the
                   persistence disclosure. */
                /* #3691: the collector ran before this envelope, so its failed families are reported here
                   too — a dead window AND a family that could not be read are two different holes. Clean
                   pass: same message, same object, same bytes. */
                var unobservedCollection = new CollectionCaveatState(analysisService.LastCollectionFailures, analysisService.LastCollectionFamilyCount);
                var unobservedCaveat = CollectionCaveats.Compose(unobservedCollection.Describe(), timeBudgetCaveat);
                return McpHelpers.Status(
                    "unavailable",
                    analysisService.WindowEmptyMessage +
                    /* #8910: a window retention removed has nothing for collection health to say. */
                    WindowEmptyText.HealthPointer(analysisService.WindowEmptyRemovedByRetention) +
                    (unobservedCaveat is null ? string.Empty : $" COLLECTION CAVEAT: {unobservedCaveat}"),
                    StageTimeBudget.Attach(FamilyTimeBudget.Attach(unobservedCollection.Attach(new
                    {
                        analysis_time = analysisService.LastAnalysisTime?.ToString("o"),
                        persisted = storedFindings,
                        persistence_note = persistenceNote,
                        secondary_replica_note = secondaryReplicaNote
                    }, McpHelpers.JsonOptions), familiesLeftOut, familyBudget, McpHelpers.JsonOptions, readTimeline), stageCuts, McpHelpers.JsonOptions));
            }

            if (endedEarlyAs is { } endedEarly)
            {
                /* #11994: a pass that ended on a fault, a cancel or a stop returned no finding, and the arms above are the answers that
                   already cover an early end (no answer in time, insufficient data, an unobserved window). Past them the empty list is
                   not a measurement, so the reply is the failure status and never the all-clear below. The error text is not put on the
                   wire: the pass logged it, and the stage is not kept on the service. */
                return McpHelpers.FormatError("analyze_server", new InvalidOperationException(endedEarly switch
                {
                    AnalysisAbandonKind.Timeout => "the analysis was cancelled before it finished, so it has no answer. No findings here does not mean the server is healthy. Call again.",
                    AnalysisAbandonKind.Shutdown => "the service was stopping and the analysis ended before it finished, so it has no answer. No findings here does not mean the server is healthy. Call again once the service is back.",
                    _ => "the analysis failed part way, so it has no answer. No findings here does not mean the server is healthy. The service log has the error."
                }));
            }

            /* #3538 A2: how much of the window the collector actually observed. Every rate in this pass
               was divided by that time rather than by the nominal window, so the numbers are right at any
               coverage — but a reader still needs to know the window had a hole in it, because "nothing
               significant in the hour we saw" and "nothing significant in four hours" are different
               claims. Below the partial bar the caveat is prose; the coverage block is always present. */
            var coverage = analysisService.LastWindowCoverage;
            var coverageCaveat = coverage is { IsPartial: true }
                ? $"PARTIAL COVERAGE: {coverage.Describe()}. Rates and fractions below are per observed time, so they are not deflated by the gap, but the unobserved stretch could have held anything, and nothing here speaks for it. Check get_collection_health for why collection stopped."
                : null;

            /* #3691: which fact families the collector could NOT read this pass. Null on a clean pass, and
               then NOTHING below changes — the caveat stays whatever coverage made it and the payload object
               is serialized exactly as before, so a clean pass's bytes are unchanged. When a family failed,
               the sentence joins the caveat and the structured block is appended to the payload, because
               "no finding from the write family" and "the write family was not read" must not look alike. */
            var collection = new CollectionCaveatState(analysisService.LastCollectionFailures, analysisService.LastCollectionFamilyCount)
            {
                RawClips = analysisService.LastRawDataClips
            };
            /* #11406: the raw query and procedure tables keep fewer days than the wait series the coverage above reads. A family whose rows start
               after the window does is named with the hours it covers, beside the coverage text, in the caveat and in raw_data_coverage (added by collection.Attach). */
            var rawClips = analysisService.LastRawDataClips;
            var rawCaveat = RawDataClips.Describe(rawClips);
            var collectionCaveat = CollectionCaveats.Compose(CollectionCaveats.Compose(collection.Describe(), rawCaveat), timeBudgetCaveat);

            if (findings.Count == 0)
            {
                /* A successful analysis that found nothing wrong: a true negative ("all clear"),
                   surfaced with the shared miss vocabulary so callers branch on it uniformly. The
                   window WAS observed this time — the unobserved-window case returned above as
                   unavailable instead (#3524) — whether facts were scored and nothing fired or the
                   collector emitted no fact at all over an observed window (#3653); the coverage block
                   says how much of the window either rests on. With partial coverage the all-clear is scoped
                   to the time that was seen (#3538 A2): the same status, because facts were scored and
                   nothing fired, but prose that no longer claims the whole window.

                   #3691: fact_count / facts_scored say WHICH kind of nothing this is — facts scored and none
                   fired, facts read and none graded above zero, or no fact emitted at all — and a pass with
                   failed families says so in the message and in collection_caveats, because an all-clear
                   over families that were never read is not an all-clear. */
                var allClear = coverageCaveat is null
                    ? "No significant findings. All metrics are within normal ranges."
                    : $"No significant findings in the {PercentText.Of(coverage!.Fraction)} of this window the collector observed: a PARTIAL reading, not a full all-clear. {coverage.Describe()}. The unobserved stretch could have held anything, and nothing here speaks for it; check get_collection_health for why collection stopped.";
                return McpHelpers.Status(
                    "empty",
                    (collectionCaveat is null ? allClear : $"{allClear} COLLECTION CAVEAT: {collectionCaveat}")
                        + (secondaryReplicaNote is null ? string.Empty : " " + secondaryReplicaNote),
                    StageTimeBudget.Attach(FamilyTimeBudget.Attach(collection.Attach(new
                    {
                        analysis_time = analysisService.LastAnalysisTime?.ToString("o"),
                        persisted = storedFindings,
                        persistence_note = persistenceNote,
                        secondary_replica_note = secondaryReplicaNote,
                        coverage = coverage?.ToPayload(),
                        fact_count = analysisService.LastFactCount,
                        facts_scored = analysisService.LastFactsScored
                    }, McpHelpers.JsonOptions), familiesLeftOut, familyBudget, McpHelpers.JsonOptions, readTimeline), stageCuts, McpHelpers.JsonOptions));
            }

            // Correlate-and-focus slice 1 (review §1d): each finding's "what else fired this window".
            var coFiredTitles = new List<(string, double)>(findings.Count);
            foreach (var wf in findings)
                coFiredTitles.Add((FactAdvice.GetForFinding(wf)?.Headline ?? wf.RootFactKey, wf.Severity));

            /* #3652: the forcing / automatic-plan-correction state behind every force-plan target, read
               ONCE for the whole result and NOW rather than frozen into the finding — APC completes a
               verification in minutes, and the verdict has to describe the plan as it is when the reader
               acts. A failed read does not fail the tool: the reason lands on every target's state_note
               and eligible is then explicitly the finding-only verdict. */
            /* #10446: the read runs after the drill-downs, so it ends at the pass's last instant like the reads no stage owns.
               One it ends leaves each target's state_note saying the state was not read, and the reply names the read in
               reads_left_out. The findings are whole, so the pass's stored-or-not answer above is unchanged. */
            /* #9563: the source is linked to the tool's token, so a tasks/cancel that lands here stops the read as well as the
               instant. The reader reports either end as a read left out for time, so a cancel from the caller is rethrown
               below and leaves the tool (the catch filter lets it out) rather than becoming a partial answer. */
            using var passEnd = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            passClock.Arm(passEnd, analysisService.OnDemandPassEndBudget);
            var (forcePlanStates, forcePlanStateNote, forcePlanStateLeftOut) =
                await DarlingForcePlanTargetStateReader.TryReadByAsync(postgres, resolved.ServerId, findings, McpCommandDeadlines.ReadSeconds, passEnd.Token, logger: logger);
            tail.Mark("remediation state read");
            cancellationToken.ThrowIfCancellationRequested();
            if (forcePlanStateLeftOut)
            {
                stageCuts = stageCuts with { Reads = [.. stageCuts.Reads, StageTimeBudget.ForcePlanState] };
                timeBudgetCaveat = CollectionCaveats.Compose(
                    CollectionCaveats.Compose(FamilyTimeBudget.Describe(familiesLeftOut, familyBudget), StageTimeBudget.Describe(stageCuts)),
                    leftOutForTime ? StageTimeBudget.NotStored : null);
                collectionCaveat = CollectionCaveats.Compose(CollectionCaveats.Compose(collection.Describe(), rawCaveat), timeBudgetCaveat);
                ReadScope.NoteLeftOutForTime();
            }

            /* #3691: collection.Attach returns this very object on a clean pass — same object, same
               serializer call, same bytes — and a JsonObject with collection_caveats appended last otherwise. */
            /* #8569: each finding is serialized once, here, so the packer below can measure it and keep going past one that
               does not fit. */
            var findingNodes = findings.Select(f =>
                {
                    /* #8542: the advice T-SQL is built over the same read-time state as structured_remediation. */
                    var advice = FactAdvice.GetForFinding(f, forcePlanStates, forcePlanStateNote);
                    /* #3691: the config levers hanging off this chain that the greedy single-path walk could not
                       reach get a card each, appended as side_leaves. They used to root their own one-node cards
                       beside this one (CONFIG_PG_MAINT_WORK_MEM at 0.6 next to a backlog → wraparound → hold
                       chain); now the walk consumes them and the root's investigation carries the sentence that
                       points here. Attach returns THIS object untouched when there is no lever, so a finding this
                       does not concern is byte-for-byte what it was. */
                    return JsonSerializer.SerializeToNode(StorySideLeaves.Attach(new
                    {
                        severity = Math.Round(f.Severity, 2),
                        confidence = Math.Round(f.Confidence, 2),
                        // #3538 A6: what the number rests on. Corroboration-derived since this change
                        // (matched amplifier share + path depth); a row persisted under the old path-shape
                        // formula is labelled as such, derived from the finding's own shape at read time
                        // because the store carries no version marker (no schema change).
                        confidence_basis = StoryConfidence.DescribeBasis(f.RootFactKey, f.Confidence, f.FactCount),
                        category = f.Category,
                        /* #3691 lane 43: `ranked` joins key/value ONLY when the root fact ranked two or more
                           objects — the card's prose names them ("and two more: public.orders (3.1x for 5
                           hours)") and this is the machine-readable half of the same sentence, so an agent does
                           not have to parse English to learn which tables. Attached, never spelled as a
                           `ranked =` property: these options write nulls (leaf_fact just below renders as null
                           on a one-node story), so a property would put "ranked": null on every finding of every
                           pass on both engines. Under two objects the same anonymous object comes back
                           untouched, which is the byte-identity arm the SQL Server exit checks pin. The
                           READ-BACK twin (get_analysis_findings) carries none: Ranked is ephemeral, and the
                           names that persist are the ones the advice composed into story_text. */
                        root_fact = FactRanked.Attach(
                            new { key = f.RootFactKey, value = f.RootFactValue },
                            f.RootFactRanked,
                            McpHelpers.JsonOptions),
                        leaf_fact = f.LeafFactKey != null
                            ? new { key = f.LeafFactKey, value = f.LeafFactValue }
                            : null,
                        story_path = f.StoryPath,
                        story_path_hash = f.StoryPathHash,
                        fact_count = f.FactCount,
                        drill_down = f.DrillDown,
                        /* #3859 item 5: the chain's reads AND the reads for the config levers hanging off it, from
                           the finding's TYPED keys (item 4 — this used to split story_path above on the arrow).
                           BESIDE the two attaches wrapping this object, never inside either: StorySideLeaves
                           renders the lever's CARD and FactRanked the root's objects, and this is the third thing
                           a lever owes a reader — the read that acts on it. Lever-carrying findings therefore move
                           bytes here; a finding with no lever is byte-for-byte what it was. */
                        next_tools = ToolRecommendations.GetForStoryPath(StoryKeys.ForFinding(f)),
                        incident_id = f.IncidentId,
                        co_fired = CoFiredSummary.OtherTitles(advice?.Headline ?? f.RootFactKey, coFiredTitles),
                        advice = advice is null ? null : new
                        {
                            headline = advice.Headline,
                            investigation = advice.Investigation,
                            remediation = advice.Remediation
                        },
                        suggested_remediation_sql = advice?.RemediationTsql,
                        // The FULL copy-paste remediation command — the SAME text the viewer cards
                        // render — from the PERSISTED RemediationAction via the shared renderer (all
                        // seven shapes + the two-sided risk-disclosure comment header on the destructive
                        // ones). ADDITIVE alongside suggested_remediation_sql (the older 3-shape,
                        // drill-down-sourced advice-block SQL): this covers all seven shapes and also
                        // renders on get_analysis_findings, where the drill-down is gone. Null when the
                        // finding has no remediable action. PRODUCE ONLY — advisory text; the read-only
                        // MCP never executes it.
                        remediation_command = FactRemediation.RenderCopyPasteCommand(f.Remediation, forcePlanStates, forcePlanStateNote),
                        // #2138: the machine-first projection — verdict (eligible/blockers, the future
                        // bot's policy gate), evidence, and split force/unforce/verify artifacts as
                        // named fields, so an agent never regexes the comment prose above. Null for
                        // non-force-plan remediations. ADVISORY like everything else here. #3652: the
                        // verdict now also reads the store's forcing/APC state (blocker_evidence,
                        // forcing_state, apc_mode, guidance), and says so when it could not (state_note).
                        structured_remediation = FactRemediation.BuildStructuredRemediation(f.Remediation, forcePlanStates, forcePlanStateNote),
                        // B3 Phase 3 (§6): two-sided risk DISCLOSURE for a destructive
                        // remediation, read-only (like Lite, Darling has no Apply path; its
                        // RCSI fields are null/0 so the inaction side shows the weak-case baseline).
                        destructive_risk_disclosure = advice?.Risks is null ? null : new
                        {
                            risks_of_changing = advice.Risks.RisksOfChanging.Select(r => r.Text).ToArray(),
                            risks_of_not_changing = advice.Risks.RisksOfNotChanging.Select(r => r.Text).ToArray()
                        }
                    }, f.SideLeafKeys, McpHelpers.JsonOptions), McpHelpers.JsonOptions)!;
                }).ToList();
            /* #8572: a drill-down, a fact's ranked objects and the remediation evidence carry stored doubles; round the float noise out of each finding. */
            foreach (var findingNode in findingNodes)
            {
                McpHelpers.RoundFloatNoise(findingNode);
            }
            var findingLabels = findings.Select(AnalysisFindingsBudget.LabelFor).ToList();

            /* #8081, #8569: the findings ride severity-first, and the reply is packed to the shared response budget in that
               order. A finding that does not fit the room left is trimmed to it and flagged (left out and listed only when even
               the trimmed form does not fit), and the smaller findings behind it are still tried. truncated / findings_returned / findings_left_out /
               truncation_note say what was left off and where it is read. finding_count still counts every finding, and an
               unanchored run that left nothing out for time persisted them all before this cut. */
            var reply = AnalysisFindingsBudget.Pack(findingNodes, findingLabels, packed => JsonSerializer.Serialize(packed.Annotate(JsonSerializer.SerializeToNode(StageTimeBudget.Attach(FamilyTimeBudget.Attach(collection.Attach(new
            {
                server = resolved.DisplayName,
                status = "findings",
                finding_count = findings.Count,
                findings_returned = packed.KeptCount,
                truncated = packed.LeftOut.Count > 0 || packed.TrimmedCount > 0,
                truncation_note = AnalysisFindingsBudget.TruncationNote(findings.Count, packed, persisted: storedFindings, leftOutForTime: anchor is null && leftOutForTime),
                analysis_time = analysisService.LastAnalysisTime?.ToString("o"),
                persisted = storedFindings,
                /* Null on the ordinary unanchored run — nothing needs saying when the answer is the
                   one every caller already assumed. */
                persistence_note = persistenceNote,
                /* Null at full coverage (#3538 A2) — same rule; the collection caveat (#3691) joins it
                   only when a family failed, so a clean full-coverage pass keeps its null. */
                caveat = CollectionCaveats.Compose(coverageCaveat, collectionCaveat),
                secondary_replica_note = secondaryReplicaNote,
                coverage = coverage?.ToPayload(),
                time_range = new
                {
                    start = findings[0].TimeRangeStart?.ToString("o"),
                    end = findings[0].TimeRangeEnd?.ToString("o")
                },
                findings = packed.FindingsArray()
            }, McpHelpers.JsonOptions), familiesLeftOut, familyBudget, McpHelpers.JsonOptions, readTimeline), stageCuts, McpHelpers.JsonOptions), McpHelpers.JsonOptions)!.AsObject()), McpHelpers.JsonOptions)).Json;
            tail.Mark("response build");
            return reply;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            /* #9563: a cancelled token is not a failure to report. It leaves the tool, so a cancelled task ends cancelled, not completed with an error. */
            return McpHelpers.FormatError("analyze_server", ex);
        }
        finally
        {
            /* #11246: the phase split of a slow call, the way Lite logs it, on every way out. The detector runs beside the family reads on
               an on-demand pass, so the fact pass phase holds its time too. */
            var callTime = System.Diagnostics.Stopwatch.GetElapsedTime(callStarted);
            if (callTime > SlowCallThreshold)
            {
                logger?.LogInformation("{Line}", AnalysisPhaseSplit.DescribeCall(
                    $"analyze_server for {resolved.ServerName} (server {resolved.ServerId})", callTime, pass, tail));
            }
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_analysis_facts"), Description("Raw scored facts from the inference engine's pipeline, WITHOUT graph traversal: facts, not findings. Includes ANOMALY_* facts with gate metadata even when they fired but stayed under the finding floor, so a fact here did not necessarily produce a finding. baseline_confidence (a fact's baseline trustworthiness) differs from a finding's confidence in analyze_server. collection_caveats is absent on a clean read; when present, the families it names were NOT read, so their absence is not evidence they were quiet. ranked is absent unless 2+ objects ride. <<GUIDE>> Exposes the raw scored facts from the inference engine's collect+score pipeline WITHOUT graph traversal. Shows every observation the engine sees: wait stats as fraction-of-period, blocking rates, config settings, memory stats, plus base severity, final severity after amplifiers, and which amplifiers matched. The anomaly detector runs on this read too, so the ANOMALY_* facts the full pass would score are here with the gate metadata the pass scored them on (deviation_sigma against fire_threshold, baseline_samples, baseline_tier, baseline_low_quality), including the ones that fired but stayed under the finding floor; the cost is the detector's baseline reads on top of the collector's. For ANOMALY_* facts the metadata carries baseline_confidence: the baseline's own trustworthiness (tier x sample density), which the scorer multiplies into that fact's severity; it is a different quantity from a finding's confidence in analyze_server. Use this to understand exactly what the engine is working with, or to investigate facts that didn't reach the severity threshold for findings. When one or more fact families could not be read (a timed-out, cancelled or failed collector read), the payload carries collection_caveats (families_failed, families_total, entries[{family, read, outcome, message}]) and the caveat says so; the field is absent on a clean read, and a fact set missing those families is not evidence that they were quiet. The family reads and the anomaly detectors run under the time budgets analyze_server gives them, counted from the start of the call. A family or a detector that has not finished by then is left out and is not a failed read: families_left_out ([{family, reason, budget_seconds, read_it_with}]) or detectors_left_out ([{detector, reason, budget_seconds, read_it_with}]) names it with reason time_budget, the caveat says so, and a fact set missing it is not evidence that it was quiet. Both fields are absent when every read finished. A fact whose read ranked several objects carries ranked: the objects it ranks, worst first, as [{object_name, database_name, value, figures}] with the family's own un-prefixed metadata names as the figure keys, entry [0] being the fact's own subject (same object_name, and the same value except on QUERY_SPILLS, where it is that query's own spilled pages and the fact value is the window total). Absent unless two or more objects ride, and capped at three - the per-object lists are the get_pg_* reads. The PLAN_REGRESSION fact leaves out a regression whose statement is OPTION (RECOMPILE), whose newer plan returns 10x the rows per call with the cost gone per row, or whose two plans were compiled for different parameter values over unchanged statistics, and counts them in cross_input_excluded_count. Its worst_input_basis says how the worst kept offender's two plans were compared: 1 both plans were compiled for the same parameter values, 2 the compiled values differ and the statistics were updated between the compiles (a possible statistics-update flip), 0 not checked (a plan or the statement text was missing or withheld). source accepts: anomaly, bad_actor, blocking, config, coverage, cpu, database_config, disk, io, jobs, memory, pg_bloat, pg_blocking, pg_buffer, pg_config, pg_cpu, pg_database, pg_growth, pg_io, pg_kernel, pg_memory, pg_plans, pg_posture, pg_queries, pg_replication, pg_sessions, pg_temp, pg_vacuum, pg_waits, pg_write, queries, sessions, tempdb, waits; omit it for all. total_facts counts every scored fact the read collected before the source and min_severity filters (with source set, the read collects only the fact families that source and its scoring need, so the count covers those); shown counts the facts that passed them; filters echoes the two values applied. QUERY_SPILLS and PARAMETER_SENSITIVITY facts also carry object_name even for one query: the worst query as database/query_hash, or database/query_hash/query_plan_hash.")]
    public static async Task<string> GetAnalysisFacts(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of data to analyze. Default 4.")] int hours_back = 4,
        [Description(FactSourceFilterDescription)] string? source = null,
        [Description("Minimum severity to include. Default 0 (all facts). Use 0.5 to see only significant facts.")] double min_severity = 0,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        /* #3541 A13: an unknown source is refused with the whole accepted set, never applied as a filter
           that matches nothing. The set is the scorer's registry, not a copy of it. */
        validation = McpHelpers.ValidateChoice(source, FactScorer.KnownSources, "source");
        if (validation != null) return validation;

        /* Null for an absent anchor — see analyze_server's note. Nothing here persists, so the
           distinction costs nothing; it is kept so AnalysisContext.AsOfUtc means one thing everywhere. */
        var anchor = string.IsNullOrWhiteSpace(as_of) ? (DateTime?)null : windowEnd;

        try
        {
            /* #7010: the window-floor notice, over the engine's coverage table (the data the analysis reads), never the oldest stored fact: a quiet pass stores
               nothing, so a facts floor would call a quiet week truncated. Both unavailable answers carry it under hints. */
            var noticeStart = windowEnd.AddHours(-hours_back);
            async Task<McpWindowNotice> NoticeAsync(bool emptyAnswer, RetentionBoundary? retentionRemoved = null)
            {
                /* #7194: the table is the engine's own (pg_database_stats on a PostgreSQL target), the one the analysis pass reads. */
                var coverageTable = await DarlingEngineCapability.AnalysisCoverageTableAsync(postgres, resolved.ServerId, cancellationToken);
                return await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingMcpWindowNotice.Probe(postgres, coverageTable, resolved.ServerName, noticeStart, windowEnd, cancellationToken),
                    noticeStart, windowEnd, coverageTable, emptyAnswer: emptyAnswer, cancellationToken: cancellationToken, retentionRemoved: retentionRemoved);
            }

            /* #8910: a window that ends before the oldest row the store keeps was removed by retention, and an unavailable answer for it
               must not blame collection. Read only for the two unavailable answers below; null when the window sits inside the span. */
            async Task<RetentionBoundary?> RetentionRemovedAsync()
            {
                var coverageTable = await DarlingEngineCapability.AnalysisCoverageTableAsync(postgres, resolved.ServerId, cancellationToken);
                var boundary = await analysisService.ReadRetentionBoundaryAsync(coverageTable, resolved.ServerId, cancellationToken);
                return boundary is not null && boundary.RemovedWindow(windowEnd) ? boundary : null;
            }

            /* #9218: a replay whose whole window ends before the oldest row the store keeps was removed by retention, and no fact
               statement can find anything in it (the coverage table the facts are windowed on starts there). Say so from the one MIN
               and read no fact. A window that straddles the oldest row reads the facts as before. */
            if (anchor is not null && await RetentionRemovedAsync() is { } removedBeforeRead)
            {
                return McpHelpers.Status(
                    "unavailable",
                    WindowEmptyText.RemovedFactsMessage(resolved.DisplayName, removedBeforeRead),
                    DarlingMcpWindowNotice.AttachToHints(
                        new CollectionCaveatState([], 0).Attach(new { secondary_replica_note = (string?)null, coverage = (object?)null }, McpHelpers.JsonOptions),
                        await NoticeAsync(emptyAnswer: true, removedBeforeRead)));
            }

            /* #8570: with a source, the read collects only the families that source and its scoring need, and each fact of
               that source is the one the whole read scores. */
            var (facts, coverage, collection) = await analysisService.CollectAndScoreFactsAsync(
                resolved.ServerId, resolved.ServerName, hours_back, asOfUtc: anchor,
                sources: source is null ? null : new HashSet<string>([source], StringComparer.OrdinalIgnoreCase), cancellationToken: cancellationToken);

            /* #5558: databases left to the primary because this node holds only a secondary copy of them in an
               availability group, as of the window end; the facts below were trimmed of them. Built from the set the
               read's own context filtered with (carried on the returned collection state), not from a second read, so
               the note cannot disagree with what was skipped. Null when none, and then the field is simply null. */
            var secondaryReplicaNote = AgReplicaScope.SkippedNote(collection.SecondaryReplicaDatabases);

            /* #3691: null on a clean read, and then every envelope below is byte-for-byte what it was; when
               a family failed, the sentence is appended to the message and collection_caveats to the payload.
               #10096: a family or an anomaly detector the read's time budget stopped is not a failed read, so it is said
               beside the collection caveat in the words analyze_server uses and listed in families_left_out or
               detectors_left_out, never counted in collection_caveats. Both are absent when every read finished. */
            var collectionCaveat = collection.DescribeWithTimeBudget();
            if (collection.LeftOutForTime)
            {
                /* The call ends under the slow-read threshold by design, so the scope is marked and the record keeps it
                   with its statements. The web read of this tool runs this same method, so this is the one reply path. */
                ReadScope.NoteLeftOutForTime();
            }

            /* #8570: a read narrowed to a source that finds none of it over an observed window answers with no facts shown, as
               the whole read answers when the server has other facts. */
            if (facts.Count == 0 && !(collection.SourcesNarrowed && coverage is { IsObserved: true }))
            {
                /* No scored facts means the underlying collectors produced nothing for the window —
                   not retrievable now rather than an all-clear (mirrors get_perfmon_trend's empty case).
                   #3691: a pass in which every family FAILED lands here too, and used to be told apart from
                   "no data" only by the service log; the caveat now says which families were not read. */
                var removedWindow = await RetentionRemovedAsync();
                var noFacts = removedWindow is null
                    ? "No facts collected. The collector may not have run yet, or no data exists in the requested time range."
                    : $"No facts were collected in the requested window. {removedWindow.Describe()} This is NOT an all-clear.";
                var noFactsMessage = secondaryReplicaNote is null ? noFacts : $"{noFacts} {secondaryReplicaNote}";
                return McpHelpers.Status(
                    "unavailable",
                    collectionCaveat is null ? noFactsMessage : $"{noFactsMessage} COLLECTION CAVEAT: {collectionCaveat}",
                    DarlingMcpWindowNotice.AttachToHints(
                        collection.AttachTimeBudget(collection.Attach(new { secondary_replica_note = secondaryReplicaNote, coverage = coverage?.ToPayload() }, McpHelpers.JsonOptions), McpHelpers.JsonOptions),
                        await NoticeAsync(emptyAnswer: true, removedWindow)));
            }

            if (coverage is null || !coverage.IsObserved)
            {
                /* #3538 A2: facts exist but the window was never observed — the point-in-time config and
                   state facts read from the latest row regardless of window, and every windowed rate is
                   absent because there was no time to divide by. The tool's own description promises
                   "wait stats as fraction-of-period, blocking rates"; none of those can be shown, so
                   this is the unavailable envelope, with the count of what COULD be read so a caller
                   after configuration alone knows audit_config still has it. */
                var removedWindow = await RetentionRemovedAsync();
                return McpHelpers.Status(
                    "unavailable",
                    (removedWindow is null
                        ? $"The collector observed none of the requested window for {resolved.DisplayName}, so no windowed fact (wait fractions, blocking or deadlock rates) exists to show. "
                        : $"{removedWindow.Describe()} The requested window for {resolved.DisplayName} is gone from the store, so no windowed fact (wait fractions, blocking or deadlock rates) exists to show. ") +
                    $"{CountText.Plural(facts.Count, "point-in-time fact")} (configuration and current state) could still be read; audit_config reports those." +
                    WindowEmptyText.HealthPointer(removedWindow is not null) +
                    (collectionCaveat is null ? string.Empty : $" COLLECTION CAVEAT: {collectionCaveat}"),
                    DarlingMcpWindowNotice.AttachToHints(
                        collection.AttachTimeBudget(collection.Attach(new { secondary_replica_note = secondaryReplicaNote, coverage = coverage?.ToPayload() }, McpHelpers.JsonOptions), McpHelpers.JsonOptions),
                        await NoticeAsync(emptyAnswer: true, removedWindow)));
            }

            var filtered = facts.AsEnumerable();
            if (source != null)
                filtered = filtered.Where(f => f.Source.Equals(source, StringComparison.OrdinalIgnoreCase));
            if (min_severity > 0)
                filtered = filtered.Where(f => f.Severity >= min_severity);

            /* #3691 lane 43: each entry carries `ranked` when its fact ranked two or more objects, on the
               same rule and through the same helper analyze_server's root_fact uses — one seam, one shape
               ({ object_name, database_name, value, figures }), pinned across both SKUs. Attached rather than
               spelled as a property for the reason named there: these options write nulls, and this tool returns
               EVERY fact of every pass, so a property would be one null per fact per call. */
            var result = filtered
                .OrderByDescending(f => f.Severity)
                .Select(f => FactRanked.Attach(FactRanked.AttachSubject(new
                {
                    source = f.Source,
                    key = f.Key,
                    value = Math.Round(f.Value, 6),
                    base_severity = Math.Round(f.BaseSeverity, 4),
                    severity = Math.Round(f.Severity, 4),
                    // #3538 A6: an anomaly fact's metadata["confidence"] is the BASELINE's confidence (tier x
                    // density, BaselineBucket.Confidence) — the trustworthiness of the distribution the
                    // deviation was measured against, which the scorer multiplies into severity. It is not
                    // the story confidence analyze_server publishes, and one word for two quantities in one
                    // client session is the confusion this campaign item exists to remove, so the payload
                    // names it baseline_confidence. The fact's own metadata key is unchanged (the scorer
                    // reads it); this is a read-time projection only.
                    metadata = f.Metadata.ToDictionary(
                        m => m.Key == "confidence" && string.Equals(f.Source, "anomaly", StringComparison.Ordinal)
                            ? "baseline_confidence"
                            : m.Key,
                        m => Math.Round(m.Value, 2)),
                    amplifiers = f.AmplifierResults.Count > 0
                        ? f.AmplifierResults.Select(a => new
                        {
                            description = a.Description,
                            matched = a.Matched,
                            boost = a.Boost
                        })
                        : null
                }, f, McpHelpers.JsonOptions), f.Ranked, McpHelpers.JsonOptions))
                .ToList();

            var dataNotice = await NoticeAsync(emptyAnswer: false);
            /* #8572: the ranked objects carry stored doubles; the reply is rounded as a whole. */
            var factsReply = DarlingMcpWindowNotice.Attach(McpHelpers.RoundFloatNoise(JsonSerializer.Serialize(collection.AttachTimeBudget(collection.Attach(new
            {
                server = resolved.DisplayName,
                total_facts = facts.Count,
                shown = result.Count,
                filters = new { source, min_severity },
                secondary_replica_note = secondaryReplicaNote, /* #5558: null when nothing was left to the primary */
                /* #3538 A2: null at full coverage; below the partial bar it says what share of the window
                   the fractions and rates were divided over, because a 25%-of-observed-time wait on a
                   quarter-collected window is a different claim from 25% of four hours. #3691: the
                   collection caveat joins it only when a family failed; a clean pass keeps its null. */
                caveat = CollectionCaveats.Compose(
                    coverage.IsPartial
                        ? $"PARTIAL COVERAGE: {coverage.Describe()}. Every fraction-of-period and per-hour value below is per OBSERVED time (period_duration_ms × coverage_fraction, or observed_hours), not per nominal window; the COLLECTION_GAP fact carries the hole."
                        : null,
                    collectionCaveat),
                coverage = coverage.ToPayload(),
                facts = result
            }, McpHelpers.JsonOptions), McpHelpers.JsonOptions), McpHelpers.JsonOptions)), dataNotice);

            /* #9195: Lite's twin answered 33.1 to 33.5 KB at its default window with no key saying the answer was over the response budget
               (#9140). The cut comes after the window notice so the notice's keys count against the budget. The facts are worst first, so the
               cut drops the mildest, and budget_truncated and budget_note say so. total_facts, shown and coverage count what was scored, not
               what fit. */
            return McpResponseBudget.CapArrayInReply(
                factsReply, "facts", "highest severity first", "facts",
                _ => "Narrow the read with source or min_severity, or use a shorter hours_back, to see the rest. total_facts and shown count every fact that was scored.",
                "budget_truncated", "budget_note");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_analysis_facts", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "compare_analysis"), Description("Compares two windows: comparison (hours_back long, ends at as_of/now) vs an earlier baseline, baseline_hours_back back (>= 2 x hours_back, else refused). Verdicts band worse/better/stable: sigma where a per-server baseline exists, else ladder position; band_source/band_rules say which. Grouped by cause; BAD_ACTOR_<hash> is plan_cache_churn, never new/resolved. N=1 vs N=1: never proves causation. unavailable = BOTH windows end with zero facts. coverage_caveat flags a partly-collected side. Unobserved side: comparable=false, rows not_compared. For 30-day baselines use analyze_server. <<GUIDE>> Compares two time periods by running the inference engine's fact collection and scoring on each, then showing what changed. Use this to compare peak vs off-peak, yesterday vs today, or the windows around a change. Returns facts from both periods side-by-side, each banded worse / better / stable by how far the VALUE moved on the server's own scale, not by the severity formula's slope: a key with a stored per-server baseline (SQL Server: CPU %, read latency, connections; PostgreSQL: transactions/sec, session count, deadlocks/hour, CPU as % of capacity, read latency, replay lag bytes, WAL bytes/sec) is banded in that baseline's robust sigma for the comparison hour (delta_sigma, band_source \"baseline\"); every other key changes status only when the value moved at least a quarter of the larger side AND registers at least a quarter of the way up its own severity ladder (band_source \"absolute\"); the rules are stated in band_rules. Rows are grouped into physical-cause families (one I/O stall is one family row, not four worse keys), stable families whose every key has severity 0 in every window it appears in (a key absent from one window counts as 0) are folded into one stable_negligible entry (count is families, plus the key names and a note with both counts) while summary.families_stable still counts them, facts leaves out the keys of the stable_negligible entry, facts_total counts the rows listed and facts_folded the fact rows left to that entry (a family can hold several), and when the answer is cut to fit the left-off note counts the rows it left off by graded severity (above 0 and at 0), and BAD_ACTOR_<hash> appearances are reported as plan_cache_churn rather than as new or resolved issues. What \"worse\" does NOT mean: this is one window against one window, same-hour-yesterday at N=1 vs N=1 cannot show that a change CAUSED anything (DB time on an unchanged server routinely varies severalfold day to day), and a partly collected side flags every verdict with coverage_caveat. A side the collector never observed (coverage unobserved: true) is not compared at all: the reply has comparable false and a caveat that names the window, every row keeps its values with status not_compared, summary and families count worse, better, new_issues and resolved_issues as 0 and add not_compared, and plan_cache_churn is empty. Point-in-time facts such as a setting's current value stay visible and are still true. Both windows read their fact families under the one time budget analyze_server gives its family reads, counted from the start of the call. A family that either window had not finished reading by then is taken out of both windows, so none of its facts is compared and none counts as new, worse, better or resolved: families_left_out ([{family, reason, budget_seconds, read_it_with}]) names it with reason time_budget and the caveat says which window left it out. The field is absent when every read finished. A comparison with families left out is partial, and summary says so: coverage_caveat is true and budgeted_families_compared and budgeted_families_left_out count the families that run under the time budget (on PostgreSQL other families run outside it and are in neither count). The other summary counts stay numbers and agree with families and facts. Note: for routine anomaly detection, use analyze_server instead, it automatically compares against 30-day time-bucketed baselines (hour-of-day x day-of-week). This tool is for explicit window-to-window comparisons. baseline_hours_back also fixes the baseline period's length: it is always the same duration as the comparison period. Accepts task mode (MCP Tasks): a client that sends the Tasks extension gets a task handle at once and reads this same result with tasks/get, or stops the work with tasks/cancel. Any other client gets the result in the call.")]
    public static async Task<string> CompareAnalysis(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours back for the comparison (recent) period. Default 4.")] int hours_back = 4,
        [Description("Baseline start, hours back from the comparison's end. Default hours_back + 24; at least 2 x hours_back and at most 168 (so hours_back is at most 84).")] int? baseline_hours_back = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        /* #5633 item 12: an omitted baseline follows hours_back, and an explicit one must leave the two windows
           disjoint (baseline_hours_back >= 2 x hours_back); one shared check, so both products refuse alike. */
        validation = McpHelpers.ValidateBaselineWindow(hours_back, baseline_hours_back, out var baselineHoursBack);
        if (validation != null) return validation;

        try
        {
            /* BOTH windows hang off the anchor, not just the comparison one — baseline_hours_back has
               always been measured from the comparison window's end, and moving only that end would
               silently change what the two windows are relative to each other. */
            var comparisonEnd = windowEnd;
            var comparisonStart = windowEnd.AddHours(-hours_back);
            var baselineEnd = windowEnd.AddHours(-baselineHoursBack + hours_back);
            var baselineStart = windowEnd.AddHours(-baselineHoursBack);

            var (baselineFacts, comparisonFacts, baselineCoverage, comparisonCoverage, dispersion, baselineSecondaries, comparisonSecondaries, familyCuts) = await analysisService.ComparePeriodsOnDemandAsync(
                resolved.ServerId, resolved.ServerName,
                baselineStart, baselineEnd,
                comparisonStart, comparisonEnd,
                cancellationToken);

            /* #10096: both windows read their families under the on-demand time budget. A family either window left out
               is in neither fact set below, so it is never a new, worse, better or resolved row. The caveat names it in
               the words analyze_server uses and says which window left it out, and families_left_out lists it. Null and
               absent when every read finished, so such a reply keeps its bytes. */
            var timeBudgetCaveat = FamilyTimeBudget.DescribeComparison(familyCuts);
            if (familyCuts.Any || familyCuts.BaselinesLeftOut.Count > 0)
            {
                /* The call ends under the slow-read threshold by design, so the scope is marked and the record keeps it
                   with its statements. The web read of this tool runs this same method, so this is the one reply path. */
                ReadScope.NoteLeftOutForTime();
            }

            /* #5558: per window, because each window uses the role at its own end and the two can straddle a
               failover. Built from the sets the windows' contexts filtered with (returned beside the coverages), not
               from a second read, so the note names exactly what the comparison skipped. */
            var baselineSecondaryNote = AgReplicaScope.SkippedNote(baselineSecondaries);
            var comparisonSecondaryNote = AgReplicaScope.SkippedNote(comparisonSecondaries);

            /* The COLLECTION_GAP context fact (#3538 A2) is an observation of the COLLECTOR, not of the
               server, and it is reported through the coverage blocks and caveat below. Left in the
               comparison it would count as a "stable" (or, on one side, a "new") entry in the summary
               and pad fact rows with a key no advice speaks to. */
            var baselineServerFacts = baselineFacts.Where(f => f.Source != WindowCoverage.FactSource).ToList();
            var comparisonServerFacts = comparisonFacts.Where(f => f.Source != WindowCoverage.FactSource).ToList();

            /*
                #3538 A3: the coverage caveat is COMPOSED into the verdicts, not restated. The prose below
                says which side was partly collected; every verdict row and family row carries
                coverage_caveat: true when either side was, so a reader of one row cannot take "worse" at
                face value without being told the side it rests on speaks for a fraction of its window.
            */
            var baselinePartial = baselineCoverage is not null && (baselineCoverage.IsPartial || !baselineCoverage.IsObserved);
            var comparisonPartial = comparisonCoverage is not null && (comparisonCoverage.IsPartial || !comparisonCoverage.IsObserved);
            /* #7458: a side the collector never observed is not a partly collected side. There is nothing on
               it to compare against, so no row gets a direction (ComparisonBanding.Compare, notCompared). */
            var baselineUnobserved = baselineCoverage is { IsObserved: false };
            var comparisonUnobserved = comparisonCoverage is { IsObserved: false };
            var notCompared = baselineUnobserved || comparisonUnobserved;

            /*
                Every verdict — sigma-banded where a per-server baseline exists, ladder-banded where it
                does not, plan-cache churn kept out of the issue counters, one family row per physical
                cause — is decided in the shared ComparisonBanding, so this SKU and its twin cannot band
                the same two windows differently. The tool only serializes.
            */
            var comparison = ComparisonBanding.Compare(
                baselineServerFacts, comparisonServerFacts, dispersion,
                coverageCaveat: baselinePartial || comparisonPartial,
                notCompared: notCompared);

            if (comparison.IsEmpty)
            {
                /*
                    Neither window produced a single fact, and the old payload said that with all-zero
                    counters and facts: [] -- which reads as "nothing changed" when it actually means
                    "there was nothing to compare". Those are opposite conclusions about the same server.
                    No probe is needed to tell them apart: the comparison is over the UNION of both windows'
                    keys, so an empty one is exactly "both fact sets were empty" and the fact_counts already
                    in hand are the whole answer.

                    #11813: when the time budget emptied both windows the lead names the budget as the cause
                    (FamilyTimeBudget.DescribeEmptyComparison) and empty_because carries it. The status stays unavailable.
                */
                return McpHelpers.Status(
                    "unavailable",
                    FamilyTimeBudget.DescribeEmptyComparison(resolved.DisplayName, familyCuts)
                        ?? $"No analysis facts were collected for {resolved.DisplayName} in EITHER window, so there is nothing to compare: this is NOT a report that nothing changed. Fact collection needs collected data in the window it scores; check that collection covered both periods (get_collection_log) before drawing any conclusion from this comparison."
                            + (timeBudgetCaveat is null ? string.Empty : " " + timeBudgetCaveat),
                    FamilyTimeBudget.AttachEmptyBecause(FamilyTimeBudget.Attach(new
                    {
                        server = resolved.DisplayName,
                        baseline_start = baselineStart.ToString("o"),
                        baseline_end = baselineEnd.ToString("o"),
                        comparison_start = comparisonStart.ToString("o"),
                        comparison_end = comparisonEnd.ToString("o"),
                        /* #3538 A2: WHICH kind of nothing — a window the collector never observed, or one
                           it observed and found idle — is the difference between "check collection" and
                           "the server was quiet", and only the coverage can tell them apart. */
                        baseline_coverage = baselineCoverage?.ToPayload(),
                        comparison_coverage = comparisonCoverage?.ToPayload(),
                        baseline_secondary_replica_note = baselineSecondaryNote,
                        comparison_secondary_replica_note = comparisonSecondaryNote
                    }, familyCuts.Families, familyCuts.Budget, McpHelpers.JsonOptions), familyCuts, McpHelpers.JsonOptions));
            }

            /*
                One window empty and the other populated is the OTHER way this read lies, and it lies
                loudly: every fact in the populated window lands in new_issues or resolved_issues purely
                because it has nothing to be compared against. "47 resolved issues" on a server whose recent
                window simply was not collected is a worse answer than no answer. Data-bearing results keep
                their own shape rather than the status envelope, so the warning rides in the payload.
            */
            /*
                #3538 A2 extends the same warning to the case it never reached: a window that was only
                PARTLY collected. Before the observed-time divisor, a comparison window with a three-hour
                hole reported every rate at a quarter of its true value and this tool called that
                "better" with no caveat at all — the empty-window arms above fire only when a side has NO
                facts. The rates are now per observed time on both sides, so the deltas are honest; what
                a reader still cannot know without being told is that one side speaks for an hour and the
                other for four. Either side under the partial bar, or unobserved, earns its sentence
                whether or not it produced facts — an idle hour the collector saw a quarter of is still a
                quarter-seen window, and the empty-window sentence alone would send the reader to the
                collection log without saying what they will find there. Both sides can earn one.
            */
            var emptyCaveat =
                notCompared
                    ? null
                    : baselineServerFacts.Count == 0
                    ? "The BASELINE window produced no facts at all, so every fact below counts as a new issue only because there was nothing to compare it against. Confirm collection covered the baseline window (get_collection_log) before reading new_issues as a regression."
                    : comparisonServerFacts.Count == 0
                        ? "The COMPARISON window produced no facts at all, so every fact below counts as a resolved issue only because there is nothing in the recent window to compare against. Confirm collection is running (get_collection_log) before reading resolved_issues as an improvement."
                        : null;

            var coverageCaveats = new List<string>(4);
            /* #7458: the unobserved sentence leads, says the window was not collected at all and names it, and
               says what the reply does about it. "Only partly collected" is for the partial case alone. */
            if (baselineUnobserved)
                coverageCaveats.Add($"The BASELINE window ({baselineStart:o} to {baselineEnd:o}) was not collected at all: {baselineCoverage!.Describe()}.");
            if (comparisonUnobserved)
                coverageCaveats.Add($"The COMPARISON window ({comparisonStart:o} to {comparisonEnd:o}) was not collected at all: {comparisonCoverage!.Describe()}.");
            if (notCompared)
                coverageCaveats.Add("Nothing is compared: there is no data on that side to compare against. Every row keeps its values with status not_compared, and worse, better, new_issues and resolved_issues count 0. A point-in-time fact (a setting's current value) is still true on its own.");
            var partlyCollectedFromHere = coverageCaveats.Count;
            if (baselinePartial && !baselineUnobserved)
                coverageCaveats.Add($"The BASELINE window was only partly collected: {baselineCoverage!.Describe()}. Its rates are per observed time, and its windowed facts are absent where nothing was observed.");
            if (comparisonPartial && !comparisonUnobserved)
                coverageCaveats.Add($"The COMPARISON window was only partly collected: {comparisonCoverage!.Describe()}. Its rates are per observed time, and its windowed facts are absent where nothing was observed.");
            if (coverageCaveats.Count > partlyCollectedFromHere)
                coverageCaveats.Add("A side that was not fully observed cannot be read as the whole period: a wait that is absent because the collector was down is not a wait that resolved. Confirm coverage (get_collection_log, get_collection_health) before reading worse/better/new_issues/resolved_issues as change.");

            var caveat = emptyCaveat is null && coverageCaveats.Count == 0 && timeBudgetCaveat is null
                ? null
                : string.Join(" ", new[] { emptyCaveat }.Concat(coverageCaveats).Append(timeBudgetCaveat).Where(s => s is not null));

            /* #6180: the fact rows are the bulk of this answer (about 650 bytes each, 48-57 KB measured), so they are cut to the
               shared response target. Rows are already worse first, then better, then stable, so what is left off the end is
               the stable tail; summary and families above still count every fact. */
            /* #11475: the page leaves out the keys of the folded stable_negligible entry and ranks the stable rows by graded severity first, so a cut keeps the rows
               that carry a severity. summary and families still count every row; facts_folded says how many rows the page left to the folded entry. */
            var factRows = comparison.FactPageRows.Select(r => r.ToPayload()).ToList();
            string? CutNote(int factCount) => factCount < factRows.Count
                ? $"{factRows.Count - factCount} of {factRows.Count} fact rows were left off the end ({comparison.FactPageLeftOffNote(factCount)}) to keep this answer within about 32 KB. summary and families above still count every fact. For the rest, compare a shorter hours_back, or read one window's facts with get_analysis_facts (source / min_severity filters)."
                : null;
            return McpResponseBudget.FitPrefix(factRows.Count, factCount => JsonSerializer.Serialize(FamilyTimeBudget.Attach(new
            {
                server = resolved.DisplayName,
                /* Null when both windows produced facts at full coverage — the ordinary case, where
                   nothing needs saying. */
                caveat,
                /* #7458: false when a side was never collected; every row is then not_compared. */
                comparable = !notCompared,
                /* #3538 A3: what a verdict can and cannot carry, stated on every payload because the tool's
                   description is not in front of the reader when the numbers are. */
                reading = "Each row is banded by how far its VALUE moved on this server's own scale (band_source says which rule; band_rules states them), not by the severity formula's slope. One window against one window cannot show that a change caused anything: a same-hour-yesterday comparison at N=1 vs N=1 is a difference, not an experiment. Count families, not rows, to count causes.",
                /* #10454: a baseline read the call's budget stopped is named here, and its keys are banded absolute. */
                band_rules = ComparisonBanding.BandRulesPayloadFor(familyCuts.BaselinesLeftOut, familyCuts.Budget, McpHelpers.JsonOptions),
                baseline = new
                {
                    start = baselineStart.ToString("o"),
                    end = baselineEnd.ToString("o"),
                    fact_count = baselineServerFacts.Count,
                    coverage = baselineCoverage?.ToPayload(),
                    secondary_replica_note = baselineSecondaryNote
                },
                comparison = new
                {
                    start = comparisonStart.ToString("o"),
                    end = comparisonEnd.ToString("o"),
                    fact_count = comparisonServerFacts.Count,
                    coverage = comparisonCoverage?.ToPayload(),
                    secondary_replica_note = comparisonSecondaryNote
                },
                summary = comparison.SummaryPayload(familyCuts), /* #11923: a comparison with families left out says so here too */
                families = comparison.FamiliesPayload(), /* #11221: stable families with severity 0 in every window they appear in are one stable_negligible entry */
                plan_cache_churn = comparison.Churn.ToPayload(),
                truncated = factCount < factRows.Count,
                facts_returned = factCount,
                facts_total = factRows.Count,
                facts_folded = comparison.FoldedFactRows,
                size_note = CutNote(factCount),
                /* #9195: the budget keys every other read carries (#9140), the same sentence as size_note, which stays for readers of the older key. */
                budget_truncated = factCount < factRows.Count,
                budget_note = CutNote(factCount),
                facts = factRows.Take(factCount)
            }, familyCuts.Families, familyCuts.Budget, McpHelpers.JsonOptions), McpHelpers.JsonOptions)).Json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("compare_analysis", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "audit_config"), Description("Evaluates SQL Server configuration settings against best practices and the server's resources (memory, cores per socket, database footprint). Checks CTFP, MAXDOP, max server memory, and max worker threads. Returns current values, recommended values, and reasoning. Edition is reported for context; NO check branches on it (MAXDOP is topology-based, the others are resource-based). Darling also audits PostgreSQL targets. <<GUIDE>> Evaluates SQL Server configuration settings against best practices and the server's resources (memory, cores per socket, database footprint). Checks CTFP, MAXDOP, max server memory, and max worker threads. Returns specific recommendations with current values, recommended values, and reasoning. The payload reports the server's edition for context; NO check branches on it (MAXDOP is topology-based, the others are resource-based). For a PostgreSQL target it projects the analysis pass's CONFIG_PG_* setting facts into the same recommendations shape (setting, current_value with unit, status, recommendation; no suggested_value - the recommendation sentence carries the evidence), reports engine in place of edition, and renders checkpoint_timeout / max_wal_size / shared_buffers as not_applicable on Aurora, where the engine manages checkpointing and sizes shared_buffers from the instance's capacity. A row with status ok only states the setting and its value, and advice appears on the rows that fired plus the context settings (checkpoint_timeout, wal_compression, work_mem). get_analysis_facts has each setting's full investigation; get_pg_server_config has the raw snapshot.")]
    public static async Task<string> AuditConfig(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            /* #3542 stopped this tool's original lie — every check below is a SQL Server setting (CTFP,
               MAXDOP, max server memory, worker threads), so a PostgreSQL target fell out of the loop with
               nothing and was told "the config collector may not have run yet", false for a target whose
               pg_server_config collector runs hourly — by answering an honest refusal and naming where the
               PostgreSQL checks live. #3691 line 70 (Erik's ruling, 2026-09-22) finishes the job: those
               checks are the CONFIG_PG_* facts THIS SAME PASS emits, so the tool projects them rather than
               redirecting a reader who already asked the right question.

               Every difference from the SQL Server envelope is a difference of the engine, and each is
               stated in the tool's description so the contract changes once: `engine` in place of `edition`
               (PostgreSQL ships no editions, and the token is the registry's, resolved below); a STRING
               `current_value`, because "random_page_cost 4.0", "shared_buffers 4 GB" and "autovacuum off"
               are not integers; and NO `suggested_value`, because the right value for a PostgreSQL knob is
               host- and workload-specific — the advice's remediation sentence carries the evidence and the
               counter-objective that a bare number would strip, which is exactly what the evidence-first
               discipline forbids shipping. Investigation is not duplicated here either: get_analysis_facts
               has each fact's full block, and this payload carries the headline and the remediation.

               What it does NOT do: grade anything. Severity is the analysis pass's, read off the fact; the
               tool only spells it ok / review / warning, plus not_applicable for a fact the collector
               stamped (lane 15, #3728 §A4: on Aurora the storage layer owns checkpointing, so
               checkpoint_timeout and max_wal_size are values nothing consults — they are reported with the
               engine's own sentence and excluded from the checked count, never counted as findings).

               Engine resolved off the registry (never a column's presence, #2530) through the same read the
               refusal used; a registry that cannot answer falls through to the SQL Server audit exactly as
               before. */
            var (_, engineKind) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, resolved.ServerId, cancellationToken);
            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                /* Coverage discarded for the reason the SQL Server arm states below (#3538 A2): these are
                   point-in-time settings — the latest row regardless of window — and an hour the collector
                   missed changes nothing about what the server is configured to. #4192: the narrow read, not
                   the full collect + detect pass — this tool never touches wait stats, blocking, plan
                   regression or any of the other families the full pass runs. The scorer IS run inside
                   CollectConfigAuditFactsAsync (#4206): the status projection below reads fact.Severity,
                   so facts must arrive scored. */
                var pgFacts = await analysisService.CollectConfigAuditFactsAsync(
                    resolved.ServerId, resolved.ServerName, cancellationToken: cancellationToken);

                var pgFactsByKey = pgFacts.ToFactLookup();

                /* Read once, off the registry engine resolved above — the payload's `engine` token and rider 1's
                   not-applicable arm are the same question asked twice. */
                var isAurora = MonitoredEngineKind.IsAurora(engineKind);

                /* Filtered by KEY prefix, not by source: the CONFIG_PG_* family lives on THREE sources —
                   pg_config for the pg_settings reads, pg_memory for the composition check
                   (CONFIG_PG_MEMORY_OVERCOMMIT), pg_vacuum for the per-table reloption
                   (CONFIG_PG_AUTOVACUUM_DISABLED) — so a source filter would silently drop the two checks
                   that are not settings snapshots. Iterated as a LIST rather than through the lookup because
                   the reloption check is per table and may legitimately repeat its key; ordered by key so
                   two calls on one server read alike. */
                var pgRecommendations = pgFacts
                    .Where(f => f.Key.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal))
                    .OrderBy(f => f.Key, StringComparer.Ordinal)
                    .ThenBy(f => f.ObjectName, StringComparer.Ordinal)
                    .Select(fact =>
                    {
                        var advice = FactAdvice.Compose(fact.Key, pgFactsByKey);

                        /* not_applicable comes from the FACT, where the collector stamps BOTH keys on an Aurora
                           target (max_wal_size since lane 15 / #3728 §A4; checkpoint_timeout since #3868, which
                           moved the truth into the collector so get_analysis_facts says it too). The
                           checkpoint_timeout arm below is belt and braces: the fact is stamped since #3868, and
                           this tool is the surface that guarantees rider 1 of Erik's ruling — it RENDERS the
                           setting with a recommendation whose composed context sentence says "tune it with
                           max_wal_size", which on Aurora sends an operator to a knob the storage layer ignores.
                           One read of an already-true flag costs nothing and keeps the guarantee stated where
                           it is made. */
                        var notApplicable = fact.Metadata.GetValueOrDefault("not_applicable") > 0
                            || (isAurora && fact.Key == PgTargetFactKeys.ConfigCheckpointTimeout);

                        var settingName = PgTargetFactKeys.ConfigPgSettingName(fact.Key) ?? fact.Key;
                        var currentValue = FormatConfigPgValue(fact);

                        return new PgConfigRecommendation(
                            Setting: settingName,
                            FactKey: fact.Key,
                            CurrentValue: currentValue,
                            Status: notApplicable ? "not_applicable"
                                : fact.Severity >= 0.5 ? "warning"
                                : fact.Severity > 0 ? "review"
                                : "ok",
                            /* #7447: a row at severity 0 states the setting and its value in plain words, because most
                               advice blocks are written for the fired case and would say something false beside a healthy
                               value. The three context-by-design blocks, the not_applicable rows and every fired row keep
                               their advice, joined with a full stop. max_wal_size needs no special case: lane 15 composed
                               the not-applicable sentence INTO its advice block. checkpoint_timeout's block is the base-0
                               context one ("tune it with max_wal_size"), which has no Aurora arm, so the sentence is
                               appended here, where the headline still states the value the parameter group holds and the
                               rider says who actually decides it. The discriminator is the KEY, not the stamp: #3868
                               stamped the fact, so "unstamped" would have silently stopped appending the one sentence
                               rider 1 exists to guarantee. */
                            Recommendation: PgConfigAuditText.Compose(
                                fact, settingName, currentValue, advice, notApplicable,
                                isAuroraCheckpointTimeout: notApplicable && fact.Key == PgTargetFactKeys.ConfigCheckpointTimeout),
                            /* The fact's own lineage stamp, passed through: 0 = the bar was chosen, not
                               measured; 1 = measured against the dogfood PostgreSQL fleet. ABSENT (null) is
                               the config family's normal case and means neither — the bar IS PostgreSQL's own
                               shipped default, so there is no chosen number to disclose (PgTargetScorer.Config
                               says exactly this in its class summary). */
                            ThresholdLineage: fact.Metadata.TryGetValue("threshold_lineage", out var lineage) ? lineage : null,
                            ObjectName: fact.ObjectName);
                    })
                    .ToList();

                if (pgRecommendations.Count == 0)
                {
                    /* #10204: the word here was no_config_data, outside the status vocabulary. A named skip on the pg_server_config collector's
                       newest run is the answer, else unavailable: no facts this pass is not an all-clear. No engine question comes first, because
                       pg_server_config runs on every PostgreSQL engine. */
                    return await DarlingRuntimePrecondition.StatusOrUnavailableAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_server_config",
                        "No PostgreSQL configuration facts this pass. The pg_server_config collector may not have run yet; get_collection_health says whether it is running and get_pg_server_config shows the raw snapshot if one exists.",
                        cancellationToken);
                }

                /* The host's physical memory, when a PG_HOST_MEMORY-family fact is in hand — Aurora reports it
                   through pg_cpu_utilization's memory columns (V136), stock PostgreSQL does not, and the field
                   is null rather than zero there: "we did not measure it" is not "the host has none". The
                   window MINIMUM is the honest figure on an instance that scaled mid-window, and it is the
                   same number the composition check divides by. */
                double? hostMemoryMb = pgFactsByKey.TryGetValue(PgTargetFactKeys.HostMemoryPressure, out var hostFact)
                    && hostFact.Metadata.TryGetValue(PgTargetScorer.MemoryTotalMinBytesKey, out var hostBytes)
                    && hostBytes > 0
                        ? hostBytes / 1024.0 / 1024.0
                        : null;

                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    engine = isAurora ? MonitoredEngineKind.AuroraPostgres : MonitoredEngineKind.IsAzurePostgres(engineKind) ? MonitoredEngineKind.AzurePostgres : MonitoredEngineKind.Postgres,
                    total_physical_memory_mb = hostMemoryMb,
                    summary = new
                    {
                        /* not_applicable rows are counted on their own line and EXCLUDED here (rider 1): a
                           knob the engine does not consult was not checked, and folding it into the checked
                           count would inflate the audit's own idea of how much it looked at. */
                        settings_checked = pgRecommendations.Count(r => r.Status != "not_applicable"),
                        warnings = pgRecommendations.Count(r => r.Status == "warning"),
                        needs_review = pgRecommendations.Count(r => r.Status == "review"),
                        not_applicable = pgRecommendations.Count(r => r.Status == "not_applicable")
                    },
                    recommendations = pgRecommendations.Select(r => r.ToPayload()).ToList()
                }, McpHelpers.JsonOptions);
            }

            /* Coverage is discarded here on purpose (#3538 A2): this tool reads point-in-time
               configuration facts, which are the latest row regardless of window, and a one-hour window
               the collector missed changes nothing about what the server is configured to. (Physical memory
               and database size are the newest sample within a day of now, #3896 — an hour missed is
               still inside that.) #4192: the narrow read, not the full collect + detect + score pass — this
               tool projects 8 point-in-time facts, never wait stats, blocking, query stats or plan regression. */
            var facts = await analysisService.CollectConfigAuditFactsAsync(
                resolved.ServerId, resolved.ServerName, cancellationToken: cancellationToken);

            var factsByKey = facts.ToFactLookup();

            var edition = factsByKey.TryGetValue("SERVER_EDITION", out var edFact) ? (int)edFact.Value : 0;
            var totalMemoryMb = factsByKey.TryGetValue("MEMORY_TOTAL_PHYSICAL_MB", out var memFact) ? memFact.Value : 0;
            var totalDbSizeMb = factsByKey.TryGetValue("DATABASE_TOTAL_SIZE_MB", out var dbFact) ? dbFact.Value : 0;

            /* #5633 item 10: the Edition property the store already holds (what get_server_properties reports), so a
               Developer or Evaluation server is not called Enterprise. The engine-edition label is only the fallback
               for a store with no properties snapshot, and then edition_note says so. */
            var propertiesRow = await DarlingDataReader.GetLatestServerPropertiesAsync(postgres, resolved.ServerId, cancellationToken);
            var (editionName, editionNote) = AuditEditionLabel(propertiesRow?.Edition, edition);
            totalMemoryMb = AuditPhysicalMemoryMb(totalMemoryMb, propertiesRow);
            /* The recommended MAXDOP follows the cores per socket the SERVER_HARDWARE fact carries. On an Azure SQL Database the fact carries its vCores instead, because the stored
               cores_per_socket is the host's (see FactRemediation.MaxdopBasisFrom). */
            var maxdopBasis = FactRemediation.MaxdopBasisFrom(factsByKey);

            var recommendations = new List<ConfigRecommendation>();

            // CTFP audit
            if (factsByKey.TryGetValue("CONFIG_CTFP", out var ctfpFact))
            {
                var ctfp = (int)ctfpFact.Value;

                if (ctfp <= 5)
                {
                    recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "warning",
                        $"CTFP is at the default ({ctfp}). Most OLTP workloads benefit from 50. " +
                        "A low CTFP causes excessive parallelism for trivial queries, wasting worker threads and causing CXPACKET waits."));
                }
                else if (ctfp < 25)
                {
                    recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "review",
                        $"CTFP ({ctfp}) is low. Consider raising to 50 unless you have a specific reason for this value."));
                }
                else if (ctfp > 100)
                {
                    recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "review",
                        $"CTFP ({ctfp}) is unusually high. This forces serial execution for many queries that would benefit from parallelism. " +
                        "Review whether this was set intentionally. Consider 50 as a starting point."));
                }
                else
                {
                    recommendations.Add(new("cost threshold for parallelism", ctfp, ctfp, "ok",
                        $"CTFP ({ctfp}) is in a reasonable range."));
                }
            }

            // MAXDOP audit — topology-based (min(cores-per-socket, 8); min(vCores, 8) on an Azure SQL Database), NOT edition-based.
            if (factsByKey.TryGetValue("CONFIG_MAXDOP", out var maxdopFact))
            {
                var maxdop = (int)maxdopFact.Value;
                var recommended = (int)FactRemediation.RecommendedMaxdop(maxdopBasis.Cores);

                if (maxdop == 0)
                {
                    recommendations.Add(new("max degree of parallelism", maxdop, recommended, "warning",
                        ConfigAuditGuidance.MaxdopUnlimitedMessage(recommended, maxdopBasis)));
                }
                else if (maxdop == 1 && recommended > 1)
                {
                    recommendations.Add(new("max degree of parallelism", maxdop, recommended, "review",
                        $"MAXDOP 1 forces every query serial. Large analytical queries, index rebuilds, and DBCC operations " +
                        $"will be significantly slower. Consider {recommended} unless this was set to fix a specific parallelism problem."));
                }
                else if (maxdop > recommended)
                {
                    recommendations.Add(new("max degree of parallelism", maxdop, recommended, "review",
                        ConfigAuditGuidance.MaxdopAboveMessage(maxdop, recommended, maxdopBasis)));
                }
                else
                {
                    recommendations.Add(new("max degree of parallelism", maxdop, maxdop, "ok",
                        $"MAXDOP {maxdop} is within the topology-based guidance (≤ {recommended})."));
                }
            }

            // Max memory audit
            if (factsByKey.TryGetValue("CONFIG_MAX_MEMORY_MB", out var maxMemFact))
            {
                var maxMemory = (int)maxMemFact.Value;

                /* #7400: one shared reserve (never more than half of RAM), so a server under 4 GB no longer gets a negative
                   suggestion, and the text states the reserve it used. */
                var memAudit = ConfigAuditGuidance.AuditMaxMemory(maxMemory, totalMemoryMb);
                recommendations.Add(new("max server memory (MB)", maxMemory, memAudit.Suggested, memAudit.Status, memAudit.Message));
            }

            // Max worker threads audit
            if (factsByKey.TryGetValue("CONFIG_MAX_WORKER_THREADS", out var mwtFact))
            {
                var mwt = (int)mwtFact.Value;

                if (mwt == 0)
                {
                    recommendations.Add(new("max worker threads", mwt, 0, "ok",
                        "Max worker threads is 0 (auto-configured by SQL Server). This is the recommended setting " +
                        "for most workloads. SQL Server calculates the optimal value based on the number of processors."));
                }
                else if (mwt < 256)
                {
                    recommendations.Add(new("max worker threads", mwt, 0, "review",
                        $"Max worker threads is set to {mwt}, which is low. Unless this was set to diagnose a specific " +
                        "thread exhaustion issue, consider resetting to 0 (auto) and addressing the root cause of thread pressure instead."));
                }
                else
                {
                    recommendations.Add(new("max worker threads", mwt, 0, "ok",
                        $"Max worker threads is set to {mwt}. If this was explicitly configured, ensure it was for a documented reason."));
                }
            }

            if (recommendations.Count == 0)
            {
                /* Same engine question get_server_config asks on its miss: an engine that never collects
                   server_config (Azure SQL Database) gets the permanent-gap answer, not "may not have run yet". */
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer, as get_server_config gives it. The word the
                       rest of the answer carried, no_config_data, was outside the status vocabulary. A store with no config rows is not an
                       all-clear, so it is unavailable, as it is in get_server_config. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_config", cancellationToken)
                    ?? McpHelpers.Status("unavailable", "No configuration data found. The config collector may not have run yet.");
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                edition = editionName,
                edition_note = editionNote,
                total_physical_memory_mb = totalMemoryMb > 0 ? totalMemoryMb : (double?)null,
                total_database_size_mb = totalDbSizeMb > 0 ? totalDbSizeMb : (double?)null,
                summary = new
                {
                    settings_checked = recommendations.Count,
                    warnings = recommendations.Count(r => r.Status == "warning"),
                    needs_review = recommendations.Count(r => r.Status == "review")
                },
                recommendations = recommendations.Select(r => new
                {
                    setting = r.Setting,
                    current_value = r.CurrentValue,
                    suggested_value = r.SuggestedValue,
                    status = r.Status,
                    recommendation = r.Recommendation
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("audit_config", ex);
        }
    }

    /// <summary>
    /// The <c>edition</c> word audit_config echoes: <see cref="CollectorEngineCapability.DescribeEngineEdition"/>'s
    /// table, which every other surface uses, so this tool cannot name an EngineEdition differently from them
    /// (its own switch called 6 Managed Instance and 8 "Managed Instance (HADR)" — 6 is Azure Synapse Analytics,
    /// 8 is Managed Instance, and there is no HADR edition). <c>0</c> stays "Unknown": it is the absence of a
    /// probed edition, not an edition, and the shared table would render it "Unknown (0)". Kept out of the tool
    /// body because the body's edition reads are pinned (see <c>DarlingMcpToolsTests</c>).
    /// </summary>
    internal static string AuditEditionName(int engineEdition) =>
        engineEdition == CollectorEngineCapability.UnknownEngineEdition
            ? "Unknown"
            : CollectorEngineCapability.DescribeEngineEdition(engineEdition);

    /// <summary>
    /// The physical memory the max server memory audit quotes (#7552 item 7): the stored server property when the store holds one, the
    /// fact otherwise. The selection and its Azure SQL Database exception live in <see cref="ServerHardwareScope.AuditPhysicalMemoryMb"/>,
    /// which Lite's <c>audit_config</c> calls too.
    /// </summary>
    internal static double AuditPhysicalMemoryMb(double factMb, DarlingDataReader.ServerPropertiesReadRow? propertiesRow)
        => ServerHardwareScope.AuditPhysicalMemoryMb(factMb, propertiesRow?.EngineEdition, propertiesRow?.PhysicalMemoryMb);

    /// <summary>
    /// The <c>edition</c> and <c>edition_note</c> audit_config echoes (#5633 item 10). The stored <c>Edition</c> property
    /// ("Developer Edition (64-bit)", "Enterprise Evaluation Edition ...") is reported as is, exactly as
    /// <c>get_server_properties</c> does; the note is null. Engine edition 3 covers Enterprise, Developer and Evaluation, so
    /// the engine label ("Enterprise") is only the fallback when the store holds no Edition string, and the note then says
    /// the word is the engine edition, not the SKU. No audit rule keys on the label.
    /// </summary>
    internal static (string Name, string? Note) AuditEditionLabel(string? storedEdition, int engineEdition)
    {
        if (!string.IsNullOrWhiteSpace(storedEdition))
        {
            return (storedEdition.Trim(), null);
        }

        var label = AuditEditionName(engineEdition);
        return label == "Unknown"
            ? (label, "No server properties snapshot holds the Edition string yet, and the engine edition is unknown.")
            : (label, "This is the engine edition, not the SKU: no server properties snapshot holds the Edition string yet, and engine edition 3 covers Enterprise, Developer and Evaluation alike.");
    }

    /// <summary>
    /// A <c>CONFIG_PG_*</c> fact's value as an operator would read it in <c>pg_settings</c> — with its unit,
    /// because the number alone is ambiguous in both directions (4 could be a cost ratio or four megabytes;
    /// 300 could be seconds or connections). Keyed off the FACT KEY rather than sniffed from the value: the
    /// collector knows what it read and encoded it in the key, and a magnitude heuristic would eventually call
    /// a 1 GB <c>work_mem</c> a boolean.
    ///
    /// <para>Two inversions worth stating, because a reader who did not write them would get them backwards.
    /// <c>CONFIG_PG_AUTOVACUUM_OFF</c> is a FINDING flag — value 1 means the <c>autovacuum</c> setting is
    /// <c>off</c> — so the rendering flips it back to the setting's own word. And
    /// <c>CONFIG_PG_AUTOVACUUM_DISABLED</c>'s value is the table's backlog RATIO, not its reloption: the
    /// reloption is <c>off</c> by construction (the fact exists only for a table where it is), so that is what
    /// the row states, and the ratio stays in the advice where the evidence is.</para>
    ///
    /// <para>Deliberately NOT a copy of <c>PgTargetAdvice</c>'s private <c>Knob*</c> formatters: they compose
    /// prose inside the analysis assembly and are private to it. This renders the same shapes (whole GB when
    /// whole, else MB; minutes when whole; one decimal on a ratio) so a value reads alike in an advice sentence
    /// and in this payload — the pin is the pair of renderings, not a shared helper.</para>
    /// </summary>
    private static string FormatConfigPgValue(Fact fact) => fact.Key switch
    {
        /* Megabyte-valued facts: the collector divides bytes down to MB (ToMb) before scoring. */
        PgTargetFactKeys.ConfigSharedBuffers
            or PgTargetFactKeys.ConfigMaxWalSize
            or PgTargetFactKeys.ConfigEffectiveCacheSize
            or PgTargetFactKeys.ConfigWorkMem
            or PgTargetFactKeys.ConfigMaintWorkMem
            => FormatConfigPgMb(fact.Value),

        /* Seconds, as the collector stores checkpoint_timeout (ms / 1000). */
        PgTargetFactKeys.ConfigCheckpointTimeout => FormatConfigPgSeconds(fact.Value),

        /* Booleans, as the setting spells itself. */
        PgTargetFactKeys.ConfigTrackIoTiming
            or PgTargetFactKeys.ConfigWalCompression
            => fact.Value > 0 ? "on" : "off",

        /* The two inversions from the summary above. */
        PgTargetFactKeys.ConfigAutovacuumOff => fact.Value > 0 ? "off" : "on",
        PgTargetFactKeys.ConfigAutovacuumDisabled => "off",

        /* Counts. */
        PgTargetFactKeys.ConfigMaxConnections
            or PgTargetFactKeys.ConfigSuperuserReserved
            or PgTargetFactKeys.ConfigReservedConnections
            => fact.Value.ToString("#,0", CultureInfo.InvariantCulture),

        /* Presence, not a value: the extension is either in shared_preload_libraries or it is not. */
        PgTargetFactKeys.ConfigStatStatementsMissing
            => fact.Value > 0 ? "not loaded" : "loaded",

        /* The evicting hours out of the last six. */
        PgTargetFactKeys.ConfigStatStatementsEviction
            => fact.Value.ToString("0", CultureInfo.InvariantCulture) + " of " + EvictionFinding.WindowHours + " hours",

        /* #12094: how many settings wait for a restart. */
        PgTargetFactKeys.PendingRestart
            => fact.Value.ToString("#,0", CultureInfo.InvariantCulture) + (fact.Value == 1 ? " setting" : " settings"),

        /* #12191: the fact's value is shared_buffers, and it exists only when huge_pages_status is off. */
        PgTargetFactKeys.ConfigHugePages
            => "off (shared_buffers " + FormatConfigPgMb(fact.Value) + ")",

        /* A ratio of the configured worst case to the host's physical memory — stated as what it divides, so
           1.4 cannot be read as 1.4 GB. */
        PgTargetFactKeys.ConfigMemoryOvercommit
            => fact.Value.ToString("0.0", CultureInfo.InvariantCulture) + "\u00d7 host memory",

        /* Planner cost ratios and anything else this build has not classified: one decimal, no unit to
           invent. random_page_cost 4.0 is the shipped default and reads as the planner writes it. */
        _ => fact.Value.ToString("0.0", CultureInfo.InvariantCulture),
    };

    /// <summary>Megabytes as an operator would write them: whole GB when whole, else MB — the shape
    /// <c>PgTargetAdvice</c>'s <c>KnobMb</c> renders inside an advice sentence, so one value does not read two
    /// ways across the two surfaces.</summary>
    private static string FormatConfigPgMb(double mb)
    {
        if (mb >= 1024 && mb % 1024 == 0)
            return (mb / 1024).ToString("0", CultureInfo.InvariantCulture) + " GB";
        if (mb >= 1024)
            return (mb / 1024).ToString("0.#", CultureInfo.InvariantCulture) + " GB";
        if (mb >= 1 || mb == 0)
            return mb.ToString("0.#", CultureInfo.InvariantCulture) + " MB";
        return (mb * 1024).ToString("0.#", CultureInfo.InvariantCulture) + " kB";
    }

    /// <summary>Seconds in the unit the operator set them in: hours or minutes when whole, else seconds
    /// (<c>KnobSeconds</c>'s shape, for the same reason).</summary>
    private static string FormatConfigPgSeconds(double seconds)
    {
        if (seconds >= 3600 && seconds % 3600 == 0) return (seconds / 3600).ToString("0", CultureInfo.InvariantCulture) + " h";
        if (seconds >= 60 && seconds % 60 == 0) return (seconds / 60).ToString("0", CultureInfo.InvariantCulture) + " min";
        return seconds.ToString("0.#", CultureInfo.InvariantCulture) + " s";
    }

    /// <summary>
    /// #4198: this tool's bytes are spread across MANY findings rather than one wide field — a busy
    /// production store's default call (24h, no prior limit) measured 66,838 bytes, over the shared 32 KB
    /// <see cref="McpResponseBudget.DefaultBytes"/>. Two cuts, both opt-outable: the group PAGE defaults to
    /// 18 chains (the <c>limit</c> default, <c>limit</c> raises it; <c>findings_truncated</c> flags
    /// more in the window), and two fields every finding repeats — confidence_basis (a near-fixed
    /// methodology sentence, see <c>StoryConfidence.DescribeBasis</c>) and advice (headline/investigation/
    /// remediation prose) — preview to <see cref="FindingTextPreviewLength"/> characters (<c>full_text</c>
    /// opts back into both). remediation_command is NEVER previewed — see its own comment below: a
    /// destructive change's two-sided risk disclosure cut in half is worse than not shown, and measured
    /// small next to the other two, so the limit and those two previews carry this tool's cut instead.
    /// </summary>
    private const int FindingTextPreviewLength = 160;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_analysis_findings"), Description("Persisted findings from PAST analysis runs, not a new analysis: deduplicated to the LATEST occurrence per chain plus occurrence stats (occurrences, first_seen, last_seen, peak_severity). empty: no findings in the window, a true zero; run analyze_server for new ones. truncated (see truncation_note) flags a read cap, so occurrence stats may under-report. confidence_basis flags rows persisted before this scoring existed as path-shape, not corroboration. remediation_command/structured_remediation are advisory, never executed. Recurrence fields are LABELS at unchanged severity. <<GUIDE>> Gets persisted findings from previous analysis runs without running a new analysis, deduplicated to one entry per diagnostic chain (story_path_hash + incident_id) - the engine re-persists the same stories every cycle, so each entry is the chain's LATEST occurrence plus occurrence stats (occurrences, first_seen, last_seen, peak_severity) spanning the window. Use this to review historical findings or check if anything has changed since the last analysis. Each finding's confidence is an EVIDENCE score (see analyze_server): 0.20 for the fired symptom alone, plus corroboration from matched amplifier checks and chain depth. Rows persisted before this definition carried a PATH-LENGTH statistic under the same name, with a lone symptom at 1.0: confidence_basis labels those rows path-shape and they must not be read as corroborated. A remediable finding carries remediation_command: the full copy-paste T-SQL remediation (identical to the viewer card), rendered from the finding's persisted action and including a two-sided risk-disclosure comment header on destructive changes; it is advisory only and never executed. A force-plan remediation_command follows the store's forcing and automatic-plan-correction state read at the moment of the call: a target that state blocks is absent from it as a statement and is named in comment lines with its blockers (a NOT ELIGIBLE line), a target the read found no row for keeps its statement under a NOT CHECKED comment line saying its state is unknown and to check before forcing, and when the whole read failed the command opens with one NOT CHECKED line and keeps every statement; parameter_sensitivity_cofired and secondary_replica_evidence alone keep the statement under their caution. A force-plan remediation additionally carries structured_remediation: the same decision as machine-readable fields, eligible, named blockers (parameter_sensitivity_cofired, secondary_replica_evidence, and from the store's forcing and automatic-plan-correction state read at the moment of the call: apc_owns_it, already_forced, forcing_failed_on_this_plan, apc_withdrew_it, apc_resolved_differently, each with blocker_evidence quoting the values and snapshot time), the raw forcing_state, apc_mode/guidance when FORCE_LAST_GOOD_PLAN is on for the database (the engine is doing this; intervene only if it reverts or expires, and once it has reverted or expired the guidance says the engine has backed out and a manual force is yours to decide), a state_note whenever that state could not be read (eligible is then the finding-only verdict, not a clearance), evidence numbers, and split force_sql/unforce_sql/verify_sql artifacts, so agents consume the verdict as data instead of parsing comment prose. Set include_drilldown to also return each chain's persisted evidence rows (the specific plans/queries behind the finding, capped at write time with an explicit _truncation_note; null on findings persisted before the column existed). limit pages the returned chains (default 18, still-firing first then by severity); findings_truncated (see findings_truncated_note) flags when the window held more chains than were returned: raise limit or narrow hours_back rather than assume nothing else fired. confidence_basis and advice's investigation/remediation preview to 160 characters by default (confidence_basis_truncated/advice_truncated flag it); full_text returns both untruncated for every returned finding. remediation_command is never previewed, at any setting. Three recurrence fields ride on every entry, read off the representative's frozen advice where the analysis pass wrote them: recurring_at_this_hour is true when the chain fired in the same hour×weekday slot on the server's clock for three or more consecutive weeks counting the latest, recurrence_weeks is that count (null when not labelled), and maintenance_window_moved is true when a long-running Agent job the chain is tied to ran in a different slot last week than this. These are LABELS at unchanged severity (a weekly problem is still a problem), and the advice text carries the sentence that states the slot. include_drilldown's drill_down rows are things like the parameter-sensitive plans or top spill queries behind the finding; they default off because they can be bulky and the summary usually suffices. SIZE: a force-plan finding's structured_remediation alone runs about 15 KB and drill_down about 3 KB per chain, so a 6-hour read at the default limit can pass 75 KB and be cut by the client. Start with limit 5, then raise it.")]
    public static async Task<string> GetAnalysisFindings(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of finding history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum diagnostic chains to return, still-firing first then by severity. Default 18. findings_truncated flags a cut here.")] int limit = 18,
        [Description("If true, each finding carries drill_down: the persisted evidence rows behind the chain's latest occurrence. Default false.")] bool include_drilldown = false,
        [Description("Return each finding's confidence_basis and advice untruncated instead of a preview. Default false. remediation_command is always the full command.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        /* DI-resolved like postgres (no [Description]); trailing so the /api/read dispatch row and every
           Darling.Tests call site, none of which name arguments past as_of, keep compiling. See
           analyze_server's copy of this note for the full reasoning (#4316). */
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        /* #7901: the group page cap is validated like every other paged tool's limit, so 0 or a negative is refused
           by name instead of answering an empty page that reads as a real answer. */
        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        /* Null for an absent anchor — see analyze_server's note. */
        var anchor = string.IsNullOrWhiteSpace(as_of) ? (DateTime?)null : windowEnd;

        try
        {
            /* #2000: the window-covering limit, not the store default 100 — occurrence stats
               computed over a silently-truncated read would lie about first_seen/occurrences.

               #2506: the window is on ANALYSIS TIME — when the scheduled pass ran — so an anchor here
               asks "what was analysis saying about this server then", which is a different question
               from "analyze that window now" (that is analyze_server with the same anchor). Both are
               worth having: this one is the historical record and cannot change, the other recomputes
               from whatever rows the store still holds. */
            /* #3653 (one vocabulary): the read-cap cut is OBSERVED, not inferred. The store is asked for one row
               past WindowCoveringLimit and McpHelpers.BoundPage binds the page to the cap — `truncated` is true
               exactly when the window held an occurrence the newest-first LIMIT dropped. This replaced
               `findings.Count >= WindowCoveringLimit`, the same `>= cap` inference #3594 named on the page tools,
               against the store-read constant rather than a caller's limit: a window of exactly 10,000
               occurrences read as cut. The page is the same newest 10,000 the store returned before. */
            var fetched = await analysisService.GetRecentFindingsAsync(
                resolved.ServerId, hours_back, FindingOccurrences.WindowCoveringLimit + 1, asOfUtc: anchor, cancellationToken: cancellationToken);
            var (findings, truncated) = McpHelpers.BoundPage(fetched, FindingOccurrences.WindowCoveringLimit);

            /* #5558: databases skipped because this node holds only a secondary copy of them in an availability group
               (their per-database findings are the primary's). Null when none; the same sentence on every surface. */
            var secondaryReplicaNote = await PgSecondaryReplicaScope.NoteAsync(postgres, resolved.ServerId, null, cancellationToken, anchor);

            /* #7010: the window-floor notice, over the engine's coverage table (the data the analysis reads), never the oldest stored finding: a quiet analysis
               pass stores nothing, so a findings floor would call a quiet week truncated. Same floor as get_analysis_facts. */
            var noticeStart = windowEnd.AddHours(-hours_back);
            /* #7194: the table is the engine's own (pg_database_stats on a PostgreSQL target), the one the analysis pass reads. */
            var coverageTable = await DarlingEngineCapability.AnalysisCoverageTableAsync(postgres, resolved.ServerId, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, coverageTable, resolved.ServerName, noticeStart, windowEnd, cancellationToken),
                noticeStart, windowEnd, coverageTable, emptyAnswer: findings.Count == 0, logger: logger, cancellationToken: cancellationToken);

            if (findings.Count == 0)
            {
                return await DarlingMcpWindowNotice.FinishEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                    "empty",
                    "No findings in the requested time range. Run analyze_server to generate new findings."
                    + (secondaryReplicaNote is null ? "" : " " + secondaryReplicaNote),
                    notice.AsHints()), notice, cancellationToken, noticeStart);
            }

            /* #2000: collapse to one entry per (story_path_hash, incident_id). Measured 27.9x
               duplication fleet-wide on a 24h read (39x worst server) with every occurrence
               re-carrying the same advice prose; severity movement survives via the occurrence
               stats. The store keeps every row — this shapes the read only. */
            var groups = FindingOccurrences.Collapse(findings);

            /* #4198: the group PAGE default cap. A busy server's window can hold far more distinct chains
               than the fleet mean (~15/server/24h after collapse), and unlike the raw-read cap above this one
               is hit routinely, not just on a huge window. Collapse() already orders still-firing chains
               first, then by severity, so Take keeps the most relevant ones; the rest are still counted
               (total_finding_count) and flagged (findings_truncated) instead of silently dropped. */
            var totalFindingCount = groups.Count;
            var findingsTruncated = totalFindingCount > limit;
            if (findingsTruncated)
                groups = groups.Take(limit).ToList();

            // Correlate-and-focus slice 1 (review §1d): "what else fired", scoped per analysis run
            // (this read can span multiple runs, unlike analyze_server's single run). Only runs
            // that produced a group REPRESENTATIVE are ever looked up below — in steady state just
            // the most recent run — and GetComposedForFinding deserializes story JSON per call, so
            // composing titles for all window-covering-limit rows would be ~100x wasted work
            // (review catch on #2001).
            var representativeRuns = groups.Select(g => g.Latest.AnalysisTime).ToHashSet();
            var coFiredByRun = new Dictionary<DateTime, List<(string, double)>>();
            foreach (var wf in findings)
            {
                if (!representativeRuns.Contains(wf.AnalysisTime))
                    continue;
                if (!coFiredByRun.TryGetValue(wf.AnalysisTime, out var list))
                    coFiredByRun[wf.AnalysisTime] = list = new List<(string, double)>();
                list.Add((FactAdvice.GetComposedForFinding(wf)?.Headline ?? wf.RootFactKey, wf.Severity));
            }

            /* #3652: one state read for every representative's force-plan targets — see analyze_server. */
            var (forcePlanStates, forcePlanStateNote) =
                await DarlingForcePlanTargetStateReader.TryReadAsync(postgres, resolved.ServerId, groups.Select(g => g.Latest), McpCommandDeadlines.ReadSeconds, logger: logger, cancellationToken: cancellationToken);

            return DarlingMcpWindowNotice.Finish(McpHelpers.RoundFloatNoise(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #7010: the window-floor keys. This payload's own truncation_note is the read-cap sentence below, so the floor's sentence is
                   appended to it (Lite's twin does the same) and the two stay one key. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                // finding_count is what's IN THIS RESPONSE (limit may have cut it); total_finding_count is
                // how many distinct chains the window held before that cut — see findings_truncated.
                finding_count = groups.Count,
                total_finding_count = totalFindingCount,
                total_occurrences = findings.Count,
                secondary_replica_note = secondaryReplicaNote,
                // No silent caps: a read the window-covering limit CUT has had its OLDEST rows dropped by
                // the store's newest-first LIMIT, so occurrence stats may under-report — say so instead of
                // letting first_seen quietly lie. truncated is the #3594 flag (observed above); the note
                // says what was cut and what to do about it.
                truncated,
                truncation_note = DarlingMcpWindowNotice.JoinNotes(truncated
                    ? $"TRUNCATED: the window held more than the {FindingOccurrences.WindowCoveringLimit}-row read cap; the oldest occurrences in the window were dropped, so total_occurrences, occurrences and first_seen may under-report. Use a smaller hours_back for exact stats."
                    : null, notice.TruncationNote),
                // #4198: a DIFFERENT cut from truncated above — this is the group PAGE (limit), not the raw
                // store read. Independent flag because the two say different things: truncated warns
                // occurrence stats may under-report, findings_truncated warns other chains exist but are not
                // in this page at all.
                findings_truncated = findingsTruncated,
                findings_truncated_note = findingsTruncated
                    ? $"TRUNCATED: {totalFindingCount} diagnostic chains were active in this window; only the top {limit} (still-firing first, then by severity) are returned. Raise limit, or narrow hours_back, to see the rest."
                    : null,
                findings = groups.Select(g =>
                {
                    var f = g.Latest;
                    // #2060: the drill-down now SURVIVES read-back (persisted capped as
                    // drill_down_json, the remediation_action_json pattern) and rides out
                    // behind include_drilldown; findings persisted before V52 read null.
                    // Advice prose stays composed: GetComposedForFinding reads the
                    // value-bearing advice (current MAXDOP/CTFP/etc.) frozen into
                    // StoryText at analysis time, falling back to the static block.
                    // suggested_remediation_sql STAYS omitted here: it is built live from
                    // the FULL drill-down at analysis time, and the persisted copy is
                    // capped — the copy-paste command below covers the runnable need.
                    // The FULL copy-paste command below is rendered from the PERSISTED
                    // RemediationAction instead — which DOES survive read-back — so a
                    // triaging agent gets the same runnable command a human sees on the
                    // card without re-running analyze_server.
                    var advice = FactAdvice.GetComposedForFinding(f);
                    var recurrence = RecurrenceLabeler.TryReadLabel(f.StoryText);
                    // #4198: confidenceBasis is near-fixed methodology prose (the SAME sentence on every
                    // corroboration-scored finding — see StoryConfidence.DescribeBasis) and part of what
                    // pushed a 20+-finding default call over budget; previewed like the other free-text
                    // fields below, full_text opts back in.
                    var confidenceBasis = StoryConfidence.DescribeBasis(f.RootFactKey, f.Confidence, f.FactCount);
                    var remediationCommand = FactRemediation.RenderCopyPasteCommand(f.Remediation, forcePlanStates, forcePlanStateNote);
                    return new
                    {
                        finding_id = f.FindingId,
                        analysis_time = f.AnalysisTime.ToString("o"),
                        severity = Math.Round(f.Severity, 2),
                        confidence = Math.Round(f.Confidence, 2),
                        // #3538 A6: what the number rests on. Corroboration-derived since this change
                        // (matched amplifier share + path depth); a row persisted under the old path-shape
                        // formula is labelled as such, derived from the finding's own shape at read time
                        // because the store carries no version marker (no schema change).
                        confidence_basis = full_text ? confidenceBasis : McpHelpers.Truncate(confidenceBasis, FindingTextPreviewLength),
                        confidence_basis_truncated = !full_text && confidenceBasis.Length > FindingTextPreviewLength,
                        category = f.Category,
                        category_name = FindingCategoryNames.DisplayName(f.Category),
                        root_fact = new { key = f.RootFactKey, value = f.RootFactValue },
                        leaf_fact = f.LeafFactKey != null
                            ? new { key = f.LeafFactKey, value = f.LeafFactValue }
                            : null,
                        story_path = f.StoryPath,
                        story_path_hash = f.StoryPathHash,
                        fact_count = f.FactCount,
                        drill_down = include_drilldown ? f.DrillDown : null,
                        incident_id = f.IncidentId,
                        // #2000 occurrence stats: the collapsed timeline. severity above is the
                        // LATEST occurrence's; peak_severity is the highest any occurrence reached.
                        occurrences = g.Occurrences,
                        first_seen = g.FirstSeen.ToString("o"),
                        last_seen = g.LastSeen.ToString("o"),
                        peak_severity = Math.Round(g.PeakSeverity, 2),
                        // #3653 item 3 (Q3): the recurrence label, read off the representative's frozen text — the
                        // analysis pass wrote it there (RecurrenceLabeler) because the row has no metadata column,
                        // and a three-week fact cannot be recomputed from a read capped at seven days. severity
                        // above is the pass's own rating, unchanged by the label, by ruling. Present on every
                        // entry: false / null is "not labelled", the same as a row persisted before the label existed.
                        recurring_at_this_hour = recurrence?.RecurringAtThisHour ?? false,
                        recurrence_weeks = recurrence?.RecurrenceWeeks,
                        maintenance_window_moved = recurrence?.MaintenanceWindowMoved ?? false,
                        co_fired = CoFiredSummary.OtherTitles(advice?.Headline ?? f.RootFactKey, coFiredByRun[f.AnalysisTime]),
                        // Spans the whole group: earliest analyzed-window start to latest end.
                        time_range = new
                        {
                            start = g.TimeRangeStart?.ToString("o"),
                            end = g.TimeRangeEnd?.ToString("o")
                        },
                        // #4198: investigation/remediation are free prose, repeated on every finding —
                        // previewed by default (full_text opts back in); headline stays whole, it is
                        // already short and is what a caller scans the page by.
                        advice = advice is null ? null : new
                        {
                            headline = advice.Headline,
                            investigation = full_text ? advice.Investigation : McpHelpers.Truncate(advice.Investigation, FindingTextPreviewLength),
                            remediation = full_text ? advice.Remediation : McpHelpers.Truncate(advice.Remediation, FindingTextPreviewLength)
                        },
                        advice_truncated = advice != null && !full_text
                            && (advice.Investigation.Length > FindingTextPreviewLength || advice.Remediation.Length > FindingTextPreviewLength),
                        // The SAME copy-paste remediation command the viewer cards render, from the
                        // persisted action via the shared renderer (all seven shapes + the two-sided
                        // risk-disclosure comment header on the destructive ones). Null when the finding
                        // has no remediable action. PRODUCE ONLY — the read-only MCP never executes it.
                        // #4198: NEVER previewed, unlike the prose fields above — a half a risk-disclosure
                        // header, or a copy-paste command missing the statement it ends with, is worse than
                        // none (#3538/#1882's two-sided disclosure exists so an operator reads BOTH sides
                        // before running it). Only present on a minority of findings, and measured small
                        // next to confidence_basis/advice, so the group-page limit and those two previews
                        // carry this tool's cut.
                        remediation_command = remediationCommand,
                        // #2138: the machine-first projection — see analyze_server's twin field.
                        structured_remediation = FactRemediation.BuildStructuredRemediation(f.Remediation, forcePlanStates, forcePlanStateNote),
                        // A standing config fix (database/RCSI/autogrowth/server config), not an incident: the viewer's rule.
                        is_config_fix = FactRemediation.IsConfigFix(f.Remediation),
                        // #7416: the root is a standing state (a setting, a volume's free space), true at every hour
                        // whatever is running, so no running query explains the card and the Queries link is not offered.
                        standing_state = FactKinds.IsStandingStateKey(f.RootFactKey)
                    };
                })
            }, McpHelpers.JsonOptions)), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_analysis_findings", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "mute_analysis_finding"), Description("Write: stores a per-pattern, not per-occurrence, mute row in the monitoring store for story_path_hash, scoped to server_name (all servers when omitted), so it is skipped in later analysis runs. registered: a NEW row was stored this call. already_muted: the scope already held the hash; nothing was written. matched_now: retained findings in scope carrying the hash now. status: muted (registered, matched_now at least 1), muted_unmatched (registered, matched_now 0; maybe a mistyped hash), already_muted (nothing changed), error (the write failed; nothing is muted). <<GUIDE>> previous is null for a new mute, and undo is the unmute_analysis_finding call for the same scope (None needed when the mute was already there). Mutes a finding pattern so it won't appear in future analysis runs. Use the story_path_hash from analyze_server or get_analysis_findings output. Muting is per-pattern, not per-occurrence: the same diagnostic chain won't be reported again until unmuted. The response reports what the write DID: registered says whether a NEW mute row was stored by this call, already_muted says the registry already held this hash in this scope (per server, or across all servers when server_name is omitted) so nothing was written, and matched_now is how many stored findings in the mute's scope carry that hash at this moment. status is \"muted\" when the mute is newly registered AND matched_now is at least 1; \"muted_unmatched\" when it is newly registered but matched_now is 0: the pattern is not in the retained findings, which is what a mistyped hash looks like (the mute is kept, because the registry is by pattern and the pattern may return after retention purged its history, but check the hash against analyze_server output before relying on it); \"already_muted\" when the same scope already muted this hash (the mute is in force, this call changed nothing, and a different reason is not recorded); \"error\" when the row could not be written (nothing is muted). server_name resolves the way the read tools and remove_server resolve it: an exact match on the server or display name, else a partial one. A name that matches more than one server answers \"ambiguous\" with the candidates, and one that matches none answers \"not_found\"; either way nothing is muted, and a successful call echoes the resolved server name. story_path is the diagnostic chain the registry row names, resolved from the retained findings that carry the hash; it is null when none does, and the row then holds the hash as a placeholder.")]
    public static async Task<string> MuteAnalysisFinding(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("The story_path_hash from the finding to mute.")] string story_path_hash,
        [Description("Server name. If omitted, mutes across all servers.")] string? server_name = null,
        [Description("Optional reason for muting.")] string? reason = null)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(story_path_hash))
            {
                return McpHelpers.Refusal("story_path_hash", "story_path_hash is required.");
            }

            /* #4734: the scope is resolved with the shared rule (exact, else partial, and a tie refuses), the one
               the read tools match with too. This write persists a mute row against whichever server the name
               resolved to, so a name two servers answer to used to mute the pattern on whichever sorted first and
               say so only afterwards. Unlike a read, it answers a tie with its own `ambiguous` status and the
               candidates, since nothing was written. */
            var scope = MuteScope.All;
            string? kind = null;
            if (server_name != null)
            {
                var (registry, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres);
                if (fault != null) return fault;

                scope = ResolveMuteScope(registry, server_name, story_path_hash);
                if (scope.Answer != null) return scope.Answer;

                /* Which of the machine's registrations the name picked (plain, read-only, per-database), so a wrong
                   pick shows in the answer. The registry rows the resolver reads carry no database or read-only
                   intent, so the two facts come from the definition row of the resolved server_id. */
                kind = await ReadRegistrationKindAsync(postgres, scope.ServerId!.Value);
            }

            var serverId = scope.ServerId;

            /* StoryPath is left EMPTY on purpose (#3653 A15/A16): this entry point holds only the hash, and the
               pre-#3653 code wrote that hash into the registry's story_path column — a row claiming to name a
               diagnostic chain that named a checksum. An empty path tells the store "resolve it" and it reads
               the path off the newest retained finding carrying the hash (the hash is a function of the path, so
               any such finding names the same chain); when none does, the store writes the hash as the NOT NULL
               placeholder and reports the path as unknown, which is what story_path: null below means. */
            var finding = new AnalysisFinding
            {
                ServerId = serverId ?? 0,
                StoryPathHash = story_path_hash,
            };

            /* #3541 A14: report what happened, not what was asked. Before this the verb returned "muted" for any
               hash — a mistyped one, a hash from another store, one whose INSERT the store swallowed — and the
               agent walked away believing a pattern was silenced. Now: the store's own three-way answer says
               whether a NEW row landed, whether the (scope, hash) was already registered (#3653 A15/A16: the
               old write registered a second row and called it success), or whether the write failed; and
               matched_now is counted AFTER the write so the two are read against the same moment. The registry
               is a pattern registry (no row references a finding), so an unmatched hash is still stored —
               legitimately, when a pattern's history has been purged — and the status names that case instead
               of folding it into success. See PgFindingStore.CountStoredFindingsAsync. */
            var write = await analysisService.MuteFindingAsync(finding, reason);
            if (write.Registration == MuteRegistration.Failed)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "error",
                    message = "The mute could not be written to the monitoring store (see the service log); nothing is muted.",
                    story_path_hash,
                    server = scope.Label,
                    registered = false,
                    already_muted = false,
                }, McpHelpers.JsonOptions);
            }

            var matchedNow = await analysisService.CountStoredFindingsAsync(serverId, story_path_hash);
            var registered = write.Registration == MuteRegistration.Registered;

            return JsonSerializer.Serialize(new
            {
                status = !registered ? "already_muted" : matchedNow > 0 ? "muted" : "muted_unmatched",
                story_path_hash,
                story_path = write.StoryPath,
                server = scope.Label,
                kind,
                reason,
                registered,
                already_muted = !registered,
                /* #6403: a new mute had no row before it, so previous is null and the undo is the unmute call for the same scope; a mute
                   that was already there is left as it was, so there is nothing to undo. */
                previous = registered ? null : new { muted = true },
                undo = registered
                    ? (object)DarlingMcpAlertTools.UndoCall("unmute_analysis_finding", server_name != null
                        ? new Dictionary<string, object?> { ["story_path_hash"] = story_path_hash, ["server_name"] = scope.Label }
                        : new Dictionary<string, object?> { ["story_path_hash"] = story_path_hash })
                    : "None needed: the mute was already in force and nothing was written.",
                matched_now = matchedNow,
                note = !registered
                    ? $"This scope already mutes this story_path_hash; nothing was written and the existing mute stays in force ({CountText.Plural(matchedNow, "stored finding")} in this scope {(matchedNow == 1 ? "carries" : "carry")} the hash). A reason passed on this call is not recorded."
                    : matchedNow > 0
                        ? $"The mute is registered; {CountText.Plural(matchedNow, "stored finding")} in this scope {(matchedNow == 1 ? "carries" : "carry")} the hash and the pattern will be dropped from future analysis runs."
                        : "The mute is registered, but no stored finding in this scope carries this story_path_hash. If you copied it from analyze_server or get_analysis_findings it is still valid (the pattern will be dropped if it recurs); a hash from anywhere else may be mistyped and would mute nothing.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("mute_analysis_finding", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "unmute_analysis_finding"), Description("Write: removes the mute that mute_analysis_finding registered for story_path_hash, in the scope of server_name (all servers when omitted), so the pattern appears in later analysis runs again. status: unmuted (removed is at least 1), not_muted (that scope held no mute; nothing changed), error (the delete failed; the mute may still be in force). <<GUIDE>> Undoes a mute. Served only when the operator sets mcp.allowWrites or the token is a named operator, with mute_analysis_finding. A mute registered for all servers is not removed by naming one server, and a per-server mute is not removed by omitting server_name: pass the same server_name (or none) the mute used. removed is the number of registry rows deleted; previous lists them (mute_id, story_path, reason, muted_utc), and undo is the mute_analysis_finding call that puts the mute back (the new row gets a new mute_id and date). Findings the pattern would have produced while it was muted were never stored, so nothing comes back until the next analysis pass finds the pattern again. server_name resolves the way mute_analysis_finding resolves it: exact, else partial, a name matching several servers answers \"ambiguous\" with the candidates and one matching none answers \"not_found\"; either way nothing changes. An error status can be partial: removed counts the rows that were deleted before the failure, and the rest of the mute is still in force.")]
    public static async Task<string> UnmuteAnalysisFinding(
        DarlingAnalysisService analysisService,
        NpgsqlDataSource postgres,
        [Description("The story_path_hash of the muted pattern.")] string story_path_hash,
        [Description("Server name. If omitted, removes the all-servers mute.")] string? server_name = null)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(story_path_hash))
            {
                return McpHelpers.Refusal("story_path_hash", "story_path_hash is required.");
            }

            /* #6383: the scope resolves with the rule mute_analysis_finding uses (#4734), so the name a mute was
               registered under unmutes under the same spelling. A tie or a miss answers before anything is deleted. */
            var scope = MuteScope.All;
            string? kind = null;
            if (server_name != null)
            {
                var (registry, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres);
                if (fault != null) return fault;

                scope = ResolveMuteScope(registry, server_name, story_path_hash, forUnmute: true);
                if (scope.Answer != null) return scope.Answer;

                kind = await ReadRegistrationKindAsync(postgres, scope.ServerId!.Value);
            }

            /* The delete is the viewer's own (PgFindingStore.UnmuteStoryAsync, by mute_id): one statement, no second
               copy. It logs and swallows a store failure, so a refused delete is counted and reported as `error`,
               never as `not_muted`. */
            var write = await analysisService.UnmuteFindingAsync(scope.ServerId, story_path_hash);
            var removed = write.Removed.Count;
            var previous = write.Removed.Select(r => new
            {
                mute_id = r.MuteId,
                story_path = r.StoryPath,
                reason = r.Reason,
                muted_utc = r.MutedDate,
            }).ToList();

            /* The mute call that puts it back: the same scope and, when a removed row carried one, its reason. */
            var undoArguments = new Dictionary<string, object?> { ["story_path_hash"] = story_path_hash };
            if (server_name != null)
            {
                undoArguments["server_name"] = scope.Label;
            }

            var earlierReason = write.Removed.Select(r => r.Reason).FirstOrDefault(r => !string.IsNullOrEmpty(r));
            if (earlierReason != null)
            {
                undoArguments["reason"] = earlierReason;
            }

            var undo = removed > 0 ? (object)new { tool = "mute_analysis_finding", arguments = undoArguments } : "None needed: nothing was removed.";

            if (write.Failed > 0)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "error",
                    message = removed == 0
                        ? "The unmute could not be written to the monitoring store (see the service log); the mute is still in force. If the log says permission denied, the mcp role lacks DELETE on config.analysis_muted: re-run " + DarlingManagedRoles.ProvisionRolesScriptPath + ", or restart a managed store so its roles are re-provisioned."
                        : $"The unmute removed {CountText.Plural(removed, "mute row")} and then failed on {write.Failed} more (see the service log); the rest of the mute is still in force. Call again to retry.",
                    story_path_hash,
                    server = scope.Label,
                    kind,
                    removed,
                    previous,
                    undo,
                }, McpHelpers.JsonOptions);
            }

            return JsonSerializer.Serialize(new
            {
                status = removed > 0 ? "unmuted" : "not_muted",
                story_path_hash,
                server = scope.Label,
                kind,
                removed,
                previous,
                undo,
                note = removed > 0
                    ? $"Removed {CountText.Plural(removed, "mute row")} for this scope. The pattern is no longer skipped and is reported again when a later analysis pass finds it."
                    : "This scope holds no mute for this story_path_hash, so nothing changed. A mute registered for all servers is removed by omitting server_name; a per-server mute by naming that server.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("unmute_analysis_finding", ex);
        }
    }

    /// <summary>
    /// The definition row's database name and read-only intent for one server (#4734): the two facts
    /// <see cref="PerformanceMonitor.Common.ServerIdHelper.BuildStorageName"/> suffixes the storage name for, read from
    /// the table <c>remove_server</c> deletes from. Exposed const so Darling.Tests can pin the dialect ungated.
    /// </summary>
    public const string RegistrationKindSql = @"
SELECT d.database, d.read_only_intent
FROM config_monitored_servers d
WHERE d.server_id = $1";

    /// <summary>
    /// Which kind of registration <paramref name="serverId"/> is (<see cref="PerformanceMonitor.Common.ServerIdHelper.DescribeKind"/>:
    /// plain, read-only, per-database, or per-database read-only), read from its definition row. A server with no
    /// definition row — one defined in darling.json rather than the store — reports <c>unknown</c>: the registry row the
    /// name resolved against records neither fact, and guessing plain would name a wrong pick as a right one.
    /// </summary>
    internal static async Task<string> ReadRegistrationKindAsync(NpgsqlDataSource postgres, int serverId)
    {
        await using var command = postgres.CreateCommand(RegistrationKindSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return "unknown";
        }

        var database = reader.IsDBNull(0) ? null : reader.GetString(0);
        var readOnlyIntent = !reader.IsDBNull(1) && reader.GetBoolean(1);
        return PerformanceMonitor.Common.ServerIdHelper.DescribeKind(database, readOnlyIntent);
    }

    /// <summary>
    /// Where a <c>mute_analysis_finding</c> call writes: either the fleet-wide scope (<see cref="All"/>), a single
    /// registered server (<see cref="ServerId"/> and the storage name to echo as <see cref="Label"/>), or a ready-to-return
    /// <see cref="Answer"/> that refuses the write because the name matched no server or more than one.
    /// </summary>
    internal sealed record MuteScope(int? ServerId, string Label, string? Answer)
    {
        /// <summary>The scope of a call that names no server: the mute row is written with a NULL server id.</summary>
        internal static readonly MuteScope All = new(null, "(all servers)", null);
    }

    /// <summary>
    /// Resolves <c>mute_analysis_finding</c>'s <c>server_name</c> with the shared matching rule
    /// (<see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/>, the one <c>remove_server</c> and the read tools
    /// apply): the one registration whose storage name matches exactly (case-sensitive) if there is one, else every
    /// exact match on the storage name or display name if there is one, otherwise every partial match, and anything
    /// other than exactly one match is refused with the candidates named. #4734: the tool used the read resolver, whose
    /// first-match rule then picked whichever registration sorts first, so a partial name (or a display name that
    /// per-database and <c>:RO</c> registrations of one host share) muted the pattern on an arbitrary sibling and
    /// echoed the caller's spelling, not the server it had picked. The read resolver now refuses such a name too, and
    /// alone also takes the storage name in another letter case.
    ///
    /// <para><b>Pure.</b> It takes the registry rows and returns the decision, so the rule unit-tests without a store. The
    /// tool writes only when <see cref="MuteScope.Answer"/> is null, and echoes <see cref="MuteScope.Label"/> — the
    /// RESOLVED storage name — in every answer that follows.</para>
    ///
    /// <para><b>A name that matches nothing is <c>not_found</c></b>, with the resolver's own listing of the servers that
    /// exist. A blank name matches nothing here too: omit <c>server_name</c> to mute across all servers.</para>
    /// </summary>
    internal static MuteScope ResolveMuteScope(
        IReadOnlyList<RegisteredServer> registry,
        string serverName,
        string storyPathHash,
        bool forUnmute = false)
    {
        var target = DarlingMcpServerAdminTools.ResolveForRemoval(registry, serverName, nameClash: NameClash.Refuse);

        if (target.Candidates.Count == 1)
        {
            var resolved = target.Candidates[0];
            return new MuteScope(resolved.ServerId, resolved.ServerName, null);
        }

        /* #6383: unmute_analysis_finding resolves with the same rule, and refuses with its own wording and the
           fields an unmute answers with (removed), not the mute's registered/already_muted. */
        if (forUnmute)
        {
            if (target.Candidates.Count == 0)
            {
                return new MuteScope(null, string.Empty, JsonSerializer.Serialize(new
                {
                    status = "not_found",
                    message = DarlingServerResolver.MissSentence(registry, serverName, DarlingPeerDirectory.Current),
                    story_path_hash = storyPathHash,
                    removed = 0,
                }, McpHelpers.JsonOptions));
            }

            return new MuteScope(null, string.Empty, JsonSerializer.Serialize(new
            {
                status = "ambiguous",
                message = $"'{serverName}' matches {target.Candidates.Count} registered servers " +
                          $"({(target.MatchedBy == "exact" ? "the same name on more than one registration" : "as a partial name")}); " +
                          "nothing was unmuted. Re-issue unmute_analysis_finding with ONE candidate's full server name.",
                matched_by = target.MatchedBy,
                story_path_hash = storyPathHash,
                removed = 0,
                candidates = target.Candidates.Select(c => new { server = c.ServerName, display_name = c.DisplayName }),
            }, McpHelpers.JsonOptions));
        }

        if (target.Candidates.Count == 0)
        {
            return new MuteScope(null, string.Empty, JsonSerializer.Serialize(new
            {
                status = "not_found",
                message = DarlingServerResolver.MissSentence(registry, serverName, DarlingPeerDirectory.Current),
                story_path_hash = storyPathHash,
                registered = false,
                already_muted = false,
            }, McpHelpers.JsonOptions));
        }

        return new MuteScope(null, string.Empty, JsonSerializer.Serialize(new
        {
            status = "ambiguous",
            message = $"'{serverName}' matches {target.Candidates.Count} registered servers " +
                      $"({(target.MatchedBy == "exact" ? "the same name on more than one registration" : "as a partial name")}); " +
                      "nothing was muted. Re-issue mute_analysis_finding with ONE candidate's full server name.",
            matched_by = target.MatchedBy,
            story_path_hash = storyPathHash,
            registered = false,
            already_muted = false,
            candidates = target.Candidates.Select(c => new { server = c.ServerName, display_name = c.DisplayName }),
        }, McpHelpers.JsonOptions));
    }
}

/// <summary>
/// Maps fact keys to recommended MCP tools for further investigation.
/// Used by analyze_server to tell the AI client what to call next.
/// Verbatim per-app copy of Lite's table (the Dashboard carries one too): the named tools are
/// the PRODUCT's data-tool surface — and Darling's own MCP server now hosts them itself (the
/// analysis, plan-analysis, and ~60 stored data-read tools), so these recommendations point the
/// client at tools on THIS server, exactly as documented in DarlingMcpInstructions.
/// </summary>
internal static class ToolRecommendations
{
    private static readonly Dictionary<string, List<ToolRecommendation>> ByFactKey = new()
    {
        ["SOS_SCHEDULER_YIELD"] =
        [
            new("get_cpu_utilization", "Check SQL Server vs other process CPU usage over time"),
            new("get_top_queries_by_cpu", "Find the most CPU-expensive queries"),
            new("get_perfmon_trend", "Check batch requests/sec trend", new() { ["counter_name"] = "Batch Requests/sec" })
        ],
        ["CXPACKET"] =
        [
            new("get_top_queries_by_cpu", "Find parallel queries consuming CPU", new() { ["parallel_only"] = "true" }),
            new("get_wait_trend", "Track parallelism wait trend over time", new() { ["wait_type"] = "CXPACKET" }),
            new("audit_config", "Check CTFP and MAXDOP settings")
        ],
        ["THREADPOOL"] =
        [
            new("get_waiting_tasks", "See what's actively waiting for worker threads"),
            new("get_top_queries_by_cpu", "Find queries consuming the most resources"),
            new("get_blocking", "Check if blocking is holding worker threads")
        ],
        ["PAGEIOLATCH_SH"] =
        [
            new("get_file_io_stats", "Check I/O latency per database file"),
            new("get_file_io_trend", "Track I/O latency trend"),
            new("get_memory_stats", "Check buffer pool and memory pressure"),
            new("get_memory_grants", "Check for memory grant pressure competing with buffer pool")
        ],
        ["PAGEIOLATCH_EX"] =
        [
            new("get_file_io_stats", "Check I/O latency per database file"),
            new("get_file_io_trend", "Track I/O latency trend"),
            new("get_memory_stats", "Check buffer pool and memory pressure"),
            new("get_tempdb_trend", "Check whether tempdb I/O is driving the EX-mode waits")
        ],
        ["RESOURCE_SEMAPHORE"] =
        [
            new("get_memory_grants", "Check active/pending memory grants"),
            new("get_memory_stats", "Check overall memory allocation"),
            new("get_top_queries_by_cpu", "Find queries requesting large memory grants")
        ],
        ["WRITELOG"] =
        [
            new("get_file_io_stats", "Check transaction log file latency"),
            new("get_file_io_trend", "Track log I/O latency over time"),
            new("get_perfmon_trend", "Check Transactions/sec to see commit rate driving log flush pressure", new() { ["counter_name"] = "Transactions/sec" })
        ],
        /* #3653 (from #3538 A5): the scorer has graded HADR_SYNC_COMMIT since #3616 and this table had no entry,
           so the finding arrived with next_tools empty — the one wait on the table whose card told the agent
           nothing to do next. The AG sibling of WRITELOG: the primary waiting for a synchronous secondary to
           harden the log before a commit can return. Lite's twin landed in #3659 pointing at get_alert_history,
           because Lite has no AG-health read; this SKU has get_ag_health, so the health half points there — the
           one deliberate difference between the two entries. The remediation is never "switch to async":
           synchronous commit is a durability policy (FactAdvice), so every tool here is a read. */
        ["HADR_SYNC_COMMIT"] =
        [
            new("get_wait_trend", "Track synchronous-commit wait over time: does it track commit volume, or step up when a secondary falls behind", new() { ["wait_type"] = "HADR_SYNC_COMMIT" }),
            new("get_ag_health", "Check the synchronous secondaries' state, send/redo queues and hardening latency in the same window: the secondary-side cause this wait is the primary-side symptom of"),
            new("get_perfmon_trend", "Check Transactions/sec: a commit-rate rise raises this wait without any replica fault", new() { ["counter_name"] = "Transactions/sec" }),
            new("get_file_io_stats", "Check log-file write latency: a slow log on either replica shows up here as commit latency")
        ],
        ["LCK"] =
        [
            new("get_blocking", "Get detailed blocking event reports"),
            new("get_blocking_trend", "Track blocking frequency over time"),
            new("get_waiting_tasks", "See currently waiting tasks with lock details")
        ],
        ["LCK_M_S"] =
        [
            new("get_blocking", "Get reader/writer blocking details"),
            new("get_blocking_trend", "Track blocking frequency over time")
        ],
        ["LCK_M_IS"] =
        [
            new("get_blocking", "Get reader/writer blocking details"),
            new("get_blocking_trend", "Track blocking frequency over time")
        ],
        ["BLOCKING_EVENTS"] =
        [
            new("get_blocking", "Get detailed blocking reports with full query text"),
            new("get_blocking_trend", "Track blocking event frequency over time"),
            new("get_deadlocks", "Check if blocking is escalating to deadlocks")
        ],
        ["DEADLOCKS"] =
        [
            new("get_deadlocks", "Get recent deadlock events with victim info"),
            new("get_deadlock_detail", "Get full deadlock graph XML for deep analysis"),
            new("get_deadlock_trend", "Track deadlock frequency over time")
        ],
        ["SCH_M"] =
        [
            new("get_waiting_tasks", "See what's waiting on schema locks"),
            new("get_blocking", "Check if DDL operations are causing blocking"),
            new("get_running_jobs", "See whether maintenance jobs (index rebuilds, stats updates) are taking schema-modification locks")
        ],
        ["CPU_SQL_PERCENT"] =
        [
            new("get_cpu_utilization", "See CPU trend over time"),
            new("get_top_queries_by_cpu", "Find queries consuming the most CPU"),
            new("get_perfmon_trend", "Check batch requests/sec for throughput context", new() { ["counter_name"] = "Batch Requests/sec" })
        ],
        ["CPU_SPIKE"] =
        [
            new("get_cpu_utilization", "See CPU trend to identify when the spike occurred"),
            new("get_top_queries_by_cpu", "Find queries that drove the CPU spike"),
            new("get_query_duration_trend", "Check if query durations spiked at the same time")
        ],
        ["IO_READ_LATENCY_MS"] =
        [
            new("get_file_io_stats", "Check per-file read latency"),
            new("get_file_io_trend", "Track read latency over time"),
            new("get_memory_stats", "Check if buffer pool is undersized")
        ],
        ["IO_WRITE_LATENCY_MS"] =
        [
            new("get_file_io_stats", "Check per-file write latency"),
            new("get_file_io_trend", "Track write latency over time")
        ],
        ["TEMPDB_USAGE"] =
        [
            new("get_tempdb_trend", "Track TempDB usage over time"),
            new("get_top_queries_by_cpu", "Find queries that may be spilling to TempDB")
        ],
        ["TEMPDB_LOG_USAGE"] =
        [
            new("get_tempdb_trend", "Track TempDB log usage and log reuse wait over time"),
            new("get_active_queries", "Find active sessions holding open TempDB transactions"),
            new("get_database_sizes", "Check TempDB log file size and growth settings")
        ],
        ["MEMORY_GRANT_PENDING"] =
        [
            new("get_memory_grants", "Check active/pending memory grants"),
            new("get_memory_stats", "Check overall memory allocation"),
            new("get_top_queries_by_cpu", "Find queries requesting large grants")
        ],
        ["QUERY_SPILLS"] =
        [
            new("get_top_queries_by_cpu", "Find queries with spills"),
            new("get_memory_grants", "Check memory grant pressure"),
            new("get_tempdb_trend", "Check TempDB impact from spills")
        ],
        ["QUERY_HIGH_DOP"] =
        [
            new("get_top_queries_by_cpu", "Find high-DOP queries", new() { ["parallel_only"] = "true" }),
            new("audit_config", "Check CTFP and MAXDOP settings")
        ],
        ["PARAMETER_SENSITIVITY"] =
        [
            new("get_top_queries_by_cpu", "Find the sensitive query in the plan cache and see its current cached parameters"),
            new("analyze_query_plan", "Examine the plan for the operators driving the runtime variance (seek vs scan, grant size, join type)"),
            new("get_query_trend", "Confirm the bimodal duration pattern across executions over time"),
            new("get_memory_grants", "Check whether the bad-parameter executions are also blowing up memory grants")
        ],
        ["PLAN_REGRESSION"] =
        [
            new("analyze_query_store_plan", "Compare the regressed plan against the prior plan to see what the optimizer changed"),
            new("get_query_trend", "Confirm the regression timing and that the new plan is consistently worse. Where plan_count is above 1 at a point, query_plan_hash is null there: use get_query_store_top to see the plans apart"),
            new("get_query_store_top", "Pull the full Query Store entry including plan_id and forced-plan history before considering a force")
        ],
        // #4149: LATCH_EX/LATCH_SH are non-buffer latches; the class from get_latch_stats decides the
        // cause, so it leads. get_tempdb_trend dropped — it was pointed at tempdb allocation, which is
        // PAGELATCH_UP's territory, not LATCH_EX/LATCH_SH's.
        ["LATCH_EX"] =
        [
            new("get_latch_stats", "Find the latch class driving the wait"),
            new("get_top_queries_by_cpu", "Find queries causing latch contention"),
            new("get_wait_trend", "Track latch contention trend", new() { ["wait_type"] = "LATCH_EX" })
        ],
        ["LATCH_SH"] =
        [
            new("get_latch_stats", "Find the latch class driving the wait"),
            new("get_wait_trend", "Track latch contention trend", new() { ["wait_type"] = "LATCH_SH" })
        ],
        ["DB_CONFIG"] =
        [
            new("audit_config", "Check server-level configuration"),
            new("get_blocking", "Check if RCSI-off databases have blocking")
        ],
        ["TEMPDB_FILE_SETUP"] =
        [
            new("get_database_sizes", "See tempdb's files with their sizes and growth settings"),
            new("get_wait_stats", "Check for PAGELATCH waits on tempdb allocation pages")
        ],
        ["FILE_AUTOGROWTH_PERCENT"] =
        [
            new("get_database_sizes", "See per-file sizes and autogrowth settings"),
            new("get_file_io_stats", "Check per-file growth and latency")
        ],
        ["RUNNING_JOBS"] =
        [
            new("get_running_jobs", "See currently running jobs with duration vs historical"),
            new("get_cpu_utilization", "Check if long-running jobs are consuming CPU")
        ],
        /* #3653 A10 (Q2): the CONFIG_CHANGED attribution card. The frozen finding text already states the
           setting, old → new and the banded compare; these are the reads that firm it up — the history tool
           for the change row itself (the snapshot diff, with the previous capture's time), the compare tool
           to rerun the before/after over a wider pair of windows or the same hour yesterday (one window
           against one window is not a causal test, and a second pair is the cheapest check), and the config
           audit for whether the NEW value is a good one regardless of what moved. Slice two: the fact covers
           all three snapshot families (a server setting, a database option, a trace flag), so all three
           history reads are listed; the frozen text says which family the card is about, and the reader
           takes the matching one. */
        [ConfigChangeAttribution.FactKey] =
        [
            new("get_server_config_changes", "See a server setting change itself: setting, old and new configured/in-use values, and the snapshot it was first observed on"),
            new("get_database_config_changes", "See a database option change itself: database, setting, old and new values, and the snapshot it was first observed on"),
            new("get_trace_flag_changes", "See a trace flag change itself: the flag, enabled/disabled/scope, and the snapshot it was first observed on"),
            new("compare_analysis", "Rerun the before/after compare over a different pair of windows (wider, or the same hour yesterday) before reading the move as the change's doing"),
            new("audit_config", "Grade the new value against guidance: a change can be an improvement and still move a metric")
        ],
        ["ANOMALY_CPU"] =
        [
            new("get_cpu_utilization", "See CPU trend to identify when the spike occurred"),
            new("get_active_queries", "Find what queries were running during the spike"),
            new("get_top_queries_by_cpu", "Find the most CPU-expensive queries in the period")
        ],
        ["ANOMALY_WAIT"] =
        [
            new("get_wait_stats", "See full wait stats breakdown"),
            new("get_wait_trend", "Track the anomalous wait type over time"),
            new("compare_analysis", "Compare current vs baseline to see what changed")
        ],
        ["ANOMALY_BLOCKING"] =
        [
            new("get_blocking", "Get detailed blocking event reports"),
            new("get_deadlocks", "Get recent deadlock events"),
            new("get_blocking_trend", "Track blocking frequency over time")
        ],
        ["ANOMALY_IO"] =
        [
            new("get_file_io_stats", "Check per-file I/O latency"),
            new("get_file_io_trend", "Track I/O latency over time"),
            new("get_memory_stats", "Check if buffer pool is undersized")
        ],
        ["ANOMALY_SESSION_SPIKE"] =
        [
            new("get_session_stats", "See which application is driving the session-count spike"),
            new("get_active_queries", "Find what those sessions were doing at the spike"),
            new("get_waiting_tasks", "Check whether the new sessions are piling up on a shared wait")
        ],
        ["ANOMALY_QUERY_DURATION"] =
        [
            new("get_query_duration_trend", "Confirm the duration shift across the analysis window"),
            new("get_top_queries_by_cpu", "Find the queries whose runtime moved the average"),
            new("analyze_query_plan", "Examine the plan for the queries that slowed down")
        ],
        ["ANOMALY_MEMORY_PRESSURE"] =
        [
            new("get_memory_stats", "See current memory allocation and target vs total"),
            new("get_memory_clerks", "Find which clerks are growing"),
            new("get_memory_pressure_events", "Pull the RING_BUFFER_RESOURCE_MONITOR notifications driving the anomaly"),
            new("get_memory_grants", "Check whether query grants are competing with buffer pool")
        ],
        ["ANOMALY_BATCH_REQUESTS"] =
        [
            new("get_perfmon_trend", "Confirm the batch-rate change across the window", new() { ["counter_name"] = "Batch Requests/sec" }),
            new("get_top_queries_by_cpu", "Find which queries account for the new batch volume"),
            new("get_active_queries", "See what's actually running at the elevated rate")
        ],
        /* #7449: every root key whose advice the engine composes now has a next_tools row. Before, these arrived
           with "next_tools":[] and the card named a tab or a read the agent could not reach from the reply. */
        ["MEMORY_PRESSURE_EVENTS"] =
        [
            new("get_memory_pressure_events", "Pull the RING_BUFFER_RESOURCE_MONITOR notifications behind the finding: event times and the process and system indicators"),
            new("get_memory_stats", "Compare target and total server memory and available physical memory around the event times"),
            new("get_memory_clerks", "Find which clerks are holding the memory SQL Server is being asked to give back")
        ],
        ["MEMORY_CLERKS"] =
        [
            new("get_memory_clerks", "See the clerk sizes the finding is built from"),
            new("get_memory_trend", "Track memory growth over time"),
            new("get_memory_stats", "Check target vs total server memory")
        ],
        ["BLOCKING_CHAIN"] =
        [
            new("get_blocking", "Get the blocking chains with lead blocker, victims and query text"),
            new("get_blocking_trend", "Track blocking frequency over time"),
            new("get_lock_wait_trend", "Track lock wait time over the window")
        ],
        ["LCK_RANGE"] =
        [
            new("get_blocking", "Get the blocking reports that carry the range locks"),
            new("get_object_locking", "See which objects the range locks sit on"),
            new("get_lock_wait_trend", "Track range-lock wait time over the window")
        ],
        ["THREADPOOL_BLOCKING"] =
        [
            new("get_blocking", "Find the lead blocker holding worker threads"),
            new("get_waiting_tasks", "See what is waiting for a worker thread"),
            new("get_blocking_trend", "Track blocking frequency over time")
        ],
        ["THREADPOOL_PARALLEL"] =
        [
            new("get_top_queries_by_cpu", "Find parallel queries consuming worker threads", new() { ["parallel_only"] = "true" }),
            new("audit_config", "Check CTFP and MAXDOP settings"),
            new("get_wait_trend", "Track the THREADPOOL wait over time", new() { ["wait_type"] = "THREADPOOL" })
        ],
        ["THREADPOOL_MIXED"] =
        [
            new("get_waiting_tasks", "See what is waiting for a worker thread"),
            new("get_top_queries_by_cpu", "Find parallel queries consuming worker threads", new() { ["parallel_only"] = "true" }),
            new("get_blocking", "Check whether blocking is holding worker threads")
        ],
        ["RESOURCE_SEMAPHORE_QUERY_COMPILE"] =
        [
            new("get_memory_grants", "Check active and pending memory grants"),
            new("get_resource_semaphore", "See the compile-gateway and grant semaphore state"),
            new("get_wait_trend", "Track the compile wait over time", new() { ["wait_type"] = "RESOURCE_SEMAPHORE_QUERY_COMPILE" })
        ],
        ["RUNNABLE_TASKS"] =
        [
            new("get_cpu_scheduler_pressure", "See runnable-queue depth per scheduler"),
            new("get_cpu_utilization", "See CPU trend over time"),
            new("get_top_queries_by_cpu", "Find the queries consuming the CPU")
        ],
        ["PAGELATCH_EX"] =
        [
            new("get_active_queries", "See the page and the indexes the latch waits sit on", new() { ["wait_type"] = "PAGELATCH_EX" }),
            new("get_wait_trend", "Track the PAGELATCH_EX wait over time", new() { ["wait_type"] = "PAGELATCH_EX" }),
            new("get_top_queries_by_cpu", "Find the queries hammering the hot page")
        ],
        ["PAGELATCH_UP"] =
        [
            new("get_tempdb_trend", "Check tempdb allocation pressure behind the UP-mode waits"),
            new("get_active_queries", "See the allocation page the waits sit on", new() { ["wait_type"] = "PAGELATCH_UP" }),
            new("get_wait_trend", "Track the PAGELATCH_UP wait over time", new() { ["wait_type"] = "PAGELATCH_UP" })
        ],
        ["MISSING_INDEX"] =
        [
            new("get_top_queries_by_cpu", "Find the queries the missing index would help"),
            new("get_index_usage", "Check how the existing indexes on the table are used before adding another"),
            new("get_table_index_sizes", "See the table and index sizes the new index would join")
        ],
        ["PLAN_WARNING"] =
        [
            new("get_top_queries_by_cpu", "Find the queries whose cached plans carry the warnings"),
            new("analyze_plan_xml", "Pass the plan XML of a query that carries these warnings to see them statement by statement: spills, implicit conversions, missing statistics")
        ],
        ["PLAN_CACHE_BLOAT"] =
        [
            new("get_plan_cache_bloat", "See single-use plan counts and size by database"),
            new("get_memory_clerks", "See how much memory the plan cache clerks hold"),
            new("audit_config", "Check the optimize for ad hoc workloads setting")
        ],
        ["CONFIG_MAXDOP"] =
        [
            new("audit_config", "Grade MAXDOP against the core count"),
            new("get_server_config", "See the configured and in-use values"),
            new("get_server_config_changes", "See when the setting last changed")
        ],
        ["CONFIG_CTFP"] =
        [
            new("audit_config", "Grade cost threshold for parallelism"),
            new("get_server_config", "See the configured and in-use values"),
            new("get_server_config_changes", "See when the setting last changed")
        ],
        ["CONFIG_MAX_MEMORY_MB"] =
        [
            new("audit_config", "Grade max server memory against physical RAM"),
            new("get_memory_stats", "Check target vs total server memory and available physical memory"),
            new("get_server_config", "See the configured and in-use values")
        ],
        ["CONFIG_MIN_MAX_MEMORY_NARROW"] =
        [
            new("audit_config", "Grade min and max server memory"),
            new("get_memory_stats", "Check target vs total server memory"),
            new("get_server_config", "See the configured and in-use values")
        ],
        ["CONFIG_LIGHTWEIGHT_POOLING"] =
        [
            new("audit_config", "Check the lightweight pooling setting"),
            new("get_server_config", "See the configured and in-use values"),
            new("get_server_config_changes", "See when the setting last changed")
        ],
        ["CONFIG_PRIORITY_BOOST"] =
        [
            new("audit_config", "Check the priority boost setting"),
            new("get_server_config", "See the configured and in-use values"),
            new("get_server_config_changes", "See when the setting last changed")
        ],
        ["CONFIG_IFI_DISABLED"] =
        [
            new("audit_config", "Check instant file initialization and the service account"),
            new("get_server_properties", "See the instance properties the finding reads")
        ],
        ["CONFIG_LPIM_DISABLED"] =
        [
            new("audit_config", "Check lock pages in memory and the service account"),
            new("get_memory_stats", "Check whether the OS is taking memory back from SQL Server"),
            new("get_server_properties", "See the instance properties the finding reads")
        ],
        ["SERVER_MEMORY_DUMPS"] =
        [
            new("get_health_parser_severe_errors", "Look for severe errors logged near the dump times"),
            new("get_default_trace_events", "Look for events recorded around the dump times")
        ],
        ["ANOMALY_OBJECT_GROWTH"] =
        [
            new("get_table_index_sizes", "See per-table and per-index sizes and which grew"),
            new("get_database_sizes", "See per-file sizes and autogrowth settings")
        ],
        ["ANOMALY_OBJECT_CONTENTION"] =
        [
            new("get_object_locking", "See which objects the contention sits on"),
            new("get_lock_wait_trend", "Track lock wait time over the window"),
            new("get_blocking", "Check whether the contention shows up as blocking")
        ],
        ["BAD_ACTOR"] =
        [
            new("get_top_queries_by_cpu", "See full query stats for this query"),
            new("analyze_query_plan", "Analyze the execution plan for optimization opportunities"),
            new("get_query_trend", "Track this query's performance over time")
        ],
        ["DISK_SPACE"] =
        [
            new("get_file_io_stats", "Check per-file sizes and I/O"),
            new("get_tempdb_trend", "Check TempDB growth on the volume")
        ]
    };

    /// <summary>
    /// Returns tool recommendations for every fact key one finding is about — its chain AND the config levers
    /// hanging off it (<see cref="StoryKeys"/>). Deduplicates, so each tool appears at most once. The Lite twin of
    /// this method carries the full account of both halves of #3859; in short: it takes the engine's TYPED keys
    /// rather than splitting the rendered path on <c>" → "</c> (item 4), and the levers it can now see put their
    /// own reads into <c>next_tools</c> — an accepted contract change that MOVES BYTES on every finding carrying a
    /// lever, which on this SKU is where a <c>CONFIG_PG_*</c> knob hangs off a PostgreSQL chain and the reader was
    /// previously told the lever exists without being pointed at the read for it (item 5).
    /// </summary>
    public static List<object> GetForStoryPath(StoryKeys keys)
    {
        ArgumentNullException.ThrowIfNull(keys);
        var factKeys = keys.All;
        var seen = new HashSet<string>();
        var result = new List<object>();

        foreach (var key in factKeys)
        {
            if (!ByFactKey.TryGetValue(key, out var recommendations))
            {
                /* #3542: the PostgreSQL-target vocabulary FIRST, by its three prefixes, so a PG_ / CONFIG_PG_ /
                   ANOMALY_PG_ key reaches the get_pg_* reads and never the SQL Server arms below (ANOMALY_PG_CPU_SPIKE
                   does not start with ANOMALY_CPU, but the order says so rather than relying on it). */
                if (PgTargetFactKeys.IsPgKey(key))
                    recommendations = PgTargetToolRecommendations.GetForKey(key);
                // Handle dynamic keys by checking prefix
                else if (key.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase))
                    ByFactKey.TryGetValue("BAD_ACTOR", out recommendations);
                /* #7449: the range-lock waits (LCK_M_RS_*, LCK_M_RIn_*, LCK_M_RX_*) are each their own fact key
                   (FactCollectorHelpers keeps them out of the grouped LCK), and none is named LCK_RANGE. FactAdvice
                   routes the same prefix to one card; this routes it to that card's reads. No other key starts with
                   LCK_M_R. */
                else if (key.StartsWith("LCK_M_R", StringComparison.Ordinal))
                    ByFactKey.TryGetValue("LCK_RANGE", out recommendations);
                else if (key.StartsWith("ANOMALY_CPU", StringComparison.OrdinalIgnoreCase))
                    ByFactKey.TryGetValue("ANOMALY_CPU", out recommendations);
                else if (key.StartsWith("ANOMALY_WAIT_", StringComparison.OrdinalIgnoreCase))
                    ByFactKey.TryGetValue("ANOMALY_WAIT", out recommendations);
                else if (key.StartsWith("ANOMALY_BLOCKING", StringComparison.OrdinalIgnoreCase) || key.StartsWith("ANOMALY_DEADLOCK", StringComparison.OrdinalIgnoreCase))
                    ByFactKey.TryGetValue("ANOMALY_BLOCKING", out recommendations);
                else if (key.StartsWith("ANOMALY_READ", StringComparison.OrdinalIgnoreCase) || key.StartsWith("ANOMALY_WRITE", StringComparison.OrdinalIgnoreCase))
                    ByFactKey.TryGetValue("ANOMALY_IO", out recommendations);
                if (recommendations == null) continue;
            }

            foreach (var rec in recommendations)
            {
                if (!seen.Add(rec.Tool)) continue;

                if (rec.SuggestedParams != null && rec.SuggestedParams.Count > 0)
                {
                    result.Add(new
                    {
                        tool = rec.Tool,
                        reason = rec.Reason,
                        suggested_params = rec.SuggestedParams
                    });
                }
                else
                {
                    result.Add(new
                    {
                        tool = rec.Tool,
                        reason = rec.Reason
                    });
                }
            }
        }

        return result;
    }

    /// <summary>Every distinct tool name this table's <c>next_tools</c> can name, SQL Server keys only (#3898
    /// D7) — the <c>/core</c> profile's closure computation reads this instead of re-walking <see cref="ByFactKey"/>
    /// by hand, so a lane that adds a fact-key row here widens <c>/core</c> automatically. Ordinal, deduplicated,
    /// order not meaningful.</summary>
    internal static IReadOnlyCollection<string> AllToolNames { get; } =
        ByFactKey.Values
            .SelectMany(recommendations => recommendations)
            .Select(recommendation => recommendation.Tool)
            .ToHashSet(StringComparer.Ordinal);

}

internal record ToolRecommendation(
    string Tool,
    string Reason,
    Dictionary<string, string>? SuggestedParams = null);

internal record ConfigRecommendation(
    string Setting,
    int CurrentValue,
    int SuggestedValue,
    string Status,
    string Recommendation);

/// <summary>
/// One row of <c>audit_config</c>'s PostgreSQL projection (#3691 line 70). Separate from
/// <see cref="ConfigRecommendation"/> rather than a widening of it, so the SQL Server arm's payload stays
/// byte-identical: its <c>current_value</c> is still an int, its <c>suggested_value</c> still present, and
/// nothing about this shape can reach it.
/// </summary>
internal record PgConfigRecommendation(
    string Setting,
    string FactKey,
    string CurrentValue,
    string Status,
    string Recommendation,
    double? ThresholdLineage,
    string? ObjectName)
{
    /// <summary>The serialized row. <c>object_name</c> is OMITTED, not null, for the server-level settings:
    /// a null table name on a <c>shared_buffers</c> row invites a reader to wonder which table it meant, and
    /// the two arms below are the whole reason this is a record with a payload method rather than an
    /// anonymous type in the tool body.</summary>
    public object ToPayload() => ObjectName is null
        ? new
        {
            setting = Setting,
            fact_key = FactKey,
            current_value = CurrentValue,
            status = Status,
            recommendation = Recommendation,
            threshold_lineage = ThresholdLineage
        }
        : new
        {
            setting = Setting,
            fact_key = FactKey,
            current_value = CurrentValue,
            status = Status,
            recommendation = Recommendation,
            threshold_lineage = ThresholdLineage,
            object_name = ObjectName
        };
}
