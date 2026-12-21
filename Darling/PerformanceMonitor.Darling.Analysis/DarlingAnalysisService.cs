/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Orchestrates the analysis pipeline: collect, score, traverse, persist, on demand or on a timer, for one server and window.
///
/// <para>Port of Lite's AnalysisService over the PG pieces, with the Dashboard twin's two-phase save: mute-filter without
/// inserting, enrich the survivors, attach each finding's RemediationAction, then insert with
/// <c>remediation_action_json</c> (<see cref="PgFindingStore"/>).</para>
///
/// <para>Clock semantics are Lite's: the window is built from host UTC and context times are used as-is, because
/// Darling's collectors stamp <c>collection_time</c> with the host's <c>DateTime.UtcNow</c>. <c>ServerUtcOffset</c> stays
/// <see cref="TimeSpan.Zero"/>, an identity conversion for <see cref="PgFindingStore.FilterMutedFindingsAsync"/>.</para>
///
/// <para>Two engines, one pipeline (#3542): the service holds two <see cref="AnalysisEngineSet"/>s (SQL Server and
/// PostgreSQL-target) and picks one per call from the registry's <c>servers.engine_kind</c>
/// (<see cref="ResolveEngineAsync"/>), because the MCP host and web endpoints share one singleton across servers and
/// resolve by name. The pipeline body is engine-blind.</para>
/// </summary>
public sealed class DarlingAnalysisService
{
    /// <summary>
    /// One engine's worth of analysis components (#3542): collector, detector, inference engine, drill-down, the baseline
    /// provider the comparison banding reads dispersion from, and the SQL that measures history for the data-span gate.
    /// </summary>
    internal sealed record AnalysisEngineSet(
        IFactCollector Collector,
        IAnomalyDetector Detector,
        InferenceEngine Engine,
        IDrillDownCollector DrillDown,
        PgBaselineProvider Baselines,
        string DataSpanSql,
        string BoundedDataSpanSql);

    /// <summary>
    /// The deadline every command in the analysis pass runs under (#2871). An <see cref="NpgsqlCommand"/> with no
    /// <c>CommandTimeout</c> inherits Npgsql's 30 s, a fixed wall the <c>io_latency</c> baseline kept hitting (#2810).
    ///
    /// <para>60 s doubles that headroom without claiming a fitted number (the failures were right-censored at 30 s). It must
    /// stay well under the 120 s pass budget (<c>DarlingWorker.s_analysisTimeout</c>) so one stalled read cannot consume the
    /// pass, and it matches <c>PgFactCollector.FactCommandTimeoutSeconds</c> so the two are reasoned about together.</para>
    /// </summary>
    internal const int AnalysisCommandTimeoutSeconds = 60;

    private readonly NpgsqlDataSource _postgres;
    private readonly PgFindingStore _findingStore;
    private readonly FactScorer _scorer;
    private readonly AnalysisEngineSet _sqlServerEngine;
    private readonly AnalysisEngineSet _pgTargetEngine;
    private readonly ILogger? _logger;

    /// <summary>
    /// #4726: the shared baseline tier this instance was handed (null when it keeps a private one). The MCP host
    /// builds one service per call, so a test reads this to prove every one of them shares the host's ONE cache.
    /// </summary>
    internal BaselineCache? SharedBaselineCache { get; }

    /// <summary>#9972 test seam: the baseline provider the PostgreSQL-target detectors read through, so a test can hold and
    /// count its computes.</summary>
    internal PgBaselineProvider PgTargetBaselines => _pgTargetEngine.Baselines;

    /// <summary>Minimum hours of collected data before analysis runs: a short window distorts fraction-of-period rates (5 seconds of THREADPOOL looks alarming in 16 minutes).</summary>
    internal double MinimumDataHours { get; set; } = AnalysisHistoryGate.MinimumDataHours;

    /// <summary>
    /// A test seam (#11734): runs where a config-change attribution begins, before its first read and inside its own catch, with the
    /// attribution's token, so a test sees where in the pass the attribution starts, can hold it, and can make it fault. Null in production.
    /// </summary>
    internal Func<CancellationToken, Task>? ConfigChangeAttributionStartedForTests { get; set; }

    /// <summary>Raised after each run completes, with the findings. The twins' UI hook, kept so the surface stays twin-shaped.</summary>
    public event EventHandler<AnalysisCompletedEventArgs>? AnalysisCompleted;

    /// <summary>
    /// Whether an analysis is currently running.
    /// </summary>
    public bool IsAnalyzing { get; private set; }

    /// <summary>
    /// Time of the last completed analysis run.
    /// </summary>
    public DateTime? LastAnalysisTime { get; private set; }

    /// <summary>
    /// Set after AnalyzeAsync if insufficient data was found. Null if enough data exists.
    /// </summary>
    public string? InsufficientDataMessage { get; private set; }

    /// <summary>
    /// Set when the server PASSED the data-span gate but the collector observed NONE of the analysis window (#3524, #3538 A2).
    /// The gate measures total history, so a server whose collection died still passes it. Callers must not render an empty
    /// findings list as an all-clear while this is set.
    /// <para>#3653: only the unobserved-window message. An observed window with no fact leaves it null and runs the pass, with
    /// <see cref="LastWindowCoverage"/> saying how much the all-clear rests on.</para>
    /// </summary>
    public string? WindowEmptyMessage { get; private set; }

    /// <summary>
    /// True when <see cref="WindowEmptyMessage"/> says retention removed the window (#8910) rather than that collection may
    /// have missed it. The MCP tools read it to drop their pointer at collection health, which is green for that window.
    /// </summary>
    public bool WindowEmptyRemovedByRetention { get; private set; }

    /// <summary>
    /// How much of the last pass's window the collector observed (#3538 A2), carried out like <see cref="WindowEmptyMessage"/>
    /// because the findings list cannot say it: a window with a three-hour hole returns the same shape as a fully collected one.
    /// Null when the pass never reached collection.
    /// </summary>
    public WindowCoverage? LastWindowCoverage { get; private set; }

    /// <summary>
    /// The raw tables whose rows start after the last pass's window (#11406), with the hours they cover. Empty when none does. The reply names the
    /// query families behind each beside the coverage text, because the wait coverage cannot say it.
    /// </summary>
    public IReadOnlyList<RawDataClip> LastRawDataClips { get; private set; } = [];

    /// <summary>
    /// The fact families whose read FAILED in the last pass (#3691), carried out like <see cref="LastWindowCoverage"/>: a pass
    /// where every family failed returns the same empty list as a quiet server. <see cref="LastCollectionFamilyCount"/> is the total.
    /// </summary>
    public IReadOnlyList<CollectionFailure> LastCollectionFailures { get; private set; } = [];

    /// <summary>How many family reads the collector ran in the last pass — the caveat's denominator, stamped
    /// by the collector from its own type (#3691). 0 when the pass never reached collection.</summary>
    public int LastCollectionFamilyCount { get; private set; }

    /// <summary>#5824: the last pass's PLAN_REGRESSION read time in milliseconds (<see cref="AnalysisContext.PlanRegressionReadMs"/>);
    /// null when the read did not run on that pass. Set when the pass finishes, so it is meaningful only once the pass's task has
    /// completed.</summary>
    public long? LastPlanRegressionReadMs { get; private set; }

    /// <summary>
    /// How many facts the last pass handed to the scorer (collector plus detector, #3691) and how many scored non-zero. Both
    /// null when the pass never reached scoring. They let an <c>empty</c> envelope say which kind of nothing it is, beside
    /// <see cref="LastCollectionFailures"/>.
    /// </summary>
    public int? LastFactCount { get; private set; }

    /// <summary>See <see cref="LastFactCount"/>: of those facts, how many scored above zero.</summary>
    public int? LastFactsScored { get; private set; }

    /// <summary>
    /// #5558: the note naming how many databases the last pass left to the primary replica because this node holds only a
    /// secondary AG copy, or null. Carried out like <see cref="LastWindowCoverage"/>: "nothing found" would otherwise read as
    /// clean for databases the pass never looked at.
    /// </summary>
    public string? LastSecondaryReplicaNote { get; private set; }

    /// <summary>The families the last pass left out because its time budget ended before their read did (#9879), in
    /// family order. Empty for a pass with no budget (the scheduled pass) and for one whose reads all finished.</summary>
    public IReadOnlyList<string> LastFamiliesLeftOutForTime { get; private set; } = [];

    /// <summary>The budget the last pass gave its family reads (#9879), null when it had none.</summary>
    public TimeSpan? LastFamilyBudget { get; private set; }

    /// <summary>#11356: when each family and anomaly detector of the last on-demand pass started and how long it took, from the start of the call.
    /// Null after a scheduled pass. The reply reads it for each left-out entry's <c>started</c>.</summary>
    public ReadTimeline? LastReadTimeline { get; private set; }

    /// <summary>
    /// The time an on-demand pass gives its family reads (#9879), from the start of the pass. Null runs them
    /// without one. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandFamilyBudget { get; set; } = FamilyTimeBudget.OnDemand;

    /// <summary>#10096 test seam: the family budget of a facts read and of an on-demand comparison also ends when this token does, so a test ends it at a chosen instant. The default never ends one.</summary>
    internal CancellationToken OnDemandFamilyBudgetEndsWith { get; set; }

    /// <summary>What the last pass left out because its detector, configuration compare, drill-down or last-instant budget ended (#9879). Empty for a pass with no budget.</summary>
    public StageTimeCuts LastStageCuts { get; private set; } = StageTimeCuts.None;

    /// <summary>Whether the last pass left anything out for time in any budgeted stage (#9879, <see cref="AnalysisContext.LeftOutForTime"/>).
    /// Such a pass stored no findings, and the reply says so.</summary>
    public bool LastPassLeftOutForTime { get; private set; }

    /// <summary>
    /// The time an on-demand pass gives its anomaly detectors (#9879), from the start of the pass. Null runs them without
    /// one. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandDetectorBudget { get; set; } = StageTimeBudget.OnDemandDetectors;

    /// <summary>
    /// The time an on-demand pass has, from its start, before it stops drilling into its findings (#9879). Null drills
    /// into every finding. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandDrillDownBudget { get; set; } = StageTimeBudget.OnDemandDrillDowns;

    /// <summary>
    /// The time an on-demand pass has, from its start, before it stops the before and after compare of a configuration
    /// change (#9879). Null runs the compare to its end. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandConfigCompareBudget { get; set; } = StageTimeBudget.OnDemandConfigCompare;

    /// <summary>
    /// The time an on-demand pass has, from its start, for reads no stage owns (#9879): opening reads, configuration snapshots,
    /// prior weeks' findings and mute rules. It is the last instant of the pass. Null runs each to its end. The scheduled pass never has one.
    /// </summary>
    public TimeSpan? OnDemandPassEndBudget { get; set; } = StageTimeBudget.OnDemandPassEnd;

    /// <summary>
    /// How the last pass ended EARLY, or null when it ran through (#2430). Set inside the pass's own catch, so
    /// <see cref="AnalysisAbandonKind.None"/> means a genuine fault.
    /// <para>The caller cannot re-derive it: "no findings and the budget token has fired" is true of a fault too, and inferring
    /// a timeout would bury the fault's ERROR under a Warning.</para>
    /// </summary>
    public AnalysisAbandonKind? EndedEarlyAs { get; private set; }

    /// <summary>Databases monitored as their own targets, when this pass is for an Azure SQL Database master target. Copied onto every
    /// <see cref="AnalysisContext"/> so blocking and deadlock facts skip them. Null or empty changes nothing.</summary>
    public IReadOnlyList<string>? SeparatelyMonitoredDatabases { get; set; }

    /// <summary>Resolves the list per call by server id, for hosts that keep one service for many servers. Used only when
    /// <see cref="SeparatelyMonitoredDatabases"/> is unset, so an explicit list wins.</summary>
    public Func<int, CancellationToken, Task<IReadOnlyList<string>?>>? SeparatelyMonitoredResolver { get; set; }

    /// <summary>The explicit list, else the resolver's answer. A resolver that throws (a store timeout on the
    /// server-properties read) leaves the call unscoped and logs, rather than failing it.</summary>
    internal async Task<IReadOnlyList<string>?> ScopeForAsync(int serverId, CancellationToken cancellationToken)
    {
        if (SeparatelyMonitoredDatabases is { } explicitList) return explicitList;
        if (SeparatelyMonitoredResolver is null) return null;
        try
        {
            return await SeparatelyMonitoredResolver(serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning(ex, "Could not resolve the separately monitored databases for server {ServerId}; analysing unscoped", serverId);
            return null;
        }
    }

    /// <summary>#5558: the databases this node holds only as a secondary AG copy at the pass's window end, so replicated facts skip them. Fails open: any unknown returns an empty set.</summary>
    internal async Task<IReadOnlySet<string>> SecondaryScopeForAsync(int serverId, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        try
        {
            return await PgSecondaryReplicaScope.ReadAsync(_postgres, serverId, windowEndUtc, _logger, cancellationToken);
        }
        catch (Exception ex) when (AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            /* This runs in the context initializer, ahead of the pass's own try. An abandoned budget must not escape the
               wrapper from here: an empty set lets the pass reach its first checkpoint and take the normal abandon
               path (and the read-only wrappers fail on their next store read, as #4203 requires). */
            return PgSecondaryReplicaScope.NoneSkipped;
        }
    }

    /// <param name="postgres">The store, read as whatever role this data source connects as.</param>
    /// <param name="planFetcher">Optional; the SQL Server drill-down's cached-plan fetch.</param>
    /// <param name="logger">Optional.</param>
    /// <param name="baselineCache">#3941: the process's shared baseline tier. Null keeps each provider's cache private to this instance.</param>
    /// <param name="analyzerConfig">#4535: the plan analyzer's per-rule config (darling.json's optional "analyzer" section), forwarded
    /// to the plan-analysis calls. Null is <see cref="PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default"/>.</param>
    /// <param name="sqlServerCollectorWrapper">#9149 test seam: wraps the SQL Server set's fact collector so a test can watch the
    /// context a pass hands it. Null keeps the collector as is.</param>
    /// <param name="sqlServerDetectorWrapper">#9879 test seam: wraps the SQL Server set's anomaly detector so a test can watch when a
    /// pass starts it. Null keeps it as is.</param>
    /// <param name="pgTargetCollectorWrapper">#11817 test seam: the same for the PostgreSQL-target set's fact collector. Null keeps it as is.</param>
    /// <param name="pgTargetDetectorWrapper">#11817 test seam: the same for the PostgreSQL-target set's anomaly detector. Null keeps it as is.</param>
    public DarlingAnalysisService(
        NpgsqlDataSource postgres,
        IPlanFetcher? planFetcher = null,
        ILogger? logger = null,
        BaselineCache? baselineCache = null,
        PerformanceMonitor.PlanAnalysis.AnalyzerConfig? analyzerConfig = null,
        Func<IFactCollector, IFactCollector>? sqlServerCollectorWrapper = null,
        Func<IAnomalyDetector, IAnomalyDetector>? sqlServerDetectorWrapper = null,
        Func<IFactCollector, IFactCollector>? pgTargetCollectorWrapper = null,
        Func<IAnomalyDetector, IAnomalyDetector>? pgTargetDetectorWrapper = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        SharedBaselineCache = baselineCache;
        _findingStore = new PgFindingStore(postgres, logger);
        _scorer = new FactScorer();

        /* The SQL Server set: the five objects this service always composed, in the same order. */
        var sqlServerBaselines = new PgBaselineProvider(postgres, logger, baselineCache);
        _sqlServerEngine = new AnalysisEngineSet(
            sqlServerCollectorWrapper is null
                ? new PgFactCollector(postgres, logger, analyzerConfig)
                : sqlServerCollectorWrapper(new PgFactCollector(postgres, logger, analyzerConfig)),
            sqlServerDetectorWrapper is null
                ? new PgAnomalyDetector(postgres, sqlServerBaselines, logger)
                : sqlServerDetectorWrapper(new PgAnomalyDetector(postgres, sqlServerBaselines, logger)),
            new InferenceEngine(new RelationshipGraph()),
            new PgDrillDownCollector(postgres, planFetcher, logger, analyzerConfig),
            sqlServerBaselines,
            TotalDataSpanSql,
            BoundedDataSpanSql);

        /* The PostgreSQL-target set (#3542). No plan fetcher: that object connects to a monitored SQL Server
           to fetch a cached plan, and a PostgreSQL target's plans arrive through the collectors
           (pg_plan_capture) — there is nothing for it to fetch. */
        var pgTargetBaselines = new PgTargetBaselineProvider(postgres, logger, baselineCache);
        _pgTargetEngine = new AnalysisEngineSet(
            pgTargetCollectorWrapper is null
                ? new PgTargetFactCollector(postgres, logger)
                : pgTargetCollectorWrapper(new PgTargetFactCollector(postgres, logger)),
            pgTargetDetectorWrapper is null
                ? new PgTargetAnomalyDetector(postgres, pgTargetBaselines, logger)
                : pgTargetDetectorWrapper(new PgTargetAnomalyDetector(postgres, pgTargetBaselines, logger)),
            new InferenceEngine(new PgTargetRelationshipGraph()),
            new PgTargetDrillDownCollector(postgres, logger),
            pgTargetBaselines,
            PgTargetDataSpanSql,
            PgTargetBoundedDataSpanSql);
    }

    /// <summary>
    /// Runs the full analysis pipeline for a server. Default range is the last 4 hours on the host UTC clock, which Darling's
    /// collectors stamp rows with.
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> moves the END of the window off "now" while <paramref name="hoursBack"/> stays its
    /// length, so an incident can be analyzed where it happened. Anchoring reaches the whole pipeline through the context,
    /// including the detector's hour-of-day by day-of-week baseline. An anchored pass does not persist
    /// (<see cref="AnalysisContext.PersistFindings"/>).</para>
    /// <para><c>persistCollectionCaveats</c> (#5633 item 13): true only for the scheduled pass (the worker, as the service role),
    /// the only caller allowed to write <c>collect.analysis_collection_caveats</c>. On-demand passes compute caveats for their own
    /// response and the in-process ledger, and the <c>mcp</c> role holds no write on the table. Defaults to false so a new
    /// on-demand caller cannot write it by forgetting a flag.</para>
    /// </summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068:CancellationToken parameters must come last",
        Justification = "The two tokens are at positions 4 and 5 and the Darling worker passes them POSITIONALLY. " +
                        "Moving asOfUtc ahead of them to satisfy the rule would silently rebind that call site's " +
                        "arguments: a compiling change of meaning on the one caller that matters. Appending is the " +
                        "only edit that cannot do that, and Lite's twin keeps the same order so the two stay transplantable.")]
    public async Task<List<AnalysisFinding>> AnalyzeAsync(
        int serverId, string serverName, int hoursBack = 4, CancellationToken cancellationToken = default,
        CancellationToken shutdownToken = default, DateTime? asOfUtc = null, bool persistCollectionCaveats = false,
        AnalysisPassClock? passClock = null, AnalysisPhaseSplit? phases = null)
    {
        /* #10446: the stage instants count from this clock. The MCP tool starts it when its method is entered, so the work
           before the pass (server resolution, the store route) and after it (ranking, the response fit) comes out of the
           same time. A caller with no clock (the scheduled pass, a test) starts it here. */
        passClock ??= AnalysisPassClock.Start();
        var timeRangeEnd = asOfUtc ?? DateTime.UtcNow;
        var timeRangeStart = timeRangeEnd.AddHours(-hoursBack);

        // #9879: an on-demand pass gives its family reads a stated time, counted from here so earlier reads come out of it too. The
        // scheduled pass (the one caller that persists caveats) has no budget, and a pass that leaves a family out stores no findings.
        // A budget of zero or less is fired here, not left to a timer.
        var familyBudget = persistCollectionCaveats ? null : OnDemandFamilyBudget;
        using var familyDeadline = new CancellationTokenSource();
        passClock.Arm(familyDeadline, familyBudget);

        /* #9879: the anomaly detectors and the drill-downs each get a stated time too, counted from the same start, so
           the three budgets are instants on one clock: the detectors run beside the family reads and end with them, and
           the drill-downs end a moment later. The scheduled pass has neither. */
        var detectorBudget = persistCollectionCaveats ? null : OnDemandDetectorBudget;
        using var detectorDeadline = new CancellationTokenSource();
        passClock.Arm(detectorDeadline, detectorBudget);
        var drillDownBudget = persistCollectionCaveats ? null : OnDemandDrillDownBudget;
        using var drillDownDeadline = new CancellationTokenSource();
        passClock.Arm(drillDownDeadline, drillDownBudget);

        /* #9879: the before and after compare of a configuration change is two whole fact collections, and it runs
           between the detectors and the drill-downs. Its instant is on the same clock, after the detectors' and ahead of
           the drill-downs', so a compare that uses all its time leaves the drill-downs theirs. The scheduled pass has none
           and runs the whole compare. */
        var configCompareBudget = persistCollectionCaveats ? null : OnDemandConfigCompareBudget;
        using var configCompareDeadline = new CancellationTokenSource();
        passClock.Arm(configCompareDeadline, configCompareBudget);

        /* #9879: the reads no stage owns (the opening reads, the configuration snapshots, the prior weeks' findings, the
           mute rules) stop at the pass's last instant, on the same clock and after every stage's. So nothing an on-demand
           pass waits for on the store runs past it. The scheduled pass has none. */
        var passEndBudget = persistCollectionCaveats ? null : OnDemandPassEndBudget;
        using var passEndDeadline = new CancellationTokenSource();
        passClock.Arm(passEndDeadline, passEndBudget);

        /* #11356: an on-demand pass records when each step before the first family read started and how long it took, from the start of
           the call, so a first call whose families start late shows which step held it. */
        var readTimeline = persistCollectionCaveats ? null : new ReadTimeline(passClock.StartTimestamp);

        /* #11356: the two scope reads (the separately monitored databases, the secondary replica copies) read different tables and neither
           uses the other's answer, so they run side by side. A failure still comes out of the first of them in this order, as it did when
           they ran one after the other. */
        /* #11989: the stored engine edition read behind the first one feeds only the fact pass, not the engine resolution or the history
           gate. An on-demand pass starts the two scope reads here and applies them to the context after the engine and history gate
           step, so the gate does not wait for them. The scheduled pass (the one caller that persists caveats) keeps them in front, as
           it keeps its other serial reads (#11734). */
        IReadOnlyList<string>? separatelyMonitored = null;
        IReadOnlySet<string>? secondaryReplicas = null;
        var scopeReads = RecordStepAsync(readTimeline, "scope reads", async () =>
        {
            var scope = ScopeForAsync(serverId, cancellationToken);
            var secondary = SecondaryScopeForAsync(serverId, timeRangeEnd, cancellationToken);
            await Task.WhenAll(scope, secondary);
            separatelyMonitored = scope.Result;
            secondaryReplicas = secondary.Result;
        });
        if (persistCollectionCaveats)
            await scopeReads;

        var context = new AnalysisContext
        {
            ServerId = serverId,
            SeparatelyMonitoredDatabases = separatelyMonitored,
            SecondaryReplicaDatabases = secondaryReplicas, /* #5558 */
            ServerName = serverName,
            TimeRangeStart = timeRangeStart,
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            FamilyDeadline = familyBudget is null ? CancellationToken.None : familyDeadline.Token,
            FamilyBudget = familyBudget,
            DetectorDeadline = detectorBudget is null ? CancellationToken.None : detectorDeadline.Token,
            DetectorBudget = detectorBudget,
            DrillDownDeadline = drillDownBudget is null ? CancellationToken.None : drillDownDeadline.Token,
            DrillDownBudget = drillDownBudget,
            ConfigCompareDeadline = configCompareBudget is null ? CancellationToken.None : configCompareDeadline.Token,
            ConfigCompareBudget = configCompareBudget,
            PassEndDeadline = passEndBudget is null ? CancellationToken.None : passEndDeadline.Token,
            PassEndBudget = passEndBudget,
            /* #11356: an on-demand pass records when each family and detector started, from the start of the call. */
            ReadTimeline = readTimeline,
            /* #5812: an on-demand current pass may reuse PLAN_REGRESSION candidates younger than the reuse window; the
               scheduled pass (the one caller that persists caveats, #5633) always reads and refills them; a past as_of reads
               live. */
            ReusePlanRegressionCandidates = asOfUtc is null && !persistCollectionCaveats,
            RefreshPlanRegressionCandidates = asOfUtc is null && persistCollectionCaveats,
            /* #9149: an on-demand pass overlaps its family reads. The scheduled pass (the one caller that persists caveats)
               keeps the serial loop, because its sweeps already share the store's pool. */
            FamilyParallelism = persistCollectionCaveats ? 1 : PgFactCollector.MaxFamilyParallelism,
            /* #9879: an on-demand pass also runs the detector's reads side by side. Beside the family reads they take their
               slots from the families' gate, so the pass holds no more of them at once than that gate has. */
            DetectorParallelism = persistCollectionCaveats ? 1 : PgAnomalyDetector.MaxDetectorParallelism,
            CancellationToken = cancellationToken,

            // #2430: the fifth argument keeps the abandon classification truthful now that cancellationToken is a budget. It defaults to
            // None because an on-demand caller has no service stop, so its cancellations read as timeouts. Only the scheduled worker passes both.
            ShutdownToken = shutdownToken
        };

        /* #11989: an on-demand pass hands the scope reads to the pass, which applies them to the context before the first family. */
        return await RunPassAsync(
            context, persistCollectionCaveats, phases,
            persistCollectionCaveats ? null : async () =>
            {
                await scopeReads;
                context.SeparatelyMonitoredDatabases = separatelyMonitored;
                context.SecondaryReplicaDatabases = secondaryReplicas;
            });
    }

    /// <summary>The prefix step that resolves the engine and measures the history the pass gates on (#11356).</summary>
    private const string EngineAndGateStep = "engine and history gate";

    /// <summary>#11356: runs a step before the first family read, recording it on the call's timeline when there is one.</summary>
    private static Task RecordStepAsync(ReadTimeline? timeline, string name, Func<Task> step) =>
        timeline is null ? step() : timeline.RecordAsync(ReadTimeline.PrefixStage, name, step);

    /// <summary>
    /// Starts a stage's budget (#9879). A budget of zero or less has ended before the pass starts, so it is fired here
    /// and not left to a timer that fires a moment later. No budget leaves the source unfired.
    /// </summary>
    private static void ArmStageDeadline(CancellationTokenSource deadline, TimeSpan? budget)
    {
        if (budget is not { } time)
            return;
        if (time <= TimeSpan.Zero)
            deadline.Cancel();
        else
            deadline.CancelAfter(time);
    }

    /// <summary>
    /// Runs the full analysis pipeline with a specific context.
    /// </summary>
    public Task<List<AnalysisFinding>> AnalyzeAsync(AnalysisContext context, bool persistCollectionCaveats = false, AnalysisPhaseSplit? phases = null) =>
        RunPassAsync(context, persistCollectionCaveats, phases, applyScopeReads: null);

    /// <summary>
    /// The pass. <paramref name="applyScopeReads"/> is the on-demand pass's scope reads, started before it (#11989): it waits for
    /// them and puts the answers on the context on every exit, after the engine and history gate step and before anything reads
    /// the scope. Null when the context already holds them.
    /// </summary>
    private async Task<List<AnalysisFinding>> RunPassAsync(
        AnalysisContext context, bool persistCollectionCaveats, AnalysisPhaseSplit? phases, Func<Task>? applyScopeReads)
    {
        if (IsAnalyzing)
        {
            if (applyScopeReads is not null)
            {
                try { await applyScopeReads(); }
                catch (Exception) { /* #11989: a pass that does not run has no use for the answers, and no read is left running. */ }
            }

            return [];
        }

        IsAnalyzing = true;
        phases ??= new AnalysisPhaseSplit();
        InsufficientDataMessage = null;
        WindowEmptyMessage = null;
        WindowEmptyRemovedByRetention = false;
        LastWindowCoverage = null;
        LastRawDataClips = [];
        LastCollectionFailures = [];
        LastCollectionFamilyCount = 0;
        LastPlanRegressionReadMs = null;
        LastFactCount = null;
        LastFactsScored = null;
        EndedEarlyAs = null;
        LastSecondaryReplicaNote = AgReplicaScope.SkippedNote(context.SecondaryReplicaDatabases); /* #5558 */
        LastFamiliesLeftOutForTime = context.FamiliesLeftOutForTime; /* #9879: the pass's own list, filled by the family stage */
        LastFamilyBudget = context.FamilyBudget;
        LastReadTimeline = context.ReadTimeline;
        /* #9879: the pass's own lists, filled by the detector dispatch, the configuration change compare, the drill-down
           stage and the reads no stage owns. */
        LastStageCuts = new StageTimeCuts(
            context.DetectorsLeftOutForTime, context.DetectorBudget, context.DrillDownsLeftOutForTime, context.DrillDownBudget)
        {
            Compares = context.ComparesLeftOutForTime,
            CompareBudget = context.ConfigCompareBudget,
            Reads = context.ReadsLeftOutForTime,
            ReadBudget = context.PassEndBudget,
            Timeline = context.ReadTimeline
        };
        LastPassLeftOutForTime = false;
        (Task<Fact?> Work, CancellationTokenSource Cancel, AnalysisContext Own)? attributionBeside = null;
        PassEndReads? passEndReads = null;

        try
        {
            /* #12014: an on-demand pass starts the two reads it uses last (the prior weeks' findings, the mute rules) here, beside the
               engine and history gate, because neither needs the gate's or a family's answer. The scheduled pass keeps them in turn. */
            if (!persistCollectionCaveats)
                passEndReads = StartPassEndReads(context);

            /* #3542: which engine's components this pass runs on, decided from the registry for THIS server
               and this call. Ahead of the data-span gate because the gate itself is engine-specific: a
               PostgreSQL target has no wait_stats rows and would otherwise sit at "0 hours of history" forever,
               which is the exact lie the deleted worker-side tombstone existed to paper over. */
            /* #9879: these are opening reads of the pass. On an on-demand pass they stop at its last instant, and a pass
               that could not finish them has no answer: it says so and reads nothing else. */
            AnalysisEngineSet engine = null!;
            string? engineKind = null;
            var dataSpanHours = 0.0;
            var dataSpanIsExact = true;
            RetentionBoundary? replayBoundary = null;
            context.ReadTimeline?.Started(ReadTimeline.PrefixStage, EngineAndGateStep);
            bool openingReadsFinished;
            try
            {
                openingReadsFinished = await StageDeadline.RunUnownedAsync(context, StageTimeBudget.OpeningReads, async () =>
                {
                    (engine, engineKind) = await ResolveEngineAsync(context.ServerId, context.CancellationToken);

                    /* #11989: a replay's retention read needs the coverage table the engine names and nothing the gate answers, so it starts
                       here beside the gate and its answer is used only once the gate has passed. The gate's own window check reads the same
                       boundary, so it takes this read's answer and this step sends one retention read on a replay. The scheduled pass keeps
                       its reads in turn. */
                    var replayRead = context.AsOfUtc is not null && !persistCollectionCaveats
                        ? ReadRetentionBoundaryAsync(CoverageTableFor(engineKind), context.ServerId, context.CancellationToken)
                        : null;
                    try
                    {
                        // 0. Check minimum data span — total history, not the analysis window.
                        // A server with 100h of total history can be analyzed over a 4h window.
                        /* #11356: a pass reads the recent range first, and the full history only when that range does not reach the minimum.
                           On a pass dataSpanHours is then the span inside the range, not the total: the one place a passing pass shows the
                           figure is the window-empty answer below, which reads the exact total itself. */
                        (dataSpanHours, dataSpanIsExact) = await ReadHistoryGateAsync(engine, context.ServerId, context.TimeRangeEnd, context.CancellationToken);
                        if (!AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours)
                            && await WindowEndsBeforeTheOldestRowAsync(engineKind, context, replayRead))
                        {
                            /* No upper bound: every row the store holds. */
                            dataSpanHours = await GetTotalDataSpanHoursAsync(engine, context.ServerId, DateTime.MaxValue, context.CancellationToken);
                        }

                        /* #9218: the oldest row the store keeps, for a replay with enough history (read below). */
                        if (replayRead is not null && AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours))
                            replayBoundary = await replayRead;
                        else if (replayRead is null && context.AsOfUtc is not null && AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours))
                            replayBoundary = await ReadRetentionBoundaryAsync(CoverageTableFor(engineKind), context.ServerId, context.CancellationToken);
                    }
                    finally
                    {
                        /* #11989: the read ends on every way out of the step (insufficient history, the deadline, a fault). Its own failure
                           is not reported here: the exception already leaving the step, or the answer the pass is about to give, comes first. */
                        if (replayRead is not null)
                        {
                            try { await replayRead; }
                            catch (Exception) { /* see above */ }
                        }
                    }
                });
                /* #11989: the step ends here, so its recorded time is its own and not the wait for the scope reads below. */
                context.ReadTimeline?.Finished(ReadTimeline.PrefixStage, EngineAndGateStep, stoppedAtDeadline: !openingReadsFinished);
            }
            finally
            {
                /* #11989: the scope reads started before the pass end here, on every exit of the step. A failure of theirs comes out
                   ahead of the step's own, as it did when they ran first. */
                if (applyScopeReads is not null)
                    await applyScopeReads();
                LastSecondaryReplicaNote = AgReplicaScope.SkippedNote(context.SecondaryReplicaDatabases); /* #5558 */
            }
            if (!openingReadsFinished)
            {
                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            if (!AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours))
            {
                InsufficientDataMessage = AnalysisHistoryGate.InsufficientDataMessage(dataSpanHours, MinimumDataHours);

                // #3542: an unstamped registry row took the SQL Server set (a NULL makes no claim, #2530). For a PostgreSQL target whose connect
                // has not yet recorded engine_kind that is the wrong series, so the message names the missing fact. The next successful connect stamps it.
                if (engineKind is null)
                {
                    InsufficientDataMessage +=
                        " This server's registry row carries no engine stamp yet (no connect has recorded engine_kind), " +
                        "so the history was measured on the SQL Server series; if this is a PostgreSQL target, the next " +
                        "successful connect stamps it and the next pass measures pg_database_stats instead.";
                }

                _logger?.LogInformation(
                    "[DarlingAnalysisService] Skipping analysis for {Server}: {Have:F1}h data, need {Need}h",
                    context.ServerName, dataSpanHours, MinimumDataHours);

                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            /* #9218: a replay whose whole window ends before the oldest row the store keeps was removed by retention. The coverage
               witness reads that same table, so every fact statement below would find nothing in it and the pass would land on the
               unobserved-window answer; one MIN (index-ordered on server_id, collection_time) says so first, and the facts are not
               read. A window that straddles the oldest row keeps the full pass. Only a replay can end that early. */
            if (replayBoundary is { } removedBoundary && removedBoundary.RemovedWindow(context.TimeRangeEnd))
            {
                WindowEmptyMessage = WindowEmptyText.ComposeRemovedBeforeRead(context, removedBoundary);
                WindowEmptyRemovedByRetention = true;
                _logger?.LogInformation(
                    "[DarlingAnalysisService] No collection in the analysis window for {Server} ({Start} to {End}) because retention removed it, not because collection is down (no fact was read). {Retention}",
                    context.ServerName, context.TimeRangeStart, context.TimeRangeEnd, removedBoundary.Describe());
                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            // #2299: abandon between the expensive store stages when the host is stopping. The fact collector's per-query catches are
            // silent, so these boundary checks turn the token into an exit. The post-enrichment tail carries no check: the work is done,
            // and finishing preserves it when the store is still up.
            context.CancellationToken.ThrowIfCancellationRequested();

            /* #9879: an on-demand pass lets the collector start the anomaly detector beside its family reads, so the
               detector's store reads overlap them and do not add their whole length to the reply's wait. The scheduled pass
               (the one caller that persists caveats) runs the detector after collection, as it always has. */
            context.AnomalyReadBesideFamilies = persistCollectionCaveats
                ? null
                : new AnomalyReadBesideFamilies(engine.Detector.DetectAnomaliesAsync);

            phases.Mark("scope and gates");

            /* #11734: an on-demand pass (the one that does not persist caveats, the signal the anomaly read above uses) starts a SQL Server
               target's config-change attribution here, beside the fact pass: it reads only the pass's server and window, so its snapshot
               reads, trace anchor and compare need nothing the facts hold. Its card is appended at step 2.5, where the serial pass builds it.
               The scheduled pass keeps the serial attribution. Every exit before step 2.5's append ends the started work in the finally. */
            if (!persistCollectionCaveats && ReferenceEquals(engine, _sqlServerEngine))
                attributionBeside = StartAttributionBesideFacts(context);

            // 1. Collect facts from the Postgres store
            var facts = await engine.Collector.CollectFactsAsync(context);
            phases.Mark("fact pass");
            LastWindowCoverage = context.Coverage;
            LastRawDataClips = RawDataClips.For(context); /* #11406 */
            LastCollectionFailures = context.CollectionFailures;
            LastCollectionFamilyCount = context.CollectionFamilyCount;

            /* #9879: the collector could not finish its opening reads (the coverage stamp, the latest-value bounds) by the
               pass's last instant, so it read no family. That is not an unobserved window and not a clean pass: the pass
               ends here, named, ahead of the ledger and the window-empty answer. */
            if (context.ReadsLeftOutForTime.Contains(StageTimeBudget.OpeningReads))
            {
                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            // #3691 lane 45: the same two facts into the process-wide ledger, because the worker builds a fresh service per scheduled pass
            // and the singleton the MCP tools hold would stay empty. Recorded on every pass, clean ones included: a clean pass is the only
            // evidence a family recovered. A bounded in-memory ring cannot fail, so it needs no isolation wrap.
            /* #11347: only the reads that did not complete. A caveat on what an answered read counted is not a family the pass lacks. */
            var unreadReads = context.CollectionFailures.Where(f => f.IsUnread).ToList();
            CollectionCaveatLedger.Shared.Record(
                context.ServerId, context.ServerName, DateTime.UtcNow,
                unreadReads, context.CollectionFamilyCount);

            // #3691 part a1: the store side, so a separate Viewer process learns what only the in-process ledger knew. Best-effort
            // (ApplyPassAsync never throws) and awaited. Only failed families are named: every other family with a row is read as read
            // successfully and cleared (see ApplyPassAsync).
            var unreadFamilies = unreadReads
                .GroupBy(f => f.Family, StringComparer.Ordinal)
                .Select(g => new CollectionCaveatStore.UnreadFamily(g.Key, CollectionFailure.Label(g.Last().Outcome)))
                .ToArray();

            /* #5633 item 13: the table is the SCHEDULED pass's state. An on-demand pass (MCP analyze_server, with
               or without as_of) computed unreadFamilies for its own response above and must not replace the
               standing rows: it ran over a window the caller chose, as a role that holds no write on the table. */
            if (persistCollectionCaveats)
            {
                await CollectionCaveatStore.ApplyPassAsync(
                    _postgres, context.ServerId, unreadFamilies, DateTime.UtcNow, _logger, context.CancellationToken);
            }

            if (context.CollectionFailures.Count > 0)
            {
                /* #3691: the per-site log lines above say each failure as it happened; this one line says
                   what the PASS is missing, so a scheduled pass — which has no payload to carry
                   collection_caveats — still leaves the summary beside the findings it persists. Every
                   envelope the tools render off this pass carries the same sentence. */
                _logger?.LogWarning("[DarlingAnalysisService] Collection caveat for {ServerName}: {Caveat}",
                    context.ServerName, CollectionCaveats.Describe(context.CollectionFailures, context.CollectionFamilyCount));
            }

            if (context.ObservedDurationMs <= 0)
            {
                // #3524: the span gate passed on lifetime history, so an empty window means collection stopped producing rows for it. Say so
                // instead of returning a bare [] that reads as "analyzed and found nothing". #3538 A2: also taken for a window with no
                // observed collection time even when facts exist, because the survivors are point-in-time facts (config, trace flags, hardware).
                // #3653: gated on the coverage witness alone, so an observed window with no fact falls through to the branch below. Every
                // collector stamps the witness before its first windowed read (#3665), so Coverage is null only when collection threw.
                /* #8910: a window that ends before the oldest row the store keeps was removed by retention, and the
                   message says so instead of blaming collection. The read costs one MIN, and only on this branch. */
                /* #9879: one more opening read. A pass that could not finish it cannot say why the window is empty. */
                RetentionBoundary? retention = null;
                /* #11356: the gate passed on the recent range, so the total the answer names is read here, on the one branch that shows it. */
                if (!await StageDeadline.RunUnownedAsync(context, StageTimeBudget.OpeningReads, async () =>
                    {
                        retention = await ReadRetentionBoundaryAsync(CoverageTableFor(engineKind), context.ServerId, context.CancellationToken);
                        if (!dataSpanIsExact)
                        {
                            /* #11356: the gate passed, so the total cannot be below the range span it measured. A store fault on this second
                               read reads as 0, and without the larger-of the answer would say "0.0 hours" right after a check that passed. */
                            dataSpanHours = Math.Max(dataSpanHours, await GetTotalDataSpanHoursAsync(engine, context.ServerId, context.TimeRangeEnd, context.CancellationToken));
                            dataSpanIsExact = true;
                        }
                    }))
                {
                    LastAnalysisTime = DateTime.UtcNow;
                    return [];
                }

                WindowEmptyMessage = WindowEmptyText.Compose(context, dataSpanHours, facts.Count, retention);
                WindowEmptyRemovedByRetention = retention?.RemovedWindow(context.TimeRangeEnd) == true;

                /* #9152: the same check that words the MCP answer words the log line. A window retention removed is not a
                   collector that is down, so it is Information and says so; a Warning here would send the reader to
                   collection health for a replay that was always going to be empty. */
                if (retention is not null && WindowEmptyRemovedByRetention)
                {
                    _logger?.LogInformation(
                        "[DarlingAnalysisService] No collection in the analysis window for {Server} ({Start} to {End}) because retention removed it, not because collection is down ({FactCount} point-in-time fact(s) only). {Retention}",
                        context.ServerName, context.TimeRangeStart, context.TimeRangeEnd, facts.Count, retention.Describe());
                }
                else
                {
                    _logger?.LogWarning(
                        "[DarlingAnalysisService] No observed collection in the analysis window for {Server} ({Start} to {End}) " +
                        "despite {Span:F1}h of total history: collection may be down ({FactCount} point-in-time fact(s) only)",
                        context.ServerName, context.TimeRangeStart, context.TimeRangeEnd, dataSpanHours, facts.Count);
                }

                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            if (facts.Count == 0)
            {
                // #3653: the collector observed the window and emitted no fact over it. That is not the dead-collector shape above, so
                // WindowEmptyMessage stays null and the tools render `empty` with the coverage block. The pass continues because the anomaly
                // detector reads the store on its own. Partial coverage cannot arrive here: the collector adds COLLECTION_GAP whenever coverage
                // is under WindowCoverage.PartialThreshold. Information, not Warning: nothing is wrong with the collector.
                _logger?.LogInformation(
                    "[DarlingAnalysisService] The collector observed the analysis window for {Server} ({Start} to {End}) " +
                    "but emitted no fact over it: {Coverage}; nothing rose to a fact, and an all-clear from this pass rests on that coverage",
                    context.ServerName, context.TimeRangeStart, context.TimeRangeEnd, context.Coverage!.Describe());
            }

            if (context.Coverage is { IsPartial: true } partial)
            {
                /* Logged, not just carried: a scheduled pass has no payload to put the caveat in, and
                   the persisted findings from this pass were rated against the observed hours. */
                _logger?.LogWarning(
                    "[DarlingAnalysisService] Partial collection coverage for {Server}: {Coverage}, rates in this pass are per observed time, and the COLLECTION_GAP fact records the hole",
                    context.ServerName, partial.Describe());
            }

            context.CancellationToken.ThrowIfCancellationRequested();

            // 1.5. Detect anomalies (compare analysis window against baseline)
            List<Fact> anomalies;
            if (context.AnomalyReadBesideFamilies is { Run: { } anomalyRead } beside)
            {
                /* #9879: the collector started the detector beside its family reads and waited for it to settle. Its
                   failures join the pass's list here, after the ledger and the unread families above were computed from
                   the family failures alone, and its facts follow the family facts. Both are where a detector that runs
                   after collection puts them. */
                context.CollectionFailures.AddRange(beside.Failures);
                anomalies = await anomalyRead;
            }
            else
            {
                anomalies = await engine.Detector.DetectAnomaliesAsync(context);
            }

            facts.AddRange(anomalies);
            /* #11246: on an on-demand pass the detector ran beside the family reads, so this is only the time the pass waited for
               it after them. */
            phases.Mark("anomaly detector (after the fact pass)");

            // 2. Score facts (base severity + amplifiers)
            _scorer.ScoreAll(facts);

            /* #3691: what the scorer saw and what it graded, for the `empty` envelope's two counts. Read
               here, after scoring and before attribution adds its own cards, so "facts_scored" means the
               collector's and detector's facts and nothing composed later. */
            LastFactCount = facts.Count;
            LastFactsScored = facts.Count(f => f.Severity > 0);

            // 2.5. Config to outcome attribution (#3653 A10, Q2), after scoring: the fact is appended with its Information severity preset
            // (ConfigChangeAttribution.InformationSeverity) because FactScorer.ScoreConfigFact returns 0 for an unknown "config" key and
            // ScoreAll would zero it. SQL Server only, the PostgreSQL-target config family is #3691's. A failed read or compare costs only this card.
            context.CancellationToken.ThrowIfCancellationRequested();
            if (attributionBeside is { } startedBeside)
            {
                /* #11734: the pass's cancellation reaches the work through its linked token and surfaces here as the cancellation the pass's
                   catch classifies. A throw from this await leaves attributionBeside set, and the finally ends the work. */
                var configChangeCard = await startedBeside.Work;
                attributionBeside = null;
                startedBeside.Cancel.Dispose();
                foreach (var leftOut in startedBeside.Own.ReadsLeftOutForTime)
                {
                    if (!context.ReadsLeftOutForTime.Contains(leftOut))
                        context.ReadsLeftOutForTime.Add(leftOut);
                }

                context.ComparesLeftOutForTime.AddRange(startedBeside.Own.ComparesLeftOutForTime);
                if (configChangeCard is not null)
                    facts.Add(configChangeCard);
            }
            else
            {
                await AttributeConfigChangesAsync(engine, context, facts);
            }

            phases.Mark("scoring");

            // 3. Build stories via graph traversal
            var stories = engine.Engine.BuildStories(facts);

            // 3.5. Freeze value-stated advice (current MAXDOP/CTFP/etc.) into each story's StoryText
            // from the FULL fact set, BEFORE the store copies StoryText onto the finding. This is the
            // only place the raw fact VALUES are in scope; read-back cards then state the numbers
            // (FactAdvice.GetComposedForFinding) instead of generic folklore. No schema change.
            FactAdvice.PopulateStoryText(stories, facts);

            // 3.6. Cluster the run's stories into causally-related incidents (graph-connectivity) and
            // stamp each with its own trackable id, BEFORE the store copies it onto the finding. The
            // grouped surface renders one report per incident; the id fingerprints the incident's
            // primary so the same recurring incident is trackable across runs.
            var incidents = engine.Engine.ClusterIntoIncidents(stories, facts);
            IncidentId.StampClusters(context.ServerName, incidents);

            // 3.7. Fold each ANOMALY_* story into the regular finding for the same symptom (same run, same database) by rewriting its
            // incident id onto the parent's. No-parent anomalies stay solo and db-scoped anomalies never cross databases. Presentation only.
            // The facts ride along (#3704, #3693) so a maintenance anomaly folded onto a RUNNING_JOBS incident can name the job.
            AnomalyIncidentReconciler.Reconcile(stories, facts);
            phases.Mark("graph");

            // 3.8. Label chains that keep a weekly schedule (#3653 item 3, ruling Q3: label, not discount). One store read of the prior
            // three weeks, then RecurrenceLabeler appends a sentence to StoryText for a chain that fired in this hour-by-weekday slot three
            // weeks running, and for a story tied to a fired job whose slot moved. Severity is untouched. After the fold and before the store
            // copies StoryText onto the finding. The reference instant is the window's end. A failed read labels nothing
            // (PgFindingStore.GetPriorOccurrencesAsync). #9879: on an on-demand pass the read stops at the pass's last instant and the labels
            // are named as left out.
            var priorOccurrences = PriorOccurrenceRead.Empty;
            bool labelled;
            if (passEndReads is not null)
            {
                /* #12014: the read was started with the pass. An answer that has arrived labels the stories, one the pass's last instant
                   stopped labels nothing and is named, and neither decides the mute rules' answer. */
                var prior = await passEndReads.Prior;
                labelled = prior.Done;
                if (prior.Done)
                    priorOccurrences = prior.Answer!;
                else
                    NameReadLeftOut(context, StageTimeBudget.RecurrenceLabels);
            }
            else
            {
                labelled = await StageDeadline.RunUnownedAsync(context, StageTimeBudget.RecurrenceLabels, async () =>
                {
                    priorOccurrences = await _findingStore.GetPriorOccurrencesAsync(context, context.TimeRangeEnd);
                });
            }

            if (labelled)
            {
                RecurrenceLabeler.Label(stories, facts, priorOccurrences);
            }

            // 4. Mute-filter the stories into the surviving findings (Dashboard twin's D2/P2 reorder) without inserting, so enrichment and
            // action-build run on the survivors and the built RemediationAction is persisted. #9879: on an on-demand pass the mute-rule read
            // stops at the pass's last instant. A pass that could not finish it shows no findings and names the read.
            phases.Mark("prior occurrences");
            List<AnalysisFinding> findings = [];
            if (passEndReads is not null)
            {
                /* #12014: the rules were read beside the opening reads. An answer that has arrived is used even when the last instant has
                   passed since, a read that instant stopped leaves no finding and is named. */
                var mute = await passEndReads.Mute;
                if (mute.Done)
                    findings = _findingStore.FilterMuted(stories, context, mute.Answer);
                else
                    NameReadLeftOut(context, StageTimeBudget.MuteFilter);
            }
            else if (!await StageDeadline.RunUnownedAsync(context, StageTimeBudget.MuteFilter, async () =>
                {
                    findings = await _findingStore.FilterMutedFindingsAsync(stories, context);
                }))
            {
                findings = [];
            }

            /* #9879: a compare left out for time is the pass's concern only while its finding is in the answer. A card
               the mute filter dropped is neither shown nor stored, so its missing verdict leaves nothing out of the pass. */
            context.ComparesLeftOutForTime.RemoveAll(key => findings.All(finding => finding.RootFactKey != key));

            // 5. Enrich the survivors with drill-down data (ephemeral except through the built
            //    action; the cheap config drill-downs run below the 0.5 gate inside the collector).
            phases.Mark("mute filter");
            await engine.DrillDown.EnrichFindingsAsync(findings, context);
            phases.Mark("drill-down");

            // 6. Build and attach each finding's RemediationAction from the drill-down-populated finding (D2): the builders require
            // finding.DrillDown, which the store read-back lacks. Try the always-safe/db-config force action first, then the destructive
            // entry points (each returns null when N/A), and attach the first non-null.
            foreach (var finding in findings)
            {
                finding.Remediation =
                    FactRemediation.BuildAction(finding)
                    ?? FactRemediation.BuildRcsiAction(finding)
                    ?? FactRemediation.BuildFileAutogrowthAction(finding) // WS3: advisory only (no handler -> no Apply); carried for the read-time copy-paste
                    ?? FactRemediation.BuildMissingIndexAction(finding); // WS4: missing-index CREATE — copy-paste only
            }

            // 7. Insert the survivors in one batch with remediation_action_json, unless the window was anchored at a past instant (#2506):
            // that pass is exploratory and the row would claim a current observation (AnalysisContext.PersistFindings). #5812 (L2): a
            // current on-demand pass persists too, its PLAN_REGRESSION findings possibly from a reused read up to
            // PlanRegressionCandidateCache.RefreshAfter old. #9879: a pass that left anything out for time writes nothing, or the newest
            // batch would be missing findings until the next scheduled pass. AnalysisContext.StoresFindings holds both rules and is read
            // once every stage has run.
            var storesFindings = context.StoresFindings;
            if (storesFindings)
            {
                await _findingStore.InsertFindingsAsync(findings, context);
            }

            phases.Mark("remediation build and store");
            phases.ReachedFindings = true;
            LastAnalysisTime = DateTime.UtcNow;

            // 8. Notify listeners with the enriched findings, which also flow back to the worker for AnalysisNotificationService. Gated with
            // the insert: an alert about last Tuesday delivered today is the persistence problem with a shorter fuse. A pass that left
            // something out for time (#9879) raises none, since the event would announce a batch the store does not hold.
            if (storesFindings)
            {
                AnalysisCompleted?.Invoke(this, new AnalysisCompletedEventArgs
                {
                    ServerId = context.ServerId,
                    ServerName = context.ServerName,
                    Findings = findings,
                    AnalysisTime = LastAnalysisTime.Value
                });
            }

            _logger?.LogInformation(
                "[DarlingAnalysisService] Analysis complete for {Server}: {Count} finding(s), highest severity {Severity:F2}{Exploratory}",
                context.ServerName, findings.Count, findings.Count > 0 ? findings.Max(f => f.Severity) : 0,
                storesFindings
                    ? string.Empty
                    : context.PersistFindings
                        ? " (left something out for time, not persisted)"
                        : " (anchored window, exploratory, not persisted)");

            return findings;
        }
        catch (Exception ex)
        {
            // #2299: the one line an abandonment may cost. The component catches let the residue propagate, so seven ERRORs collapse to
            // this line, which states the loss: this pass's output is gone and the next scheduled pass recomputes it. #2430: the pass token
            // fires for a budget as well as a stop, so the classifier must tell them apart, or every overrun on a healthy service would log
            // at Information as a clean stop. Classified once in the catch body so the three outcomes are one decision.
            EndedEarlyAs = AnalysisShutdown.Classify(ex, context.ShutdownToken, context.CancellationToken);

            switch (EndedEarlyAs)
            {
                case AnalysisAbandonKind.Shutdown:
                    _logger?.LogInformation(
                        "[DarlingAnalysisService] Analysis abandoned at shutdown for {Server}: this pass's findings are lost by design; the next pass recomputes them ({Detail})",
                        context.ServerName, ex.Message);
                    break;

                case AnalysisAbandonKind.Timeout:
                    _logger?.LogWarning(
                        "[DarlingAnalysisService] Analysis for {Server} was cancelled at its per-pass budget and unwound as asked: this cycle produces no findings and the next one recomputes them. A pass that keeps hitting this is not finishing inside its budget, which is a server whose analysis is quietly getting less complete, not a stop ({Detail})",
                        context.ServerName, ex.Message);
                    break;

                default:
                    _logger?.LogError("[DarlingAnalysisService] Analysis failed for {Server}: {Message}",
                        context.ServerName, ex.Message);
                    break;
            }

            return [];
        }
        finally
        {
            /* #12014: the reads started with the pass end on every way out, ahead of the timeline line below so it shows their real end. */
            if (passEndReads is not null)
                await EndPassEndReadsAsync(passEndReads);

            /* #5824: stamped here, not after collection, so a pass that ran past its budget or failed, and then finished,
               still reports the read time. The worker reads it only once this pass's task has completed
               (DarlingWorker.PlanRegressionReadOfFinishedPass): a pass the sweep stopped waiting for has not reached this line. */
            LastPlanRegressionReadMs = context.PlanRegressionReadMs;
            /* #9879: read here so every way out of the pass reports it, the early returns over an unobserved window included. */
            LastPassLeftOutForTime = context.LeftOutForTime;

            LogReadTimelineWhenOverBudget(context);

            /* #11734: every exit between the start and the append (an early return, a fault, the pass's own cancellation) cancels the
               attribution started beside the fact pass and waits for it, so no task outlives the pass. The guard flag is cleared after the
               wait, on every path, whatever the wait throws. */
            try
            {
                if (attributionBeside is { } unfinished)
                    await EndAttributionBesideFactsAsync(unfinished);
            }
            finally
            {
                IsAnalyzing = false;
            }
        }
    }

    /// <summary>#11356: one Information line when the family or detector stage of an on-demand pass ran past its budget, naming each
    /// with when it started and how long it took. A pass that fit, and a scheduled pass, log nothing.</summary>
    internal void LogReadTimelineWhenOverBudget(AnalysisContext context)
    {
        if (context.ReadTimeline?.DescribeOverBudget(
                context.FamilyBudget, context.DetectorBudget, Math.Clamp(context.FamilyParallelism, 1, PgFactCollector.MaxFamilyParallelism),
                context.FamilyDeadline.IsCancellationRequested, context.DetectorDeadline.IsCancellationRequested) is not { } overBudget)
            return;

        _logger?.LogInformation(
            "[DarlingAnalysisService] On-demand pass for {Server} (server {ServerId}) ran past its budget: {Timeline}",
            context.ServerName, context.ServerId, overBudget);
    }

    /// <summary>
    /// Runs the collect + detect + score pipeline without graph traversal and returns raw scored facts with amplifier details,
    /// together with the window's observed coverage (#3538 A2). Coverage is returned rather than parked on a property because this
    /// path has no <see cref="IsAnalyzing"/> guard and two on-demand callers can overlap. It is null only when collection threw.
    /// The third element (#3691) is the collection failures and family total for <c>collection_caveats</c>, populated even when
    /// collection threw.
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> anchors the END of the window, null is "now". Nothing here persists.</para>
    ///
    /// <para>#3691: the anomaly detector runs here too, between collection and scoring as in the full pass, so
    /// <c>get_analysis_facts</c> holds the <c>ANOMALY_*</c> facts and their gate metadata (deviation_sigma, fire_threshold,
    /// sample_count, baseline_confidence, threshold_lineage). It does not run over a window the collector never observed, because
    /// a deviation is measured against the window's own rate. It is the resolved engine's (<see cref="AnalysisEngineSet.Detector"/>).</para>
    ///
    /// <para>#8570: <paramref name="sources"/>, when set, are the only sources the caller shows. The SQL Server collector then reads
    /// the families those sources and their scoring need (<see cref="PgFactCollector.FamilySources"/>), the detector runs only when
    /// their scoring can read its facts, and the returned list holds only the facts of the families read.</para>
    ///
    /// <para>#10096: family reads run under <see cref="OnDemandFamilyBudget"/> and detectors under
    /// <see cref="OnDemandDetectorBudget"/>, both counted from the start of the read. What either left out is named in the returned
    /// state (<see cref="CollectionCaveatState.FamiliesLeftOutForTime"/>, <see cref="CollectionCaveatState.StageCuts"/>) and is not
    /// a collection failure.</para>
    /// </summary>
    public Task<(List<Fact> Facts, WindowCoverage? Coverage, CollectionCaveatState Caveats)> CollectAndScoreFactsAsync(
        int serverId, string serverName, int hoursBack = 4, DateTime? asOfUtc = null, CancellationToken cancellationToken = default) =>
        CollectAndScoreFactsAsync(serverId, serverName, hoursBack, asOfUtc, sources: null, cancellationToken);

    /// <summary>
    /// <see cref="CollectAndScoreFactsAsync(int, string, int, DateTime?, CancellationToken)"/> for the facts of
    /// <paramref name="sources"/> only (#8570); null reads every family.
    /// </summary>
    public async Task<(List<Fact> Facts, WindowCoverage? Coverage, CollectionCaveatState Caveats)> CollectAndScoreFactsAsync(
        int serverId, string serverName, int hoursBack, DateTime? asOfUtc, IReadOnlySet<string>? sources, CancellationToken cancellationToken = default)
    {
        var timeRangeEnd = asOfUtc ?? DateTime.UtcNow;
        var timeRangeStart = timeRangeEnd.AddHours(-hoursBack);

        /* #10096: this read gives its family reads and its anomaly detectors the time an on-demand analyze_server pass
           gives them, counted from here so the reads ahead of the family stage come out of it too. A family or a detector
           that has not finished at its instant is stopped and named in the returned state, and the rest of the read is
           the answer. A null budget runs that stage to its end. */
        var familyBudget = OnDemandFamilyBudget;
        using var familyDeadline = CancellationTokenSource.CreateLinkedTokenSource(OnDemandFamilyBudgetEndsWith);
        ArmStageDeadline(familyDeadline, familyBudget);
        var detectorBudget = OnDemandDetectorBudget;
        using var detectorDeadline = new CancellationTokenSource();
        ArmStageDeadline(detectorDeadline, detectorBudget);

        var context = new AnalysisContext
        {
            ServerId = serverId,
            SeparatelyMonitoredDatabases = await ScopeForAsync(serverId, cancellationToken),
            SecondaryReplicaDatabases = await SecondaryScopeForAsync(serverId, timeRangeEnd, cancellationToken), /* #5558 */
            ServerName = serverName,
            TimeRangeStart = timeRangeStart,
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            FamilyDeadline = familyBudget is null ? CancellationToken.None : familyDeadline.Token,
            FamilyBudget = familyBudget,
            DetectorDeadline = detectorBudget is null ? CancellationToken.None : detectorDeadline.Token,
            DetectorBudget = detectorBudget,
            /* #5812: get_analysis_facts with no as_of answers PLAN_REGRESSION from the candidates the last current pass
               read while they are fresh; a past as_of reads live. */
            ReusePlanRegressionCandidates = asOfUtc is null,
            FamilyParallelism = PgFactCollector.MaxFamilyParallelism, /* #9149 */
            DetectorParallelism = PgAnomalyDetector.MaxDetectorParallelism, /* #9879 */
            /* #8570: the SQL Server collector reads only the families these sources need; null reads them all. */
            RequestedFactSources = sources,
            CancellationToken = cancellationToken
        };

        try
        {
            var (engine, _) = await ResolveEngineAsync(context.ServerId, context.CancellationToken);

            /* Same detector and same context as the pass (#3691). #8570: a SQL Server read narrowed to sources whose
               scoring reads no ANOMALY_* fact does not need the detector's. #10096: the collector starts the detector
               beside its family reads, as an on-demand pass does, so the detectors read while the families read and
               their budget is not spent waiting for the families to end. */
            var runsDetector = engine.Collector is not PgFactCollector || PgFactCollector.NeedsAnomalyFacts(sources);
            if (runsDetector)
                context.AnomalyReadBesideFamilies = new AnomalyReadBesideFamilies(engine.Detector.DetectAnomaliesAsync);

            var facts = await engine.Collector.CollectFactsAsync(context);
            if (context.AnomalyReadBesideFamilies is { Run: { } anomalyRead } beside)
            {
                /* The collector started the detector and waited for it to settle. Its failures follow the family
                   failures and its facts the family facts, where a detector that runs after collection puts them. */
                context.CollectionFailures.AddRange(beside.Failures);
                facts.AddRange(await anomalyRead);
            }
            else if (runsDetector)
            {
                /* A collector that did not start the detector leaves it to run here. One that observed the window but
                   emitted no fact does not short-circuit this: the detector reads the store on its own and its facts
                   are part of what this read shows. It does not run over a window the collector never observed. */
                if (context.ObservedDurationMs > 0)
                {
                    var anomalies = await engine.Detector.DetectAnomaliesAsync(context);
                    facts.AddRange(anomalies);
                }
            }
            if (facts.Count == 0) return (facts, context.Coverage, CollectionCaveatState.From(context));
            _scorer.ScoreAll(facts);
            return (facts, context.Coverage, CollectionCaveatState.From(context));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Cancellation (an abandoned web/MCP read) must reach the caller as OperationCanceledException, not be swallowed into an empty
            // result. The budgets stop their reads inside their own stages and never signal context.CancellationToken, so a cancelled one
            // is the caller's own token (#4203).
            _logger?.LogError("[DarlingAnalysisService] Fact collection or anomaly detection failed for {Server}: {Message}",
                serverName, ex.Message);
            return ([], null, CollectionCaveatState.From(context));
        }
    }

    /// <summary>
    /// audit_config's own read (#4192): the resolved engine's narrow family collection, not the full collect + detect + score pass.
    /// No coverage witness and no anomaly detector, since audit_config projects only point-in-time facts and discards WindowCoverage.
    /// Falls back to the full <see cref="IFactCollector.CollectFactsAsync"/> for an engine that is neither concrete collector.
    ///
    /// <para>#4206: the scorer IS run on the narrow set, because the PostgreSQL arm's AuditConfig projection maps
    /// <see cref="Fact.Severity"/> to ok/review/warning. Config-family scoring is self-contained threshold checks, so
    /// <see cref="FactScorer.ScoreAll"/> over the narrow set is cheap.</para>
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(
        int serverId, string serverName, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        var timeRangeEnd = asOfUtc ?? DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = serverId,
            /* #5558: audit_config reads server settings only, all node-local, so nothing is skipped and no AG read is paid for. */
            SecondaryReplicaDatabases = PgSecondaryReplicaScope.NoneSkipped,
            ServerName = serverName,
            TimeRangeStart = timeRangeEnd.AddHours(-1),
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            CancellationToken = cancellationToken
        };

        try
        {
            var (engine, _) = await ResolveEngineAsync(serverId, context.CancellationToken);
            var facts = engine.Collector switch
            {
                PgFactCollector sql => await sql.CollectConfigAuditFactsAsync(context),
                PgTargetFactCollector pg => await pg.CollectConfigAuditFactsAsync(context),
                _ => await engine.Collector.CollectFactsAsync(context),
            };
            /* #4206: Score so AuditConfig can map fact.Severity to ok/review/warning. The narrow
               collector runs only the config-family partials, so ScoreAll sees only those facts;
               no amplifiers that need wait-stats or blocking fire, and the config scorer's threshold
               checks (shared_buffers ≤ 128 MB → 0.4, max_wal_size ≤ 1 GB → 0.4) are self-contained. */
            _scorer.ScoreAll(facts);
            return facts;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: cancellation (an abandoned web/MCP read) must reach the caller as
               OperationCanceledException, not be swallowed into an empty result and logged as a fault —
               this method has no per-pass budget of its own, so the only source of a cancelled
               context.CancellationToken is the caller's own token. */
            _logger?.LogError("[DarlingAnalysisService] Config-audit fact collection failed for {Server}: {Message}",
                serverName, ex.Message);
            return [];
        }
    }

    /// <summary>
    /// Compares analysis of two time periods, returning facts from both, each with its window's observed coverage (#3538 A2) so
    /// the caller can say when one side was only partly collected.
    ///
    /// <para>#3538 A3: also returns the stored per-server dispersion for the baselined metrics some compared key is measured in
    /// (<see cref="ComparisonBanding.DispersionMetricsFor"/>), so <c>compare_analysis</c> can band a delta in the server's own robust
    /// sigma instead of a flat dead-band. The bucket is the comparison window's START hour by day-of-week, the coordinate the anomaly
    /// detectors read (<c>PgAnomalyDetector</c> passes <c>context.TimeRangeStart</c>), so the default call reuses the pass's cached
    /// buckets. The lookups are fenced from collection: a failed baseline read degrades to an empty map and every key takes the
    /// absolute rule.</para>
    ///
    /// <para>#5558: the last two elements are the secondary-replica sets the two windows' contexts filtered with (null when
    /// collection threw), each as of its window end, so a note cannot name a skip the facts did not make.</para>
    /// </summary>
    public async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts, WindowCoverage? BaselineCoverage, WindowCoverage? ComparisonCoverage, IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlySet<string>? BaselineSecondaries, IReadOnlySet<string>? ComparisonSecondaries)> ComparePeriodsAsync(
        int serverId, string serverName,
        DateTime baselineStart, DateTime baselineEnd,
        DateTime comparisonStart, DateTime comparisonEnd,
        CancellationToken cancellationToken = default)
    {
        /* No family budget: the analysis pass calls this for the before and after compare of a configuration change and
           hands it its own compare deadline as the token, and the scheduled pass runs the whole compare. */
        var (baselineFacts, comparisonFacts, baselineCoverage, comparisonCoverage, dispersion, baselineSecondaries, comparisonSecondaries, _) =
            await ComparePeriodsCoreAsync(serverId, serverName, baselineStart, baselineEnd, comparisonStart, comparisonEnd, familyBudget: null, cancellationToken);
        return (baselineFacts, comparisonFacts, baselineCoverage, comparisonCoverage, dispersion, baselineSecondaries, comparisonSecondaries);
    }

    /// <summary>
    /// <see cref="ComparePeriodsAsync"/> for an on-demand caller (<c>compare_analysis</c>, #10096): both windows read their families
    /// under <see cref="OnDemandFamilyBudget"/>, one instant counted from the start of the call. A family either window left out for
    /// time is taken out of both windows' facts before scoring, so the comparison never holds a family on one side only. The last
    /// element names each such family and the window that left it out.
    ///
    /// <para>#10454: the baseline lookups start with the family stage, one per metric, all at once, and end with its deadline. A
    /// needed metric not finished by then is absent from the dispersion, so its keys take the absolute rule, and
    /// <see cref="ComparisonFamilyCuts.BaselinesLeftOut"/> names it. Its compute runs on (#9972) and a later call finds it cached.</para>
    /// </summary>
    public Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts, WindowCoverage? BaselineCoverage, WindowCoverage? ComparisonCoverage, IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlySet<string>? BaselineSecondaries, IReadOnlySet<string>? ComparisonSecondaries, ComparisonFamilyCuts FamilyCuts)> ComparePeriodsOnDemandAsync(
        int serverId, string serverName,
        DateTime baselineStart, DateTime baselineEnd,
        DateTime comparisonStart, DateTime comparisonEnd,
        CancellationToken cancellationToken = default) =>
        ComparePeriodsCoreAsync(serverId, serverName, baselineStart, baselineEnd, comparisonStart, comparisonEnd, OnDemandFamilyBudget, cancellationToken);

    private async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts, WindowCoverage? BaselineCoverage, WindowCoverage? ComparisonCoverage, IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlySet<string>? BaselineSecondaries, IReadOnlySet<string>? ComparisonSecondaries, ComparisonFamilyCuts FamilyCuts)> ComparePeriodsCoreAsync(
        int serverId, string serverName,
        DateTime baselineStart, DateTime baselineEnd,
        DateTime comparisonStart, DateTime comparisonEnd,
        TimeSpan? familyBudget,
        CancellationToken cancellationToken)
    {
        /* #10096: one instant for both windows, counted from here so the reads ahead of the family stage come out of it
           too. Under it each window overlaps its family reads, as an on-demand pass does, so the cheap families take
           their slots ahead of the ones that read a large history relation and are not left out behind them. With no
           budget each window runs its families one after another to their end. */
        using var familyDeadline = CancellationTokenSource.CreateLinkedTokenSource(OnDemandFamilyBudgetEndsWith);
        ArmStageDeadline(familyDeadline, familyBudget);
        var deadline = familyBudget is null ? CancellationToken.None : familyDeadline.Token;
        /* #10446: two windows read at once, so each runs at the comparison's width, not the one-window width. */
        var familyParallelism = familyBudget is null ? 1 : PgFactCollector.ComparisonFamilyParallelism;

        var separatelyMonitored = await ScopeForAsync(serverId, cancellationToken);
        var baselineContext = new AnalysisContext
        {
            ServerId = serverId,
            SeparatelyMonitoredDatabases = separatelyMonitored,
            /* #5558: per window, not shared: the windows can straddle a failover and each uses the role at its own end. */
            SecondaryReplicaDatabases = await SecondaryScopeForAsync(serverId, baselineEnd, cancellationToken),
            ServerName = serverName,
            TimeRangeStart = baselineStart,
            TimeRangeEnd = baselineEnd,
            FamilyDeadline = deadline,
            FamilyBudget = familyBudget,
            FamilyParallelism = familyParallelism,
            FactsByFamilyUnderDeadline = familyBudget is null ? null : new Dictionary<string, List<Fact>>(StringComparer.Ordinal),
            CancellationToken = cancellationToken
        };

        var comparisonContext = new AnalysisContext
        {
            ServerId = serverId,
            SeparatelyMonitoredDatabases = separatelyMonitored,
            SecondaryReplicaDatabases = await SecondaryScopeForAsync(serverId, comparisonEnd, cancellationToken), /* #5558 */
            ServerName = serverName,
            TimeRangeStart = comparisonStart,
            TimeRangeEnd = comparisonEnd,
            FamilyDeadline = deadline,
            FamilyBudget = familyBudget,
            FamilyParallelism = familyParallelism,
            FactsByFamilyUnderDeadline = familyBudget is null ? null : new Dictionary<string, List<Fact>>(StringComparer.Ordinal),
            CancellationToken = cancellationToken
        };

        try
        {
            var (engine, engineKind) = await ResolveEngineAsync(serverId, comparisonContext.CancellationToken);

            /* #10454: under a budget the baseline lookups start here, beside the family stage, for every metric the engine
               has a baseline in, and end with that stage's deadline. With no budget they run after scoring, for the
               metrics the facts need, to their end. */
            var besideLookups = familyBudget is null
                ? null
                : LookUpDispersionBesideAsync(engine, serverId, ComparisonBanding.BaselinedMetricsFor(MonitoredEngineKind.IsPostgres(engineKind)),
                    comparisonStart, deadline, cancellationToken);

            List<Fact> baselineFacts, comparisonFacts;
            ComparisonFamilyCuts familyCuts;
            IReadOnlyList<DispersionLookup>? lookups = null;
            try
            {
                (baselineFacts, comparisonFacts) = await CollectBothWindowsAsync(engine, baselineContext, comparisonContext);

                /* #10096: ahead of scoring, because a fact's amplifiers read the other facts of its window: a family present
                   on one side only would move the severities of that side's other facts too. */
                /* #11813: a PostgreSQL target runs only its queries and io families under the budget, so cutting both is not every family. */
                familyCuts = LeaveOutOfBothWindows(
                    baselineContext, baselineFacts, comparisonContext, comparisonFacts,
                    familiesRanOutsideBudget: MonitoredEngineKind.IsPostgres(engineKind));

                _scorer.ScoreAll(baselineFacts);
                _scorer.ScoreAll(comparisonFacts);

                /* A caller that stops between the two collections and the baseline lookups reads no baseline. */
                cancellationToken.ThrowIfCancellationRequested();
                if (besideLookups is not null)
                    lookups = await besideLookups;
            }
            catch (Exception) when (besideLookups is not null)
            {
                /* Every throw from the collection to the lookups' own await waits for the lookups before it goes on, so
                   none is left unobserved. */
                await ObserveAsync(besideLookups);
                throw;
            }

            IReadOnlyDictionary<string, BaselineBucket> dispersion;
            if (lookups is null)
            {
                dispersion = await LookUpDispersionAsync(engine, serverId, serverName, baselineFacts, comparisonFacts, comparisonStart, cancellationToken);
            }
            else
            {
                var (kept, leftOut) = KeepNeededDispersion(
                    lookups, ComparisonBanding.DispersionMetricsFor(baselineFacts, comparisonFacts), serverName, _logger);
                dispersion = kept;
                if (leftOut.Count > 0)
                    familyCuts = familyCuts with { BaselinesLeftOut = leftOut, Budget = familyCuts.Budget ?? familyBudget };
            }

            return (baselineFacts, comparisonFacts, baselineContext.Coverage, comparisonContext.Coverage, dispersion,
                baselineContext.SecondaryReplicaDatabases, comparisonContext.SecondaryReplicaDatabases, familyCuts);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !AnalysisShutdown.IsExpectedAbandon(ex, comparisonContext.CancellationToken))
        {
            // Cancellation (an abandoned web/MCP read) must reach the caller as OperationCanceledException, not an empty result logged as a
            // fault. The family budget never signals comparisonContext.CancellationToken, so a cancelled one is the caller's own token (#4203).
            // #9879: a read the caller's token stopped can surface as the store's own cancel error, so every shape of that residue gets out
            // once the token is signalled. The analysis pass hands its compare deadline here and names a compare stopped that way as left out for time.
            _logger?.LogError("[DarlingAnalysisService] Period comparison failed for {Server}: {Message}",
                serverName, ex.Message);
            return ([], [], null, null, new Dictionary<string, BaselineBucket>(), null, null, ComparisonFamilyCuts.None);
        }
    }

    /// <summary>
    /// Takes each family one window left out for time out of the other window too (#10096), by the facts that family added there
    /// (<see cref="AnalysisContext.FactsByFamilyUnderDeadline"/>), and returns the families left out, the baseline window's first.
    /// A comparison holds the union of both windows' fact keys, so a family read on one side only would count every fact of it as
    /// new or resolved.
    ///
    /// <para>#11813: the result also counts the families under the budget. <paramref name="familiesRanOutsideBudget"/> is true when
    /// the collector runs families the budget does not govern.</para>
    /// </summary>
    internal static ComparisonFamilyCuts LeaveOutOfBothWindows(
        AnalysisContext baselineContext, List<Fact> baselineFacts, AnalysisContext comparisonContext, List<Fact> comparisonFacts,
        bool familiesRanOutsideBudget = false)
    {
        var baselineLeftOut = baselineContext.FamiliesLeftOutForTime;
        var comparisonLeftOut = comparisonContext.FamiliesLeftOutForTime;
        if (baselineLeftOut.Count == 0 && comparisonLeftOut.Count == 0)
            return ComparisonFamilyCuts.None;

        TakeOut(comparisonContext, comparisonFacts, baselineLeftOut.Except(comparisonLeftOut, StringComparer.Ordinal));
        TakeOut(baselineContext, baselineFacts, comparisonLeftOut.Except(baselineLeftOut, StringComparer.Ordinal));

        var underBudget = new HashSet<string>(baselineLeftOut.Concat(comparisonLeftOut), StringComparer.Ordinal);
        if (baselineContext.FactsByFamilyUnderDeadline is { } baselineRead)
            underBudget.UnionWith(baselineRead.Keys);
        if (comparisonContext.FactsByFamilyUnderDeadline is { } comparisonRead)
            underBudget.UnionWith(comparisonRead.Keys);

        return new ComparisonFamilyCuts(
            baselineLeftOut.Concat(comparisonLeftOut).Distinct(StringComparer.Ordinal).ToList(),
            [.. baselineLeftOut], [.. comparisonLeftOut], baselineContext.FamilyBudget)
        {
            FamiliesUnderBudget = underBudget.Count,
            FamiliesRanOutsideBudget = familiesRanOutsideBudget
        };

        static void TakeOut(AnalysisContext context, List<Fact> facts, IEnumerable<string> families)
        {
            var taken = new HashSet<Fact>(ReferenceEqualityComparer.Instance);
            foreach (var family in families)
            {
                if (context.FactsByFamilyUnderDeadline is { } byFamily && byFamily.TryGetValue(family, out var familyFacts))
                    taken.UnionWith(familyFacts);
            }

            if (taken.Count > 0)
                facts.RemoveAll(taken.Contains);
        }
    }

    /// <summary>
    /// The two windows of <see cref="ComparePeriodsAsync"/>, collected concurrently (#8570): they share only the collector, which
    /// keeps no per-call state, so each runs on its own pooled connection. Both reads are awaited before either result is used, so a
    /// failed window never leaves the other running past the call. A cancelled window ends the call as its cancellation even when the
    /// other faulted: <see cref="Task.WhenAll(Task[])"/> reports the fault first, and the caller's catch must see an abandoned read as
    /// <see cref="OperationCanceledException"/>.
    /// </summary>
    internal static async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts)> CollectBothWindowsAsync(
        AnalysisEngineSet engine, AnalysisContext baselineContext, AnalysisContext comparisonContext)
    {
        var baselineRead = engine.Collector.CollectFactsAsync(baselineContext);
        var comparisonRead = engine.Collector.CollectFactsAsync(comparisonContext);
        try
        {
            await Task.WhenAll(baselineRead, comparisonRead);
        }
        catch (Exception) when (baselineRead.IsCanceled || comparisonRead.IsCanceled)
        {
            await (baselineRead.IsCanceled ? baselineRead : comparisonRead);
        }
        return (await baselineRead, await comparisonRead);
    }

    /// <summary>
    /// The baseline buckets <see cref="ComparePeriodsAsync"/> hands to the comparison, one per metric some compared key is measured
    /// in. A failed baseline read degrades to "no dispersion" rather than failing the comparison, but a lookup the caller's token
    /// stopped ends it as the caller's cancellation.
    /// </summary>
    private async Task<IReadOnlyDictionary<string, BaselineBucket>> LookUpDispersionAsync(
        AnalysisEngineSet engine, int serverId, string serverName, List<Fact> baselineFacts, List<Fact> comparisonFacts, DateTime comparisonStart,
        CancellationToken cancellationToken)
    {
        var dispersion = new Dictionary<string, BaselineBucket>(StringComparer.Ordinal);
        try
        {
            foreach (var metric in ComparisonBanding.DispersionMetricsFor(baselineFacts, comparisonFacts))
                dispersion[metric] = await engine.Baselines.GetBaselineAsync(serverId, metric, comparisonStart, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            _logger?.LogWarning("[DarlingAnalysisService] Baseline dispersion lookup failed for {Server}; compare_analysis bands every key by the absolute rule: {Message}",
                serverName, ex.Message);
            dispersion.Clear();
        }
        return dispersion;
    }

    /// <summary>#10454: one baseline lookup of <see cref="LookUpDispersionBesideAsync"/>. <see cref="LeftOut"/> is a read the
    /// budget's deadline stopped, and <see cref="Fault"/> the message of one that failed.</summary>
    internal sealed record DispersionLookup(string Metric, BaselineBucket? Bucket, bool LeftOut, string? Fault);

    /// <summary>
    /// #10454: the baseline lookups of an on-demand comparison, started beside the family stage, one per metric, all at once, each on
    /// the provider's kept path (#9972): the compute runs on the provider's own token and is stored when it finishes, and
    /// <paramref name="deadline"/> (the family stage's) stops only the wait. A read the deadline stopped is left out and the next call
    /// finds its compute cached or running. A read past <see cref="KeptBaselineComputes.MaxInFlight"/> computes on the deadline and
    /// stores nothing. The caller's cancellation ends the comparison as that cancellation.
    /// </summary>
    private static async Task<IReadOnlyList<DispersionLookup>> LookUpDispersionBesideAsync(
        AnalysisEngineSet engine, int serverId, IReadOnlyList<string> metrics, DateTime comparisonStart,
        CancellationToken deadline, CancellationToken cancellationToken) =>
        await Task.WhenAll(metrics.Select(metric => LookUpOneBesideAsync(engine.Baselines, serverId, metric, comparisonStart, deadline, cancellationToken)));

    private static async Task<DispersionLookup> LookUpOneBesideAsync(
        PgBaselineProvider baselines, int serverId, string metric, DateTime comparisonStart,
        CancellationToken deadline, CancellationToken cancellationToken)
    {
        /* Each lookup leaves the caller's flow before it reads, so the family stage starts at once and the kept-path flag
           set below holds for this lookup's flow only. */
        await Task.Yield();
        baselines.KeepComputesForThisFlow(true);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(deadline, cancellationToken);
        try
        {
            return new DispersionLookup(metric, await baselines.GetBaselineAsync(serverId, metric, comparisonStart, linked.Token), false, null);
        }
        catch (Exception) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            return new DispersionLookup(metric, null, true, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            return new DispersionLookup(metric, null, false, ex.Message);
        }
    }

    /// <summary>
    /// #10454: the buckets of <paramref name="needed"/> (<see cref="ComparisonBanding.DispersionMetricsFor"/>) out of the lookups, and
    /// the needed metrics left out, in ordinal order. A needed metric is left out when the deadline stopped its read or no lookup was
    /// started for it, so a key whose metric was not read is named, never banded absolute unnamed. A lookup of a metric no fact needs
    /// is dropped. A failed lookup of a needed metric empties the map and the left-out list, as <see cref="LookUpDispersionAsync"/>
    /// does, and every key takes the absolute rule.
    /// </summary>
    internal static (IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlyList<string> LeftOut) KeepNeededDispersion(
        IReadOnlyList<DispersionLookup> lookups, IReadOnlyList<string> needed, string serverName, ILogger? logger)
    {
        var byMetric = new Dictionary<string, DispersionLookup>(StringComparer.Ordinal);
        foreach (var lookup in lookups)
            byMetric[lookup.Metric] = lookup;

        var neededInOrder = needed.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
        var fault = neededInOrder.Select(metric => byMetric.GetValueOrDefault(metric)?.Fault).FirstOrDefault(f => f is not null);
        if (fault is not null)
        {
            logger?.LogWarning("[DarlingAnalysisService] Baseline dispersion lookup failed for {Server}; compare_analysis bands every key by the absolute rule: {Message}",
                serverName, fault);
            return (new Dictionary<string, BaselineBucket>(StringComparer.Ordinal), []);
        }

        var dispersion = new Dictionary<string, BaselineBucket>(StringComparer.Ordinal);
        var leftOut = new List<string>();
        foreach (var metric in neededInOrder)
        {
            if (!byMetric.TryGetValue(metric, out var lookup) || lookup.LeftOut)
                leftOut.Add(metric);
            else if (lookup.Bucket is not null)
                dispersion[metric] = lookup.Bucket;
        }
        return (dispersion, leftOut);
    }

    /// <summary>Waits for <paramref name="task"/> and drops its outcome, for a caller that is already ending with its own.</summary>
    private static async Task ObserveAsync(Task task)
    {
        try
        {
            await task;
        }
        catch (Exception)
        {
            /* The caller's exception is the one that goes on. */
        }
    }

    /// <summary>
    /// Gets the latest findings for a server without running a new analysis.
    /// </summary>
    public async Task<List<AnalysisFinding>> GetLatestFindingsAsync(int serverId)
    {
        return await _findingStore.GetLatestFindingsAsync(serverId);
    }

    /// <summary>
    /// Gets recent findings for a server within the time range. The MCP findings read passes
    /// <see cref="FindingOccurrences.WindowCoveringLimit"/> so its occurrence stats cover the whole window.
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> anchors the window's END. This is a pure read of rows the scheduled passes wrote, so
    /// anchoring asks what analysis said at the time, reaching findings the retention sweep has not removed but the default 24-hour
    /// window has scrolled past.</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> GetRecentFindingsAsync(
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        return await _findingStore.GetRecentFindingsAsync(serverId, hoursBack, limit, asOfUtc, cancellationToken);
    }

    /// <summary>
    /// Mutes a finding pattern so it won't appear in future runs and returns what the write did: a new row, an existing one, or a
    /// failure (<see cref="PgFindingStore.MuteStoryAsync"/> returns <see cref="MuteRegistration.Failed"/> on a store failure), so the
    /// MCP mute verb reports what happened (#3541 A14, #3653 A15/A16). The Lite twin returns the same type and never <c>Failed</c>,
    /// because its store throws.
    ///
    /// <para>An empty <see cref="AnalysisFinding.StoryPath"/> means the caller knows only the hash (the MCP entry point does) and the
    /// store resolves the path from the retained findings, writing a placeholder when none carries the hash.</para>
    /// </summary>
    public async Task<MuteWriteResult> MuteFindingAsync(AnalysisFinding finding, string? reason = null)
    {
        return await _findingStore.MuteStoryAsync(
            finding.ServerId,
            finding.StoryPathHash,
            string.IsNullOrEmpty(finding.StoryPath) ? null : finding.StoryPath,
            reason);
    }

    /// <summary>
    /// Removes the mute registered for <paramref name="storyPathHash"/> in one scope: one server (<paramref name="serverId"/>), or the
    /// all-servers scope when it is null or the sentinel 0 (#6383). It reuses the viewer's two store calls
    /// (<see cref="PgFindingStore.GetMutedStoriesAsync"/>, <see cref="PgFindingStore.UnmuteStoryAsync"/> by <c>mute_id</c>). The scope
    /// match is exact, so the rows the read returns for both scopes are filtered here. Rows match by <c>story_path_hash</c>
    /// case-sensitively like the mute filter, and a duplicate row in the scope (the registry has no unique key, see
    /// <see cref="PgFindingStore.MuteStorySql"/>) is removed too.
    /// </summary>
    public async Task<UnmuteWriteResult> UnmuteFindingAsync(int? serverId, string storyPathHash)
    {
        var global = serverId is null or 0;
        var rows = await _findingStore.GetMutedStoriesAsync(serverId ?? 0);
        var removed = new List<MutedStory>();
        var failed = 0;
        foreach (var row in rows)
        {
            if (!string.Equals(row.StoryPathHash, storyPathHash, StringComparison.Ordinal))
            {
                continue;
            }

            var inScope = global ? row.ServerId is null or 0 : row.ServerId == serverId;
            if (!inScope)
            {
                continue;
            }

            if (await _findingStore.UnmuteStoryAsync(row.MuteId))
            {
                removed.Add(row);
            }
            else
            {
                failed++;
            }
        }

        return new UnmuteWriteResult(removed, failed);
    }

    /// <summary>
    /// How many stored findings carry <paramref name="storyPathHash"/> for one server (or fleet-wide when <paramref name="serverId"/>
    /// is null or 0): the mute verb's <c>matched_now</c> disclosure (#3541 A14). A pass-through to
    /// <see cref="PgFindingStore.CountStoredFindingsAsync"/>.
    /// </summary>
    public Task<long> CountStoredFindingsAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default) =>
        _findingStore.CountStoredFindingsAsync(serverId, storyPathHash, cancellationToken);

    /// <summary>
    /// Cleans up old findings beyond the retention period. Nothing in the service calls this (the worker sweeps through
    /// <see cref="PgFindingStore.CleanupOldFindingsAsync"/>), so for any future caller the default,
    /// <see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/>, IS the horizon.
    /// </summary>
    public async Task CleanupAsync(int retentionDays = AnalysisRetentionDefaults.FindingsRetentionDays)
    {
        await _findingStore.CleanupOldFindingsAsync(retentionDays);
    }

    /// <summary>
    /// Lite's data-span arithmetic: <c>EXTRACT(EPOCH FROM ...)</c> is shared dialect and runs unchanged on Postgres. Reads the raw
    /// wait_stats table like Lite, with Lite's multi-server server_id filter (the Dashboard twin is single-server and drops it).
    /// $2 is the end of the analysis window, so a pass replayed for an earlier as_of measures the history that existed then.
    /// A const so Darling.Tests can pin the dialect ungated. The SQL Server engine set's gate.
    /// </summary>
    public const string TotalDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM wait_stats
WHERE server_id = $1
AND   collection_time <= $2";

    /// <summary>
    /// #11356: <see cref="TotalDataSpanSql"/> bounded below by <c>$3</c> (exclusive). The gate only asks whether the span reaches the
    /// minimum, and a span inside a recent range is never larger than the total, so reaching it there passes without the unbounded
    /// read. The lower bound lets the planner leave older chunks (compressed ones included) out at plan time, which the unbounded
    /// statement cannot.
    /// </summary>
    public const string BoundedDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM wait_stats
WHERE server_id = $1
AND   collection_time <= $2
AND   collection_time > $3";

    /// <summary>The PostgreSQL-target twin of <see cref="BoundedDataSpanSql"/> (#11356), over <c>pg_database_stats</c>.</summary>
    public const string PgTargetBoundedDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM pg_database_stats
WHERE server_id = $1
AND   collection_time <= $2
AND   collection_time > $3";

    /// <summary>
    /// #11356: set in the same round trip as the bounded probe, so the planner takes the bound values and drops chunks outside them at
    /// plan time. The batch has no transaction block, where <c>SET LOCAL</c> raises "can only be used in transaction blocks" (#11568),
    /// so it goes through <c>set_config(..., true)</c>, which holds to the end of the batch's implicit transaction and leaves the pooled
    /// session as it was. It returns one row, which the reader steps past before the probe.
    /// </summary>
    public const string BoundedProbePlanModeSql = "SELECT pg_catalog.set_config('plan_cache_mode', 'force_custom_plan', true)";

    /// <summary>
    /// The table that proves a SQL Server target is being collected: the one <see cref="TotalDataSpanSql"/> measures and
    /// the SQL Server fact collector stamps its coverage witness from.
    /// </summary>
    internal const string SqlServerCoverageTable = "wait_stats";

    /// <summary>
    /// The table that proves a PostgreSQL target is being collected: the one <see cref="PgTargetDataSpanSql"/> measures and
    /// the PostgreSQL-target fact collector stamps its coverage witness from (#3665).
    /// </summary>
    internal const string PgTargetCoverageTable = "pg_database_stats";

    /// <summary>
    /// The table "was this window collected at all" is asked of, for a server of <paramref name="engineKind"/> (#7194): the one engine
    /// mapping of <see cref="EngineFor"/>, so a read outside the pass (get_analysis_findings, get_analysis_facts) probes the same series
    /// the pass reads and cannot call a quiet PostgreSQL window "not collected".
    /// </summary>
    internal static string CoverageTableFor(string? engineKind) =>
        MonitoredEngineKind.IsPostgres(engineKind) ? PgTargetCoverageTable : SqlServerCoverageTable;

    /// <summary>
    /// The oldest row the store holds for a server in <paramref name="coverageTable"/> and the fleet retention in force for that
    /// collector (<see cref="DarlingRetentionHorizons.FleetRetentionDaysSql"/>), so the window-empty answer can tell a window retention
    /// removed from one collection missed (#8910). Null when the server has no row or the read fails, which keeps the collection
    /// wording. An abandonment is not swallowed.
    /// </summary>
    public async Task<RetentionBoundary?> ReadRetentionBoundaryAsync(string coverageTable, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            /* The table is one of the two coverage tables, and FleetRetentionDaysSql checks the name against the catalog. */
            var sql = $"SELECT MIN(collection_time), {DarlingRetentionHorizons.FleetRetentionDaysSql(coverageTable)} FROM {coverageTable} WHERE server_id = $1";
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);
            using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
                return null;

            var oldest = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            var days = Convert.ToInt32(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
            /* drop_chunks drops a chunk only once its whole range is past the cutoff, so a purge leaves up to one chunk of rows
               BEFORE the horizon, and a daily sweep can lag it by a day more. A first row later than the horizon by the slack is a
               store that never held the window. */
            var horizon = DateTime.UtcNow.AddDays(-days);
            return new RetentionBoundary(
                oldest,
                horizon,
                horizon + RetentionBoundary.HorizonSlack,
                horizon.AddDays(-(TimescaleSupport.ChunkIntervalDays + 1)),
                coverageTable,
                string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{days} days of retention for {coverageTable}"));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            _logger?.LogWarning(ex, "[DarlingAnalysisService] The retention boundary read of {Table} failed; the window-empty answer keeps its collection wording.", coverageTable);
            return null;
        }
    }

    /// <summary>
    /// The PostgreSQL-target engine set's data-span gate (#3542, D3): the same measurement over <c>pg_database_stats</c>, the series
    /// every PostgreSQL flavour writes and the pass's coverage witness and baseline gate read, so "monitored how long" and "how much
    /// of this window was observed" cannot disagree. <see cref="MinimumDataHours"/> is shared with the SQL Server gate.
    /// </summary>
    public const string PgTargetDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM pg_database_stats
WHERE server_id = $1
AND   collection_time <= $2";

    /// <summary>
    /// The <c>server_config</c> snapshots the config-change attribution diffs (#3653 A10, Q2): every capture inside the pass window
    /// plus the last capture before it, the diff baseline (the windowing rule every history reader follows, see <c>ConfigChangeDiff</c>).
    /// Reads the collector table directly like <c>ServerConfigSql</c>. <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end,
    /// naive timestamps. The subquery's COALESCE covers a server with no earlier capture: the in-window captures are read alone and the
    /// diff answers "no change" (it needs two).
    /// </summary>
    public const string ServerConfigSnapshotsForAttributionSql = @"
SELECT capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced
FROM server_config
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM server_config WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY configuration_name, capture_time";

    /// <summary>
    /// The <c>database_config</c> snapshots the attribution diffs (#3653 A10, slice two): the same window rule as
    /// <see cref="ServerConfigSnapshotsForAttributionSql"/> over the wide <c>sys.databases</c> row, option columns cast to text in
    /// <c>ConfigChangeDiff.DatabaseConfigChangeSettingNames</c> order, which the diff walks positionally
    /// (<c>ConfigChangeFamilyReadTests</c> pins the order). Reads the base table like the PostgreSQL fact collector.
    /// <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end.
    /// </summary>
    public const string DatabaseConfigSnapshotsForAttributionSql = @"
SELECT
    capture_time,
    database_name,
    state_desc,
    compatibility_level::text,
    collation_name,
    recovery_model,
    is_read_only::text,
    is_auto_close_on::text,
    is_auto_shrink_on::text,
    is_auto_create_stats_on::text,
    is_auto_update_stats_on::text,
    is_auto_update_stats_async_on::text,
    is_read_committed_snapshot_on::text,
    snapshot_isolation_state,
    is_parameterization_forced::text,
    is_query_store_on::text,
    is_encrypted::text,
    is_trustworthy_on::text,
    is_db_chaining_on::text,
    is_broker_enabled::text,
    is_cdc_enabled::text,
    is_mixed_page_allocation_on::text,
    log_reuse_wait_desc,
    page_verify_option,
    target_recovery_time_seconds::text,
    delayed_durability,
    is_accelerated_database_recovery_on::text,
    is_memory_optimized_enabled::text,
    is_optimized_locking_on::text
FROM database_config
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM database_config WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY database_name, capture_time";

    /// <summary>
    /// The successful <c>trace_flags</c> runs that stored ZERO rows (#5633 item 19), the empty snapshots the trace-flag diff needs: the
    /// collector writes no row when no flag is enabled, so "the last flag was disabled" is otherwise invisible. Bounded like
    /// <see cref="TraceFlagSnapshotsForAttributionSql"/>: runs inside the window plus the newest one before it, no older than the window
    /// start minus the trace_flags retention (<see cref="DarlingRetentionHorizons.TraceFlagsBaselineFloorSql"/>). SUCCESS only and
    /// <c>rows_collected = 0</c> only. <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end.
    /// <para>Not <see cref="DarlingRetentionHorizons.EmptyTraceFlagRunsSql"/> on purpose (#5633): that reads <c>v_collection_log</c>
    /// (hot rows plus archive) for the MCP tool and viewer, while analysis reads the base <c>collection_log</c> like every other
    /// attribution read, so the text cannot be shared. <c>TraceFlagEmptyRunLivePostgresTests</c> runs both against one seed.</para>
    /// </summary>
    public static readonly string EmptyTraceFlagRunsForAttributionSql = $@"
(SELECT collection_time
 FROM collection_log
 WHERE server_id = $1
 AND   collector_name = 'trace_flags'
 AND   status = 'SUCCESS'
 AND   rows_collected = 0
 AND   collection_time >= $2
 AND   collection_time <= $3)
UNION ALL
(SELECT collection_time
 FROM collection_log
 WHERE server_id = $1
 AND   collector_name = 'trace_flags'
 AND   status = 'SUCCESS'
 AND   rows_collected = 0
 AND   collection_time < $2
 AND   collection_time >= {DarlingRetentionHorizons.TraceFlagsBaselineFloorSql("$2")}
 ORDER BY collection_time DESC
 LIMIT 1)";

    /// <summary>
    /// The successful <c>server_config</c> runs that stored zero rows (#11030): hourly checks that found every value equal to the newest
    /// stored capture. Each saw the old value still in place, so the attribution starts a change's observation gap at the newest of them
    /// before the change's capture, not the previous stored capture (up to a day older). Runs inside the window plus the newest one before
    /// it, SUCCESS only and <c>rows_collected = 0</c> only. Each row is the run's START (log time minus <c>duration_ms</c>), because the
    /// log row is stamped when the run ENDS: a change that landed during the run sits before the end stamp, so the start keeps its
    /// sp_configure line inside the trace anchor's span and the gap errs wide. The bounds stay on the stored log time. <c>$1</c> server_id,
    /// <c>$2</c> window start, <c>$3</c> window end. Reads the base <c>collection_log</c> like <see cref="EmptyTraceFlagRunsForAttributionSql"/>.
    /// No retention floor: a run older than the capture the change is diffed against is never the newest between the two.
    /// </summary>
    public const string EmptyServerConfigRunsForAttributionSql = @"
(SELECT collection_time - make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS collection_time
 FROM collection_log
 WHERE server_id = $1
 AND   collector_name = 'server_config'
 AND   status = 'SUCCESS'
 AND   rows_collected = 0
 AND   collection_time >= $2
 AND   collection_time <= $3)
UNION ALL
(SELECT collection_time - make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS collection_time
 FROM collection_log
 WHERE server_id = $1
 AND   collector_name = 'server_config'
 AND   status = 'SUCCESS'
 AND   rows_collected = 0
 AND   collection_time < $2
 ORDER BY collection_time DESC
 LIMIT 1)";

    /// <summary>
    /// The <c>trace_flags</c> snapshots the attribution set-diffs (#3653 A10, slice two): the same window rule over the per-enabled-flag
    /// rows of <c>DBCC TRACESTATUS(-1)</c>. The baseline subquery finds the last capture WITH rows before the window, since the collector
    /// writes none when no flag is enabled, so a zero-flag capture is read from <see cref="EmptyTraceFlagRunsForAttributionSql"/>.
    /// <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end.
    /// </summary>
    public const string TraceFlagSnapshotsForAttributionSql = @"
SELECT capture_time, trace_flag, status, is_global, is_session
FROM trace_flags
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM trace_flags WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY capture_time, trace_flag";

    /// <summary>
    /// The default trace's sp_configure lines for the attribution's trace anchor (#3740): every stored <c>ErrorLog</c> row carrying msg
    /// 15457 (<see cref="ConfigChangeAttribution.ReconfigureMessageNumber"/>) whose event time falls in <c>($2, $3]</c>, the span between
    /// the config capture that saw the old value and the one that saw the new, bound as naive UTC. Selected on <c>error_number</c>, not
    /// text: the number does not change with the instance's language, and the attribution parses the text afterwards
    /// (<see cref="ConfigChangeAttribution.ParseReconfigureLine"/>). Reads the base table like <c>DarlingDefaultTraceReader</c> (it has no
    /// <c>v_*</c> view).
    ///
    /// <para><b>The stored <c>event_time</c> is the monitored server's LOCAL wall clock</b> (<c>fn_trace_gettable</c>'s <c>StartTime</c>,
    /// stored raw so the collector's watermark compares like with like) while the capture times bounding it are naive UTC. The column comes
    /// back raw as <c>event_time_local</c> with the newest snapshot's <c>offset_minutes</c> and <c>time_zone_id</c> (one
    /// <c>server_properties</c> row, so the two describe one snapshot), and <see cref="ServerLocalTimes.TraceLinesInWindow"/> converts each
    /// line with the server's <see cref="PerformanceMonitor.Analysis.Baselines.ServerClock"/> and applies the exact window to the converted
    /// time (#4821). Converting in SQL with one newest offset put a line from before the zone's last daylight saving change an hour off.
    /// So the SQL window is a rough first filter that widens each bound by an hour, dropping nothing since there is no LIMIT. An unconverted
    /// line would sit hours off its capture and fall out of the span at UTC-4. A server with no collected offset reads as UTC through the
    /// single-row <c>svr</c> CTE, which also keeps the cross join from dropping the events.</para>
    ///
    /// <para><b>Cost.</b> No <c>event_time</c> index exists (the table is indexed <c>(server_id, collection_time)</c>), so this scans the
    /// server's rows in a low-volume, 30-day-retention table, and runs only when the snapshot diff found a change in the pass window.</para>
    ///
    /// <para><b>The <c>collection_time</c> bound (#8570).</b> A redundant bound on the indexed column so the read walks the
    /// <c>(server_id, collection_time)</c> index over the span and not every event kept for 30 days. A line is collected after it happens,
    /// so a row collected more than a day before the span's start cannot hold a line inside it. The day is the margin the plan regression
    /// reads use for clock skew (a fast monitored clock puts an event's time after its collection). The span itself stays exclusive below
    /// and inclusive above.</para>
    /// </summary>
    public const string ReconfigureTraceLinesForAttributionSql = @"
WITH newest AS (
    SELECT sp.utc_offset_minutes, sp.time_zone_id
    FROM server_properties AS sp
    WHERE sp.server_id = $1
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1
),
svr AS (
    SELECT
        COALESCE((SELECT utc_offset_minutes FROM newest), 0) AS offset_minutes,
        (SELECT time_zone_id FROM newest) AS time_zone_id
)
SELECT
    dte.event_time AS event_time_local,
    dte.text_data,
    svr.offset_minutes,
    svr.time_zone_id
FROM default_trace_events AS dte, svr
WHERE dte.server_id = $1
AND   dte.error_number = 15457
AND   dte.collection_time >= $2 - interval '1 day'
AND   dte.event_time - make_interval(mins => svr.offset_minutes) > $2 - interval '1 hour'
AND   dte.event_time - make_interval(mins => svr.offset_minutes) <= $3 + interval '1 hour'
ORDER BY event_time_local";

    /// <summary>
    /// Step 2.5 of the pass (#3653 A10, Q2 and slice two): if a configuration value was first observed changed inside the pass window (a
    /// <c>sys.configurations</c> setting, a <c>sys.databases</c> option on one database, or a trace flag), run
    /// <see cref="ComparePeriodsAsync"/> over the four hours before the change and the (clamped) four hours after, band the result with
    /// <see cref="ComparisonBanding.Compare"/> as <c>compare_analysis</c> would, and append ONE <c>CONFIG_CHANGED</c> fact carrying the
    /// verdict. <see cref="ConfigChangeAttribution"/> holds the design. This method is the store reads, the engine gate and the wiring.
    ///
    /// <para><b>Three families, one event list.</b> Each family's snapshots are read with the same window rule, diffed through its
    /// <c>ConfigChangeDiff</c> arm, mapped onto <see cref="ConfigChangeAttribution.SettingChange"/> (the database family dropping
    /// <c>log_reuse_wait_desc</c> through <see cref="ConfigChangeAttribution.IsAttributableDatabaseSetting"/>, a status not an option), and
    /// grouped into events against its OWN capture times, because the three collectors stamp <c>capture_time</c> seconds apart at one
    /// connect. <see cref="ConfigChangeAttribution.MergeSameConnectEvents"/> then folds same-connect events across families, and the most
    /// recent event is the card's subject.</para>
    ///
    /// <para><b>Two clocks (#3740).</b> The snapshot diff says WHAT changed and when it was first observed. The default trace's
    /// sp_configure line, when the store holds one for the same option in the span between the two captures, says WHEN.
    /// <see cref="ReconfigureTraceLinesForAttributionSql"/> reads those lines and
    /// <see cref="ConfigChangeAttribution.ResolveServerConfigTraceAnchor"/> joins them. The compare and the fact anchor on the trace's time
    /// when the join resolves, else on the observation, and the fact says which. The trace read is the server family's alone, so it runs
    /// only when the subject event holds a server setting. Its own catch inside the method's costs the pass the trace anchor, not the card.</para>
    ///
    /// <para><b>Engine gate by identity, not by token.</b> <c>ReferenceEquals(engine, _sqlServerEngine)</c> rather than re-reading
    /// <c>engine_kind</c>: the pass already resolved the set once, and an unstamped row (NULL kind, SQL Server set) must attribute as a
    /// stamped SQL Server row does.</para>
    ///
    /// <para><b>Cost.</b> A compare is two full fact collections plus the baseline lookups, inside the pass's budget. It runs only when a
    /// change is in-window and at most once per pass (the most recent event). Its contexts read under the pass token, so an abandoned pass
    /// stops it, and each command carries the per-command deadline. An on-demand pass also gives the compare a stated time (#9879,
    /// <see cref="AnalysisContext.ConfigCompareDeadline"/>): a compare not finished by then is stopped, the card keeps the change without a
    /// verdict, and the reply names the compare as left out. The snapshot and trace reads stop at the on-demand pass's last instant
    /// (<see cref="AnalysisContext.PassEndDeadline"/>): a pass that could not finish them has no card and names the configuration change
    /// check as left out. The scheduled pass keeps the whole compare.</para>
    ///
    /// <para><b>Its own catch.</b> A store fault degrades to "no card" with one Warning, and shutdown residue propagates to the pass's
    /// single classified line (#2299). <see cref="ComparePeriodsAsync"/> swallows its own faults and returns empties with null coverage,
    /// passed through as <c>compare_unavailable</c> on the fact so the change is still recorded.</para>
    /// </summary>
    private async Task AttributeConfigChangesAsync(AnalysisEngineSet engine, AnalysisContext context, List<Fact> facts)
    {
        if (!ReferenceEquals(engine, _sqlServerEngine))
            return;

        if (await BuildConfigChangeFactAsync(context) is { } attributionFact)
            facts.Add(attributionFact);
    }

    /// <summary>
    /// #11734: the attribution's reads, compare and card (see <see cref="AttributeConfigChangesAsync"/>), returned and not appended. It
    /// reads only the context's server, window, token and the two instants it runs under (<see cref="AnalysisContext.PassEndDeadline"/>,
    /// <see cref="AnalysisContext.ConfigCompareDeadline"/>), never the pass's facts, so an on-demand pass starts it beside its fact pass
    /// (<see cref="StartAttributionBesideFacts"/>). Null when no change is in the window, the attribution was left out for time, or it
    /// failed (its own catch logs).
    /// </summary>
    private async Task<Fact?> BuildConfigChangeFactAsync(AnalysisContext context)
    {
        try
        {
            if (ConfigChangeAttributionStartedForTests is { } started)
                await started(context.CancellationToken);

            /* #9879: the snapshot reads find the change, so the card cannot be stated without them. On an on-demand pass
               they stop at the pass's last instant: a pass that could not finish them has no card and names the
               configuration change check as left out. The scheduled pass reads them to their end. */
            var snapshots = new List<ConfigChangeDiff.ServerConfigSnapshot>();
            List<ConfigChangeDiff.DatabaseConfigSnapshot> databaseSnapshots = [];
            List<ConfigChangeDiff.TraceFlagSnapshot> traceFlagSnapshots = [];
            List<DateTime> emptyTraceFlagRuns = [];
            List<DateTime> noChangeServerConfigRuns = [];
            if (!await StageDeadline.RunUnownedAsync(context, StageTimeBudget.ConfigChangeCheck, async () =>
                {
                    await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken))
                    {
                        using var cmd = new NpgsqlCommand(ServerConfigSnapshotsForAttributionSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
                        cmd.Parameters.AddWithValue(context.ServerId);
                        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeStart, DateTimeKind.Unspecified));
                        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

                        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                        while (await reader.ReadAsync(context.CancellationToken))
                        {
                            snapshots.Add(new ConfigChangeDiff.ServerConfigSnapshot(
                                reader.GetDateTime(0),
                                reader.IsDBNull(1) ? "" : reader.GetString(1),
                                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                                reader.IsDBNull(5) ? null : reader.GetBoolean(5)));
                        }
                    }

                    databaseSnapshots = await ReadDatabaseConfigSnapshotsAsync(context);
                    traceFlagSnapshots = await ReadTraceFlagSnapshotsAsync(context);
                    emptyTraceFlagRuns = await ReadEmptyTraceFlagRunsAsync(context);
                    noChangeServerConfigRuns = await ReadEmptyServerConfigRunsAsync(context);
                }))
            {
                return null;
            }

            var serverEvents = ConfigChangeAttribution.GroupIntoEvents(
                ConfigChangeDiff.DiffServerConfigChanges(snapshots, noChangeServerConfigRuns, context.TimeRangeStart, context.TimeRangeEnd)
                    .Select(c => (c.ChangeTime, new ConfigChangeAttribution.SettingChange(
                        c.ConfigurationName, c.OldValueConfigured, c.NewValueConfigured, c.OldValueInUse, c.NewValueInUse, c.RequiresRestart))),
                /* #11030: the hourly checks that stored nothing are observations too, so the event's previous time is the newest of them. */
                snapshots.Select(s => s.CaptureTime).Concat(noChangeServerConfigRuns));
            var databaseEvents = ConfigChangeAttribution.GroupIntoEvents(
                ConfigChangeDiff.DiffDatabaseConfigChanges(databaseSnapshots, context.TimeRangeStart, context.TimeRangeEnd)
                    .Where(c => ConfigChangeAttribution.IsAttributableDatabaseSetting(c.SettingName))
                    .Select(c => (c.ChangeTime, ConfigChangeAttribution.SettingChange.ForDatabase(c.DatabaseName, c.SettingName, c.OldValue, c.NewValue))),
                databaseSnapshots.Select(s => s.CaptureTime));
            var traceFlagEvents = ConfigChangeAttribution.GroupIntoEvents(
                ConfigChangeDiff.DiffTraceFlagChanges(traceFlagSnapshots, emptyTraceFlagRuns, context.TimeRangeStart, context.TimeRangeEnd)
                    .Select(c => (c.ChangeTime, ConfigChangeAttribution.SettingChange.ForTraceFlag(c.TraceFlag, c.ChangeType, c.Scope, c.PreviousStatus, c.NewStatus))),
                traceFlagSnapshots.Select(s => s.CaptureTime).Concat(emptyTraceFlagRuns));
            var events = ConfigChangeAttribution.MergeSameConnectEvents(serverEvents.Concat(databaseEvents).Concat(traceFlagEvents));
            if (events.Count == 0)
                return null;

            var latest = events[0];
            /* The trace read sets the instant the compare's windows meet at, so it is part of the same check. */
            ConfigChangeAttribution.TraceAnchor? anchor = null;
            if ((latest.Families & ConfigChangeAttribution.ChangeFamily.ServerConfig) != 0
                && !await StageDeadline.RunUnownedAsync(context, StageTimeBudget.ConfigChangeCheck, async () =>
                    anchor = await ResolveTraceAnchorAsync(context, latest)))
            {
                return null;
            }
            var anchorTime = ConfigChangeAttribution.AnchorTime(latest, anchor);
            var windows = ConfigChangeAttribution.WindowsFor(anchorTime, context.TimeRangeEnd);

            context.CancellationToken.ThrowIfCancellationRequested();

            // #9879: the compare reads under the pass's token, so an abandoned pass stops it, and on an on-demand pass under the compare's
            // deadline too. The snapshot and trace reads above are not the compare's: an ended compare budget does not stop them, because the
            // card needs them to state the change. A compare the deadline stops, or one not started because it had fired, leaves the card with
            // the change and no verdict, and the pass names it as left out. The scheduled pass waits for the whole compare.
            List<Fact> before = [], after = [];
            WindowCoverage? beforeCoverage = null, afterCoverage = null;
            IReadOnlyDictionary<string, BaselineBucket> dispersion = new Dictionary<string, BaselineBucket>();
            var compared = await StageDeadline.RunAsync(
                context,
                async () => (before, after, beforeCoverage, afterCoverage, dispersion, _, _) = await ComparePeriodsAsync(
                    context.ServerId, context.ServerName,
                    windows.BeforeStart, windows.BeforeEnd,
                    windows.AfterStart, windows.AfterEnd,
                    context.CancellationToken),
                context.ConfigCompareDeadline);
            if (!compared)
                context.ComparesLeftOutForTime.Add(ConfigChangeAttribution.FactKey);

            /* Both coverages null is ComparePeriodsAsync's own catch (collection threw); an empty compare
               over OBSERVED windows is the "nothing moved" answer and is banded like any other. */
            var compare = beforeCoverage is null && afterCoverage is null
                ? null
                : ComparisonBanding.Compare(before, after, dispersion, ConfigChangeAttribution.CoverageCaveatFor(beforeCoverage, afterCoverage));

            var attributionFact = ConfigChangeAttribution.BuildFact(
                context.ServerId, latest, events.Count - 1, windows, compare, beforeCoverage, afterCoverage, anchor,
                compareLeftOutForTime: !compared);

            /* The log reports the CARD's counts, not the compare's raw ones: a pass whose card says "not yet
               comparable" must not log "1 better" for the same row (#4729). Stable stays the compare's. */
            var worse = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaWorse);
            var better = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaBetter);
            var notYetComparable = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaNotYetComparable);

            _logger?.LogInformation(
                "[DarlingAnalysisService] Configuration change attributed for {Server} ({Families}): {Settings} {Verb} {AnchorAt:u} ({AnchorSource}), compare over ±{Hours} h ({AfterHours:0.#} h after so far), {Worse} worse, {Better} better{NotYetComparable}, {Stable} stable{Unavailable}",
                context.ServerName, latest.Families, string.Join(ConfigChangeAttribution.SettingSeparator, latest.Changes.Select(c => c.Name)),
                anchor is null ? "first observed at" : "changed at", anchorTime,
                anchor is null ? "configuration snapshot" : "default trace, msg 15457",
                ConfigChangeAttribution.CompareWindowHours, windows.AfterHoursObserved,
                worse, better, notYetComparable > 0 ? $", {notYetComparable} not yet comparable" : string.Empty, compare?.Stable ?? 0,
                !compared ? " (compare left out for time)" : compare is null ? " (compare unavailable this pass)" : string.Empty);
            return attributionFact;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogWarning(
                "[DarlingAnalysisService] Configuration-change attribution failed for {Server}; the pass continues without the CONFIG_CHANGED card: {Message}",
                context.ServerName, ex.Message);
            return null;
        }
    }

    /// <summary>#12014: one read an on-demand pass started with the pass: whether it ran to its end and, when it did, its answer.</summary>
    private sealed record BesideAnswer<T>(bool Done, T? Answer);

    /// <summary>#12014: the prior weeks' findings read and the mute rules read, started with an on-demand pass, and the source that ends both.</summary>
    private sealed record PassEndReads(
        CancellationTokenSource Cancel, Task<BesideAnswer<PriorOccurrenceRead>> Prior, Task<BesideAnswer<HashSet<string>?>> Mute);

    private static void NameReadLeftOut(AnalysisContext context, string name)
    {
        if (!context.ReadsLeftOutForTime.Contains(name))
            context.ReadsLeftOutForTime.Add(name);
    }

    /// <summary>
    /// #12014: starts the two reads over a context that carries only the server and a token linked to the pass's token and its last
    /// instant, so a read the instant stops is told from one the caller cancelled. Each is recorded on the read timeline from its real
    /// start to its real end.
    /// </summary>
    private PassEndReads StartPassEndReads(AnalysisContext context)
    {
        var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.PassToken, context.PassEndDeadline);
        var own = new AnalysisContext
        {
            ServerId = context.ServerId,
            ServerName = context.ServerName,
            TimeRangeStart = context.TimeRangeStart,
            TimeRangeEnd = context.TimeRangeEnd,
            CancellationToken = cancel.Token
        };
        return new PassEndReads(
            cancel,
            RunBesideAsync(context, "prior occurrences", () => _findingStore.GetPriorOccurrencesAsync(own, context.TimeRangeEnd)),
            RunBesideAsync(context, "mute rules", () => _findingStore.ReadMutedHashesAsync(own)));
    }

    private static async Task<BesideAnswer<T>> RunBesideAsync<T>(AnalysisContext context, string name, Func<Task<T>> read)
    {
        context.ReadTimeline?.Started(ReadTimeline.BesideStage, name);
        var stopped = false;
        try
        {
            return new BesideAnswer<T>(true, await read());
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.PassToken) && context.PassEndDeadline.IsCancellationRequested
                                   && AnalysisShutdown.IsShutdownResidue(ex))
        {
            /* The pass's last instant stopped the read: it is left out, not failed. */
            stopped = true;
            return new BesideAnswer<T>(false, default);
        }
        finally
        {
            context.ReadTimeline?.Finished(ReadTimeline.BesideStage, name, stopped);
        }
    }

    /// <summary>
    /// #12014: ends the reads <see cref="StartPassEndReads"/> started when the pass leaves: cancels their token, waits for both and
    /// disposes the source. It never throws, so the pass's own exception or answer is the one that leaves the method.
    /// </summary>
    private static async Task EndPassEndReadsAsync(PassEndReads reads)
    {
        try
        {
            reads.Cancel.Cancel();
        }
        catch (Exception)
        {
            /* A callback registered on the token threw as it signalled. The token is signalled all the same. */
        }

        try
        {
            await Task.WhenAll(reads.Prior, reads.Mute);
        }
        catch (Exception)
        {
            /* Nothing an ended read throws reaches the pass. */
        }
        finally
        {
            reads.Cancel.Dispose();
        }
    }

    /// <summary>
    /// #11734: an on-demand pass starts the attribution's work beside its fact pass, over a context that carries only what the
    /// attribution reads: server, window, a token linked to the pass's, and the pass's two instants. The instants are on the pass's clock,
    /// so starting earlier changes no budget. The context's left-out lists are merged into the pass's where the card is appended. The pass
    /// cancels the work on every exit before that append.
    /// </summary>
    private (Task<Fact?> Work, CancellationTokenSource Cancel, AnalysisContext Own) StartAttributionBesideFacts(AnalysisContext context)
    {
        var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.PassToken);
        var own = new AnalysisContext
        {
            ServerId = context.ServerId,
            ServerName = context.ServerName,
            TimeRangeStart = context.TimeRangeStart,
            TimeRangeEnd = context.TimeRangeEnd,
            CancellationToken = cancel.Token,
            ConfigCompareDeadline = context.ConfigCompareDeadline,
            ConfigCompareBudget = context.ConfigCompareBudget,
            PassEndDeadline = context.PassEndDeadline,
            PassEndBudget = context.PassEndBudget
        };
        return (BuildConfigChangeFactAsync(own), cancel, own);
    }

    /// <summary>
    /// Ends the attribution <see cref="StartAttributionBesideFacts"/> started when the pass leaves before it appends the card: cancels its
    /// token, waits for the work, disposes the source, and never throws. The pass is ending, so what the ended work throws is not the
    /// pass's answer and the pass's own exception, if any, is the one that leaves the method.
    /// </summary>
    private static async Task EndAttributionBesideFactsAsync((Task<Fact?> Work, CancellationTokenSource Cancel, AnalysisContext Own) beside)
    {
        try
        {
            beside.Cancel.Cancel();
        }
        catch (Exception)
        {
            /* A callback registered on the token threw as it signalled. The token is signalled all the same, and the wait below still ends the work. */
        }

        try
        {
            await beside.Work;
        }
        catch (Exception)
        {
            /* Nothing the ended attribution throws reaches the pass. */
        }
        finally
        {
            beside.Cancel.Dispose();
        }
    }

    /// <summary>
    /// The database family's half of step 2.5's snapshot read (slice two): <see cref="DatabaseConfigSnapshotsForAttributionSql"/> into the
    /// diff's wide record, the option columns read positionally after <c>capture_time</c> and <c>database_name</c> as
    /// <c>DarlingConfigHistoryReader.GetDatabaseConfigSnapshotsAsync</c> does. A NULL column is a null value the diff compares ordinally,
    /// so a column that appeared or emptied is a change. No catch of its own: a fault costs the pass the whole card, because a card that
    /// silently dropped one family would read as "nothing changed there".
    /// </summary>
    private async Task<List<ConfigChangeDiff.DatabaseConfigSnapshot>> ReadDatabaseConfigSnapshotsAsync(AnalysisContext context)
    {
        var rows = new List<ConfigChangeDiff.DatabaseConfigSnapshot>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);
        using var cmd = new NpgsqlCommand(DatabaseConfigSnapshotsForAttributionSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeStart, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var values = new string?[ConfigChangeDiff.DatabaseConfigChangeSettingNames.Count];
            for (var i = 0; i < values.Length; i++)
            {
                var ordinal = i + 2; /* capture_time, database_name precede the settings */
                values[i] = reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
            }

            rows.Add(new ConfigChangeDiff.DatabaseConfigSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                values));
        }

        return rows;
    }

    /// <summary>The times of the successful trace_flags runs that stored no row (#5633 item 19), through
    /// <see cref="EmptyTraceFlagRunsForAttributionSql"/>. No catch of its own, for the reason <see cref="ReadDatabaseConfigSnapshotsAsync"/> states.</summary>
    private Task<List<DateTime>> ReadEmptyTraceFlagRunsAsync(AnalysisContext context) =>
        ReadEmptyRunTimesAsync(EmptyTraceFlagRunsForAttributionSql, context);

    /// <summary>The times of the successful server_config checks that stored nothing because no value changed (#11030), through
    /// <see cref="EmptyServerConfigRunsForAttributionSql"/>. No catch of its own, for the same reason.</summary>
    private Task<List<DateTime>> ReadEmptyServerConfigRunsAsync(AnalysisContext context) =>
        ReadEmptyRunTimesAsync(EmptyServerConfigRunsForAttributionSql, context);

    private async Task<List<DateTime>> ReadEmptyRunTimesAsync(string sql, AnalysisContext context)
    {
        var times = new List<DateTime>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);
        using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeStart, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            times.Add(reader.GetDateTime(0));
        }

        return times;
    }

    /// <summary>
    /// The trace-flag family's half of step 2.5's snapshot read (slice two): <see cref="TraceFlagSnapshotsForAttributionSql"/> into the
    /// diff's per-flag record, as <c>DarlingConfigHistoryReader.GetTraceFlagSnapshotsAsync</c> does. No catch of its own, for the reason
    /// <see cref="ReadDatabaseConfigSnapshotsAsync"/> states.
    /// </summary>
    private async Task<List<ConfigChangeDiff.TraceFlagSnapshot>> ReadTraceFlagSnapshotsAsync(AnalysisContext context)
    {
        var rows = new List<ConfigChangeDiff.TraceFlagSnapshot>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);
        using var cmd = new NpgsqlCommand(TraceFlagSnapshotsForAttributionSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeStart, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new ConfigChangeDiff.TraceFlagSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetBoolean(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4)));
        }

        return rows;
    }

    /// <summary>
    /// The trace half of step 2.5 (#3740): the stored sp_configure lines in the span between the two config captures of
    /// <paramref name="change"/>, joined to its settings by <see cref="ConfigChangeAttribution.ResolveServerConfigTraceAnchor"/>. Null, the
    /// observation anchor, when no line matches (trace off, Azure SQL Database, the row aged out, a non-English message) and when the read
    /// faults: the anchor improves a card that is true without it, so a fault is a Warning and costs only the anchor. Shutdown residue
    /// still propagates (#2299). Bounds are naive timestamps like the snapshot read's.
    /// </summary>
    private async Task<ConfigChangeAttribution.TraceAnchor?> ResolveTraceAnchorAsync(
        AnalysisContext context, ConfigChangeAttribution.ChangeEvent change)
    {
        try
        {
            var windowStart = DateTime.SpecifyKind(change.PreviousCaptureTime, DateTimeKind.Unspecified);
            var windowEnd = DateTime.SpecifyKind(change.ChangeTime, DateTimeKind.Unspecified);
            var rows = new List<(DateTime? EventTimeLocal, string? TextData)>();
            ServerClock? clock = null;
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);
            using var cmd = new NpgsqlCommand(ReconfigureTraceLinesForAttributionSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(windowStart);
            cmd.Parameters.AddWithValue(windowEnd);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* Every row carries the same newest-snapshot zone and offset (a one-row CTE), so the clock is built once. */
                clock ??= ServerLocalTimes.ClockFrom(
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(2) ? null : reader.GetInt32(2));
                rows.Add((
                    reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1)));
            }

            /* #4821: the exact ($2, $3] window on each line's own converted time; the SQL window was only a pre-filter. */
            var lines = clock is null
                ? new List<ConfigChangeAttribution.TraceLine>()
                : ServerLocalTimes.TraceLinesInWindow(rows, clock, windowStart, windowEnd);

            return ConfigChangeAttribution.ResolveServerConfigTraceAnchor(change, lines);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogWarning(
                "[DarlingAnalysisService] Default-trace anchor lookup failed for {Server}; the CONFIG_CHANGED card keeps its observation anchor: {Message}",
                context.ServerName, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// The registry read behind <see cref="ResolveEngineAsync"/>: the server's engine kind token, stamped on every connect (#2530). The
    /// same column the MCP capability helper reads for its <c>not_collected</c> envelopes, so the pass and the reads that explain its
    /// NULLs answer the engine question from one fact.
    /// </summary>
    public const string ServerEngineKindSql = @"
SELECT engine_kind
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// Which engine set analyzes <paramref name="serverId"/>, decided from the registry on EVERY call (#3542).
    ///
    /// <para><b>Mapping.</b> <see cref="MonitoredEngineKind.IsPostgres"/> selects the PostgreSQL-target set. Anything else selects the
    /// SQL Server set, including a NULL, an unknown token and a server with no registry row. A NULL kind is a row no connect has stamped
    /// and "makes no claim" (#2530), so an unstamped PostgreSQL row lands on the data-span message, which names the missing stamp, until
    /// its next connect.</para>
    ///
    /// <para><b>No cache.</b> <c>engine_kind</c> is written on both connect arms so a re-pointed registration corrects it, and a cached
    /// answer would keep analyzing the old engine's tables. One primary-key read per pass is cheaper than the first fact read.</para>
    ///
    /// <para><b>No catch.</b> A registry that cannot answer is a store that cannot answer anything, and the caller's catch classifies it.
    /// Catching and defaulting to SQL Server would run a SQL Server pass against a PostgreSQL target on a transient fault and persist its
    /// "0 hours" verdict.</para>
    /// </summary>
    internal async Task<(AnalysisEngineSet Engine, string? EngineKind)> ResolveEngineAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);

        using var cmd = new NpgsqlCommand(ServerEngineKindSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(serverId);

        /* A missing row and a NULL column both come back as null here (ExecuteScalar returns null for no
           rows and DBNull for a NULL, and DBNull is not a string) — the two cases the mapping treats alike. */
        var kind = await cmd.ExecuteScalarAsync(cancellationToken) as string;
        return (EngineFor(kind), kind);
    }

    /// <summary>The set <see cref="ResolveEngineAsync"/> answers for a token, without a store — the mapping
    /// itself, exposed so the engine-routing pins can assert it on every token in <see cref="MonitoredEngineKind"/>.</summary>
    internal AnalysisEngineSet EngineFor(string? engineKind) =>
        MonitoredEngineKind.IsPostgres(engineKind) ? _pgTargetEngine : _sqlServerEngine;

    /// <summary>
    /// True when the window ends before the oldest row the store holds for the server. Retention may have removed those rows or the
    /// server was not monitored yet, so the history gate measures all the history the store holds and the pass goes on to the
    /// empty-window answer, which says which it was.
    /// </summary>
    private async Task<bool> WindowEndsBeforeTheOldestRowAsync(string? engineKind, AnalysisContext context, Task<RetentionBoundary?>? startedRead = null)
        => await (startedRead ?? ReadRetentionBoundaryAsync(CoverageTableFor(engineKind), context.ServerId, context.CancellationToken)) is { } boundary
           && context.TimeRangeEnd < boundary.OldestRowUtc;

    /// <summary>
    /// #11356: how far back from the window's end the gate's first read looks: the minimum plus one chunk interval, whatever the
    /// window's length. The range is fixed because the unbounded fallback keeps every answer exact when it falls short, and because a
    /// cold backend loads each chunk's catalog the plan names: a range that grew with the window made a long call's gate plan every
    /// chunk of the window.
    /// </summary>
    internal static TimeSpan HistoryGateRange(double minimumDataHours) =>
        TimeSpan.FromHours(minimumDataHours) + TimeSpan.FromDays(TimescaleSupport.ChunkIntervalDays);

    /// <summary>
    /// #11356: the history gate's read. The span is first measured over <see cref="HistoryGateRange"/> ending at the window's end. A span
    /// inside a range is never larger than the total, so reaching <see cref="MinimumDataHours"/> there is a pass and the unbounded read
    /// never runs. Otherwise the unbounded read measures the exact total for the insufficient-data answer. <c>Exact</c> is false only for
    /// a pass the range decided: the hours are then the span inside the range.
    /// </summary>
    internal async Task<(double Hours, bool Exact)> ReadHistoryGateAsync(AnalysisEngineSet engine, int serverId, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        var range = HistoryGateRange(MinimumDataHours);
        var recent = await GetRecentDataSpanHoursAsync(engine, serverId, windowEndUtc - range, windowEndUtc, cancellationToken);
        if (AnalysisHistoryGate.HasEnoughHistory(recent, MinimumDataHours))
            return (recent, false);

        return (await GetTotalDataSpanHoursAsync(engine, serverId, windowEndUtc, cancellationToken), true);
    }

    /// <summary>
    /// The one-round-trip batch <see cref="GetRecentDataSpanHoursAsync"/> sends (#11568): the plan-mode statement
    /// (<see cref="BoundedProbePlanModeSql"/>) and then the engine's bounded probe over <c>(</c><paramref name="lowerUtc"/><c>, </c><paramref name="windowEndUtc"/><c>]</c>.
    /// </summary>
    internal static NpgsqlBatch BuildBoundedProbeBatch(NpgsqlConnection connection, AnalysisEngineSet engine, int serverId, DateTime lowerUtc, DateTime windowEndUtc)
    {
        var batch = new NpgsqlBatch(connection) { Timeout = AnalysisCommandTimeoutSeconds };
        batch.BatchCommands.Add(new NpgsqlBatchCommand(BoundedProbePlanModeSql));
        var probe = new NpgsqlBatchCommand(engine.BoundedDataSpanSql);
        probe.Parameters.AddWithValue(serverId);
        probe.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified));
        probe.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(lowerUtc, DateTimeKind.Unspecified));
        batch.BatchCommands.Add(probe);
        return batch;
    }

    /// <summary>
    /// The span of data in <c>(</c><paramref name="lowerUtc"/><c>, </c><paramref name="windowEndUtc"/><c>]</c> (#11356). One round trip
    /// sets the plan mode and runs the bounded statement, so the planner binds both bounds and drops chunks outside them. A failed probe
    /// reads as 0 and the caller goes on to the unbounded read, except on shutdown (#2299).
    /// </summary>
    private async Task<double> GetRecentDataSpanHoursAsync(AnalysisEngineSet engine, int serverId, DateTime lowerUtc, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);

            await using var batch = BuildBoundedProbeBatch(connection, engine, serverId, lowerUtc, windowEndUtc);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
            /* The reader starts on the plan-mode statement's one row: step past it to the probe's result. */
            if (!await reader.NextResultAsync(cancellationToken))
                return 0;

            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
                return 0;

            return Convert.ToDouble(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            return 0;
        }
    }

    /// <summary>
    /// The total span of data collected for a server up to <paramref name="windowEndUtc"/>, measured on the resolved engine's own series
    /// (<see cref="AnalysisEngineSet.DataSpanSql"/>). It answers "monitored long enough?", separate from the analysis window.
    /// </summary>
    private async Task<double> GetTotalDataSpanHoursAsync(AnalysisEngineSet engine, int serverId, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);

            using var cmd = new NpgsqlCommand(engine.DataSpanSql, connection) { CommandTimeout = AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified));

            var result = await cmd.ExecuteScalarAsync(cancellationToken);
            if (result == null || result is DBNull)
                return 0;

            return Convert.ToDouble(result);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            /* Probe failure reads as "no data yet" — EXCEPT shutdown residue, which must not be
               allowed to masquerade as a 0-hour history (#2299): it propagates to the pass's
               shutdown catch instead of producing a bogus insufficient-data skip. */
            return 0;
        }
    }
}

/// <summary>
/// Event args for when an analysis run completes.
/// </summary>
public class AnalysisCompletedEventArgs : EventArgs
{
    public int ServerId { get; set; }
    public string ServerName { get; set; } = string.Empty;
    public List<AnalysisFinding> Findings { get; set; } = [];
    public DateTime AnalysisTime { get; set; }
}
