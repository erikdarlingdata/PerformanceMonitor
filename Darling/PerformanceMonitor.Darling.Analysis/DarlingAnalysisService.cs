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
/// Orchestrates the full analysis pipeline: collect → score → traverse → persist.
/// Can be run on-demand or on a timer. Each run analyzes a single server's data
/// for a given time window and persists the findings.
///
/// <para>
/// Port of Lite's AnalysisService (Phase-5 analysis slice AN3) over the PG pieces — Lite's
/// pipeline ORDER (24h-data-span gate → CollectFacts → DetectAnomalies → ScoreAll →
/// BuildStories → PopulateStoryText → ClusterIntoIncidents + StampClusters → persist →
/// enrich) with the DASHBOARD twin's richer SAVE phase adopted (recommendations rebuild
/// D2/P2): mute-filter WITHOUT inserting → enrich the survivors → build + attach each
/// finding's RemediationAction from the drill-down → insert with
/// <c>remediation_action_json</c> persisted. The V4 schema carries that column and
/// <see cref="PgFindingStore"/> implements the two-phase surface precisely for this.
/// </para>
///
/// <para>
/// Clock semantics are LITE's, not the Dashboard's: the analysis window is built from host
/// UTC and the context times are used as-is (no server-clock probe, no offset math) because
/// Darling's collectors stamp <c>collection_time</c> with the service host's
/// <c>DateTime.UtcNow</c> exactly like Lite's — the windowed reads and the collected rows
/// share one clock already. <c>ServerUtcOffset</c> stays <see cref="TimeSpan.Zero"/>, which
/// <see cref="PgFindingStore.FilterMutedFindingsAsync"/> treats as an identity conversion.
/// </para>
///
/// <para>
/// /* PG port deviations from the twins, the PgFactCollector conventions: the DuckDB
/// initializer / SQL connection string becomes an <see cref="NpgsqlDataSource"/>; Lite's
/// static AppLogger / Dashboard's static Logger become an injected optional
/// <see cref="ILogger"/>; the data-span SQL moves to a <c>public const</c> for the ungated
/// dialect pins (text is Lite's verbatim — <c>EXTRACT(EPOCH FROM ...)</c> is shared-dialect
/// and runs unchanged on Postgres, reading the raw <c>wait_stats</c> table for a SQL Server target
/// with Lite's multi-server <c>server_id = $1</c> filter, which the single-server Dashboard twin
/// drops). Dashboard's <c>GetServerClockAsync</c>/<c>GetServerLocalNowAsync</c> are
/// deliberately NOT ported — they exist only for its server-local collection clock. */
/// </para>
///
/// <para>
/// <b>Two engines, one pipeline (#3542).</b> Since the PostgreSQL-target analysis engine landed, this
/// service holds TWO component sets — <see cref="AnalysisEngineSet"/>: the SQL Server one (the five
/// objects above, unchanged) and the PostgreSQL-target one (<see cref="PgTargetFactCollector"/>,
/// <see cref="PgTargetAnomalyDetector"/>, <see cref="PgTargetRelationshipGraph"/>,
/// <see cref="PgTargetDrillDownCollector"/>, <see cref="PgTargetBaselineProvider"/>, and a data-span
/// gate over <c>pg_database_stats</c>) — and picks one PER CALL by reading the registry's
/// <c>servers.engine_kind</c> for the server being analyzed (<see cref="ResolveEngineAsync"/>). Per call,
/// not per constructor, because two of this class's three construction sites are process-wide singletons
/// shared by every server (the MCP host and the web endpoints), and the MCP tools resolve a server by
/// NAME and never see an engine; only the worker constructs a fresh service per pass and could have
/// passed one. The pipeline body below is engine-blind by construction — gate, collect, detect, score,
/// story, cluster, reconcile, mute-filter, enrich, persist, notify run once, on whichever set was
/// resolved — so a PostgreSQL finding persists, mutes, recurs and notifies through exactly the code a
/// SQL Server finding does (design decision D4, realised at the call rather than the constructor).
/// </para>
/// </summary>
public sealed class DarlingAnalysisService
{
    /// <summary>
    /// One engine's worth of analysis components (#3542): the fact collector, the anomaly detector, the
    /// inference engine over that engine's relationship graph, the drill-down, the baseline provider the
    /// comparison banding reads dispersion from, and the SQL that measures the server's total collected
    /// history for the data-span gate. Two instances live for the life of the service; the pipeline body
    /// never names a concrete type.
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
    /// The deadline every command in the analysis pass runs under (#2871), and the reason it is a
    /// number rather than an inheritance.
    ///
    /// <para><b>Why not the default.</b> An <see cref="NpgsqlCommand"/> with no
    /// <c>CommandTimeout</c> inherits Npgsql's undocumented 30 s, which nobody chose. #2810 found
    /// that in <see cref="PgFactCollector"/>; the rest of the pass had it too. On the dogfood box
    /// the <c>io_latency</c> baseline failed nineteen times over two days and EVERY sample landed
    /// between 30.1 s and 31.4 s — a fixed wall, not a variable-duration fault, and not the 15 s
    /// connection timeout. The same read completes in ~1.6 s normally (measured against the live
    /// store on the three busiest servers), so it only crosses the ceiling when the store stalls,
    /// which is why it looked intermittent. #2820 had already made that query 5.6x faster and #2826
    /// had made the failure visible; neither touched what it was failing against.</para>
    ///
    /// <para><b>Lower bound.</b> The failure record is RIGHT-CENSORED — every run was killed at
    /// 30 s, so nothing says whether it wanted 35 s or 300 s. 60 s is therefore chosen as twice
    /// what it had rather than as a fitted value: it doubles the headroom without claiming a number
    /// the data does not contain, and clears the measured ~1.6 s steady state by a wide margin.</para>
    ///
    /// <para><b>Upper bound, which is the one that binds.</b> The whole pass gets 120 s
    /// (<c>DarlingWorker.s_analysisTimeout</c>), and the fact collector's thirty-one reads, up to
    /// eleven baseline computations per server, the anomaly detector and the drill-down all share
    /// it. A per-command deadline at or near 120 s would let ONE stalled read consume the pass and
    /// cost the server every other fact — strictly worse than today's failure, which loses one
    /// metric. At half the budget a stalled command still leaves half the pass for everything
    /// else. It matches <c>PgFactCollector.FactCommandTimeoutSeconds</c> deliberately: two numbers
    /// in one budget would have to be reasoned about together every time either moved.</para>
    ///
    /// <para>A generous ceiling is inert on a query that returns in milliseconds, so applying it
    /// uniformly costs nothing and removes the trap. When a store genuinely outgrows it the read
    /// starts warning (#2826) instead of failing silently — that is the signal to look at the
    /// window being scanned, not at this constant.</para>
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

    /// <summary>
    /// Minimum hours of collected data required before analysis will run.
    /// Short collection windows distort fraction-of-period calculations —
    /// 5 seconds of THREADPOOL looks alarming in a 16-minute window.
    /// 24 hours has been validated empirically as sufficient.
    /// </summary>
    internal double MinimumDataHours { get; set; } = AnalysisHistoryGate.MinimumDataHours;

    /// <summary>
    /// A test seam (#11734): runs where a config-change attribution begins, before its first read and inside its own catch, with the
    /// attribution's token, so a test sees where in the pass the attribution starts, can hold it, and can make it fault. Null in production.
    /// </summary>
    internal Func<CancellationToken, Task>? ConfigChangeAttributionStartedForTests { get; set; }

    /// <summary>
    /// Raised after each analysis run completes, providing the findings — the twins' UI
    /// hook, kept so the surface stays twin-shaped (the worker awaits AnalyzeAsync's return
    /// directly, like Lite's scheduler does).
    /// </summary>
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
    /// Set after AnalyzeAsync when the server PASSED the data-span gate but the collector observed NONE
    /// of the analysis window (#3524, #3538 A2): the coverage witness found no collection interval inside
    /// it. Null otherwise. The gate measures TOTAL history, so a server whose collection died still sails
    /// through it and lands on an unobserved window — which is a dead collector or an unreachable target,
    /// not a healthy server. Callers must not render an empty findings list as an all-clear while this is
    /// set; nothing was measured.
    ///
    /// <para>#3653: this is the UNOBSERVED-window message and nothing else. An observed window over which
    /// the collector emitted no fact leaves it null and runs the pass — that is a measurement with nothing
    /// in it, and <see cref="LastWindowCoverage"/> says how much of the window the all-clear rests on.</para>
    /// </summary>
    public string? WindowEmptyMessage { get; private set; }

    /// <summary>
    /// True when <see cref="WindowEmptyMessage"/> says retention removed the window (#8910) rather than that collection may
    /// have missed it. The MCP tools read it to drop their pointer at collection health, which is green for that window.
    /// </summary>
    public bool WindowEmptyRemovedByRetention { get; private set; }

    /// <summary>
    /// How much of the last pass's window the collector actually observed (#3538 A2), stamped by the
    /// fact collector and carried out here the way <see cref="WindowEmptyMessage"/> is, because the
    /// findings list cannot say it: a pass over a window with a three-hour hole returns the SAME shape as
    /// a pass over a fully collected one, and only this tells the caller that the rates were divided by
    /// one hour rather than four and that the caveat is owed. Null when the pass never reached
    /// collection (the data-span gate, or a fault before it).
    /// </summary>
    public WindowCoverage? LastWindowCoverage { get; private set; }

    /// <summary>
    /// The raw tables whose rows start after the last pass's window (#11406), with the hours they cover. Empty when none does. The reply names the
    /// query families behind each beside the coverage text, because the wait coverage cannot say it.
    /// </summary>
    public IReadOnlyList<RawDataClip> LastRawDataClips { get; private set; } = [];

    /// <summary>
    /// The fact families whose read FAILED in the last pass (#3691), carried out the way
    /// <see cref="LastWindowCoverage"/> is and for the same reason: the findings list cannot say it. A pass
    /// in which every family failed returns the same empty list as a quiet server, and until now the tools
    /// rendered it as the <c>empty</c> all-clear. Empty on a clean pass and on a pass that never reached
    /// collection; <see cref="LastCollectionFamilyCount"/> is the total the count is stated against.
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
    /// How many facts the last pass handed to the scorer — the collector's plus the anomaly detector's
    /// (#3691) — and how many of those came out with a non-zero severity. Both null when the pass never
    /// reached scoring (the data-span gate, the unobserved window, a fault). They exist so an <c>empty</c>
    /// envelope can say which kind of nothing it is: "facts were scored and none fired" (both &gt; 0),
    /// "facts were read and none graded above zero" (count &gt; 0, scored 0), or "no fact was emitted"
    /// (count 0) — which, beside <see cref="LastCollectionFailures"/>, is the difference between a quiet
    /// server and a blind pass.
    /// </summary>
    public int? LastFactCount { get; private set; }

    /// <summary>See <see cref="LastFactCount"/>: of those facts, how many scored above zero.</summary>
    public int? LastFactsScored { get; private set; }

    /// <summary>
    /// #5558: the one-sentence note naming how many databases the last pass left to the primary replica because this
    /// node holds only a secondary copy of them in an availability group, or null when none were skipped (and when
    /// the pass never reached the set). Carried out like <see cref="LastWindowCoverage"/>, because a short or empty
    /// findings list cannot say it: without the note, "nothing found" reads as a clean bill of health for databases
    /// the pass never looked at.
    /// </summary>
    public string? LastSecondaryReplicaNote { get; private set; }

    /// <summary>The families the last pass left out because its time budget ended before their read did (#9879), in
    /// family order. Empty for a pass with no budget (the scheduled pass) and for one whose reads all finished.</summary>
    public IReadOnlyList<string> LastFamiliesLeftOutForTime { get; private set; } = [];

    /// <summary>The budget the last pass gave its family reads (#9879), null when it had none.</summary>
    public TimeSpan? LastFamilyBudget { get; private set; }

    /// <summary>
    /// #11356: when each family and each anomaly detector of the last on-demand pass started and how long it took, counted from
    /// the start of the call. Null after a scheduled pass, which keeps none. The reply reads it for the <c>started</c> of each
    /// left-out entry.
    /// </summary>
    public ReadTimeline? LastReadTimeline { get; private set; }

    /// <summary>
    /// The time an on-demand pass gives its family reads (#9879), from the start of the pass. Null runs them
    /// without one. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandFamilyBudget { get; set; } = FamilyTimeBudget.OnDemand;

    /// <summary>
    /// #10096 test seam: the family budget of a facts read and of an on-demand comparison also ends when this token
    /// does, so a test ends the budget at an instant it chooses, once the reads it wants finished have finished and the
    /// one it holds has started, with no clock in it. The default never ends one, and a read with no budget ignores it.
    /// </summary>
    internal CancellationToken OnDemandFamilyBudgetEndsWith { get; set; }

    /// <summary>
    /// What the last pass left out because its anomaly detector budget, its configuration change compare budget, its
    /// drill-down budget or its last instant ended (#9879). Every list is empty for a pass with no budget (the scheduled
    /// pass) and for one whose detectors, compare, drill-downs and unowned reads all finished.
    /// </summary>
    public StageTimeCuts LastStageCuts { get; private set; } = StageTimeCuts.None;

    /// <summary>
    /// Whether the last pass left anything out for time, in any of its budgeted stages (#9879,
    /// <see cref="AnalysisContext.LeftOutForTime"/>). Such a pass stored no findings, and the reply says so. False for a
    /// pass with no budget (the scheduled pass) and for one that finished everything.
    /// </summary>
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
    /// The time an on-demand pass has, from its start, for the reads no stage owns (#9879): its opening reads, the
    /// configuration snapshots, the prior weeks' findings and the mute rules. It is the last instant of the pass, after
    /// every stage's. Null runs each of them to its end. The scheduled pass never has one, whatever this holds.
    /// </summary>
    public TimeSpan? OnDemandPassEndBudget { get; set; } = StageTimeBudget.OnDemandPassEnd;

    /// <summary>
    /// How the last pass ended EARLY, or null when it ran through (#2430). Set inside the pass's own
    /// catch, so <see cref="AnalysisAbandonKind.None"/> here means a genuine fault: the pass reached the
    /// catch and the classifier said it was not an abandonment.
    ///
    /// <para>Carried out to the caller because the caller cannot re-derive it. "No findings and the
    /// budget token has fired" is true of a fault as well as of a timeout, and inferring a timeout from
    /// it buries the fault's ERROR under a Warning that says the pass merely ran out of time. The pass
    /// has already classified this once and logged the one line for it; this is how the scheduler reads
    /// that answer instead of guessing at a second one.</para>
    /// </summary>
    public AnalysisAbandonKind? EndedEarlyAs { get; private set; }

    /// <summary>
    /// The databases monitored as their own targets, when this pass is for an Azure SQL Database master
    /// target; the host fills it once per pass. Copied onto every <see cref="AnalysisContext"/> this
    /// instance builds, so the blocking and deadlock facts and spikes skip those databases. Null or empty
    /// changes nothing.
    /// </summary>
    public IReadOnlyList<string>? SeparatelyMonitoredDatabases { get; set; }

    /// <summary>
    /// Resolves the list per call, by server id, for hosts that keep one service for many servers (the web host)
    /// or build one per MCP call. Used only when <see cref="SeparatelyMonitoredDatabases"/> is unset, so an
    /// explicit list always wins and the shared instance carries no per-server state.
    /// </summary>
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

    /// <summary>
    /// #5558: the databases this node holds only as a secondary Availability Group copy, as of the pass's window end,
    /// so the replicated facts skip them. Every context this service builds goes through here. Fails open: any unknown
    /// returns an empty set.
    /// </summary>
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
    /// <param name="baselineCache">#3941: the process's shared baseline tier. The worker builds a fresh service per pass
    /// (see <see cref="IsAnalyzing"/>), so without it every pass recomputed every 30-day baseline and the MCP and web
    /// hosts paid for them again; with it, all of them share one compute per series per analysis hour. Null keeps each
    /// provider's cache private to this instance, as before.</param>
    /// <param name="analyzerConfig">#4535: the plan analyzer's per-rule config (darling.json's
    /// optional "analyzer" section), forwarded to the fact and drill-down collectors' plan-analysis
    /// calls. Null (the default) is <see cref="PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default"/>
    /// — today's behavior, byte-for-byte.</param>
    /// <param name="sqlServerCollectorWrapper">#9149 test seam: wraps the SQL Server set's fact collector so a test can watch the
    /// context a pass hands it (how many family reads it lets run at once). Null (every production caller) keeps the collector as is.</param>
    /// <param name="sqlServerDetectorWrapper">#9879 test seam: wraps the SQL Server set's anomaly detector so a test can watch when a
    /// pass starts it. Null (every production caller) keeps the detector as is.</param>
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
    /// Runs the full analysis pipeline for a server.
    /// Default time range is the last 4 hours. Host-UTC window (Lite's clock semantics —
    /// Darling's collectors stamp rows with the service host's UTC clock).
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> moves the END of that window off "now" while
    /// <paramref name="hoursBack"/> stays its LENGTH, so an incident can be analyzed where it happened.
    /// Null — every caller but the anchored MCP tool — is the pre-#2506 behaviour exactly. Anchoring
    /// reaches the whole pipeline through the context, including the anomaly detector's hour-of-day ×
    /// day-of-week baseline, which is keyed off the window rather than off the clock; that is what makes
    /// the answer for a past window the same KIND of answer, and not merely a differently-filtered one.
    /// An anchored pass does not persist — see <see cref="AnalysisContext.PersistFindings"/>.</para>
    /// <para><b><c>persistCollectionCaveats</c> (#5633 item 13).</b> True only for the SCHEDULED pass (the worker, as
    /// the service role): <c>collect.analysis_collection_caveats</c> is that pass's state, so it is the only caller
    /// that writes it. Every on-demand pass (the MCP <c>analyze_server</c> tool, anchored or not) leaves it false:
    /// it still computes its caveats for its own response and the in-process ledger, and the <c>mcp</c> role holds
    /// no write on the table. Defaults to false so a new on-demand caller cannot write it by forgetting a flag.</para>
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

        /* #9879: an on-demand pass gives its family reads a stated time, counted from here so the reads ahead of the
           family stage come out of it too. The scheduled pass (the one caller that persists caveats) has no budget, so it
           always stores a whole batch, and a pass that leaves a family out stores none: the stored findings a reply points
           to are the last whole pass's. A budget of zero or less has ended before
           the pass starts, so it is fired here and now, not left to a timer that fires a moment later. */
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

            /* #2430. The fifth argument is what keeps the abandon classification truthful once
               cancellationToken is a BUDGET rather than the stopping token. Defaulting it to None is
               deliberate rather than lazy: an on-demand caller (the MCP analyze_server tool, the
               Viewer) has no service stop to distinguish, so its cancellations are timeouts and
               should read as timeouts. The scheduled worker is the one caller that has both, and it
               is the only one that passes both. */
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
    /// The pass. <paramref name="applyScopeReads"/> is the on-demand pass's scope reads, started before the pass and still running
    /// (#11989): it waits for them and puts their answers on the context. It runs on every exit, after the engine and history
    /// gate step and before anything reads the scope, so no started read outlives the pass. Null when the context already holds them.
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

                /* #3542: an UNSTAMPED registry row took the SQL Server set above (a NULL makes no claim,
                   #2530). For a SQL Server target that is today's answer exactly; for a PostgreSQL target
                   whose connect has not yet recorded engine_kind it is the wrong series, and "0 hours"
                   would read as "still collecting" forever. So the message names the missing fact instead
                   of guessing from the data — the stamp arrives on the next successful connect and the
                   next pass measures the right series without anyone doing anything. Stamped rows get the
                   sentence above, byte for byte. */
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

            /* #2299: abandon BETWEEN the expensive store stages when the host is stopping. The
               fact collector's per-query catches are deliberately silent, so a stop mid-collect
               cannot unwind from inside it — these boundary checks are what turn the token into
               an exit. The post-enrichment tail (action build + insert) carries no check: by
               then the expensive work is done, and finishing preserves it when the store is
               still up, while a store already gone classifies quietly. */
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

            /* #3691 lane 45: the same two facts into the PROCESS-WIDE ledger, because the two properties
               above are on THIS INSTANCE and the worker builds a fresh analysis service for every scheduled
               pass — so on a production install, where every pass is scheduled, the singleton the MCP tools
               were injected with is permanently empty and a scheduled pass's caveats reached nothing but the
               log line below. Recorded on EVERY pass, clean ones included: a clean pass is the only evidence
               that a family recovered. Failure-free by construction (a bounded in-memory ring), so it needs
               no isolation wrap of its own. */
            /* #11347: only the reads that did not complete. A caveat on what an answered read counted is not a family the pass lacks. */
            var unreadReads = context.CollectionFailures.Where(f => f.IsUnread).ToList();
            CollectionCaveatLedger.Shared.Record(
                context.ServerId, context.ServerName, DateTime.UtcNow,
                unreadReads, context.CollectionFamilyCount);

            /* #3691 part a1: the store side, so a separate Viewer process reading only the store learns what
               only the in-process ledger above knew. Best-effort by construction (ApplyPassAsync never
               throws), and awaited: a store failure is logged once at Warning and never fails or blocks the
               pass, but the pass still finishes writing it before moving on, matching the ledger call above.
               Only the failed families are named; "every other family this server had a row for" is read as
               "read successfully" and cleared — see ApplyPassAsync for why there is no separate read list. */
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
                /* #3524: the span gate above passed on LIFETIME history, so an empty WINDOW here means
                   collection stopped producing rows for it — not that the server is healthy. Say so,
                   instead of returning a bare [] that reads exactly like "analyzed and found nothing".

                   #3538 A2 widens the branch to a window with NO OBSERVED COLLECTION TIME even when some
                   facts exist. The facts that survive an unobserved window are the point-in-time ones
                   (server config, trace flags, hardware) — read from the latest row regardless of
                   window — and scoring those alone would produce a pass whose every windowed rate is
                   absent and whose all-clear (or config-only findings) still reads as "analyzed this
                   window". Nothing was measured over the window; the same envelope says so.

                   #3653: the branch is gated on the coverage witness ALONE. Until then it read
                   `facts.Count == 0 || context.ObservedDurationMs <= 0`, and the first half — the original
                   #3524 test, written before any collector stamped coverage — made an OBSERVED window that
                   happened to produce no fact wear this envelope too: "collection appears to have stopped"
                   over a window the witness proves the collector was up for, rendered `unavailable` by both
                   analyze_server tools with a pointer at collection health, and persisted by the worker as
                   the dead-collector marker the Viewer renders. That case falls through to the branch below.
                   This envelope is now for exactly the case its prose is true of: no collection interval
                   landed inside the window. Every collector stamps the witness before its first windowed
                   read (wait_stats on a SQL Server target, pg_database_stats on a PostgreSQL one, #3665), so
                   "unstamped" is not a third state here — Coverage is null only when collection threw, and
                   that unwinds through the catch below, never through this test. */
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
                /* #3653: the collector OBSERVED the window — the witness found collection intervals inside
                   it — and emitted no fact over it. Nothing rose to a fact: no wait accrued time, no event
                   table has a row in the window, and no point-in-time family had a latest row to read. That
                   is not the dead-collector shape above, and it must not wear its envelope: WindowEmptyMessage
                   stays null, so both analyze_server tools render whatever this pass returns as `empty` with
                   the coverage block rather than `unavailable`, the worker clears the analysis_state marker
                   instead of writing "collection appears broken", and neither Viewer points at collection
                   health for a collector that is up.

                   The pass CONTINUES rather than returning [] here, because "the collector emitted no fact"
                   is a statement about the collector's reads, not the detector's: the anomaly detector reads
                   the store on its own and still gets its say, and whatever survives scoring is the answer.
                   A zero-finding pass out of here is an all-clear AT THE STATED COVERAGE — the coverage block
                   every tool payload carries says which fraction of the window it rests on, and the line
                   below says the same for the scheduled pass, which has no payload to put it in.

                   Partial coverage cannot arrive here. The collector adds the COLLECTION_GAP context fact
                   whenever the observed fraction is under WindowCoverage.PartialThreshold, so zero facts with
                   observed time means coverage at or above the bar; the partial caveat below is therefore
                   unreachable from this branch by construction, not by luck. Information rather than Warning:
                   nothing is wrong with the collector, and a Warning here would be the old lie at a lower
                   volume. */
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

            // 2.5. Config → outcome attribution (#3653 A10, Q2). AFTER scoring, never before: the fact
            // is appended with its Information severity preset (ConfigChangeAttribution.InformationSeverity),
            // because FactScorer.ScoreConfigFact returns 0 for a "config" key it does not know and ScoreAll
            // would zero it out of the working set. SQL Server engine only — the PostgreSQL-target config
            // family is #3691's. Its own try inside: a failed snapshot read or compare costs the pass this
            // one card, never the pass.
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

            // 3.7. Fold each ANOMALY_* story into the REGULAR finding that describes the same symptom
            // (same run, same database) by rewriting its stamped incident id onto that parent's — so
            // the anomaly stops rendering as its own card / its own email. No-parent anomalies stay
            // solo; db-scoped object anomalies never cross databases. Presentation-only: nothing is
            // dropped, only the incident tag is reconciled. The facts ride along (#3704) so a
            // maintenance-family anomaly folded onto a fired RUNNING_JOBS' incident can name the job
            // in its frozen StoryText — the name is on the fact (#3693), not on any story.
            AnomalyIncidentReconciler.Reconcile(stories, facts);
            phases.Mark("graph");

            // 3.8. Label the chains that keep a weekly schedule (#3653 item 3, ruling Q3: LABEL, not discount).
            // One store read of the prior three weeks — every chain that fired in this pass's hour×weekday
            // slot on the target's clock, plus every RUNNING_JOBS card in any slot — then RecurrenceLabeler
            // appends one sentence to the frozen StoryText of each story whose chain fired in this slot for
            // three consecutive weeks ("recurring at this hour"), and one to each story tied to a fired job
            // whose slot MOVED since last week ("maintenance window moved"). Severity is untouched, by ruling.
            // Here — after the fold has finished rewriting StoryText and before the store copies it onto the
            // finding — so the label is on the persisted row every card, e-mail and MCP read renders. The
            // reference instant is the window's end: "now" for a scheduled pass, the anchor for an as-of one,
            // so an exploratory pass is labelled relative to the instant it explores. A read the store could
            // not make labels nothing and costs the pass nothing (PgFindingStore.GetPriorOccurrencesAsync).
            // #9879: on an on-demand pass the read stops at the pass's last instant. A pass that could not finish it labels
            // nothing and names the labels as left out.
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

            // 4. Mute-filter the stories into the surviving findings (the Dashboard twin's D2/P2
            //    reorder) — WITHOUT inserting yet, so enrichment + action-build happen on the
            //    survivors first and the BUILT RemediationAction is persisted on each row. Muted/
            //    absolution findings are dropped here and never enriched.
            //    #9879: on an on-demand pass the read of the mute rules stops at the pass's last instant. A pass that
            //    could not finish it cannot tell which findings are muted, so it shows none and names the read.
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

            // 6. Build + attach each finding's RemediationAction from the now drill-down-
            //    populated finding (D2). The builders REQUIRE finding.DrillDown, which the
            //    store read-back does not return — so the BUILT action is persisted, exactly
            //    the artifact the alert path serializes into ContextJson. Try the always-safe/
            //    db-config force action first, then the destructive entry points (each gates
            //    internally on RootFactKey + drill-down and returns null when N/A); attach the
            //    first non-null.
            foreach (var finding in findings)
            {
                finding.Remediation =
                    FactRemediation.BuildAction(finding)
                    ?? FactRemediation.BuildRcsiAction(finding)
                    ?? FactRemediation.BuildFileAutogrowthAction(finding) // WS3: advisory only (no handler -> no Apply); carried for the read-time copy-paste
                    ?? FactRemediation.BuildMissingIndexAction(finding); // WS4: missing-index CREATE — copy-paste only
            }

            // 7. Insert the survivors in one batched pass, persisting remediation_action_json —
            //    UNLESS the window was anchored at a past instant (#2506), in which case the pass is
            //    exploratory and writes nothing. The findings are still built, enriched and returned in
            //    full; only the row is withheld, because the row would claim to be a current
            //    observation. AnalysisContext.PersistFindings carries the whole argument.
            //    #5812 (L2): a current on-demand pass persists too, and its PLAN_REGRESSION findings may come from a
            //    reused read up to PlanRegressionCandidateCache.RefreshAfter old: the same band as
            //    the scheduled pass's own findings when the next call reads them (see PgFactCollector.PlanRegressionCache).
            //    #9879: a current pass that left anything out for time (a family, an anomaly detector, a configuration
            //    change's compare, a finding's drill-down or a read no stage owns) writes nothing either. Its batch would be the newest, so get_analysis_findings and the
            //    viewer's latest batch would serve findings that are missing, or that have no drill-down and no
            //    remediation, until the next scheduled pass. The stored latest batch stays the last whole pass.
            //    AnalysisContext.StoresFindings is both rules, read here once every stage that can leave something out
            //    has run.
            var storesFindings = context.StoresFindings;
            if (storesFindings)
            {
                await _findingStore.InsertFindingsAsync(findings, context);
            }

            phases.Mark("remediation build and store");
            phases.ReachedFindings = true;
            LastAnalysisTime = DateTime.UtcNow;

            // 8. Notify listeners — the returned/enriched findings (now action-bearing) also
            //    flow back to the caller (the worker), which routes them to the shared
            //    AnalysisNotificationService. Gated with the insert for the same reason and not a
            //    weaker one: this event is how findings reach notification, and an alert about last
            //    Tuesday delivered today is the persistence problem with a shorter fuse. A pass that left
            //    something out for time (#9879) raises none either: the event would announce a batch the
            //    store does not hold.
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
            /* #2299: the ONE line an abandonment is allowed to cost. The component catches let the
               residue propagate instead of logging it per-metric, so seven ERRORs collapse to a single
               line here — and it states the loss honestly: whatever this pass would have written is
               gone, and the next scheduled pass recomputes it from the store.

               #2430 split that line in two, because the pass token now fires for two very different
               reasons and only one of them is fine. Getting this wrong is the reason the Lite fix could
               not simply be ported: arm the token with a budget while the classifier still asks "are we
               stopping?", and every ordinary overrun on a healthy service reports itself at Information
               as a clean stop — a wrong answer wearing a calm one's clothes, on exactly the signal
               someone would use to decide the budget needs raising.

               Classified ONCE, in the catch body rather than across two exception filters, because the
               three outcomes are one decision and splitting it would mean evaluating it twice and
               letting the halves drift. */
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

    /// <summary>
    /// #11356: one Information line when the family or the detector stage of an on-demand pass ran past its budget, naming each
    /// family and detector with when it started and how long it took, so a slow family can be told from one that never had a
    /// slot. A pass that fit, and a scheduled pass, which keeps no timeline, log nothing.
    /// </summary>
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
    /// Runs the collect + detect + score pipeline without graph traversal.
    /// Returns raw scored facts with amplifier details for direct inspection, together with the
    /// window's observed coverage (#3538 A2) — returned rather than parked on a property because this
    /// path has no <see cref="IsAnalyzing"/> guard and two on-demand callers can overlap; a shared
    /// property would let one read the other's window. Coverage is null only when collection threw.
    /// The third element (#3691) is the same context's collection failures and family total, for the
    /// callers' <c>collection_caveats</c> — returned for the same overlap reason, and populated even when
    /// collection threw, so a read that recorded failures before the throw still reports them.
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> anchors the END of the window; null is "now", which is
    /// every caller but the anchored MCP tool. Nothing here persists, so the anchor carries no
    /// write-side question — this is a read that happens to score what it read.</para>
    ///
    /// <para>#3691: the anomaly detector runs here too, over the same context, between collection and
    /// scoring — the order the full pass uses. Until then this read was collector + scorer only, so the
    /// fact set <c>get_analysis_facts</c> sold as "every observation the engine sees" never held an
    /// <c>ANOMALY_*</c> fact, and the gate metadata the detector stamps (deviation_sigma, fire_threshold,
    /// sample_count, baseline_confidence, threshold_lineage) was reachable only through a finding that
    /// had already survived the severity floor; an anomaly that fired and scored under 0.5 was invisible
    /// everywhere. The cost is the detector's baseline reads (one per baselined metric) on top of the
    /// collector's, which is what the full pass already pays for the same answer. The detector is gated
    /// the way the pass gates it: it does not run over a window the collector never observed, because a
    /// deviation is measured against the window's own rate, and an unobserved window has none — the
    /// callers' unobserved envelope keeps describing exactly the point-in-time facts it names. The
    /// detector is the RESOLVED engine's (<see cref="AnalysisEngineSet.Detector"/>): a PostgreSQL target
    /// gets <see cref="PgTargetAnomalyDetector"/>'s <c>ANOMALY_PG_*</c> facts and a SQL Server target
    /// gets <see cref="PgAnomalyDetector"/>'s, off the one resolution this read already performs.</para>
    ///
    /// <para>#8570: <paramref name="sources"/>, when set, are the only sources the caller shows. The SQL Server collector then
    /// reads the families those sources and their scoring need (<see cref="PgFactCollector.FamilySources"/>), and the
    /// detector runs only when their scoring can read its facts, so each fact of those sources is the one the whole pass
    /// scores. The returned list then holds only the facts of the families read.</para>
    ///
    /// <para>#10096: the family reads run under <see cref="OnDemandFamilyBudget"/> and the detectors under
    /// <see cref="OnDemandDetectorBudget"/>, both counted from the start of the read. What either left out for time is
    /// named in the returned state (<see cref="CollectionCaveatState.FamiliesLeftOutForTime"/>,
    /// <see cref="CollectionCaveatState.StageCuts"/>) and is not a collection failure.</para>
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
            /* Cancellation (an abandoned web/MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. The family and detector budgets stop
               their reads inside their own stages and never signal context.CancellationToken, so the only source
               of a cancelled one is the caller's own token, the same reasoning CollectConfigAuditFactsAsync's
               catch already states (#4203). */
            _logger?.LogError("[DarlingAnalysisService] Fact collection or anomaly detection failed for {Server}: {Message}",
                serverName, ex.Message);
            return ([], null, CollectionCaveatState.From(context));
        }
    }

    /// <summary>
    /// audit_config's own read (#4192): the resolved engine's narrow family collection, never the full
    /// collect + detect + score pass <see cref="CollectAndScoreFactsAsync"/> runs. No coverage witness, no
    /// anomaly detector — audit_config projects 8 point-in-time facts (SQL Server) or the
    /// CONFIG_PG_*/host-memory facts (PostgreSQL) and discards WindowCoverage already, so the full pass was
    /// paying for, and this skips, every other family plus the detector's baseline reads. Falls back to the
    /// full <see cref="IFactCollector.CollectFactsAsync"/> for an engine that is neither of Darling's two
    /// concrete collectors (there is none today; the fallback keeps this correct rather than throwing if one
    /// is ever added without a narrow read of its own).
    ///
    /// <para>#4206: scorer IS run, on the narrow fact set. The PostgreSQL arm's AuditConfig projection maps
    /// <see cref="Fact.Severity"/> to the ok/review/warning vocabulary, so facts must be scored before they
    /// are returned. Config-family scoring is self-contained (pure threshold checks, no amplifiers that need
    /// wait-stats or blocking), so running <see cref="FactScorer.ScoreAll"/> over the narrow set is correct
    /// and cheap.</para>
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
    /// Compares analysis of two time periods, returning facts from both for comparison, each with its
    /// window's observed coverage (#3538 A2) so the caller can say when one side was only partly
    /// collected — the case the empty-window caveats never reached, where a half-collected window
    /// produces confident numbers with nothing to flag them.
    ///
    /// <para>#3538 A3: also returns the stored per-server dispersion for the baselined metrics some
    /// compared key is measured in (<see cref="ComparisonBanding.DispersionMetricsFor"/>), keyed by metric
    /// name, so <c>compare_analysis</c> can band a CPU or read-latency delta in the server's own robust
    /// sigma instead of on a flat severity dead-band. The bucket is the comparison window's START hour
    /// × day-of-week — the same coordinate the anomaly detectors read for a pass over that window
    /// (<c>PgAnomalyDetector</c> passes <c>context.TimeRangeStart</c>), so the default same-hour-yesterday
    /// call reuses the pass's cached buckets and an anchored one recomputes them the way an anchored
    /// <c>analyze_server</c> does. The lookups are fenced separately from collection: a baseline read
    /// that fails must not cost the caller the comparison it was only meant to refine, so it degrades
    /// to an empty map and every key takes the absolute rule — the never-blind fallback the anomaly
    /// gate follows.</para>
    ///
    /// <para>#5558: the last two elements are the secondary-replica sets the two windows' contexts filtered with (null
    /// when collection threw), each as of its own window end. <c>compare_analysis</c> builds its per-window
    /// <c>secondary_replica_note</c> from them rather than reading the role a second time, so a note cannot name a skip
    /// the facts did not make.</para>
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
    /// <see cref="ComparePeriodsAsync"/> for an on-demand caller (<c>compare_analysis</c>, #10096): both windows read their
    /// families under <see cref="OnDemandFamilyBudget"/>, one instant counted from the start of the call. A family either
    /// window left out for time is taken out of both windows' facts before they are scored, so the comparison never
    /// holds a family on one side only, and the last element names each such family and the window that left it out.
    ///
    /// <para>#10454: the baseline lookups start with the family stage, one per metric the engine has a baseline in, all at
    /// once, and end with its deadline. A needed metric whose read had not finished by then is absent from the dispersion,
    /// so its keys take the absolute rule, and <see cref="ComparisonFamilyCuts.BaselinesLeftOut"/> names it. Its compute
    /// runs on (#9972 kept path) and a later call finds it cached.</para>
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
            /* Cancellation (an abandoned web/MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. The family budget stops a family inside
               the family stage and never signals comparisonContext.CancellationToken, so the only source of a
               cancelled one is the caller's own token, the same reasoning CollectConfigAuditFactsAsync's catch
               already states (#4203).
               #9879: a read the caller's token stopped can also surface as the store's own cancel error, so every
               shape of that residue gets out once the token is signalled. The analysis pass hands its token here,
               and its compare deadline with it, and names a compare stopped that way as left out for time. */
            _logger?.LogError("[DarlingAnalysisService] Period comparison failed for {Server}: {Message}",
                serverName, ex.Message);
            return ([], [], null, null, new Dictionary<string, BaselineBucket>(), null, null, ComparisonFamilyCuts.None);
        }
    }

    /// <summary>
    /// Takes each family one window left out for time out of the other window too (#10096), by the facts that family
    /// added there (<see cref="AnalysisContext.FactsByFamilyUnderDeadline"/>), and returns the families left out: each
    /// once, the baseline window's first, with the window or windows that left it out. A comparison holds the union of
    /// both windows' fact keys, so a family read on one side only would count every fact of it as new or as resolved.
    ///
    /// <para>#11813: the result also counts the families under the budget. <paramref name="familiesRanOutsideBudget"/> is
    /// true when the collector runs families the budget does not govern.</para>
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
    /// The two windows of <see cref="ComparePeriodsAsync"/>, collected concurrently (#8570): they share nothing but the
    /// collector, which keeps no per-call state, so each runs on its own pooled connection and the call waits on the
    /// slower window instead of the sum of both. Both reads are awaited before either result is used, so a failed window
    /// never leaves the other running past the call. A cancelled window ends the call as its cancellation even when the
    /// other window faulted: <see cref="Task.WhenAll(Task[])"/> reports the fault ahead of the cancellation, and the
    /// caller's catch must see an abandoned read as <see cref="OperationCanceledException"/>, never as a failed comparison.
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
    /// The baseline buckets <see cref="ComparePeriodsAsync"/> hands to the comparison, one per metric some
    /// compared key is measured in. Its own try: see the summary above for why a failed baseline read
    /// degrades to "no dispersion" rather than failing the comparison. A lookup the caller's token stopped is not a
    /// failed one: it ends the comparison as the caller's cancellation.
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
    /// #10454: the baseline lookups of an on-demand comparison, started beside the family stage, one per metric, all at
    /// once. Each read runs on the provider's kept path (#9972): its compute runs on the provider's own token and is
    /// stored when it finishes, and <paramref name="deadline"/> (the family stage's) stops only the wait. A read the
    /// deadline stopped is left out, and the next call finds its compute cached or still running. A read past
    /// <see cref="KeptBaselineComputes.MaxInFlight"/> computes on the deadline and stores nothing. The caller's own
    /// cancellation ends the comparison as that cancellation.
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
    /// #10454: the buckets of <paramref name="needed"/> (<see cref="ComparisonBanding.DispersionMetricsFor"/>) out of the
    /// lookups, and the needed metrics left out, in ordinal order. A needed metric is left out when the deadline stopped its
    /// read, or when no lookup was started for it, so a key whose metric the call did not read is named, never banded
    /// absolute unnamed. A lookup of a metric no fact needs is dropped whatever its outcome. A failed lookup of a needed
    /// metric empties the map and the left-out list, as <see cref="LookUpDispersionAsync"/> does, and every key takes the
    /// absolute rule.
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
    /// Gets recent findings for a server within the given time range. The MCP findings read
    /// passes <see cref="FindingOccurrences.WindowCoveringLimit"/> so its occurrence stats cover
    /// the whole window; the store's default 100 stays for everyone else.
    ///
    /// <para>#2506: <paramref name="asOfUtc"/> anchors the window's END. This one is a pure read of
    /// rows the SCHEDULED passes already wrote, so anchoring it asks "what did analysis say about this
    /// server at the time" — the only way to see findings the retention sweep has not yet reached but
    /// the default 24-hour window has scrolled past.</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> GetRecentFindingsAsync(
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        return await _findingStore.GetRecentFindingsAsync(serverId, hoursBack, limit, asOfUtc, cancellationToken);
    }

    /// <summary>
    /// Mutes a finding pattern so it won't appear in future runs and returns what the write did — a new row,
    /// an existing one, or a failure (<see cref="PgFindingStore.MuteStoryAsync"/> logs and returns
    /// <see cref="MuteRegistration.Failed"/> on a store failure) — so the MCP mute verb reports what happened
    /// rather than what it asked for (#3541 A14, widened to the three-way answer by #3653 A15/A16). The Lite
    /// twin returns the same type by name and never <c>Failed</c>, because its store throws instead of
    /// swallowing; the caller-visible contract is the same — a mute that did not land is never reported as
    /// one that did, and a mute that was already in force is never reported as newly registered.
    ///
    /// <para>An empty <see cref="AnalysisFinding.StoryPath"/> means the caller knows only the hash (the MCP entry
    /// point does) and the store resolves the path from the retained findings; see the store note for the
    /// placeholder it writes when none carries the hash.</para>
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
    /// Removes the mute registered for <paramref name="storyPathHash"/> in one scope: one server
    /// (<paramref name="serverId"/>), or the all-servers scope when it is null or the sentinel 0 (#6383). It reuses the
    /// viewer's own two store calls, <see cref="PgFindingStore.GetMutedStoriesAsync"/> to find the registry rows and
    /// <see cref="PgFindingStore.UnmuteStoryAsync"/> to delete each by <c>mute_id</c>, so there is one delete statement.
    /// The scope match is exact: a per-server mute is not removed by the all-servers call and a global mute is not
    /// removed by naming a server (the store read returns both, so the rows are filtered here). Rows are matched by
    /// <c>story_path_hash</c> case-sensitively, the way the mute filter does; a duplicate row in the scope (the
    /// registry has no unique key, see <see cref="PgFindingStore.MuteStorySql"/>) is removed too, so the pattern is
    /// really reported again.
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
    /// How many stored findings carry <paramref name="storyPathHash"/> for one server (or fleet-wide when
    /// <paramref name="serverId"/> is null / the all-servers sentinel 0) — the mute verb's <c>matched_now</c>
    /// disclosure (#3541 A14). A pass-through to <see cref="PgFindingStore.CountStoredFindingsAsync"/>; see its
    /// note for why this is reported beside the mute and not used to refuse it.
    /// </summary>
    public Task<long> CountStoredFindingsAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default) =>
        _findingStore.CountStoredFindingsAsync(serverId, storyPathHash, cancellationToken);

    /// <summary>
    /// Cleans up old findings beyond the retention period.
    ///
    /// <para>The default names <see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/> rather than
    /// repeating its value. Nothing in the service calls this — it carries the twins' surface, and the
    /// worker sweeps findings through <see cref="PgFindingStore.CleanupOldFindingsAsync"/> directly — so
    /// for any future caller this default IS the horizon, with no call site above it to correct a stale
    /// literal.</para>
    /// </summary>
    public async Task CleanupAsync(int retentionDays = AnalysisRetentionDefaults.FindingsRetentionDays)
    {
        await _findingStore.CleanupOldFindingsAsync(retentionDays);
    }

    /// <summary>
    /// Lite's data-span arithmetic — EXTRACT(EPOCH FROM ...) is shared dialect and runs
    /// unchanged on Postgres. Reads the raw wait_stats table (not the view) like Lite, with
    /// Lite's multi-server server_id filter (the Dashboard twin is single-server and drops it).
    /// $2 is the end of the analysis window: the span is the history the server had by then, so a
    /// pass replayed for an earlier as_of measures the history that existed at that as_of.
    /// Exposed const so Darling.Tests can pin the dialect ungated. The SQL Server engine set's gate.
    /// </summary>
    public const string TotalDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM wait_stats
WHERE server_id = $1
AND   collection_time <= $2";

    /// <summary>
    /// #11356: <see cref="TotalDataSpanSql"/> bounded below by <c>$3</c> (exclusive). The gate only asks whether the span reaches
    /// the minimum, and a span measured inside a recent range is never larger than the total, so a span that reaches the minimum
    /// there passes without the unbounded read. The lower bound lets the planner leave the older chunks (compressed ones included)
    /// out at plan time, which the unbounded statement cannot: it opens every chunk of the table and its MIN reaches the oldest.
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
    /// #11356: set in the same round trip as the bounded probe, so the planner takes the bound values and drops the chunks outside
    /// them at plan time (the pattern the procedure-stats guard uses). The batch has no transaction block of its own, where a
    /// <c>SET LOCAL</c> raises "SET LOCAL can only be used in transaction blocks" (#11568), so the setting goes through
    /// <c>set_config(..., true)</c>: it holds to the end of the batch's implicit transaction and leaves the pooled session as it was.
    /// The statement returns one row, which the reader steps past before it reads the probe.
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
    /// The table "was this window collected at all" is asked of, for a server of <paramref name="engineKind"/> (#7194): the one
    /// engine mapping of <see cref="EngineFor"/> (<see cref="MonitoredEngineKind.IsPostgres"/>), so a read outside the
    /// analysis pass (get_analysis_findings, get_analysis_facts) probes the same series the pass reads and cannot call a
    /// quiet PostgreSQL window "not collected" for lacking a SQL Server table.
    /// </summary>
    internal static string CoverageTableFor(string? engineKind) =>
        MonitoredEngineKind.IsPostgres(engineKind) ? PgTargetCoverageTable : SqlServerCoverageTable;

    /// <summary>
    /// The oldest row the store holds for a server in <paramref name="coverageTable"/> and the fleet retention in force for that
    /// collector (the fleet override or the default, <see cref="DarlingRetentionHorizons.FleetRetentionDaysSql"/>, the rule the
    /// purge applies), for the window-empty answer to tell a window retention removed from one collection missed (#8910).
    /// Null when the server has no row, or when the read fails: a failed read must not turn an answer into an error, and the
    /// answer then keeps its collection wording. An abandonment is not swallowed.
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
    /// The PostgreSQL-target engine set's data-span gate (#3542, D3): the same measurement over
    /// <c>pg_database_stats</c> — the one-minute series every PostgreSQL flavour writes with no extension,
    /// and the same table the pass's coverage witness and baseline gate read, so "how long has this server
    /// been monitored" and "how much of this window was observed" cannot disagree about which series counts.
    /// <see cref="MinimumDataHours"/> is shared with the SQL Server gate: the fraction-of-period distortion it
    /// guards against is a property of short windows, not of either engine.
    /// </summary>
    public const string PgTargetDataSpanSql = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM pg_database_stats
WHERE server_id = $1
AND   collection_time <= $2";

    /// <summary>
    /// The <c>server_config</c> snapshots the config-change attribution diffs (#3653 A10, Q2): every capture
    /// inside the pass window PLUS the last capture before it — the diff baseline, without which a change
    /// first seen on the first in-window capture is invisible (the WINDOWING rule every history reader
    /// follows; see <c>ConfigChangeDiff</c>). Reads the collector table directly like the SQL Server fact
    /// collector's <c>ServerConfigSql</c> does (the MCP history tool reads the <c>v_server_config</c>
    /// passthrough; same rows). <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end — naive
    /// timestamps, the column being <c>timestamp</c> without time zone. Exposed const for the dialect pins.
    /// The subquery's COALESCE covers a server with no capture before the window: the bound then becomes the
    /// window start and the in-window captures are read alone, which the diff answers with "no change"
    /// (it needs two captures) rather than a fabricated one.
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
    /// The <c>database_config</c> snapshots the attribution diffs (#3653 A10, slice two): the same window
    /// rule as <see cref="ServerConfigSnapshotsForAttributionSql"/> — every capture inside the pass window
    /// plus the last capture before it — over the WIDE <c>sys.databases</c> row, with the 27 option columns
    /// cast to text in <c>ConfigChangeDiff.DatabaseConfigChangeSettingNames</c> ORDER, which the diff walks
    /// positionally (the MCP history reader's projection, <c>DarlingConfigHistoryReader.DatabaseConfigSnapshotsSql</c>,
    /// bounded; <c>ConfigChangeFamilyReadTests</c> pins the order against the diff's list). Reads the base
    /// table like the PostgreSQL fact collector's database-config read does. <c>$1</c> server_id, <c>$2</c>
    /// window start, <c>$3</c> window end. Cost: rows = databases × captures in the window plus one baseline
    /// capture — two captures' worth on a stable connection — on the <c>(server_id, capture_time)</c> index.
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
    /// The successful <c>trace_flags</c> runs that stored ZERO rows (#5633 item 19), the empty snapshots the trace-flag diff
    /// needs: the collector writes no row when no flag is enabled, so without these "the last flag was disabled" is invisible.
    /// Bounded like <see cref="TraceFlagSnapshotsForAttributionSql"/>: the runs inside the window plus the newest one before it,
    /// that one no older than the window start minus the trace_flags retention (<see cref="DarlingRetentionHorizons.TraceFlagsBaselineFloorSql"/>).
    /// SUCCESS only and <c>rows_collected = 0</c> only (NULL is not recorded). <c>$1</c> server_id, <c>$2</c> window start,
    /// <c>$3</c> window end.
    /// <para>This is NOT <see cref="DarlingRetentionHorizons.EmptyTraceFlagRunsSql"/> on purpose (#5633 review): that one reads
    /// <c>v_collection_log</c> (hot rows plus the archive) for the MCP tool and the viewer, while the analysis engine reads the base
    /// <c>collection_log</c> like every other attribution read here, so the two cannot share text. Only the shape and the retention
    /// floor are the same, and <c>TraceFlagEmptyRunLivePostgresTests</c> runs both against one seed.</para>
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
    /// The successful <c>server_config</c> runs that stored zero rows (#11030): the hourly checks that found every value equal to the
    /// newest stored capture. Each one saw the old value still in place, so the attribution starts a change's observation gap at the
    /// newest of them before the change's capture, not at the previous stored capture (up to a day older). The runs inside the window plus
    /// the newest one before it (the baseline capture's own window rule), SUCCESS only (a failed run proves nothing) and
    /// <c>rows_collected = 0</c> only. Each row is the run's START (the log time minus <c>duration_ms</c>), because the log row is stamped
    /// when the run ENDS and the check read <c>sys.configurations</c> earlier: a change that landed during the run sits before the end
    /// stamp, so the start keeps its sp_configure line inside the trace anchor's span and the gap errs wide, not narrow (#11030). The
    /// bounds stay on the stored log time. <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end. Reads the base
    /// <c>collection_log</c> like <see cref="EmptyTraceFlagRunsForAttributionSql"/>. No retention floor: a run older than the capture the
    /// change is diffed against is never the newest between the two.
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
    /// The <c>trace_flags</c> snapshots the attribution set-diffs (#3653 A10, slice two): the same window
    /// rule again, over the per-enabled-flag rows <c>DBCC TRACESTATUS(-1)</c> yields. The baseline subquery
    /// finds the last capture WITH rows before the window — the collector writes none when no flag is enabled,
    /// so a zero-flag capture is read separately, from <see cref="EmptyTraceFlagRunsForAttributionSql"/>. <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c>
    /// window end.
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
    /// The default trace's sp_configure lines for the attribution's trace anchor (#3740): every stored
    /// <c>ErrorLog</c> row carrying msg 15457 (<see cref="ConfigChangeAttribution.ReconfigureMessageNumber"/>)
    /// whose event time falls in <c>($2, $3]</c> — the span between the config capture that saw the old value
    /// and the one that saw the new, bound by the caller as naive UTC. Selected on <c>error_number</c>, not on
    /// the text: the number is populated on the row and does not change with the instance's language, and
    /// the attribution parses the text afterwards (<see cref="ConfigChangeAttribution.ParseReconfigureLine"/>).
    /// Reads the base table like <c>DarlingDefaultTraceReader</c> does (it has no <c>v_*</c> view).
    ///
    /// <para><b>The stored <c>event_time</c> is the monitored server's LOCAL wall clock</b> —
    /// <c>fn_trace_gettable</c>'s <c>StartTime</c>, stored raw so the collector's watermark compares like with
    /// like — while the capture times this is bounded by are naive UTC. The column comes back RAW as
    /// <c>event_time_local</c>, with the newest snapshot's <c>offset_minutes</c> and <c>time_zone_id</c> (one
    /// <c>server_properties</c> row, so the two describe one snapshot), and
    /// <see cref="ServerLocalTimes.TraceLinesInWindow"/> converts each line to UTC with the server's
    /// <see cref="PerformanceMonitor.Analysis.Baselines.ServerClock"/> and applies the exact <c>($2, $3]</c>
    /// window to the converted time (#4821). Converting in SQL with the one newest offset put a line from
    /// before the zone's last daylight saving change an hour off, which could push it out of a span it was
    /// inside. The SQL window is only a rough first filter: it still subtracts the newest offset, but widens
    /// each bound by an hour, because the offset in force at a line can differ from the newest by an hour.
    /// The read has no LIMIT, so the extra hour drops nothing; the lines inside the widened window and
    /// outside the real one are dropped after the exact conversion. Getting the frame wrong is not a cosmetic
    /// skew: at UTC−4 an unconverted line would sit four hours later than its capture and fall OUT of the
    /// span, so the anchor would silently never resolve on the very fleet it was built for. A server with
    /// no collected offset yet reads as UTC (<c>offset_minutes</c> 0, no zone) through the single-row
    /// <c>svr</c> CTE, which also keeps the cross join from dropping the events.</para>
    ///
    /// <para><b>Cost.</b> No <c>event_time</c> index exists (the table is indexed <c>(server_id,
    /// collection_time)</c>), so this is a scan of the server's rows in a curated, low-volume table with a
    /// 30-day retention; and it runs only when the snapshot diff found a change in the pass window, which
    /// the connect cadence makes rare. Exposed const for the dialect pins.</para>
    ///
    /// <para><b>The <c>collection_time</c> bound (#8570).</b> A redundant bound on the indexed column, so the read walks
    /// the <c>(server_id, collection_time)</c> index over the span and not every event the server has kept for 30
    /// days (a parallel scan of 30,000 pages on a 1.5 million row plant). A line is collected after it happens, so a
    /// row collected more than a day before the span's start cannot hold a line inside it. The day is the margin
    /// the plan regression reads use for clock skew: a monitored server's clock running fast puts an event's time
    /// after its collection. It is not part of the span: the span stays exclusive below and inclusive above.</para>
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
    /// Step 2.5 of the pass (#3653 A10, Q2 and slice two): if a configuration value was first observed
    /// changed inside the pass window — a <c>sys.configurations</c> setting, a <c>sys.databases</c> option on
    /// one database, or a trace flag — run <see cref="ComparePeriodsAsync"/> over the four hours before the
    /// change and the (clamped) four hours after it, band the result with
    /// <see cref="ComparisonBanding.Compare"/> exactly as <c>compare_analysis</c> would, and append ONE
    /// <c>CONFIG_CHANGED</c> fact carrying the verdict. <see cref="ConfigChangeAttribution"/> holds the
    /// design — why one fact, why Information, which clock "the change" is on, why changes of different
    /// families observed at one connect are one event; this method is the store reads, the engine gate and
    /// the wiring.
    ///
    /// <para><b>Three families, three reads, one event list.</b> Each family's snapshots are read with the
    /// same window rule (in-window captures plus the last capture before the window), diffed through its
    /// <c>ConfigChangeDiff</c> arm, mapped onto <see cref="ConfigChangeAttribution.SettingChange"/> in one LINQ
    /// line per family (the database family dropping <c>log_reuse_wait_desc</c> through
    /// <see cref="ConfigChangeAttribution.IsAttributableDatabaseSetting"/> — a status, not an option), and
    /// grouped into events against ITS OWN capture times (the three collectors stamp their own
    /// <c>capture_time</c>, seconds apart at one connect, so a shared list would put a same-connect sibling
    /// capture where the previous connect belongs). <see cref="ConfigChangeAttribution.MergeSameConnectEvents"/>
    /// then folds same-connect events across families, and the most recent event is the card's subject.</para>
    ///
    /// <para><b>Two clocks, in order (#3740).</b> The snapshot diff says WHAT changed and when it was first
    /// observed; the default trace's sp_configure line, when the store holds one for the same option in the
    /// span between the two captures, says WHEN it changed. <see cref="ReconfigureTraceLinesForAttributionSql"/>
    /// reads those lines and <see cref="ConfigChangeAttribution.ResolveServerConfigTraceAnchor"/> joins
    /// them; the compare and the fact anchor on the trace's time when the join resolves and on the
    /// observation otherwise, and the fact says which. The trace read is the server family's alone — the
    /// other two have no trace subject the store holds (measured; see the attribution's remarks) — so it runs
    /// only when the subject event holds a server setting. It has its own catch INSIDE the method's: a fault
    /// there costs the pass the trace anchor, not the card — the observation anchor is exactly what #3720
    /// shipped and is still true.</para>
    ///
    /// <para><b>Engine gate by identity, not by token.</b> <c>ReferenceEquals(engine, _sqlServerEngine)</c>
    /// rather than re-reading <c>engine_kind</c>: the pass already resolved the set once, and an unstamped
    /// row (NULL kind → SQL Server set) must attribute exactly as a stamped SQL Server row does.</para>
    ///
    /// <para><b>Cost.</b> A compare is two full fact collections (the collector's thirty-one reads, twice) plus
    /// the baseline lookups, inside the pass's 120 s budget. It runs only when a change is in-window — the
    /// snapshot read alone is the steady-state cost, one small indexed query — and at most once per pass
    /// (the most recent event). The compare's contexts read under the pass token, so an abandoned pass stops
    /// the compare, and each of its commands carries the 60 s per-command deadline. An on-demand pass also gives
    /// the compare a stated time (#9879, <see cref="AnalysisContext.ConfigCompareDeadline"/>): a compare that has
    /// not finished by then is stopped, the card keeps the change without a verdict, and the reply names the
    /// compare as left out. The snapshot reads and the trace read stop at the on-demand pass's last instant
    /// (<see cref="AnalysisContext.PassEndDeadline"/>): a pass that could not finish them has no card and names the
    /// configuration change check as left out. The scheduled pass has no such time and keeps the whole compare.</para>
    ///
    /// <para><b>Its own catch.</b> Like every collector read: a store fault here degrades to "no card" with
    /// one Warning naming why, and shutdown residue propagates to the pass's single classified line (#2299).
    /// <see cref="ComparePeriodsAsync"/> swallows its own faults and returns empties with null coverage;
    /// that shape is passed through as <c>compare_unavailable</c> on the fact, so a change is still recorded
    /// when its compare could not run.</para>
    /// </summary>
    private async Task AttributeConfigChangesAsync(AnalysisEngineSet engine, AnalysisContext context, List<Fact> facts)
    {
        if (!ReferenceEquals(engine, _sqlServerEngine))
            return;

        if (await BuildConfigChangeFactAsync(context) is { } attributionFact)
            facts.Add(attributionFact);
    }

    /// <summary>
    /// #11734: the attribution's reads, compare and card (see <see cref="AttributeConfigChangesAsync"/>), returned and not appended.
    /// It reads only the context's server, window, token and the two instants it runs under (<see cref="AnalysisContext.PassEndDeadline"/>,
    /// <see cref="AnalysisContext.ConfigCompareDeadline"/>), never the pass's facts, so an on-demand pass starts it beside its fact pass
    /// (<see cref="StartAttributionBesideFacts"/>) and appends the card where the serial pass does. Null when no change is in the window,
    /// the attribution was left out for time, or it failed (its own catch logs the failure).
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

            /* #9879: the compare reads under the pass's token, so an abandoned pass stops it, and on an on-demand pass
               under the compare's deadline too. The snapshot reads and the trace read above are short and are not the
               compare's: an ended compare budget does not stop them, because the card needs them to state the change. A
               compare the deadline stops, or one
               not started because the deadline had fired, leaves the card with the change and no verdict, and the pass
               names it as left out for time. The scheduled pass has no deadline and waits for the whole compare. */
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
    /// instant, so a read the instant stops is told from one the caller cancelled. Each is recorded on the call's read timeline from
    /// its real start to its real end.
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
    /// #11734: an on-demand pass starts the attribution's work beside its fact pass, over a context that carries only what the attribution
    /// reads: the server, the window, a token linked to the pass's, and the pass's two instants it runs under. The instants are on the
    /// pass's clock, so starting earlier changes no budget. The context's own left-out lists are merged into the pass's where the card is
    /// appended. The pass cancels the work on every exit before that append.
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
    /// token, waits for the work to finish and disposes the source. It never throws. The pass is ending, so what the ended work throws (its
    /// own cancellation, or a fault its catch did not take) is not the pass's answer, and the pass's own exception, if any, is the one that
    /// leaves the method.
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
    /// The database family's half of step 2.5's snapshot read (slice two): <see cref="DatabaseConfigSnapshotsForAttributionSql"/>
    /// into the diff's WIDE record, the 27 option columns read positionally after <c>capture_time</c> and
    /// <c>database_name</c> — the same walk <c>DarlingConfigHistoryReader.GetDatabaseConfigSnapshotsAsync</c>
    /// makes over its unbounded read. A NULL column is a null value the diff compares ordinally against the
    /// other capture's, so a column that appeared or emptied is a change like any other. No catch of its own:
    /// a fault here is the caller's, and costs the pass the whole card rather than a family of it, because a
    /// card that silently dropped one family would read as "nothing changed there".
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
    /// The trace-flag family's half of step 2.5's snapshot read (slice two): <see cref="TraceFlagSnapshotsForAttributionSql"/>
    /// into the diff's per-flag record, the same mapping <c>DarlingConfigHistoryReader.GetTraceFlagSnapshotsAsync</c>
    /// makes. No catch of its own, for the reason <see cref="ReadDatabaseConfigSnapshotsAsync"/> states.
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
    /// The trace half of step 2.5 (#3740): the stored sp_configure lines in the span between the two config
    /// captures of <paramref name="change"/>, joined to its settings by
    /// <see cref="ConfigChangeAttribution.ResolveServerConfigTraceAnchor"/>. Null — the observation anchor —
    /// when no line matches (trace off, Azure SQL Database, the row aged out before collection, a
    /// non-English message) AND when the read itself faults: the anchor is an improvement on a card that is
    /// already true without it, so a store fault here is logged at Warning and costs only the anchor.
    /// Shutdown residue still propagates to the caller's classified line (#2299). Bounds are bound as naive
    /// timestamps like the snapshot read's, the column being <c>timestamp</c> without time zone.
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
    /// The registry read behind <see cref="ResolveEngineAsync"/>: the server's engine KIND token, stamped on
    /// every connect since V82 (#2530). One indexed row by primary key. The same column the MCP capability
    /// helper reads for its <c>not_collected</c> envelopes, so the analysis pass and the reads that explain
    /// its NULLs answer the engine question from one fact.
    /// </summary>
    public const string ServerEngineKindSql = @"
SELECT engine_kind
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// Which engine set analyzes <paramref name="serverId"/> — decided from the registry on EVERY call (#3542).
    ///
    /// <para><b>The mapping.</b> <see cref="MonitoredEngineKind.IsPostgres"/> (the <c>postgres</c> and
    /// <c>aurora-postgres</c> tokens) selects the PostgreSQL-target set; anything else selects the SQL Server
    /// set — including a NULL, an unknown token, and a server with no registry row. A NULL kind is a row no
    /// connect has stamped since V82 landed and "makes no claim" (#2530); taking the SQL Server set for it is
    /// exactly what every pass did before this seam existed, so an unstamped SQL Server row behaves
    /// identically, and an unstamped PostgreSQL row lands on the honest data-span message ("0 hours of
    /// wait_stats history") until its next connect stamps it — the message names the engine stamp as the
    /// missing fact rather than guessing from the data.</para>
    ///
    /// <para><b>No cache, deliberately.</b> <c>engine_kind</c> is written on BOTH connect arms precisely so a
    /// re-pointed registration corrects it, and a cached answer here would keep analyzing the old engine's
    /// tables for the life of the process. One primary-key read per pass is cheaper than the first fact read
    /// that follows it.</para>
    ///
    /// <para><b>No catch, deliberately.</b> A registry that cannot answer this is a store that cannot answer
    /// anything; the caller's catch classifies it (shutdown / budget / fault) exactly as it would the first
    /// collector read. Catching here and defaulting to SQL Server would run a SQL Server pass against a
    /// PostgreSQL target on a transient fault and persist its "0 hours" verdict.</para>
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
    /// True when the window ends before the oldest row the store holds for the server. Such a window has no history by its
    /// end, which says nothing about how long the server had been monitored by then: retention may have removed those rows,
    /// or the server was not monitored yet. The history gate then measures all the history the store holds, so the pass goes
    /// on to the empty-window answer, which says which of the two it was.
    /// </summary>
    private async Task<bool> WindowEndsBeforeTheOldestRowAsync(string? engineKind, AnalysisContext context, Task<RetentionBoundary?>? startedRead = null)
        => await (startedRead ?? ReadRetentionBoundaryAsync(CoverageTableFor(engineKind), context.ServerId, context.CancellationToken)) is { } boundary
           && context.TimeRangeEnd < boundary.OldestRowUtc;

    /// <summary>
    /// #11356: how far back from the window's end the gate's first read looks: the minimum plus one chunk interval, whatever the
    /// window's length (a range of just the minimum could never reach it). The range is fixed because the unbounded fallback keeps
    /// every answer exact when it falls short, and because a cold backend loads each chunk's catalog the plan names: a range that
    /// grew with the window made a long call's gate, which runs alone before the families start, plan every chunk of the window.
    /// </summary>
    internal static TimeSpan HistoryGateRange(double minimumDataHours) =>
        TimeSpan.FromHours(minimumDataHours) + TimeSpan.FromDays(TimescaleSupport.ChunkIntervalDays);

    /// <summary>
    /// #11356: the history gate's read. The gate only asks whether the history reaches <see cref="MinimumDataHours"/>, so the span is
    /// first measured over <see cref="HistoryGateRange"/> ending at the window's end. A span measured inside a range is never
    /// larger than the total, so a span that reaches the minimum there is a pass and the unbounded read never runs. Otherwise the
    /// unbounded read measures the exact total, so the insufficient-data answer and every other consumer see today's value.
    /// <c>Exact</c> is false only for a pass the range decided: the hours are then the span inside the range, not the total.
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
    /// sets the plan mode and runs the bounded statement, so the planner binds both bounds and leaves out the chunks outside them. A
    /// failed probe reads as 0 and the caller goes on to the unbounded read, except on shutdown (#2299).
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
    /// Returns the total span of data collected for a server up to <paramref name="windowEndUtc"/>, measured on the
    /// resolved engine's own series (<see cref="AnalysisEngineSet.DataSpanSql"/>).
    /// This answers "has this server been monitored long enough?" — separate from
    /// the analysis window. A server with 100 hours of total history can safely
    /// be analyzed over a 4-hour window without dilution.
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
