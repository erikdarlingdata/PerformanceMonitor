using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Orchestrates the full analysis pipeline: collect → score → traverse → persist.
/// Can be run on-demand or on a timer. Each run analyzes a single server's data
/// for a given time window and persists the findings.
/// </summary>
public class AnalysisService
{
    private readonly DuckDbInitializer _duckDb;
    private readonly FindingStore _findingStore;
    private readonly DuckDbFactCollector _collector;
    private readonly FactScorer _scorer;
    private readonly RelationshipGraph _graph;
    private readonly InferenceEngine _engine;
    private readonly DrillDownCollector _drillDown;
    private readonly AnomalyDetector _anomalyDetector;
    private readonly BaselineProvider _baselineProvider;

    /// <summary>
    /// Per-server failure streaks of the pass's catch-all, so a store fault that persists writes its stack once per
    /// streak rather than for every server on every scheduled pass (<see cref="FailureStreakLog{TKey}"/>).
    /// </summary>
    private readonly FailureStreakLog<int> _passFailures = new();

    /// <summary>
    /// #4726: the shared baseline tier this instance was handed (null when it keeps a private one). The MCP host
    /// builds one service per call, so a test reads this to prove every one of them shares the store's ONE cache.
    /// </summary>
    internal BaselineCache? SharedBaselineCache { get; }

    /// <summary>
    /// Minimum hours of collected data required before analysis will run.
    /// Short collection windows distort fraction-of-period calculations —
    /// 5 seconds of THREADPOOL looks alarming in a 16-minute window.
    /// 24 hours has been validated empirically as sufficient.
    /// </summary>
    internal double MinimumDataHours { get; set; } = AnalysisHistoryGate.MinimumDataHours;

    /// <summary>
    /// Raised after each analysis run completes, providing the findings for UI display.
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

    /// <summary>The raw tables whose rows start after the last pass's window (#11406), with the hours they cover. Empty when none does.</summary>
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

    /// <param name="collectorFrequencyMinutes">#3896: resolves (server id, collector) to the cadence that
    /// collector runs at on that server, so a latest-value read looks back twice the interval of a collector
    /// an operator slowed past twice a day instead of losing its fact between runs. Optional — null bounds
    /// every read by the shipped default cadence.</param>
    /// <param name="baselineCache">#3941: the store's shared baseline tier (<see cref="BaselineCache.For"/>). The
    /// scheduler and the Recommendations tab build a fresh service per pass, so without it every pass recomputed every
    /// 30-day baseline and the MCP host paid for them again; with it they share one compute per series per analysis
    /// hour. Optional — null keeps the baselines private to this instance, as before.</param>
    public AnalysisService(
        DuckDbInitializer duckDb,
        IPlanFetcher? planFetcher = null,
        Func<int, string, int?>? collectorFrequencyMinutes = null,
        BaselineCache? baselineCache = null)
    {
        _duckDb = duckDb;
        SharedBaselineCache = baselineCache;
        _findingStore = new FindingStore(duckDb);
        _collector = new DuckDbFactCollector(
            duckDb, collectorFrequencyMinutes,
            /* #5630: the same fetcher serves the plan-regression inputs check; a caller with none passes no source. */
            planFetcher as IQueryStorePlanSource,
            /* #9195: a service is built per pass, so the judged plan pairs live with the store. */
            PlanInputOutcomeCache.For(duckDb))
        {
            /* #9957: the pass and every MCP call build their own service, so the keep of the cost read's rows belongs to the store. */
            CostKeep = PlanRegressionCostKeep.For(duckDb)
        };
        _scorer = new FactScorer();
        _graph = new RelationshipGraph();
        _engine = new InferenceEngine(_graph);
        _drillDown = new DrillDownCollector(duckDb, planFetcher, collectorFrequencyMinutes);
        _baselineProvider = new BaselineProvider(duckDb, baselineCache);
        _anomalyDetector = new AnomalyDetector(duckDb, _baselineProvider);
    }

    /// <summary>A test seam: the clock an unanchored read ends its window at (#9957). Null reads the system clock.</summary>
    internal Func<DateTime>? UtcNowForTests { get; set; }

    private DateTime UtcNow => UtcNowForTests?.Invoke() ?? DateTime.UtcNow;

    /// <summary>
    /// A test seam (#11734): runs on the thread that begins a config-change attribution, before its first read and inside its own catch,
    /// so a test sees where in the pass the attribution starts and can make it fault. Null in production.
    /// </summary>
    internal Action? ConfigChangeAttributionStartedForTests { get; set; }

    /// <summary>
    /// A test seam: false makes <see cref="ComparePeriodsAsync"/> read each window's plan regression cost rows with that window's own
    /// statement, the reference a test compares the one-scan read against (#9994). True in production.
    /// </summary>
    internal bool PairsCompareCostReads { get; init; } = true;

    /// <summary>
    /// A test seam: false makes an interactive <see cref="ComparePeriodsAsync"/> run its cost read and its two fact passes one after
    /// another, the reference a test compares the overlapping steps against (#9994). True in production.
    /// </summary>
    internal bool OverlapsCompareSteps { get; init; } = true;

    /// <summary>
    /// A test seam (#11985): false makes an on-demand pass and its config-change attribution read the plan regression cost rows of the pass's
    /// window and of the attribution's two windows in two reads, as they did before one read took all three. True in production.
    /// </summary>
    internal bool SharesPlanRegressionReadWithAttribution { get; init; } = true;

    /// <summary>
    /// A test seam: the wall clock of the one plan fetch allowance an interactive <see cref="ComparePeriodsAsync"/> makes. The default is
    /// the production clock, 3 s, which a slow or busy machine can spend before a compare's second fetch starts (#10077).
    /// </summary>
    internal TimeSpan InteractivePlanFetchTime { get; init; } = InteractivePlanFetchAllowance.DefaultTotalTime;

    /// <summary>A test seam: false makes an on-demand pass read the bad actors where it did before #11246, after the fact pass, so a timing test compares the two. True in production.</summary>
    internal bool BadActorReadEarly { get; init; } = true;

    /// <summary>A test seam: the collector, for the hooks a test holds a step on (#9994).</summary>
    internal DuckDbFactCollector CollectorForTests => _collector;

    /// <summary>A test seam: the anomaly detector, for the hooks a test holds a step on (#11908).</summary>
    internal AnomalyDetector AnomalyDetectorForTests => _anomalyDetector;

    /// <summary>A test seam: how many times this service's collector ran the plan regression cost statement (#9994).</summary>
    internal int PlanRegressionCostStatementRunsForTests => _collector.PlanRegressionCostStatementRunsForTests;

    /// <summary>
    /// Runs the full analysis pipeline for a server.
    /// Default time range is the last 4 hours.
    /// </summary>
    /// <param name="cancellationToken">#2412: abandons the pass at the scheduler's per-server
    /// budget (and at app shutdown). Optional so the on-demand callers — the Recommendations tab
    /// and the MCP tool, neither of which has a budget to enforce — keep the prior behavior. The
    /// argument order matches the Darling twin's AnalyzeAsync so the two stay transplantable.</param>
    /// <param name="phases">#11246: the caller's own phase split. The pass marks its phases on it and sets
    /// <see cref="AnalysisPhaseSplit.ReachedFindings"/> when it gets to its findings, so a caller reads its own pass and not whichever
    /// pass on this shared service ended last. Null (every caller but <c>analyze_server</c>) times nothing a caller can read.</param>
    /// <param name="onDemand">#11246: true for an interactive read (<c>analyze_server</c>), which runs its fact collectors and anomaly detectors
    /// beside each other. False, the default, is the serial pass every other caller had before.</param>
    /// <param name="asOfUtc">#2506: moves the END of the window off "now" while
    /// <paramref name="hoursBack"/> stays its LENGTH, so an incident can be analyzed where it happened.
    /// Null — every caller but the anchored MCP tool — is the pre-#2506 behaviour exactly. Anchoring
    /// reaches the whole pipeline through the context, including the anomaly detector's hour-of-day ×
    /// day-of-week baseline, which is keyed off the window rather than off the clock. An anchored pass
    /// does not persist — see <see cref="AnalysisContext.PersistFindings"/>.</param>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068:CancellationToken parameters must come last",
        Justification = "The token is at position 4 and the scheduler passes it POSITIONALLY. Moving asOfUtc ahead " +
                        "of it to satisfy the rule would silently rebind that call site's arguments: a compiling " +
                        "change of meaning on the one caller that matters. Appending is the only edit that cannot " +
                        "do that, and the Darling twin keeps the same order so the two stay transplantable.")]
    public async Task<List<AnalysisFinding>> AnalyzeAsync(
        int serverId, string serverName, int hoursBack = 4, CancellationToken cancellationToken = default,
        DateTime? asOfUtc = null, AnalysisPhaseSplit? phases = null, bool onDemand = false, bool scheduledPass = false)
    {
        var timeRangeEnd = asOfUtc ?? UtcNow;
        var timeRangeStart = timeRangeEnd.AddHours(-hoursBack);

        var context = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = timeRangeStart,
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            /* #9994: only the scheduler's pass names itself, so its plan regression family builds the compare's buckets afterwards. */
            ScheduledPass = scheduledPass,
            WindowEndsAtClock = asOfUtc is null,
            CancellationToken = cancellationToken,
            /* #11246: an on-demand read (analyze_server) runs its collectors and detectors beside each other, as Darling's does (#9149, #9879).
               The scheduled pass and the Recommendations tab keep the serial pass. */
            FamilyParallelism = onDemand ? DuckDbFactCollector.MaxFamilyParallelism : 1,
            /* #11734: the config-change attribution's compare reads its two windows at the same time on a waited pass. */
            OverlapAttributionWindows = onDemand,
            DetectorParallelism = onDemand ? AnomalyDetector.MaxDetectorParallelism : 1,
            /* #11246: the detector's read starts beside the collectors, as Darling's does (#9879). */
            AnomalyReadBesideFamilies = onDemand ? new AnomalyReadBesideFamilies(_anomalyDetector.DetectAnomaliesAsync) : null
        };

        /* #11246: the drill-down's one bad actor read starts as soon as the fact pass has the bad actor facts, instead of after the whole pass. */
        if (onDemand && BadActorReadEarly)
            context.BadActorFactsFound = pairs => _drillDown.StartBadActorReadEarly(context, pairs);

        return await AnalyzeAsync(context, phases);
    }

    /// <summary>
    /// Set once by the app, where the server list lives: for a server id, the databases monitored as their
    /// own targets when that server is an Azure SQL Database <c>master</c> target (the list the alert sweep
    /// uses), else null. Null provider or a null result leaves analysis exactly as it was.
    /// </summary>
    internal static Func<int, IReadOnlyList<string>?>? SeparatelyMonitoredDatabasesProvider { get; set; }

    /// <summary>
    /// Asks the provider for the scope. A provider that throws degrades to unscoped (null) with a warning,
    /// so a fault in the server list cannot fail the whole pass. Tests that set the provider must reset it to null in a finally.
    /// </summary>
    internal static IReadOnlyList<string>? ResolveSeparatelyMonitoredDatabases(int serverId)
    {
        try
        {
            return SeparatelyMonitoredDatabasesProvider?.Invoke(serverId);
        }
        catch (Exception ex)
        {
            AppLogger.Warn("AnalysisService", $"Separately monitored databases lookup failed for server {serverId}; analysing unscoped: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// Runs the full analysis pipeline with a specific context.
    /// </summary>
    public async Task<List<AnalysisFinding>> AnalyzeAsync(AnalysisContext context, AnalysisPhaseSplit? phases = null)
    {
        if (IsAnalyzing)
            return [];

        /* Filled once per pass at the one door every path goes through. */
        context.SeparatelyMonitoredDatabases ??= ResolveSeparatelyMonitoredDatabases(context.ServerId);

        IsAnalyzing = true;
        InsufficientDataMessage = null;
        WindowEmptyMessage = null;
        WindowEmptyRemovedByRetention = false;
        LastWindowCoverage = null;
        LastRawDataClips = [];
        LastCollectionFailures = [];
        LastCollectionFamilyCount = 0;
        LastFactCount = null;
        LastFactsScored = null;
        LastSecondaryReplicaNote = null;
        phases ??= new AnalysisPhaseSplit();
        (Task<Fact?> Work, CancellationTokenSource Cancel)? attributionBeside = null;

        try
        {
            /* #2412: a checkpoint ahead of every store-touching stage, so the rule is simply that
               no store read STARTS after the budget has gone. One check at the top of the method
               would not deliver that — each stage below is a many-query phase, and a cancelled
               pass would run out whichever one it was already inside. This first checkpoint earns
               its place even though the read below is a single scalar: an already-cancelled
               context arrives here whenever the budget is very short or the pass queued behind a
               wedged server, and it should not buy a round-trip. The post-enrichment tail (action
               build + insert) carries no check on purpose — by then the expensive work is paid
               for and finishing is what preserves it. */
            context.CancellationToken.ThrowIfCancellationRequested();

            /* #5558: the databases this node holds only as a secondary copy, at the window's end (so an AsOf pass
               uses the role at that time). Fails open: any unknown leaves it empty. Inside the try and after
               IsAnalyzing, so an abandonment (a budget that runs out while the read waits on the store lock) takes
               the #2412/#2443 path below instead of escaping the pass, and the guard window does not widen. */
            await SecondaryReplicaScope.EnsureAsync(_duckDb, context);
            LastSecondaryReplicaNote = AgReplicaScope.SkippedNote(context.SecondaryReplicaDatabases);

            // 0. Check minimum data span — total history, not the analysis window.
            // A server with 100h of total history can be analyzed over a 4h window.
            var dataSpanHours = await GetTotalDataSpanHoursAsync(context.ServerId, context.TimeRangeEnd, context.CancellationToken);
            if (!AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours)
                && await WindowEndsBeforeTheOldestRowAsync(context))
            {
                dataSpanHours = await GetTotalDataSpanHoursAsync(context.ServerId, cancellationToken: context.CancellationToken);
            }

            if (!AnalysisHistoryGate.HasEnoughHistory(dataSpanHours, MinimumDataHours))
            {
                InsufficientDataMessage = AnalysisHistoryGate.InsufficientDataMessage(dataSpanHours, MinimumDataHours);

                AppLogger.Info("AnalysisService",
                    $"Skipping analysis for {context.ServerName}: {dataSpanHours:F1}h data, need {MinimumDataHours}h");

                LastAnalysisTime = DateTime.UtcNow;
                _passFailures.Succeeded(context.ServerId);
                return [];
            }

            /* #9218: a replay whose whole window ends before the oldest row the store keeps was removed by retention. The coverage
               witness reads that same table (v_wait_stats), so every fact statement below would find nothing in it and the pass would
               land on the unobserved-window answer; one MIN says so first and the facts are not read. A window that straddles the
               oldest row keeps the full pass. Only a replay can end that early. */
            if (context.AsOfUtc is not null
                && await ReadRetentionBoundaryAsync(context.ServerId, context.CancellationToken) is { } removedBoundary
                && removedBoundary.RemovedWindow(context.TimeRangeEnd))
            {
                WindowEmptyMessage = WindowEmptyText.ComposeRemovedBeforeRead(context, removedBoundary);
                WindowEmptyRemovedByRetention = true;
                AppLogger.Info("AnalysisService",
                    $"No collection in the analysis window for {context.ServerName} " +
                    $"({context.TimeRangeStart:o} to {context.TimeRangeEnd:o}) " +
                    $"because retention removed it, not because collection is down (no fact was read). {removedBoundary.Describe()}");
                LastAnalysisTime = DateTime.UtcNow;
                return [];
            }

            context.CancellationToken.ThrowIfCancellationRequested();

            phases.Mark("scope and gates");

            /* #11734: a pass someone waits on starts the config-change attribution here, beside the fact pass: it reads only the pass's
               server and window, so its snapshot reads, trace anchor and compare need nothing the facts hold. Its card is appended at
               step 2.5, where the serial pass builds it. The scheduled pass keeps the serial attribution. Every exit before step 2.5's
               append ends the started work in the finally. */
            if (context.OverlapAttributionWindows)
            {
                /* #11985: the attribution's compare reads the plan regression rows of its two windows, and takes this pass's window as a third in
                   the same read, which this pass's own collector then takes its rows from. */
                var sharedRead = SharesPlanRegressionReadWithAttribution ? _collector.BeginSharedPlanRegressionRead(context) : null;
                attributionBeside = StartAttributionBesideFacts(context, sharedRead);
            }

            // 1. Collect facts from DuckDB
            var facts = await _collector.CollectFactsAsync(context);
            phases.Mark("fact pass");
            LastWindowCoverage = context.Coverage;
            LastRawDataClips = RawDataClips.For(context); /* #11406 */
            LastCollectionFailures = context.CollectionFailures;
            LastCollectionFamilyCount = context.CollectionFamilyCount;

            /* #3691 lane 45: the same two facts into the PROCESS-WIDE ledger, the twin of Darling's write.
               This SKU keeps one analysis service for the app's life, so the instance properties above are
               not blind here the way Darling's are — but get_collection_health reads ONE ledger on both
               products, and a surface that exists on one SKU only is the parity defect the twin review
               blocks. Recorded on EVERY pass, clean ones included: a clean pass is the only evidence that a
               family recovered. */
            CollectionCaveatLedger.Shared.Record(
                context.ServerId, context.ServerName, DateTime.UtcNow,
                context.CollectionFailures, context.CollectionFamilyCount);

            if (context.CollectionFailures.Count > 0)
            {
                /* #3691: the per-site log lines above say each failure as it happened; this one line says
                   what the PASS is missing, so a scheduled pass — which has no payload to carry
                   collection_caveats — still leaves the summary beside the findings it persists. Every
                   envelope the tools render off this pass carries the same sentence. */
                AppLogger.Warn("AnalysisService",
                    $"Collection caveat for {context.ServerName}: {CollectionCaveats.Describe(context.CollectionFailures, context.CollectionFamilyCount)}");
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
                var retention = await ReadRetentionBoundaryAsync(context.ServerId, context.CancellationToken);
                WindowEmptyMessage = WindowEmptyText.Compose(context, dataSpanHours, facts.Count, retention);
                WindowEmptyRemovedByRetention = retention?.RemovedWindow(context.TimeRangeEnd) == true;

                /* #9152: the same check that words the MCP answer words the log line. A window retention removed is not a
                   collector that is down, so it is Info and says so. */
                if (retention is not null && WindowEmptyRemovedByRetention)
                {
                    AppLogger.Info("AnalysisService",
                        $"No collection in the analysis window for {context.ServerName} " +
                        $"({context.TimeRangeStart:o} to {context.TimeRangeEnd:o}) " +
                        $"because retention removed it, not because collection is down ({facts.Count} point-in-time fact(s) only). {retention.Describe()}");
                }
                else
                {
                    AppLogger.Warn("AnalysisService",
                        $"No observed collection in the analysis window for {context.ServerName} " +
                        $"({context.TimeRangeStart:o} to {context.TimeRangeEnd:o}) " +
                        $"despite {dataSpanHours:F1}h of total history: collection may be down ({facts.Count} point-in-time fact(s) only)");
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
                AppLogger.Info("AnalysisService",
                    $"The collector observed the analysis window for {context.ServerName} " +
                    $"({context.TimeRangeStart:o} to {context.TimeRangeEnd:o}) " +
                    $"but emitted no fact over it: {context.Coverage!.Describe()}; nothing rose to a fact, and an all-clear from this pass rests on that coverage");
            }

            if (context.Coverage is { IsPartial: true } partial)
            {
                /* Logged, not just carried: a scheduled pass has no payload to put the caveat in, and
                   the persisted findings from this pass were rated against the observed hours. */
                AppLogger.Warn("AnalysisService",
                    $"Partial collection coverage for {context.ServerName}: {partial.Describe()}, " +
                    "rates in this pass are per observed time, and the COLLECTION_GAP fact records the hole");
            }

            context.CancellationToken.ThrowIfCancellationRequested();

            // 1.5. Detect anomalies (compare analysis window against baseline)
            var anomalies = await TakeAnomaliesAsync(context);

            facts.AddRange(anomalies);
            phases.Mark(context.AnomalyReadBesideFamilies?.Run is null ? "anomaly detector" : "anomaly detector (after the fact pass)");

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
            // would zero it out of the working set. Its own try inside: a failed snapshot read or compare
            // costs the pass this one card, never the pass. The Darling twin gates on its SQL Server engine
            // set; Lite has only that engine.
            context.CancellationToken.ThrowIfCancellationRequested();
            if (attributionBeside is { } beside)
            {
                /* #11734: the pass's cancellation reaches the work through its linked token and surfaces here as the cancellation the
                   pass's catch classifies. A throw from this await leaves attributionBeside set, and the finally ends the work. */
                var card = await beside.Work;
                attributionBeside = null;
                beside.Cancel.Dispose();
                if (card is not null)
                    facts.Add(card);
            }
            else
            {
                await AttributeConfigChangesAsync(context, facts);
            }

            phases.Mark("scoring");

            // 3. Build stories via graph traversal
            var stories = _engine.BuildStories(facts);

            // 3.5. Freeze value-stated advice (current MAXDOP/CTFP/etc.) into each story's StoryText
            // from the FULL fact set, BEFORE the store copies StoryText onto the finding. This is the
            // only place the raw fact VALUES are in scope; read-back cards then state the numbers
            // (FactAdvice.GetComposedForFinding) instead of generic folklore. No schema change.
            FactAdvice.PopulateStoryText(stories, facts);

            // 3.6. Cluster the run's stories into causally-related incidents (graph-connectivity) and
            // stamp each with its own trackable id, BEFORE the store copies it onto the finding. The
            // grouped surface renders one report per incident; the id fingerprints the incident's
            // primary so the same recurring incident is trackable across runs.
            var incidents = _engine.ClusterIntoIncidents(stories, facts);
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
            // not make labels nothing and costs the pass nothing (FindingStore.GetPriorOccurrencesAsync).
            var priorOccurrences = await _findingStore.GetPriorOccurrencesAsync(context, context.TimeRangeEnd);
            RecurrenceLabeler.Label(stories, facts, priorOccurrences);
            phases.Mark("prior occurrences");

            context.CancellationToken.ThrowIfCancellationRequested();

            // 4. Mute-filter the stories into the surviving findings WITHOUT inserting yet (the
            //    Darling twin's D2/P2 reorder) — enrichment + action-build happen on the survivors
            //    first so the BUILT RemediationAction is persisted on each row.
            var findings = await _findingStore.FilterMutedFindingsAsync(stories, context);
            phases.Mark("mute filter");

            context.CancellationToken.ThrowIfCancellationRequested();

            // 5. Enrich the survivors with drill-down data (ephemeral except through the built action).
            await _drillDown.EnrichFindingsAsync(findings, context);
            phases.Mark("drill-down");

            // 6. Build + attach each finding's RemediationAction from the now drill-down-populated
            //    finding, then persist it as remediation_action_json. The builders REQUIRE
            //    finding.DrillDown, which the store read-back does NOT return — so the BUILT action is
            //    persisted, exactly the artifact the read path deserializes and the Recommendations
            //    reader renders into the copy-paste command. Same shared builders + null-coalescing
            //    order Darling's DarlingAnalysisService uses, so Lite and Darling produce identical
            //    commands. Lite has no in-app executor: the action drives a COPYABLE command only.
            foreach (var finding in findings)
            {
                finding.Remediation =
                    FactRemediation.BuildAction(finding)
                    ?? FactRemediation.BuildRcsiAction(finding)
                    ?? FactRemediation.BuildFileAutogrowthAction(finding) // advisory copy-paste (no handler)
                    ?? FactRemediation.BuildMissingIndexAction(finding);  // missing-index CREATE — copy-paste only
            }

            // 7. Insert the survivors in one batched pass, persisting remediation_action_json —
            //    UNLESS the window was anchored at a past instant (#2506), in which case the pass is
            //    exploratory and writes nothing. The findings are still built, enriched and returned in
            //    full; only the row is withheld, because the row would claim to be a current
            //    observation. AnalysisContext.PersistFindings carries the whole argument.
            if (context.PersistFindings)
            {
                await _findingStore.InsertFindingsAsync(findings, context);
            }

            phases.Mark("remediation build and store");
            phases.ReachedFindings = true;
            LastAnalysisTime = DateTime.UtcNow;

            // 8. Notify listeners. Gated with the insert for the same reason and not a weaker one:
            //    this event is how findings reach notification, and an alert about last Tuesday
            //    delivered today is the persistence problem with a shorter fuse.
            if (context.PersistFindings)
            {
                AnalysisCompleted?.Invoke(this, new AnalysisCompletedEventArgs
                {
                    ServerId = context.ServerId,
                    ServerName = context.ServerName,
                    Findings = findings,
                    AnalysisTime = LastAnalysisTime.Value
                });
            }

            AppLogger.Info("AnalysisService",
                $"Analysis complete for {context.ServerName}: {findings.Count} finding(s), " +
                $"highest severity {(findings.Count > 0 ? findings.Max(f => f.Severity) : 0):F2}" +
                (context.PersistFindings ? string.Empty : " (anchored window, exploratory, not persisted)"));

            _passFailures.Succeeded(context.ServerId);
            return findings;
        }
        catch (Exception ex) when (AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* #2443: the predicate moved to AnalysisAbandon.IsExpected, unchanged — signalled token
               AND OperationCanceledException — because the store layer now needs the same judgement
               at forty-odd catch sites, and two copies of it would drift. */
            /* #2412: the pass was abandoned because it outlived its budget (or the app is
               stopping), which is not a fault and must not read as one. Whatever this pass would
               have written is gone; the next scheduled pass recomputes it from the store.

               Both halves of the filter are load-bearing, and the TYPE half especially so here.
               This token fires on TIMEOUT as well as at shutdown, so it is signalled during
               ordinary running — a blanket `Exception` filter would relabel any genuine fault
               that happened to land after the budget elapsed as abandonment and drop it to Info,
               burying the one line of evidence it left. OperationCanceledException is what the
               checkpoints throw, and what DuckDB's own duckdb_interrupt surfaces, so nothing the
               cancellation actually produces is lost by naming it. This is the Darling twin's
               AnalysisShutdown.IsExpectedAbandon discipline — signalled token AND a shape the
               cancellation really produces — narrowed to the one shape that arises here. */
            AppLogger.Info("AnalysisService",
                $"Analysis abandoned for {context.ServerName}: this pass's findings are lost by design; the next pass recomputes them ({ex.Message})");
            return [];
        }
        catch (Exception ex)
        {
            /* The exception is written on the first failure of a streak only: a store fault that persists lands here
               for every server on every scheduled pass. */
            _passFailures.Failed("AnalysisService", context.ServerId, $"Analysis failed for {context.ServerName}: {ex.Message}", ex);
            return [];
        }
        finally
        {
            /* #11734: every exit between the start and the append (an early return, a fault, the pass's own cancellation) cancels the
               attribution started beside the fact pass and waits for it, so no task outlives the pass. The guard flag is cleared after the
               wait, on every path, whatever the wait throws. */
            try
            {
                try
                {
                    if (attributionBeside is { } unfinished)
                        await EndAttributionBesideFactsAsync(unfinished);
                }
                finally
                {
                    /* #11246: the bad actor read started beside the fact pass ends with the pass when the drill-down never took it. */
                    if (context.BadActorFactsFound is not null)
                        await _drillDown.EndBadActorReadEarlyAsync(context);
                }
            }
            finally
            {
                IsAnalyzing = false;
            }
        }
    }

    /// <summary>
    /// The anomaly detector's facts for a pass whose fact collection has ended (#11246, #11908). When the collector started the detector
    /// beside its own collectors it also waited for it to settle, so this only returns its facts, which follow the collectors' as they do
    /// when the detector runs after collection. A failure of the read is thrown here, where the detector's own would be. When no collector
    /// started one (a pass at width 1, or a window with no observed time that the caller gates) the detector runs now.
    /// </summary>
    private Task<List<Fact>> TakeAnomaliesAsync(AnalysisContext context) =>
        context.AnomalyReadBesideFamilies is { Run: { } anomalyRead } ? anomalyRead : _anomalyDetector.DetectAnomaliesAsync(context);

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
    /// callers' unobserved envelope keeps describing exactly the point-in-time facts it names.</para>
    ///
    /// <para>#11908: the detector's read starts beside the fact collectors, as <c>analyze_server</c>'s does (#11246), so the read pays the
    /// longer of the two and not their sum. The facts, their order and the collection caveats are the ones the detector gave when it ran
    /// after collection.</para>
    /// </summary>
    public async Task<(List<Fact> Facts, WindowCoverage? Coverage, CollectionCaveatState Caveats)> CollectAndScoreFactsAsync(
        int serverId, string serverName, int hoursBack = 4, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        var timeRangeEnd = asOfUtc ?? UtcNow;
        var timeRangeStart = timeRangeEnd.AddHours(-hoursBack);

        var context = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = timeRangeStart,
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            WindowEndsAtClock = asOfUtc is null,
            CancellationToken = cancellationToken,
            /* #9195: get_analysis_facts is an interactive read. The plan check answers from what the background pass cached and
               fetches at most the allowance's few plans (3 fetches, 3 s). */
            InteractiveRead = true,
            InteractiveFetches = new InteractivePlanFetchAllowance(),
            /* #11908: the detector's read starts beside the collectors, as analyze_server's does (#11246). The collector starts it only on
               a pass wider than 1, so both widths are set the way the on-demand pass sets them. */
            FamilyParallelism = DuckDbFactCollector.MaxFamilyParallelism,
            DetectorParallelism = AnomalyDetector.MaxDetectorParallelism,
            AnomalyReadBesideFamilies = new AnomalyReadBesideFamilies(_anomalyDetector.DetectAnomaliesAsync)
        };
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        /* #9195: the read lock wait of every store read this call makes, for the slow-read line. */
        using var lockWaits = ReadLockWaitTally.Begin();
        /* #9195: the profile files this call writes when DuckDbReadProfile is on, named on the slow-read line. */
        using var profiles = DuckDbProfileTrail.Begin();
        context.SeparatelyMonitoredDatabases ??= ResolveSeparatelyMonitoredDatabases(serverId);
        await SecondaryReplicaScope.EnsureAsync(_duckDb, context); /* #5558 */
        var scopeTime = System.Diagnostics.Stopwatch.GetElapsedTime(readStarted);

        try
        {
            var passStarted = System.Diagnostics.Stopwatch.GetTimestamp();
            var facts = await _collector.CollectFactsAsync(context);
            var passTime = System.Diagnostics.Stopwatch.GetElapsedTime(passStarted);
            var detectorTime = TimeSpan.Zero;
            if (context.ObservedDurationMs > 0)
            {
                /* Same detector, same context, same position as the pass (#3691). A collector that
                   observed the window but emitted no fact does not short-circuit this: the detector reads
                   the store on its own and its facts are part of what this read shows. #11908: the collector
                   started the detector beside its own reads, so this times only what the read waited for after them. */
                var detectorStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                var anomalies = await TakeAnomaliesAsync(context);
                facts.AddRange(anomalies);
                detectorTime = System.Diagnostics.Stopwatch.GetElapsedTime(detectorStarted);
            }
            ReportSlowFactsRead(serverName, serverId, System.Diagnostics.Stopwatch.GetElapsedTime(readStarted), scopeTime, passTime, detectorTime, lockWaits, context.InteractiveFetches, profiles,
                detectorBeside: context.AnomalyReadBesideFamilies?.Run is not null);
            if (facts.Count == 0) return (facts, context.Coverage, CollectionCaveatState.From(context));
            _scorer.ScoreAll(facts);
            return (facts, context.Coverage, CollectionCaveatState.From(context));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: cancellation (an abandoned MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. */
            AppLogger.Error("AnalysisService", $"Fact collection or anomaly detection failed for {serverName}: {ex.Message}");
            return ([], null, CollectionCaveatState.From(context));
        }
    }

    /// <summary>
    /// #11246: one Information line when an on-demand <c>analyze_server</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>, with
    /// the time split between the pass's phases and the call's own (the remediation state read and the reply build).
    /// </summary>
    internal static void ReportAnalyzeServerPhases(string server, TimeSpan total, AnalysisPhaseSplit? pass, AnalysisPhaseSplit tail)
    {
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        AppLogger.Info("AnalysisService", AnalysisPhaseSplit.DescribeCall($"analyze_server for {server}", total, pass, tail));
    }

    /// <summary>
    /// #9195: one Information line when the facts read took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>, with the time
    /// split between its steps. The "Fact collection took" line times the fact pass alone, and a field read ran about 2 s longer
    /// than that pass: this line says whether the rest went to the secondary replica read, the anomaly detector or neither
    /// (the scope and the other small steps before the pass). Scoring runs after the line and is in memory.
    /// </summary>
    private static void ReportSlowFactsRead(
        string serverName, int serverId, TimeSpan total, TimeSpan scope, TimeSpan pass, TimeSpan detector, ReadLockWaitTally lockWaits,
        InteractivePlanFetchAllowance? planFetches, DuckDbProfileTrail profiles, bool detectorBeside = false)
    {
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        /* #11908: a detector that ran beside the fact pass overlaps it, so its time is the wait after the pass and the line says so: the
           four figures still add up to the total, and the reader does not take the detector's own read time for the wait. */
        var detectorLabel = detectorBeside ? "anomaly detector after the fact pass (it ran beside the pass)" : "anomaly detector";
        AppLogger.Info("AnalysisService",
            $"Analysis facts read took {Ms(total)} ms for {serverName} (server {serverId}): secondary replica scope {Ms(scope)} ms, " +
            $"fact pass {Ms(pass)} ms, {detectorLabel} {Ms(detector)} ms, other {Ms(total - scope - pass - detector)} ms, " +
            $"plan fetches {planFetches?.Fetches ?? 0} in {Ms(planFetches?.FetchTime ?? TimeSpan.Zero)} ms (inside the fact pass), " +
            $"{lockWaits.DescribeLockWait()} (inside those){profiles.Describe()}");
    }

    /// <summary>
    /// audit_config's own read (#4192, Darling parity): the collector's narrow family read, never the full
    /// collect + detect + score pass <see cref="CollectAndScoreFactsAsync"/> runs. No coverage witness, no
    /// anomaly detector, no scorer — audit_config projects 8 point-in-time facts and discards WindowCoverage
    /// already, so the full pass was paying for, and this skips, every other family plus the detector's
    /// baseline reads.
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(int serverId, string serverName, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        var timeRangeEnd = asOfUtc ?? DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = timeRangeEnd.AddHours(-1),
            TimeRangeEnd = timeRangeEnd,
            AsOfUtc = asOfUtc,
            CancellationToken = cancellationToken,
            /* #5558: audit_config reads only server-level facts, so no AG read is paid for (Darling parity). */
            SecondaryReplicaDatabases = SecondaryReplicaScope.NoneSkipped
        };

        try
        {
            return await _collector.CollectConfigAuditFactsAsync(context);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: cancellation (an abandoned MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. */
            AppLogger.Error("AnalysisService", $"Config-audit fact collection failed for {serverName}: {ex.Message}");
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
    /// (<c>AnomalyDetector</c> passes <c>context.TimeRangeStart</c>), so the default same-hour-yesterday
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
    ///
    /// <para>#9957: <paramref name="windowsEndAtClock"/> is true when the comparison window's end is the clock (no <c>as_of</c>), and so is the
    /// baseline window's, which hangs off it. Each window's plan regression cost read then ends at the newest row the store holds up to its
    /// end, so a repeated compare between two collections shares the scan of both windows. False keeps every window's exact bounds.</para>
    ///
    /// <para>#9195: <paramref name="interactive"/> is true for <c>compare_analysis</c>, a read someone is waiting on: both windows'
    /// plan checks then answer from the outcomes a background pass cached, and share one allowance of at most 3 live plan
    /// fetches in 3 s for the pairs it lacks. The config-change attribution inside the pass leaves it false, so the pass keeps
    /// fetching under its own budget.</para>
    ///
    /// <para>#11734: <paramref name="overlapWindows"/> is true when someone waits on the pass that calls this (the attribution of an
    /// on-demand <c>analyze_server</c>). The two windows are then collected at the same time, as an interactive compare's are, and
    /// nothing else of the interactive read applies: the plan checks keep the pass's own fetch budget and no slow-read line is written.
    /// False keeps the windows one after the other, the scheduled pass.</para>
    /// </summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068:CancellationToken parameters must come last",
        Justification = "The token stays where it was: callers pass it positionally, and a bool ahead of it would turn that " +
                        "argument into a compile error at each of them. Appending the flag is the edit that cannot rebind a call.")]
    public Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts, WindowCoverage? BaselineCoverage, WindowCoverage? ComparisonCoverage, IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlySet<string>? BaselineSecondaries, IReadOnlySet<string>? ComparisonSecondaries)> ComparePeriodsAsync(
        int serverId, string serverName,
        DateTime baselineStart, DateTime baselineEnd,
        DateTime comparisonStart, DateTime comparisonEnd,
        CancellationToken cancellationToken = default, bool interactive = false, bool windowsEndAtClock = false, bool overlapWindows = false) =>
        ComparePeriodsSharingAsync(serverId, serverName, baselineStart, baselineEnd, comparisonStart, comparisonEnd, interactive, windowsEndAtClock, overlapWindows, null, cancellationToken);

    /// <summary>
    /// <see cref="ComparePeriodsAsync"/> with the plan regression read an on-demand pass shares (#11985): <paramref name="sharedRead"/> is the pass's, and
    /// the compare's read takes the pass's window as a third window and hands its rows over. Null reads the two windows alone.
    /// </summary>
    internal async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts, WindowCoverage? BaselineCoverage, WindowCoverage? ComparisonCoverage, IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlySet<string>? BaselineSecondaries, IReadOnlySet<string>? ComparisonSecondaries)> ComparePeriodsSharingAsync(
        int serverId, string serverName,
        DateTime baselineStart, DateTime baselineEnd,
        DateTime comparisonStart, DateTime comparisonEnd,
        bool interactive, bool windowsEndAtClock, bool overlapWindows, DuckDbFactCollector.PlanRegressionSharedRead? sharedRead, CancellationToken cancellationToken)
    {
        /* #9195: one allowance for the whole call, so the two windows together make at most 3 fetches in 3 s. */
        var allowance = interactive ? new InteractivePlanFetchAllowance(total: InteractivePlanFetchTime) : null;
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        using var lockWaits = ReadLockWaitTally.Begin();
        var baselineContext = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = baselineStart,
            TimeRangeEnd = baselineEnd,
            WindowEndsAtClock = windowsEndAtClock,
            CancellationToken = cancellationToken,
            InteractiveRead = interactive,
            InteractiveFetches = allowance
        };

        var comparisonContext = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = comparisonStart,
            TimeRangeEnd = comparisonEnd,
            WindowEndsAtClock = windowsEndAtClock,
            CancellationToken = cancellationToken,
            InteractiveRead = interactive,
            InteractiveFetches = allowance
        };
        baselineContext.SeparatelyMonitoredDatabases ??= ResolveSeparatelyMonitoredDatabases(serverId);
        comparisonContext.SeparatelyMonitoredDatabases = baselineContext.SeparatelyMonitoredDatabases;
        if (sharedRead is not null)
        {
            /* #11985: with no paired cost read there is no read to take the pass's window, so the pass reads its own. */
            if (PairsCompareCostReads) _collector.JoinSharedPlanRegressionRead(sharedRead, baselineContext, comparisonContext);
            else sharedRead.NotShared();
        }

        /* #5558: NOT copied across like the list above: the two windows can straddle a failover, and each window
           uses the role at its own end. */
        await SecondaryReplicaScope.EnsureAsync(_duckDb, baselineContext);
        await SecondaryReplicaScope.EnsureAsync(_duckDb, comparisonContext);

        try
        {
            /* #9994: the plan regression cost statement scans the archive for 14 days before each window, and the two windows' scans
               are nearly the same rows. One scan reads both windows' rows into the keep, and each fact pass takes its own from it. */
            List<Fact> baselineFacts;
            List<Fact> comparisonFacts;
            if ((interactive || overlapWindows) && OverlapsCompareSteps)
            {
                /* A read someone is waiting on (a compare_analysis, or the attribution of an on-demand pass, #11734) runs the scan and the two fact passes at the same time, each on a thread of its
                   own: DuckDB.NET's async completes on the calling thread (see DuckDbInitializer's LockReleaser), so steps awaited
                   on one thread cannot overlap. The facts and their order are the ones the steps give one after another. */
                (baselineFacts, comparisonFacts) = await _collector.CollectFactsForBothAsync(baselineContext, comparisonContext, PairsCompareCostReads);
            }
            else
            {
                /* The config-change attribution inside a scheduled pass has nobody waiting, so its windows are read one after the other. */
                if (PairsCompareCostReads) await _collector.ReadPlanRegressionCostForBothAsync(baselineContext, comparisonContext);
                baselineFacts = await _collector.CollectFactsAsync(baselineContext);
                comparisonFacts = await _collector.CollectFactsAsync(comparisonContext);
            }

            if (interactive) ReportSlowComparisonRead(serverName, serverId, System.Diagnostics.Stopwatch.GetElapsedTime(readStarted), lockWaits, allowance);

            _scorer.ScoreAll(baselineFacts);
            _scorer.ScoreAll(comparisonFacts);

            var dispersion = await LookUpDispersionAsync(serverId, serverName, baselineFacts, comparisonFacts, comparisonStart, cancellationToken);

            return (baselineFacts, comparisonFacts, baselineContext.Coverage, comparisonContext.Coverage, dispersion,
                baselineContext.SecondaryReplicaDatabases, comparisonContext.SecondaryReplicaDatabases);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: cancellation (an abandoned MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. */
            AppLogger.Error("AnalysisService", $"Period comparison failed for {serverName}: {ex.Message}");
            return ([], [], null, null, new Dictionary<string, BaselineBucket>(), null, null);
        }
    }

    /// <summary>
    /// #9195: the compare read's counterpart of <see cref="ReportSlowFactsRead"/>: one Information line when the two windows' fact
    /// passes took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>, with the plan fetches the call made and their time.
    /// </summary>
    private static void ReportSlowComparisonRead(
        string serverName, int serverId, TimeSpan total, ReadLockWaitTally lockWaits, InteractivePlanFetchAllowance? planFetches)
    {
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        static long Ms(TimeSpan t) => (long)t.TotalMilliseconds;
        AppLogger.Info("AnalysisService",
            $"Analysis comparison read took {Ms(total)} ms for {serverName} (server {serverId}): " +
            $"plan fetches {planFetches?.Fetches ?? 0} in {Ms(planFetches?.FetchTime ?? TimeSpan.Zero)} ms (inside the fact passes), " +
            $"{lockWaits.DescribeLockWait()} (inside those)");
    }

    /// <summary>
    /// The baseline buckets <see cref="ComparePeriodsAsync"/> hands to the comparison, one per metric some
    /// compared key is measured in. Its own try: see the summary above for why a failed baseline read
    /// degrades to "no dispersion" rather than failing the comparison.
    /// </summary>
    private async Task<IReadOnlyDictionary<string, BaselineBucket>> LookUpDispersionAsync(
        int serverId, string serverName, List<Fact> baselineFacts, List<Fact> comparisonFacts, DateTime comparisonStart, CancellationToken cancellationToken = default)
    {
        var dispersion = new Dictionary<string, BaselineBucket>(StringComparer.Ordinal);
        try
        {
            foreach (var metric in ComparisonBanding.DispersionMetricsFor(baselineFacts, comparisonFacts))
                dispersion[metric] = await _baselineProvider.GetBaselineAsync(serverId, metric, comparisonStart, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: cancellation (an abandoned MCP read) must reach the caller as OperationCanceledException,
               not be swallowed into an empty result and logged as a fault. */
            AppLogger.Warn("AnalysisService", $"Baseline dispersion lookup failed for {serverName}; compare_analysis bands every key by the absolute rule: {ex.Message}");
            dispersion.Clear();
        }
        return dispersion;
    }

    /// <summary>
    /// #7005: the collector-data probe the MCP analysis reads take their window floor from: the same shared <see cref="LocalDataService"/>
    /// window-floor read every other windowed tool uses, over the store this service reads. The floor is the data the analysis scores
    /// (the <c>wait_stats</c> relation, the anchor <c>analyze_server</c> itself requires), not the stored findings, which a quiet
    /// pass never writes.
    /// </summary>
    internal LocalDataService CollectorWindowProbe() => new(_duckDb);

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
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null)
    {
        return await _findingStore.GetRecentFindingsAsync(serverId, hoursBack, limit, asOfUtc);
    }

    /// <summary>
    /// Mutes a finding pattern so it won't appear in future runs and returns what the write did — a new row or
    /// an existing one (#3653 A15/A16; the store throws on failure, so <see cref="MuteRegistration.Failed"/> is
    /// the Darling twin's arm). An empty <see cref="AnalysisFinding.StoryPath"/> means the caller knows only the
    /// hash (the MCP entry point does) and the store resolves the path from the retained findings; see
    /// <see cref="FindingStore.MuteStoryAsync"/> for the placeholder it writes when none carries the hash.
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
    /// Removes the mute registered for a story pattern in one scope and returns the registry rows it removed;
    /// the write behind the MCP unmute verb. <paramref name="serverId"/> null or 0 is the all-servers scope. A
    /// pass-through to <see cref="FindingStore.UnmuteStoryAsync"/>, which says why it holds the write lock.
    /// </summary>
    public Task<IReadOnlyList<RemovedMute>> UnmuteFindingAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default) =>
        _findingStore.UnmuteStoryAsync(serverId ?? 0, storyPathHash, cancellationToken);

    /// <summary>
    /// How many stored findings carry <paramref name="storyPathHash"/> for one server (or every server when
    /// <paramref name="serverId"/> is null / the all-servers sentinel 0) — the MCP mute verb's <c>matched_now</c>
    /// disclosure (#3541 A14). A pass-through to <see cref="FindingStore.CountStoredFindingsAsync"/>; see its
    /// note for why this is reported beside the mute and not used to refuse it. Matches the Darling twin.
    /// </summary>
    public Task<long> CountStoredFindingsAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default) =>
        _findingStore.CountStoredFindingsAsync(serverId, storyPathHash, cancellationToken);

    /// <summary>
    /// Cleans up old findings beyond the retention period. Defaults to the shared horizon
    /// (<see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/>) so this wrapper and the
    /// store method it forwards to cannot disagree about the window when a caller names none —
    /// the scheduler passes it explicitly, and the tests pass 0 to purge everything.
    /// </summary>
    public async Task CleanupAsync(int retentionDays = AnalysisRetentionDefaults.FindingsRetentionDays)
    {
        await _findingStore.CleanupOldFindingsAsync(retentionDays);
    }

    /// <summary>
    /// The <c>server_config</c> snapshots the config-change attribution diffs (#3653 A10, Q2): every capture
    /// inside the pass window PLUS the last capture before it — the diff baseline, without which a change
    /// first seen on the first in-window capture is invisible (the WINDOWING rule every history reader
    /// follows; see <c>ConfigChangeDiff</c>). Reads the <c>v_server_config</c> view like the Lite fact
    /// collector does. <c>$1</c> server_id, <c>$2</c> window start, <c>$3</c> window end. The Darling twin
    /// (<c>DarlingAnalysisService.ServerConfigSnapshotsForAttributionSql</c>) is the same statement over the
    /// collector table. The subquery's COALESCE covers a server with no capture before the window: the bound
    /// then becomes the window start and the in-window captures are read alone, which the diff answers with
    /// "no change" (it needs two captures) rather than a fabricated one.
    /// </summary>
    internal const string ServerConfigSnapshotsForAttributionSql = @"
SELECT capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced
FROM v_server_config
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM v_server_config WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY configuration_name, capture_time";

    /// <summary>
    /// The <c>database_config</c> snapshots the attribution diffs (#3653 A10, slice two): the same window
    /// rule as <see cref="ServerConfigSnapshotsForAttributionSql"/> over the WIDE <c>sys.databases</c> row,
    /// the 27 option columns CAST to VARCHAR in <c>ConfigChangeDiff.DatabaseConfigChangeSettingNames</c>
    /// ORDER, which the diff walks positionally (the Configuration Changes tab's projection,
    /// <c>LocalDataService.ReadDatabaseConfigSnapshotsAsync</c>, bounded below as well as above;
    /// <c>ConfigChangeAttributionTests</c> pins the order against the diff's list). Reads the
    /// <c>v_database_config</c> view like the Lite fact collector does. <c>$1</c> server_id, <c>$2</c> window
    /// start, <c>$3</c> window end. The Darling twin is <c>DarlingAnalysisService.DatabaseConfigSnapshotsForAttributionSql</c>.
    /// </summary>
    internal const string DatabaseConfigSnapshotsForAttributionSql = @"
SELECT capture_time, database_name,
       CAST(state_desc AS VARCHAR), CAST(compatibility_level AS VARCHAR), CAST(collation_name AS VARCHAR),
       CAST(recovery_model AS VARCHAR), CAST(is_read_only AS VARCHAR), CAST(is_auto_close_on AS VARCHAR),
       CAST(is_auto_shrink_on AS VARCHAR), CAST(is_auto_create_stats_on AS VARCHAR),
       CAST(is_auto_update_stats_on AS VARCHAR), CAST(is_auto_update_stats_async_on AS VARCHAR),
       CAST(is_read_committed_snapshot_on AS VARCHAR), CAST(snapshot_isolation_state AS VARCHAR),
       CAST(is_parameterization_forced AS VARCHAR), CAST(is_query_store_on AS VARCHAR),
       CAST(is_encrypted AS VARCHAR), CAST(is_trustworthy_on AS VARCHAR), CAST(is_db_chaining_on AS VARCHAR),
       CAST(is_broker_enabled AS VARCHAR), CAST(is_cdc_enabled AS VARCHAR),
       CAST(is_mixed_page_allocation_on AS VARCHAR), CAST(log_reuse_wait_desc AS VARCHAR),
       CAST(page_verify_option AS VARCHAR), CAST(target_recovery_time_seconds AS VARCHAR),
       CAST(delayed_durability AS VARCHAR), CAST(is_accelerated_database_recovery_on AS VARCHAR),
       CAST(is_memory_optimized_enabled AS VARCHAR), CAST(is_optimized_locking_on AS VARCHAR)
FROM v_database_config
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM v_database_config WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY database_name, capture_time";

    /// <summary>
    /// The <c>trace_flags</c> snapshots the attribution set-diffs (#3653 A10, slice two): the same window rule
    /// over the per-enabled-flag rows. The baseline subquery finds the last capture WITH rows before the window
    /// — the collector writes none when no flag is enabled, so a zero-flag capture is invisible here and to the
    /// diff alike (the blind spot <c>ConfigChangeAttribution</c>'s remarks state). <c>$1</c> server_id, <c>$2</c>
    /// window start, <c>$3</c> window end. The Darling twin is <c>DarlingAnalysisService.TraceFlagSnapshotsForAttributionSql</c>.
    /// </summary>
    internal const string TraceFlagSnapshotsForAttributionSql = @"
SELECT capture_time, trace_flag, status, is_global, is_session
FROM v_trace_flags
WHERE server_id = $1
AND   capture_time <= $3
AND   capture_time >= COALESCE(
        (SELECT MAX(capture_time) FROM v_trace_flags WHERE server_id = $1 AND capture_time < $2),
        $2)
ORDER BY capture_time, trace_flag";

    /// <summary>
    /// How much wider than the exact span the trace-anchor read's first filter is, on each side (#4821). SQL
    /// filters the server-local <c>event_time</c> against the span's bounds shifted into the server's frame;
    /// a line near a daylight-saving change can sit up to an hour from where that shift puts it, so the bounds
    /// are opened by an hour and the exact span is applied in C# after each row is converted.
    /// </summary>
    private const int RoughFilterMarginMinutes = 60;

    /// <summary>
    /// The default trace's sp_configure lines for the attribution's trace anchor (#3740): every stored
    /// <c>ErrorLog</c> row carrying msg 15457 (<see cref="ConfigChangeAttribution.ReconfigureMessageNumber"/>)
    /// whose event time falls in <c>($2, $3]</c> (the caller's rough bounds, see below). Selected on <c>error_number</c>, not on the text — the number
    /// is populated on the row and does not change with the instance's language; the attribution parses the
    /// text afterwards. Reads the <c>v_default_trace_events</c> archive view (hot UNION parquet) like the
    /// System Events read does, so a line that has already aged into parquet still anchors.
    ///
    /// <para><b>The stored <c>event_time</c> is the monitored server's LOCAL wall clock</b> —
    /// <c>fn_trace_gettable</c>'s <c>StartTime</c>, stored raw — while the capture times this span is made of
    /// are naive UTC. Lite converts in C# rather than SQL, as <c>LocalDataService.GetDefaultTraceEventsAsync</c>
    /// does: the caller shifts BOTH bounds into the server's frame by the server's clock
    /// (<see cref="ServerClock"/>), opened by <see cref="RoughFilterMarginMinutes"/> on each side so this
    /// statement is only a first filter, then converts each returned row to UTC with the offset in force at
    /// that row and keeps the lines inside the exact span (#4821). A single collected offset put a line stamped
    /// across a daylight-saving change an hour off. The Darling twin,
    /// <c>DarlingAnalysisService.ReconfigureTraceLinesForAttributionSql</c>, spells the same de-skew in SQL.</para>
    /// </summary>
    internal const string ReconfigureTraceLinesForAttributionSql = @"
SELECT event_time, text_data
FROM v_default_trace_events
WHERE server_id = $1
AND   error_number = 15457
AND   event_time > $2
AND   event_time <= $3
ORDER BY event_time";

    /// <summary>
    /// Step 2.5 of the pass (#3653 A10, Q2 and slice two): if a configuration value was first observed
    /// changed inside the pass window — a <c>sys.configurations</c> setting, a <c>sys.databases</c> option on
    /// one database, or a trace flag — run <see cref="ComparePeriodsAsync"/> over the four hours before the
    /// change and the (clamped) four hours after it, band the result with
    /// <see cref="ComparisonBanding.Compare"/> exactly as <c>compare_analysis</c> would, and append ONE
    /// <c>CONFIG_CHANGED</c> fact carrying the verdict. <see cref="ConfigChangeAttribution"/> holds the
    /// design — why one fact, why Information, which clock "the change" is on, why changes of different
    /// families observed at one connect are one event; this method is the store reads and the wiring, twin to
    /// <c>DarlingAnalysisService.AttributeConfigChangesAsync</c>.
    ///
    /// <para><b>Three families, three reads, one event list.</b> Each family's snapshots are read with the
    /// same window rule, diffed through its <c>ConfigChangeDiff</c> arm, mapped onto
    /// <see cref="ConfigChangeAttribution.SettingChange"/> in one LINQ line per family (the database family
    /// dropping <c>log_reuse_wait_desc</c> through <see cref="ConfigChangeAttribution.IsAttributableDatabaseSetting"/>
    /// — a status, not an option), and grouped into events against ITS OWN capture times (the three collectors
    /// stamp their own <c>capture_time</c>, seconds apart at one connect, so a shared list would put a
    /// same-connect sibling capture where the previous connect belongs).
    /// <see cref="ConfigChangeAttribution.MergeSameConnectEvents"/> then folds same-connect events across
    /// families, and the most recent event is the card's subject.</para>
    ///
    /// <para><b>Two clocks, in order (#3740).</b> The snapshot diff says WHAT changed and when it was first
    /// observed; the default trace's sp_configure line, when the store holds one for the same option in the
    /// span between the two captures, says WHEN it changed. <see cref="ResolveTraceAnchorAsync"/> reads and
    /// joins those lines; the compare and the fact anchor on the trace's time when the join resolves and on
    /// the observation otherwise, and the fact says which. The trace read is the server family's alone — the
    /// other two have no trace subject the store holds (measured; see the attribution's remarks) — so it runs
    /// only when the subject event holds a server setting. It has its own catch inside this method's: a fault
    /// there costs the pass the trace anchor, not the card.</para>
    ///
    /// <para><b>Cost.</b> A compare is two full fact collections (the collector's thirty-one reads, twice)
    /// plus the baseline lookups, inside the pass budget. It runs only when a change is in-window — the
    /// snapshot read alone is the steady-state cost, one small query — and at most once per pass (the most
    /// recent event). The compare's contexts are not wired to the pass token (<see cref="ComparePeriodsAsync"/>'s
    /// public shape is <c>compare_analysis</c>'s); the pass's boundary checks bracket the call.</para>
    ///
    /// <para><b>Its own catch.</b> Like every collector read: a store fault here degrades to "no card" with
    /// one Warning naming why, and an abandonment propagates to the pass's single classified line (#2443).
    /// <see cref="ComparePeriodsAsync"/> swallows its own faults and returns empties with null coverage;
    /// that shape is passed through as <c>compare_unavailable</c> on the fact, so a change is still recorded
    /// when its compare could not run.</para>
    /// </summary>
    private async Task AttributeConfigChangesAsync(AnalysisContext context, List<Fact> facts)
    {
        if (await BuildConfigChangeFactAsync(context) is { } attributionFact)
            facts.Add(attributionFact);
    }

    /// <summary>
    /// The attribution's reads, compare and card (see <see cref="AttributeConfigChangesAsync"/>), returned rather than appended. It reads
    /// only the context's server, window and token, never the pass's facts, so a pass someone waits on starts it beside the fact pass
    /// (<see cref="StartAttributionBesideFacts"/>) and appends the card where the serial pass does. Null when no change is in the window or
    /// the attribution failed (its own catch logs the failure).
    /// </summary>
    private async Task<Fact?> BuildConfigChangeFactAsync(AnalysisContext context)
    {
        try
        {
            ConfigChangeAttributionStartedForTests?.Invoke();

            var snapshots = new List<ConfigChangeDiff.ServerConfigSnapshot>();
            using (var readLock = _duckDb.AcquireReadLock(context.CancellationToken))
            using (var connection = _duckDb.CreateConnection())
            {
                await connection.OpenAsync(context.CancellationToken);
                using var cmd = connection.CreateCommand();
                cmd.CommandText = ServerConfigSnapshotsForAttributionSql;
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    snapshots.Add(new ConfigChangeDiff.ServerConfigSnapshot(
                        reader.GetDateTime(0),
                        reader.IsDBNull(1) ? "" : reader.GetString(1),
                        reader.IsDBNull(2) ? null : Convert.ToInt64(reader.GetValue(2)),
                        reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
                        reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                        reader.IsDBNull(5) ? null : reader.GetBoolean(5)));
                }
            }

            var databaseSnapshots = await ReadDatabaseConfigSnapshotsAsync(context);
            var traceFlagSnapshots = await ReadTraceFlagSnapshotsAsync(context);
            var emptyTraceFlagRuns = await ReadEmptyTraceFlagRunsAsync(context);

            var serverEvents = ConfigChangeAttribution.GroupIntoEvents(
                ConfigChangeDiff.DiffServerConfigChanges(snapshots, context.TimeRangeStart, context.TimeRangeEnd)
                    .Select(c => (c.ChangeTime, new ConfigChangeAttribution.SettingChange(
                        c.ConfigurationName, c.OldValueConfigured, c.NewValueConfigured, c.OldValueInUse, c.NewValueInUse, c.RequiresRestart))),
                snapshots.Select(s => s.CaptureTime));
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
            var anchor = (latest.Families & ConfigChangeAttribution.ChangeFamily.ServerConfig) != 0
                ? await ResolveTraceAnchorAsync(context, latest)
                : null;
            var anchorTime = ConfigChangeAttribution.AnchorTime(latest, anchor);
            var windows = ConfigChangeAttribution.WindowsFor(anchorTime, context.TimeRangeEnd);

            context.CancellationToken.ThrowIfCancellationRequested();
            var (before, after, beforeCoverage, afterCoverage, dispersion, _, _) = await ComparePeriodsSharingAsync(
                context.ServerId, context.ServerName,
                windows.BeforeStart, windows.BeforeEnd,
                windows.AfterStart, windows.AfterEnd,
                interactive: false, windowsEndAtClock: false, overlapWindows: context.OverlapAttributionWindows,
                sharedRead: _collector.SharedPlanRegressionReadOf(context), cancellationToken: context.CancellationToken);

            /* Both coverages null is ComparePeriodsAsync's own catch (collection threw); an empty compare
               over OBSERVED windows is the "nothing moved" answer and is banded like any other. */
            var compare = beforeCoverage is null && afterCoverage is null
                ? null
                : ComparisonBanding.Compare(before, after, dispersion, ConfigChangeAttribution.CoverageCaveatFor(beforeCoverage, afterCoverage));

            var attributionFact = ConfigChangeAttribution.BuildFact(
                context.ServerId, latest, events.Count - 1, windows, compare, beforeCoverage, afterCoverage, anchor);

            /* The log reports the CARD's counts, not the compare's raw ones: a pass whose card says "not yet
               comparable" must not log "1 better" for the same row (#4729). Stable stays the compare's. */
            var worse = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaWorse);
            var better = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaBetter);
            var notYetComparable = (int)attributionFact.Metadata.GetValueOrDefault(ConfigChangeAttribution.MetaNotYetComparable);

            AppLogger.Info("AnalysisService",
                $"Configuration change attributed for {context.ServerName} ({latest.Families}): {string.Join(ConfigChangeAttribution.SettingSeparator, latest.Changes.Select(c => c.Name))} " +
                $"{(anchor is null ? "first observed at" : "changed at")} {anchorTime:u} ({(anchor is null ? "configuration snapshot" : "default trace, msg 15457")}), " +
                $"compare over ±{ConfigChangeAttribution.CompareWindowHours} h ({windows.AfterHoursObserved:0.#} h after so far), " +
                $"{worse} worse, {better} better{(notYetComparable > 0 ? $", {notYetComparable} not yet comparable" : string.Empty)}, {compare?.Stable ?? 0} stable{(compare is null ? " (compare unavailable this pass)" : string.Empty)}");
            return attributionFact;
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Warn("AnalysisService",
                $"Configuration-change attribution failed for {context.ServerName}; the pass continues without the CONFIG_CHANGED card: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// A waited pass (<see cref="AnalysisContext.OverlapAttributionWindows"/>) starts the attribution's work beside its fact pass, on a
    /// pool thread of its own because DuckDB's async reads complete on the calling thread and the store's read lock belongs to the thread
    /// that took it. The work runs over a context that carries only what the attribution reads (server, window, a token linked to the
    /// pass's), so the pass can cancel it on any exit before the card is appended.
    /// </summary>
    private (Task<Fact?> Work, CancellationTokenSource Cancel) StartAttributionBesideFacts(AnalysisContext context, DuckDbFactCollector.PlanRegressionSharedRead? sharedRead)
    {
        var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        var own = new AnalysisContext
        {
            ServerId = context.ServerId,
            ServerName = context.ServerName,
            TimeRangeStart = context.TimeRangeStart,
            TimeRangeEnd = context.TimeRangeEnd,
            CancellationToken = cancel.Token,
            OverlapAttributionWindows = true
        };
        if (sharedRead is not null) _collector.JoinSharedPlanRegressionRead(sharedRead, own);
        return (Task.Run(async () =>
        {
            try
            {
                return await BuildConfigChangeFactAsync(own);
            }
            finally
            {
                /* #11985: an attribution that ends without a compare that took the pass's window (no change in it, a fault, an end) leaves the pass to read its own. */
                sharedRead?.NotShared();
            }
        }), cancel);
    }

    /// <summary>
    /// Ends the attribution <see cref="StartAttributionBesideFacts"/> started when the pass leaves before it appends the card: cancels its
    /// token, waits for the work to finish and disposes the source. It never throws. The pass is ending, so what the work threw (its
    /// own cancellation, or a fault its catch did not take) is not the pass's answer, and the pass's own exception, if any, is the one
    /// that leaves the method.
    /// </summary>
    private static async Task EndAttributionBesideFactsAsync((Task<Fact?> Work, CancellationTokenSource Cancel) beside)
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
    /// <c>database_name</c> — the same walk <c>LocalDataService.ReadDatabaseConfigSnapshotsAsync</c> makes for
    /// the Configuration Changes tab. A NULL column is a null value the diff compares ordinally against the
    /// other capture's. No catch of its own: a fault here is the caller's, and costs the pass the whole card
    /// rather than a family of it, because a card that silently dropped one family would read as "nothing
    /// changed there".
    /// </summary>
    private async Task<List<ConfigChangeDiff.DatabaseConfigSnapshot>> ReadDatabaseConfigSnapshotsAsync(AnalysisContext context)
    {
        var rows = new List<ConfigChangeDiff.DatabaseConfigSnapshot>();
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = DatabaseConfigSnapshotsForAttributionSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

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
    /// <see cref="LocalDataService.EmptyTraceFlagRunsSql"/>. No catch of its own, for the reason
    /// <see cref="ReadDatabaseConfigSnapshotsAsync"/> states.</summary>
    private async Task<List<DateTime>> ReadEmptyTraceFlagRunsAsync(AnalysisContext context)
    {
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);
        using var command = connection.CreateCommand();
        return await LocalDataService.ReadEmptyTraceFlagRunsAsync(
            command, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);
    }

    /// <summary>
    /// The trace-flag family's half of step 2.5's snapshot read (slice two): <see cref="TraceFlagSnapshotsForAttributionSql"/>
    /// into the diff's per-flag record, the same mapping <c>LocalDataService.ReadTraceFlagSnapshotsAsync</c>
    /// makes. No catch of its own, for the reason <see cref="ReadDatabaseConfigSnapshotsAsync"/> states.
    /// </summary>
    private async Task<List<ConfigChangeDiff.TraceFlagSnapshot>> ReadTraceFlagSnapshotsAsync(AnalysisContext context)
    {
        var rows = new List<ConfigChangeDiff.TraceFlagSnapshot>();
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = TraceFlagSnapshotsForAttributionSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new ConfigChangeDiff.TraceFlagSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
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
    /// already true without it, so a store fault here is logged at Warning and costs only the anchor. An
    /// abandonment still propagates to the caller's classified line (#2443).
    ///
    /// <para>The server's clock is read first and used twice — to shift both span bounds into the server's local
    /// frame for the first filter, and to convert each returned row back to UTC — off the ONE resolved clock, so
    /// the bounds and the values cannot disagree about which clock they are in (the discipline
    /// <c>LocalDataService.GetDefaultTraceEventsAsync</c> states for its own parameter). The clock follows the
    /// server's time zone where SQL Server reports one, so a line on the far side of a daylight-saving change
    /// converts with the offset that was in force then (#4821).</para>
    /// </summary>
    internal async Task<ConfigChangeAttribution.TraceAnchor?> ResolveTraceAnchorAsync(
        AnalysisContext context, ConfigChangeAttribution.ChangeEvent change)
    {
        try
        {
            var lines = new List<ConfigChangeAttribution.TraceLine>();
            using (var readLock = _duckDb.AcquireReadLock(context.CancellationToken))
            using (var connection = _duckDb.CreateConnection())
            {
                await connection.OpenAsync(context.CancellationToken);

                /* The server's clock (#4821): its time zone where SQL Server reports one, else the collected
                   fixed offset, else UTC. One offset for the whole span put a line stamped on the far side of a
                   daylight-saving change an hour off. */
                var (utcOffsetMinutes, timeZoneId) = await BaselineProvider.ReadServerClockAsync(
                    connection, context.ServerId, context.CancellationToken);
                var clock = ServerClock.Resolve(timeZoneId, utcOffsetMinutes);

                using var cmd = connection.CreateCommand();
                cmd.CommandText = ReconfigureTraceLinesForAttributionSql;
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                /* Rough server-local bounds: the stored event_time is the server's wall clock, so the UTC span
                   is shifted INTO that frame, and an hour wider on each side so a line near a daylight-saving
                   change cannot fall out of the first filter. The exact span is applied below, on UTC. */
                cmd.Parameters.Add(new DuckDBParameter { Value = clock.ToServerLocal(change.PreviousCaptureTime).AddMinutes(-RoughFilterMarginMinutes) });
                cmd.Parameters.Add(new DuckDBParameter { Value = clock.ToServerLocal(change.ChangeTime).AddMinutes(RoughFilterMarginMinutes) });

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    if (reader.IsDBNull(0))
                        continue;
                    /* Server-local StartTime -> naive UTC with the offset in force at that row, then the exact
                       span, the same (previous capture, change time] the anchor join applies. */
                    var eventTimeUtc = clock.ToUtc(reader.GetDateTime(0));
                    if (eventTimeUtc <= change.PreviousCaptureTime || eventTimeUtc > change.ChangeTime)
                        continue;
                    lines.Add(new ConfigChangeAttribution.TraceLine(
                        eventTimeUtc,
                        reader.IsDBNull(1) ? null : reader.GetString(1)));
                }
            }

            return ConfigChangeAttribution.ResolveServerConfigTraceAnchor(change, lines);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Warn("AnalysisService",
                $"Default-trace anchor lookup failed for {context.ServerName}; the CONFIG_CHANGED card keeps its observation anchor: {ex.Message}");
            return null;
        }
    }

    /// <summary>#5558: the shared one-sentence note when this node holds a secondary copy of any database in an
    /// availability group as of <paramref name="asOfUtc"/> (now when null), else null. Read-back surfaces that list stored
    /// findings (get_analysis_findings) carry it so a short list is not mistaken for a clean bill of health. A failed
    /// read is "no note", never an error.</summary>
    internal Task<string?> GetSecondaryReplicaNoteAsync(
        int serverId, DateTime? asOfUtc = null, CancellationToken cancellationToken = default) =>
        SecondaryReplicaScope.NoteAsync(_duckDb, serverId, asOfUtc, cancellationToken);

    /// <summary>
    /// The insufficient-history message for <paramref name="serverId"/>, or null when it has enough history
    /// OR when the span could not be read: a failed read says nothing about history, so it must not be
    /// reported as "have 0.0 hours".
    /// </summary>
    internal async Task<string?> GetInsufficientHistoryMessageAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var hours = await TryGetTotalDataSpanHoursAsync(serverId, cancellationToken: cancellationToken);
        if (hours is null)
            return null;

        return AnalysisHistoryGate.HasEnoughHistory(hours.Value, MinimumDataHours)
            ? null
            : AnalysisHistoryGate.InsufficientDataMessage(hours.Value, MinimumDataHours);
    }

    /// <summary>
    /// Returns the total span of data collected for a server up to <paramref name="windowEndUtc"/> (all of it when null).
    /// This answers "has this server been monitored long enough?" — separate from
    /// the analysis window. A server with 100 hours of total history can safely
    /// be analyzed over a 4-hour window without dilution. A pass gives its window's end, so a pass as of a past
    /// instant measures the history the server had by then.
    /// </summary>
    /* Internal for AnalysisDataSpanTests (#1809): the span must survive an archive/reset, which is
       only observable with a real DuckDB + parquet fixture. */
    internal async Task<double> GetTotalDataSpanHoursAsync(int serverId, DateTime? windowEndUtc = null, CancellationToken cancellationToken = default)
        => await TryGetTotalDataSpanHoursAsync(serverId, windowEndUtc, cancellationToken) ?? 0;

    /// <summary>
    /// True when the window ends before the oldest row the store holds for the server. Such a window has no history by its
    /// end, which says nothing about how long the server had been monitored by then: retention may have removed those rows,
    /// or the server was not monitored yet. The history gate then measures all the history the store holds, so the pass goes
    /// on to the empty-window answer, which says which of the two it was.
    /// </summary>
    private async Task<bool> WindowEndsBeforeTheOldestRowAsync(AnalysisContext context)
        => await ReadRetentionBoundaryAsync(context.ServerId, context.CancellationToken) is { } boundary
           && context.TimeRangeEnd < boundary.OldestRowUtc;

    /// <summary>
    /// The same span, but null when the read failed (as opposed to 0 for a server with no rows).
    /// </summary>
    internal async Task<double?> TryGetTotalDataSpanHoursAsync(int serverId, DateTime? windowEndUtc = null, CancellationToken cancellationToken = default)
    {
        try
        {
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM v_wait_stats
WHERE server_id = $1" + (windowEndUtc.HasValue ? @"
AND   collection_time <= $2" : "");

            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (windowEndUtc is { } windowEnd)
                cmd.Parameters.Add(new DuckDBParameter { Value = windowEnd });

            var result = await cmd.ExecuteScalarAsync(cancellationToken);
            if (result == null || result is DBNull)
                return 0;

            return Convert.ToDouble(result);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            /* A probe failure reads as "no data yet" — EXCEPT an abandonment, which must not be
               allowed to masquerade as a 0-hour history (#2443). That would turn a cancelled pass
               into an insufficient-data SKIP, which is a different and far calmer-looking answer
               than the one the caller is about to log. */
            return null;
        }
    }

    /// <summary>
    /// The oldest row the store holds for a server in <c>v_wait_stats</c> (the hot table and the parquet archive) and the
    /// retention that bounds it, for the window-empty answer to tell a window retention removed from one collection missed
    /// (#8910). The hot table's <c>retention_days</c> moves rows to the archive and does not delete them, so what bounds the
    /// history is the archive's <see cref="RetentionService.ArchiveRetentionMonths"/>. Null when the server has no row, or when
    /// the read fails: a failed read must not turn an answer into an error, and the answer then keeps its collection
    /// wording. An abandonment is not swallowed. The same unbounded MIN the data-span gate already runs on every pass.
    /// </summary>
    public async Task<RetentionBoundary?> ReadRetentionBoundaryAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT MIN(collection_time) FROM v_wait_stats WHERE server_id = $1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });

            var result = await cmd.ExecuteScalarAsync(cancellationToken);
            if (result is not DateTime oldest)
                return null;

            /* The archive purge deletes a whole month's file once the month start passes the cutoff, so after a purge the oldest
               row sits at the first month start at or after the cutoff, not at the cutoff (RetentionService.OldestRetainedInstant,
               the rule the purge itself follows). The daily purge can lag the cutoff by one interval, which is how far before it
               the oldest row can sit while the purge is running. */
            var now = DateTime.UtcNow;
            return new RetentionBoundary(
                DateTime.SpecifyKind(oldest, DateTimeKind.Utc),
                now.AddMonths(-RetentionService.ArchiveRetentionMonths),
                DateTime.SpecifyKind(RetentionService.OldestRetainedInstant(now), DateTimeKind.Utc) + RetentionBoundary.HorizonSlack,
                now.AddMonths(-RetentionService.ArchiveRetentionMonths) - CollectionBackgroundService.RetentionInterval,
                "wait_stats",
                $"{RetentionService.ArchiveRetentionMonths} months of retention for wait_stats");
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            AppLogger.Warn("AnalysisService", $"The retention boundary read failed; the window-empty answer keeps its collection wording: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// The read-time forcing/automatic-plan-correction state for a set of findings' force-plan targets
    /// (#3652), through the analysis service's own DuckDB handle because the MCP analysis tools hold this
    /// service and no <c>LocalDataService</c>. One statement for every target across the findings
    /// (<see cref="ForcePlanTargetStateReader"/>), keyed for <c>FactRemediation.BuildStructuredRemediation</c>.
    /// Returns the dictionary and a null reason on success; on ANY failure returns null and the reason, so
    /// the caller can put "state unavailable: why" on every target rather than fail the read or — worse —
    /// let the verdict read as eligible by silence. An abandonment is not swallowed (#2443).
    /// </summary>
    public Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> TryGetForcePlanTargetStatesAsync(
        int serverId, IEnumerable<AnalysisFinding> findings, CancellationToken cancellationToken = default) =>
        ReadForcePlanTargetStatesAsync(_duckDb, serverId, findings, cancellationToken);

    /// <summary>
    /// The same read for a caller that holds the store and no analysis service: the Recommendations
    /// cards, through <see cref="FindingStore.TryGetForcePlanTargetStatesAsync"/> (#8542).
    /// </summary>
    internal static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> ReadForcePlanTargetStatesAsync(
        DuckDbInitializer duckDb, int serverId, IEnumerable<AnalysisFinding> findings, CancellationToken cancellationToken = default)
    {
        var targets = new List<ForcePlanTarget>();
        foreach (var finding in findings)
        {
            if (finding.Remediation?.Targets is { Count: > 0 } ts)
                targets.AddRange(ts);
            else
                /* #8542: a finding with no persisted action renders its statements from its drill-down, so
                   its targets are read from there, through the extraction the renderer uses. */
                targets.AddRange(FactRemediation.ExtractPlanRegressionTargets(finding));
        }

        if (targets.Count == 0)
            return (new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer), null);

        try
        {
            /* #7256: a table whose archive holds nothing in the lookback is read as its hot table. */
            var nowUtc = DateTime.UtcNow;
            var plan = await duckDb.PlanArchiveReadAsync(cancellationToken,
                [.. ForcePlanTargetStateReader.ArchivedTables.Select(t => new ArchiveWindow(t, "collection_time", nowUtc - ForcePlanTargetState.Lookback))]);
            using var readLock = duckDb.AcquireReadLock(cancellationToken);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);
            using var command = connection.CreateCommand();
            return (await ForcePlanTargetStateReader.ReadAsync(command, serverId, targets, nowUtc, plan, cancellationToken), null);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            /* The fault's message goes to the log. The reason carries the exception's type only, as Darling's
               reader does (#4316): it is written into the command text a card shows and a notification
               sends, and a DuckDB message can name the store's path. */
            AppLogger.Warn("AnalysisService", $"The forcing and automatic-plan-correction state read failed for server {serverId}: {ex.Message}");
            return (null, $"the forcing and automatic-plan-correction state read failed ({ex.GetType().Name}). Check get_plan_corrections and sys.query_store_plan before forcing.");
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
