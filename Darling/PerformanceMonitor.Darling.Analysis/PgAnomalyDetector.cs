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
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Analysis.Baselines.AnomalyThresholds;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Detects anomalies against time-bucketed baselines (hour x weekday, 30 days): Lite's AnomalyDetector on Darling's
/// Postgres store, with the same detectors, keys and thresholds. A failing detector never fails the run. Z-score for
/// continuous metrics, ratio for rate metrics. Baselines come from <see cref="PgBaselineProvider"/>.
///
/// <para>The <see cref="AnomalyGate"/> fires only when the window PEAK and MEAN both clear (#3653): the peak alone
/// reports more anomalies over longer windows. Value and deviation_sigma are the peak's. Lite reads the same.</para>
///
/// <para>The wait-profile detector pairs them too (#3741), at a 5.0 cutoff with the floor on the peak, since waits are
/// heavy-tailed. <c>current_ms_per_sec</c> stays the peak.</para>
///
/// <para>SQL is Lite-verbatim against the V4 views, bounds naive-UTC Kind-Unspecified and derived from the window
/// (#2506). It is an exposed const so tests pin the dialect.</para>
/// </summary>
public class PgAnomalyDetector : IAnomalyDetector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly PgBaselineProvider _baselineProvider;
    private readonly ILogger? _passLogger;

    /* #9879: the log the current async flow writes to. A detector that runs beside the others writes to a held log of
       its own, which the pass then writes out in detector order. Every other flow writes to the pass's logger. */
    private readonly AsyncLocal<ILogger?> _flowLogger = new();

    internal ILogger? Logger => _flowLogger.Value ?? _passLogger;

    /// <summary>The provider this detector reads its baselines from.</summary>
    internal PgBaselineProvider Baselines => _baselineProvider;

    /// <summary>
    /// The most detectors at once (#9879). Each holds one pooled connection at a time. A kept baseline compute holds its connection past the pass (<see cref="KeptBaselineComputes"/>).
    /// </summary>
    internal const int MaxDetectorParallelism = 4;

    /// <summary>
    /// Per-metric deviation thresholds. Metrics not listed use DefaultDeviationThreshold.
    /// </summary>
    private readonly Dictionary<string, double> _deviationThresholds = new();

    public PgAnomalyDetector(NpgsqlDataSource postgres, PgBaselineProvider baselineProvider, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _baselineProvider = baselineProvider ?? throw new ArgumentNullException(nameof(baselineProvider));
        _passLogger = logger;
    }

    /// <summary>
    /// Sets a custom deviation threshold for a specific metric.
    /// </summary>
    public void SetDeviationThreshold(string metricName, double threshold)
    {
        _deviationThresholds[metricName] = threshold;
    }

    private double GetDeviationThreshold(string metricName)
    {
        return _deviationThresholds.TryGetValue(metricName, out var threshold)
            ? threshold
            : DefaultDeviationThreshold;
    }

    /// <summary>
    /// Adds baseline context metadata to an anomaly fact's metadata dictionary.
    /// </summary>
    private static void AddBaselineContext(Dictionary<string, double> metadata, BaselineBucket baseline)
    {
        metadata["baseline_hour"] = baseline.HourOfDay;
        metadata["baseline_dow"] = baseline.DayOfWeek;
        metadata["baseline_tier"] = (double)baseline.Tier;
        /* #1743: the robust frame the modified-z was judged in (zeros for a rollup-bound metric
           still on the classical path), and the honest confidence the FactScorer multiplies by —
           derived from tier + sample density, no longer a hardcoded 1.0. */
        metadata["baseline_median"] = baseline.Median;
        metadata["baseline_mad"] = baseline.Mad;
        metadata["confidence"] = baseline.Confidence;
        // #3691 lane 41: the distinct-day count rides every z-family fact beside baseline_samples, because the zero-history extremity's
        // claim needs days: 250 samples from two busy afternoons is not a month. It is the signal IsTrustworthy's day floor reads.
        metadata["baseline_distinct_days"] = baseline.DistinctDays;
        // #3859: on the Flat tier this count is a ceiling proxy, not a measurement. CollapseToFlat takes MAX(DistinctDays) over the hour
        // buckets (summing would double-count a day that recurs across the 24 buckets), and each (hour, dow) bucket holds at most ~5
        // same-weekday dates, so Flat reports about 5 however much history it pooled. The stamp stops a get_analysis_facts reader treating
        // the ceiling as a measurement. Set only where true: the Full and HourOnly tiers count their own days.
        if (baseline.Tier == BaselineTier.Flat)
            metadata["baseline_distinct_days_is_proxy"] = 1;
    }

    /// <summary>
    /// Detects anomalies by comparing the analysis window against time-bucketed baselines.
    /// Returns anomaly facts to be merged into the main fact list.
    /// </summary>
    public async Task<List<Fact>> DetectAnomaliesAsync(AnalysisContext context)
    {
        var anomalies = new List<Fact>();

        // Check if baseline period has any data at all — if not, skip all anomaly detection.
        // #2506: the gate's 30 days are measured back from the WINDOW's end, not the clock, to agree with the baseline it guards, which is
        // computed at context.TimeRangeStart. Identical for an unanchored pass.
        /* #9879: on an on-demand pass the gate reads under the detector deadline, as the detectors do. A gate the deadline
           stopped, or one not started because it had fired, ran no detector, so each is named as left out. */
        var hasBaseline = await StageDeadline.RunDetectorGateAsync(
            context, token => HasBaselineDataAsync(context.ServerId, context.TimeRangeEnd, token));

        /* The nine detectors, in the order their facts and their failure lines are reported. */
        Func<AnalysisContext, List<Fact>, Task>[] detectors =
        [
            DetectCpuAnomalies,
            DetectWaitAnomalies,
            DetectBlockingAnomalies,
            DetectIoAnomalies,
            DetectBatchRequestAnomalies,
            DetectSessionAnomalies,
            DetectQueryDurationAnomalies,
            DetectMemoryAnomalies,
            DetectObjectStatsAnomalies
        ];

        /* No baseline yet: no detector runs and none is left out, so there is nothing to record (#11356). */
        if (hasBaseline is false)
            return anomalies;

        /* #11356: every detector is named up front, so one that never starts is in the record as not started. */
        context.ReadTimeline?.Register(ReadTimeline.DetectorStage, detectors.Select(DetectorName));

        if (hasBaseline is null)
        {
            foreach (var detector in detectors)
                context.DetectorsLeftOutForTime.Add(DetectorName(detector));
            return anomalies;
        }

        await RunDetectorsAsync(context, anomalies, detectors);
        return anomalies;
    }

    /// <summary>
    /// Runs the detectors of one pass (#9879) at the pass's <see cref="AnalysisContext.DetectorParallelism"/>, capped at
    /// <see cref="MaxDetectorParallelism"/>, and on the families' gate while a collector runs this read beside its family reads
    /// (<see cref="AnomalyReadBesideFamilies.FamilyGate"/>).
    /// </summary>
    internal Task RunDetectorsAsync(
        AnalysisContext context, List<Fact> anomalies, IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> detectors) =>
        RunDetectorsAsync(
            context, anomalies, detectors, Math.Clamp(context.DetectorParallelism, 1, MaxDetectorParallelism),
            context.AnomalyReadBesideFamilies?.FamilyGate);

    /// <summary>
    /// Runs the detectors, appending facts to <paramref name="anomalies"/> in list order (#9879).
    /// <para>Above <paramref name="parallelism"/> 1 each worker has its own list and held log, merged in detector order.
    /// A throw (only the pass's own stop) waits for those running, keeps earlier results and rethrows the earliest.</para>
    /// <para>With a <paramref name="familyGate"/> the first worker uses the caller's slot and the others wait behind family
    /// reads, so the gate's slots are never exceeded. A worker waits only for a slot, so nothing deadlocks.</para>
    /// <para>With <see cref="AnalysisContext.DetectorDeadline"/> an unfinished or unstarted detector adds no fact and is
    /// named in <see cref="AnalysisContext.DetectorsLeftOutForTime"/>. Its baseline compute continues
    /// (<see cref="PgBaselineProvider.GetOrComputeKeptAsync"/>) up to <see cref="KeptBaselineComputes.MaxInFlight"/>.</para>
    /// </summary>
    internal async Task RunDetectorsAsync(
        AnalysisContext context,
        List<Fact> anomalies,
        IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> detectors,
        int parallelism,
        SemaphoreSlim? familyGate = null)
    {
        var deadline = context.DetectorDeadline;
        var leftOut = new bool[detectors.Count];

        /* #11356: named again here (a no-op when DetectAnomaliesAsync did), so a caller that runs the detectors directly records
           one that never starts too. */
        context.ReadTimeline?.Register(ReadTimeline.DetectorStage, detectors.Select(DetectorName));

        /* Under a deadline the baseline computes this flow's detectors start belong to the provider, not to the detector
           the deadline stops. */
        _baselineProvider.KeepComputesForThisFlow(deadline.CanBeCanceled);

        if (parallelism <= 1 || detectors.Count < 2)
        {
            await StageDeadline.RunDetectorsInTurnAsync(context, anomalies, detectors);
            return;
        }

        var lists = new List<Fact>?[detectors.Count];
        var logs = new HeldLog?[detectors.Count];
        var runs = new Task?[detectors.Count];
        var workers = new Task[Math.Min(parallelism, detectors.Count)];
        var stopStarting = 0;
        var taken = 0;
        using var noneLeft = new CancellationTokenSource();

        /* The first worker runs on the slot the caller holds. Beside the families every other worker takes a slot from
           their gate first. With no gate no worker waits for one. */
        for (var w = 0; w < workers.Length; w++)
            workers[w] = Work(takesFamilySlot: familyGate is not null && w > 0);

        /* Waits for every worker, and so every detector it started, to settle, failed or not. (A continuation, not a
           catch: this is not a read.) */
        await Task.WhenAll(workers).ContinueWith(static _ => { }, TaskScheduler.Default);

        var firstFailed = Array.FindIndex(runs, r => r is { IsCompletedSuccessfully: false });
        var merged = firstFailed < 0 ? detectors.Count : firstFailed + 1;
        for (var i = 0; i < merged; i++)
        {
            if (logs[i] is { } held && _passLogger is { } passLogger)
                held.WriteTo(passLogger);
            if (leftOut[i])
                context.DetectorsLeftOutForTime.Add(DetectorName(detectors[i]));
            else if (i != firstFailed && lists[i] is { } detectorFacts)
                anomalies.AddRange(detectorFacts);
        }

        if (firstFailed >= 0)
            await runs[firstFailed]!;

        /* One worker: the detectors it takes run one after another, on the slot it holds for all of them. */
        async Task Work(bool takesFamilySlot)
        {
            if (takesFamilySlot && !await SlotFromTheFamilies())
                return;
            try
            {
                for (var index = Next(); index >= 0; index = Next())
                {
                    var run = runs[index] = RunOne(index);
                    await run.ContinueWith(static _ => { }, TaskScheduler.Default);
                    if (!run.IsCompletedSuccessfully)
                        StopStarting();
                }
            }
            finally
            {
                if (takesFamilySlot)
                    familyGate!.Release();
            }
        }

        /* The next detector in the list, or -1 when every one is taken or a detector has stopped the pass. Taking the
           last one ends the wait of every worker that has no slot yet: it has nothing left to run. */
        int Next()
        {
            if (Volatile.Read(ref stopStarting) != 0)
                return -1;
            var index = Interlocked.Increment(ref taken) - 1;
            if (index >= detectors.Count - 1)
                noneLeft.Cancel();
            return index < detectors.Count ? index : -1;
        }

        /* Only a stop from the pass's own token gets out of a detector. After one, no worker starts another detector and
           none goes on waiting for a slot. */
        void StopStarting()
        {
            Volatile.Write(ref stopStarting, 1);
            noneLeft.Cancel();
        }

        /* Waits for a slot of the families' gate: true with the slot held, false with none once no detector is left to
           start. The wait either takes the slot or is cancelled, never both. (A continuation, not a catch: this is not a
           read.) */
        Task<bool> SlotFromTheFamilies() =>
            familyGate!.WaitAsync(Timeout.Infinite, noneLeft.Token)
                .ContinueWith(static wait => wait.IsCompletedSuccessfully, TaskScheduler.Default);

        async Task RunOne(int index)
        {
            lists[index] = [];
            if (_passLogger is { } passLogger)
                _flowLogger.Value = logs[index] = new HeldLog(passLogger);
            if (deadline.CanBeCanceled)
                await RunUnderDeadline(index, lists[index]!);
            else
                await StageDeadline.RunRecordedAsync(context, ReadTimeline.DetectorStage, DetectorName(detectors[index]), () => detectors[index](context, lists[index]!));
        }

        /* Runs one detector through a token that ends at the deadline as well as at the pass's own token
           (StageDeadline). A detector the budget stopped, or one not started because it had ended, is not a failed
           read: it is named in the left-out record and logs no failure line. */
        async Task RunUnderDeadline(int index, List<Fact> detectorFacts)
        {
            if (!await StageDeadline.RunTimedAsync(context, ReadTimeline.DetectorStage, DetectorName(detectors[index]), () => detectors[index](context, detectorFacts), deadline))
                RecordBudgetCut(index);
        }

        /* The one writer of the left-out record. The reply's detectors_left_out is built from it, in detector order, once
           the detectors settle. */
        void RecordBudgetCut(int index) => leftOut[index] = true;
    }

    /// <summary>
    /// The name a reply gives a detector the time budget left out (#9879): the words of its method between
    /// <c>Detect</c> and <c>Anomalies</c>, in snake case (<c>query_duration</c> for <c>DetectQueryDurationAnomalies</c>).
    /// </summary>
    internal static string DetectorName(Func<AnalysisContext, List<Fact>, Task> detector)
    {
        ArgumentNullException.ThrowIfNull(detector);
        var name = detector.Method.Name;
        if (name.StartsWith("Detect", StringComparison.Ordinal))
            name = name["Detect".Length..];
        if (name.EndsWith("Anomalies", StringComparison.Ordinal))
            name = name[..^"Anomalies".Length];

        var words = new System.Text.StringBuilder(name.Length + 4);
        for (var i = 0; i < name.Length; i++)
        {
            if (char.IsUpper(name[i]) && i > 0)
                words.Append('_');
            words.Append(char.ToLowerInvariant(name[i]));
        }

        return words.ToString();
    }

    /* #9879: holds the lines one detector logs while the detectors run side by side. One detector writes to it, on its own
       async flow, and the pass reads it after that detector has settled. */
    private sealed class HeldLog(ILogger target) : ILogger
    {
        private readonly List<Action<ILogger>> _lines = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => target.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _lines.Add(logger => logger.Log(logLevel, eventId, state, exception, formatter));

        public void WriteTo(ILogger logger)
        {
            foreach (var line in _lines)
                line(logger);
        }
    }

    /* ---------------- SQL (Lite-verbatim, PG dialect only where forced) ---------------- */

    /// <summary>
    /// Baseline-data gate: wait_stats as canary, since if waits are collected other data is too. $2 is
    /// <c>context.TimeRangeEnd.AddDays(-30)</c>, bound naive-UTC Kind-Unspecified, never a bare now(), which would be timestamptz. It is
    /// window-derived so it stays correct when the pass is anchored at a past instant (#2506).
    /// </summary>
    public const string HasBaselineDataSql = @"
SELECT (SELECT COUNT(*) FROM v_wait_stats
        WHERE server_id = $1 AND collection_time >= $2)
     + (SELECT COUNT(*) FROM v_cpu_utilization_stats
        WHERE server_id = $1 AND collection_time >= $2)";

    // #3653 A8 option B: the tiled CPU window read, one row per target-local hour (WindowTiles.LocalHourSql, $4..$6 bound
    // from the ANALYSIS window's clock, never the cached baseline clock). Column order (0 local_hour, 1 peak, 2 avg, 3 count,
    // 4 peak_time) is the reader's ordinal contract.
    // #4731: every peak-time array_agg in the anomaly detectors orders `<value> DESC NULLS LAST, collection_time DESC`. PostgreSQL sorts
    // NULLs first under DESC and MAX ignores them, so without NULLS LAST a sample with no value could be reported as the peak time. The
    // collection_time key makes samples tied on the peak report the later one.
    // #14261: one collection can store hours of samples, so the tiles read each sample's measured time under the name collection_time.
    // CpuSampleTimeSql.Samples reads (start, end], and this window is [$2, $3).
    public static string CpuTileWindowSql => @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(sqlserver_cpu_utilization) AS peak_cpu,
       AVG(sqlserver_cpu_utilization) AS avg_cpu,
       COUNT(*) AS sample_count,
       (array_agg(collection_time ORDER BY sqlserver_cpu_utilization DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM
(
SELECT measured.sample_time AS collection_time, measured.sqlserver_cpu_utilization
FROM (" + CpuSampleTimeSql.Samples("($2::timestamp - INTERVAL '1 microsecond')", "($3::timestamp - INTERVAL '1 microsecond')") + @") AS measured
) AS samples
GROUP BY local_hour
ORDER BY local_hour";

    // Current window: wait ms/sec per collection over its stored interval (V127, LAG before, #8106 rates over the
    // cadence), then PEAK and MEAN across collections. A restart collection (interval 0) is excluded. Bounds match the
    // baseline (>= $2 AND < $3). The MEAN covers exactly the collections the MAX does, so the pair gate compares like
    // with like (#3741). Column order (0 peak, 1 avg, 2 total, 3 count) is the reader's ordinal contract.
    // Tiled read (#3653): the CTE exposes collection_time for WindowTiles.LocalHourSql and groups by local_hour.
    // Column order (0 local_hour, 1 peak, 2 avg, 3 total, 4 count) is the contract. $4..$6 bind from the analysis clock.
    public const string WaitRateTileWindowSql = $@"
WITH per_collection AS (
    SELECT collection_time,
           SUM(delta_wait_time_ms)::DOUBLE PRECISION AS total_wait_ms,
           /* #8106: sample_interval_seconds is a per-row figure, the seconds since that wait type's own previous
              sighting, so a type that returns after missing some passes stores several cadences beside its
              siblings' one. The collection credits every row measured over a positive interval WHOLE and rates
              the sum over its cadence, the shortest interval any of its rows measured, so the window's total
              equals the sum of its parts (rating each row over its own interval and summing the rates would
              credit the returning row with only cadence/interval of its delta). A row whose interval is 0 (a
              first sighting or a counter reset: no delta knowable) adds nothing, and a collection whose EVERY
              row is 0 (a restart) has no cadence, no rate, and is not a sample. A pre-V127 collection
              stored no interval on any row: its summed delta is rated over the LAG this read always used. */
           CASE WHEN MAX(sample_interval_seconds) IS NULL
                THEN SUM(delta_wait_time_ms)::DOUBLE PRECISION / NULLIF(extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))), 0)
                ELSE SUM(delta_wait_time_ms) FILTER (WHERE sample_interval_seconds > 0)::DOUBLE PRECISION
                     / MIN(NULLIF(sample_interval_seconds, 0))
           END AS ms_per_sec
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_wait_time_ms >= 0
    GROUP BY collection_time
),
collected AS (
    /* #8293: every collection the collector wrote in the window, whatever its rows measured, so the coverage
       columns count collector instants; a collection with no rated row joins as NULL and is not a sample. */
    SELECT DISTINCT collection_time
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)
SELECT {WindowTiles.LocalHourSql} AS local_hour,
       MAX(ms_per_sec) AS peak_ms_per_sec,
       AVG(ms_per_sec) AS avg_ms_per_sec,
       SUM(total_wait_ms) AS total_wait_ms,
       COUNT(*) FILTER (WHERE ms_per_sec IS NOT NULL) AS sample_count,
       {WindowTiles.CoverageColumnsSql}
FROM collected
LEFT JOIN per_collection USING (collection_time)
GROUP BY local_hour
ORDER BY local_hour";

    /* Young-baseline bar read: the same window and per-collection shape as WaitRateTileWindowSql, with the
       bar's numerator leaving out AnomalyThresholds.YoungBaselineBarExcludedWaitsAzureSqlDatabase. Returns the
       whole-window peak (NULL when no collection is rated). */
    public static readonly string YoungBaselineBarPeakSql = @"
WITH per_collection AS (
    SELECT collection_time,
           /* #8106: the bar's positive-interval rows over the collection's cadence, as WaitRateTileWindowSql rates the window. */
           CASE WHEN MAX(sample_interval_seconds) IS NULL
                THEN COALESCE(SUM(delta_wait_time_ms) FILTER (WHERE wait_type NOT IN (" + AnomalyThresholds.YoungBaselineBarExcludedWaitsSqlList + @")), 0)::DOUBLE PRECISION / NULLIF(extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))), 0)
                ELSE COALESCE(SUM(delta_wait_time_ms) FILTER (WHERE wait_type NOT IN (" + AnomalyThresholds.YoungBaselineBarExcludedWaitsSqlList + @") AND sample_interval_seconds > 0), 0)::DOUBLE PRECISION
                     / MIN(NULLIF(sample_interval_seconds, 0))
           END AS bar_ms_per_sec
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_wait_time_ms >= 0
    GROUP BY collection_time
)
SELECT MAX(bar_ms_per_sec) AS bar_peak_ms_per_sec
FROM per_collection";

    /* The newest server-properties row's engine edition, read only by the young-baseline arm. */
    public const string EngineEditionSql = @"
SELECT engine_edition
FROM server_properties
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /* Top 6 wait-type contributors of the window, or of one local hour of it (named in the metadata KEY). A wait stored with and without the
       trailing space the collector trims from #4884 on is one contributor: the inner query sums per stored
       spelling, the outer query merges the spellings on rtrim(wait_type), once per group rather than per row. */
    public const string WaitContribWindowSql = WaitContribRowsSql + WaitContribTotalsSql;

    /// <summary>#13567: <see cref="WaitContribWindowSql"/> for one local hour of the window ($7), on the tile read's clock ($4..$6).</summary>
    public const string WaitContribTileSql = WaitContribRowsSql + @"
    AND   " + WindowTiles.LocalHourSql + @" = $7" + WaitContribTotalsSql;

    private const string WaitContribRowsSql = @"
SELECT rtrim(wait_type) AS wait_type,
       SUM(spelling_ms)::BIGINT AS total_ms
FROM (
    SELECT wait_type,
           SUM(delta_wait_time_ms) AS spelling_ms
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_wait_time_ms > 0";

    private const string WaitContribTotalsSql = @"
    GROUP BY wait_type
) AS per_spelling
GROUP BY rtrim(wait_type)
ORDER BY total_ms DESC
LIMIT 6";

    // current_blocking: the blocked-process report, else the DMV snapshot (RDS has no BPR session), as Lite does.
    // Current counts use event_time / deadlock_time with $4 the EventWindowFloor. DMV snapshots and the baseline
    // aggregates use collection_time. Parallel self-waits are left out on both sides (#6645, #6690).
    public const string BlockingWindowSql = $@"
/* #6645: a row whose blocked and blocking spid are the same is a parallel query waiting on itself, not blocking. */
SELECT
    COALESCE(NULLIF(b.bpr_count, 0),
        (SELECT COUNT(*) FROM v_dmv_blocking_snapshots
         WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
         AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql})) AS current_blocking,
    (SELECT COUNT(*) FROM v_deadlocks
     WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3 AND collection_time >= $4) AS current_deadlocks,
    /* #7537: the DMV arm fired (no blocked process reports in the window), so the spike text names snapshot rows. */
    b.bpr_count = 0 AS from_dmv
FROM (SELECT (SELECT COUNT(*) FROM v_blocked_process_reports
         WHERE server_id = $1 AND event_time >= $2 AND event_time < $3 AND collection_time >= $4
         AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}) AS bpr_count) AS b";

    /* The same read for an Azure SQL Database master target ($4 = the names of the databases monitored as their
       own targets, skipped on both arms, a NULL database still counting; $5 = the event-window floor, which takes
       the number after the list so the scoped read keeps the list where it was). The deadlock count comes from DeadlockGraphsCountSql through the every-process
       rule, so this read carries no deadlock column. */
    public const string BlockingSkippingSeparateCountSql = $@"
SELECT
    COALESCE(NULLIF(b.bpr_count, 0),
        (SELECT COUNT(*) FROM v_dmv_blocking_snapshots
         WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
         AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
         AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))))) AS current_blocking,
    0::bigint AS current_deadlocks,
    b.bpr_count = 0 AS from_dmv
FROM (SELECT (SELECT COUNT(*) FROM v_blocked_process_reports
         WHERE server_id = $1 AND event_time >= $2 AND event_time < $3 AND collection_time >= $5
         AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
         AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))) AS bpr_count) AS b";

    /* $4 is the raw scoped list and $5 the event-window floor, as in BlockingSkippingSeparateCountSql. */
    public const string DeadlockGraphsCountSql = @"
SELECT deadlock_graph_xml FROM v_deadlocks
WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3 AND collection_time >= $5
AND   (database_name IS NULL OR lower(database_name) = 'master' OR lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>Deadlocks whose row names a database that is not separately monitored (the event's database on the telemetry arm;
    /// master is the connection's fallback stamp, so it goes to the graph check): counted without reading their graphs.
    /// $4 is the raw list, $5 the event-window floor.</summary>
    public const string DeadlockOutsideCountSql = @"
SELECT COUNT(*) FROM v_deadlocks
WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3 AND collection_time >= $5
AND   database_name IS NOT NULL
AND   lower(database_name) <> 'master'
AND   NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    // The I/O gate takes PEAK and MEAN per file row, since a window average dilutes a single file's stall burst (#3653).
    // One tiled read feeds both the read and write gates. $4..$6 bind from the analysis clock. Column order
    // (0 local_hour, 1 peak_read, 2 avg_read, 3 read_sample_count, 4 peak_write, 5 avg_write, 6 write_sample_count,
    // 7 read_ops, 8 write_ops, #7417) is the reader's ordinal contract.
    // Each side counts its OWN samples (#4731), as Lite does, and a side with none never enters its gate.
    // The write columns alone read log files and tempdb data files (#6959): user data files take background writes no
    // session waits on.
    public const string IoTileWindowSql = @"
WITH active AS (
    /* The read-or-write-bearing file rows: the statistic's row set. */
    SELECT collection_time, file_type, database_name, delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms
    FROM v_file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   (delta_reads > 0 OR delta_writes > 0)
),
collected AS (
    /* #8293: every collection the collector wrote, so the coverage columns count collector instants; a collection
       with no active file row joins as NULL and is not a sample on either side. */
    SELECT DISTINCT collection_time
    FROM v_file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(delta_stall_read_ms * 1.0 / NULLIF(delta_reads, 0)) AS peak_read_lat,
       AVG(delta_stall_read_ms * 1.0 / NULLIF(delta_reads, 0)) AS avg_read_lat,
       COUNT(*) FILTER (WHERE delta_reads > 0) AS read_sample_count,
       MAX(delta_stall_write_ms * 1.0 / NULLIF(delta_writes, 0)) FILTER (WHERE file_type = 'LOG' OR lower(database_name) = 'tempdb') AS peak_write_lat,
       AVG(delta_stall_write_ms * 1.0 / NULLIF(delta_writes, 0)) FILTER (WHERE file_type = 'LOG' OR lower(database_name) = 'tempdb') AS avg_write_lat,
       COUNT(*) FILTER (WHERE delta_writes > 0 AND (file_type = 'LOG' OR lower(database_name) = 'tempdb')) AS write_sample_count,
       /* #7417: the I/O OPERATIONS behind each side over this same window (the sample counts above count file rows, not I/Os), for IoVolumeFloor. */
       CAST(COALESCE(SUM(delta_reads), 0) AS BIGINT) AS read_ops,
       CAST(COALESCE(SUM(delta_writes) FILTER (WHERE file_type = 'LOG' OR lower(database_name) = 'tempdb'), 0) AS BIGINT) AS write_ops,
       " + WindowTiles.CoverageColumnsSql + @"
FROM collected
LEFT JOIN active USING (collection_time)
GROUP BY local_hour
ORDER BY local_hour";

    // #3653 A8 option B: the tiled batch-requests window read, one row per target-local hour (WindowTiles.LocalHourSql, $4..$6
    // bound from the ANALYSIS window's clock via BindTiledWindow). Per-second rate per sample (#3527): delta_cntr_value spans one
    // collection interval, so divide by the row's MEASURED sample_interval_seconds (#2234). Interval <= 0 marks an unknowable delta (first
    // sighting, reset, gap) and the row is skipped, never read as 0. This keeps the statistic in the unit of the baseline and the
    // BatchRequestFloor/Fallback thresholds. Column order (0 local_hour, 1 peak, 2 avg, 3 count, 4 peak_time) is the reader's ordinal contract.
    public const string BatchRequestTileWindowSql = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0)) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS peak_batch,
       AVG(delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0)) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS avg_batch,
       COUNT(*) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS sample_count,
       (array_agg(collection_time ORDER BY CASE WHEN delta_cntr_value >= 0 AND sample_interval_seconds > 0 THEN delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0) END DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_perfmon_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
AND   counter_name = 'Batch Requests/sec'
GROUP BY local_hour
ORDER BY local_hour";

    /* #3653 A8 option B: the tiled session-count window read — the CTE keeps summing per
       collection_time (WindowTiles.LocalHourSql reads collection_time under that name); the OUTER select
       groups by target-local hour. Column order (0 local_hour, 1 peak, 2 avg, 3 count, 4 peak_time) is the
       reader's ordinal contract. */
    public const string SessionTileWindowSql = @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(connection_count)::DOUBLE PRECISION AS total_connections
    FROM v_session_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY collection_time
),
collected AS (
    /* #8293: the collector's runs. The session collector groups by program name and leaves its own sessions out, so a
       collection with no other user session writes no session_stats row at all, and its SUCCESS run in collection_log
       is the witness that the collector was there. Binned to the minute, because a run's log time and its rows'
       collection_time are stamped apart; a run with no rows joins as NULL and is not a sample. */
    SELECT DISTINCT date_trunc('minute', collection_time) AS minute
    FROM collection_log
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   collector_name = 'session_stats'
    AND   status = 'SUCCESS'
),
instants AS (
    SELECT coalesce(p.collection_time, c.minute) AS collection_time, p.total_connections
    FROM collected AS c
    FULL OUTER JOIN per_collection AS p ON date_trunc('minute', p.collection_time) = c.minute
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(total_connections) AS peak_connections,
       AVG(total_connections) AS avg_connections,
       COUNT(total_connections) AS sample_count,
       (array_agg(collection_time ORDER BY total_connections DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM instants
GROUP BY local_hour
ORDER BY local_hour";

    /* #3653 A8 option B: the tiled query-duration window read — the CTE keeps summing per
       collection_time (WindowTiles.LocalHourSql reads collection_time under that name); the OUTER select
       groups by target-local hour. Column order (0 local_hour, 1 peak, 2 avg, 3 count, 4 peak_time) is the
       reader's ordinal contract. */
    public const string QueryDurationTileWindowSql = @"
WITH per_collection AS (
    SELECT collection_time,
           /* #8293: the activity filter rides on the aggregate, so an idle collection (rows without executions)
              still yields a row, with a NULL total, and the coverage columns count it; it is not a sample. */
           SUM(delta_elapsed_time) FILTER (WHERE delta_execution_count > 0 AND delta_elapsed_time >= 0)::DOUBLE PRECISION AS total_elapsed
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY collection_time
),
collected AS (
    /* #8293: the collector's runs. The query stats collector keeps only statements run in the last ten minutes, so an
       idle collection writes no query_stats row at all, and its SUCCESS run in collection_log is the witness that the
       collector was there. Binned to the minute, because a run's log time and its rows' collection_time are stamped
       apart; a run with no rows joins as NULL and is not a sample. */
    SELECT DISTINCT date_trunc('minute', collection_time) AS minute
    FROM collection_log
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   collector_name = 'query_stats'
    AND   status = 'SUCCESS'
),
instants AS (
    SELECT coalesce(p.collection_time, c.minute) AS collection_time, p.total_elapsed
    FROM collected AS c
    FULL OUTER JOIN per_collection AS p ON date_trunc('minute', p.collection_time) = c.minute
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(total_elapsed) AS peak_elapsed,
       AVG(total_elapsed) AS avg_elapsed,
       COUNT(total_elapsed) AS sample_count,
       (array_agg(collection_time ORDER BY total_elapsed DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM instants
GROUP BY local_hour
ORDER BY local_hour";

    /* #3653 A8 option B: the tiled memory-pressure window read — one row per target-local hour
       (WindowTiles.LocalHourSql, $4..$6 bound via BindTiledWindow). Column order (0 local_hour, 1 peak, 2
       avg, 3 count, 4 peak_time) is the reader's ordinal contract. */
    public const string MemoryTileWindowSql = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100) FILTER (WHERE target_server_memory_mb > 0) AS peak_pressure,
       AVG(total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100) FILTER (WHERE target_server_memory_mb > 0) AS avg_pressure,
       COUNT(*) FILTER (WHERE target_server_memory_mb > 0) AS sample_count,
       (array_agg(collection_time ORDER BY CASE WHEN target_server_memory_mb > 0 THEN total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) END DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_memory_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
GROUP BY local_hour
ORDER BY local_hour";

    public const string ObjectGrowthSql = @"
WITH snaps AS (SELECT DISTINCT collection_time FROM v_index_object_stats WHERE server_id = $1 AND collection_time < $4 ORDER BY collection_time DESC LIMIT 2),
latest AS (SELECT MAX(collection_time) t FROM snaps),
prior AS (SELECT MIN(collection_time) t FROM snaps),
cur AS (SELECT database_name, object_id, MAX(schema_name) schema_name, MAX(table_name) table_name, SUM(reserved_mb) mb
        FROM v_index_object_stats WHERE server_id = $1 AND collection_time = (SELECT t FROM latest) GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb
        FROM v_index_object_stats WHERE server_id = $1 AND collection_time = (SELECT t FROM prior) GROUP BY database_name, object_id)
SELECT cur.database_name, cur.schema_name, cur.table_name, prv.mb AS prior_mb, cur.mb AS current_mb,
       cur.mb - prv.mb AS growth_mb,
       (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) AS growth_pct
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id
WHERE (SELECT t FROM latest) <> (SELECT t FROM prior)
AND   cur.mb - prv.mb >= $2
AND   (prv.mb <= 0 OR (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) >= $3)
/*SEC*/
ORDER BY growth_mb DESC LIMIT 1";

    public const string ObjectContentionSql = @"
WITH snaps AS (SELECT DISTINCT collection_time FROM v_index_object_stats WHERE server_id = $1 AND collection_time < $3 ORDER BY collection_time DESC LIMIT 2),
latest AS (SELECT MAX(collection_time) t FROM snaps),
prior AS (SELECT MIN(collection_time) t FROM snaps),
cur AS (SELECT database_name, object_id, index_id, schema_name, table_name, index_name,
               COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM v_index_object_stats WHERE server_id = $1 AND collection_time = (SELECT t FROM latest)),
prv AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM v_index_object_stats WHERE server_id = $1 AND collection_time = (SELECT t FROM prior))
SELECT cur.database_name, cur.schema_name, cur.table_name, cur.index_name,
       cur.ms - prv.ms AS ms_delta, cur.esc - prv.esc AS esc_delta
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
WHERE (SELECT t FROM latest) <> (SELECT t FROM prior)
AND   cur.ms >= prv.ms
AND   cur.ms - prv.ms >= $2
ORDER BY ms_delta DESC LIMIT 1";

    /* ---------------- detectors (Lite-verbatim logic) ---------------- */

    /// <summary>
    /// Day-over-day object/index detection (delta-based, not stddev-baseline), because the index_object_stats collector runs daily and its
    /// counters are cumulative. The two snapshots compared are the newest two before the window's end (open at its end), so a pass as of a
    /// past instant compares the snapshots that existed then. Emits ANOMALY_OBJECT_GROWTH for the biggest table grower over threshold and
    /// ANOMALY_OBJECT_CONTENTION for the index with the largest new lock-wait time.
    /// </summary>
    private async Task DetectObjectStatsAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            // Growth: biggest day-over-day table grower (indexes rolled up) over threshold.
            using (var cmd = new NpgsqlCommand(ObjectGrowthSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(ObjectGrowthMbThreshold);
                cmd.Parameters.AddWithValue(ObjectGrowthPctThreshold);
                cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));
                /* #5558: object sizes (reserved_mb) mirror the primary, so a secondary copy's growth is the primary's to
                   report. Only this growth query is filtered; the contention anomaly stays node-local. */
                PgSecondaryReplicaScope.Apply(cmd, context, "ANOMALY_OBJECT_GROWTH", "cur.database_name");

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (await reader.ReadAsync(context.CancellationToken))
                {
                    var db = reader.GetString(0);
                    var gSchema = reader.IsDBNull(1) ? null : reader.GetValue(1)?.ToString();
                    var gTable = reader.IsDBNull(2) ? null : reader.GetValue(2)?.ToString();
                    var growthMb = Convert.ToDouble(reader.GetValue(5));
                    var metadata = new Dictionary<string, double>
                    {
                        ["prior_mb"] = Convert.ToDouble(reader.GetValue(3)),
                        ["current_mb"] = Convert.ToDouble(reader.GetValue(4)),
                        ["growth_mb"] = growthMb
                    };
                    /* #7897: a table that held no pages in the earlier snapshot has no percent to clear (growth_pct is NULL), so
                       the read holds it to the MB floor alone. The fact then carries no growth_pct, its ratio against the trip
                       threshold is the growth against the MB floor, and the card reads the missing percent as "from empty". */
                    if (reader.IsDBNull(6))
                    {
                        metadata["growth_ratio"] = growthMb / (double)ObjectGrowthMbThreshold;
                    }
                    else
                    {
                        var growthPct = Convert.ToDouble(reader.GetValue(6));
                        metadata["growth_pct"] = growthPct;
                        metadata["growth_ratio"] = growthPct / ObjectGrowthPctThreshold;
                    }
                    anomalies.Add(new Fact
                    {
                        Source = "anomaly",
                        Key = "ANOMALY_OBJECT_GROWTH",
                        Value = growthMb,
                        ServerId = context.ServerId,
                        DatabaseName = db,
                        ObjectName = string.IsNullOrEmpty(gTable) ? null : string.IsNullOrEmpty(gSchema) ? gTable : $"{gSchema}.{gTable}",
                        Metadata = metadata
                    });
                }
            }

            // Contention: index with the largest new row-lock wait time (no reset).
            using (var cmd = new NpgsqlCommand(ObjectContentionSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(ObjectLockWaitMsDeltaThreshold);
                cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (await reader.ReadAsync(context.CancellationToken))
                {
                    var db = reader.GetString(0);
                    var cSchema = reader.IsDBNull(1) ? null : reader.GetValue(1)?.ToString();
                    var cTable = reader.IsDBNull(2) ? null : reader.GetValue(2)?.ToString();
                    var cIndex = reader.IsDBNull(3) ? null : reader.GetValue(3)?.ToString();
                    var msDelta = Convert.ToDouble(reader.GetValue(4));
                    string? contendedObject = null;
                    if (!string.IsNullOrEmpty(cTable))
                    {
                        contendedObject = string.IsNullOrEmpty(cSchema) ? cTable : $"{cSchema}.{cTable}";
                        if (!string.IsNullOrEmpty(cIndex))
                            contendedObject += $", index {cIndex}";
                    }
                    anomalies.Add(new Fact
                    {
                        Source = "anomaly",
                        Key = "ANOMALY_OBJECT_CONTENTION",
                        Value = msDelta,
                        ServerId = context.ServerId,
                        DatabaseName = db,
                        ObjectName = contendedObject,
                        Metadata = new Dictionary<string, double>
                        {
                            ["lock_wait_ms_delta"] = msDelta,
                            ["escalation_delta"] = Convert.ToDouble(reader.GetValue(5)),
                            ["contention_ratio"] = msDelta / ObjectLockWaitMsDeltaThreshold
                        }
                    });
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Object stats anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Checks if the server has enough historical data for meaningful baselines.
    /// Uses wait_stats as canary — if waits are collected, other data is too.
    /// </summary>
    private async Task<bool> HasBaselineDataAsync(int serverId, DateTime windowEnd, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, cancellationToken);

            using var cmd = new NpgsqlCommand(HasBaselineDataSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);
            /* Lite binds the same window end minus 30 days here — the parameterized "now" (or the
               #2506 anchor), made Kind-Unspecified for the naive-UTC timestamp columns. */
            cmd.Parameters.AddWithValue(AsNaive(windowEnd.AddDays(-30)));

            var count = Convert.ToInt64(await cmd.ExecuteScalarAsync(cancellationToken) ?? 0);
            return count > 0;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            /* Silent on a genuine fault BY DESIGN (Lite's gate posture: an unreadable canary reads
               as "no baseline data" and detection just sits out the pass) — but shutdown residue is
               excluded (#2299), or a stop mid-gate would masquerade as an empty baseline instead of
               unwinding to the pass's single Information line like every other read here. */
            return false;
        }
    }

    /// <summary>
    /// Detects CPU utilization anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectCpuAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.Cpu, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            List<WindowTile> tiles;
            using (var cmd = new NpgsqlCommand(CpuTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, map);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                tiles = await ReadTilesAsync(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4, context.CancellationToken);
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var cpuThreshold = GetDeviationThreshold(MetricNames.Cpu);
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                cpuThreshold, ModifiedZThresholdFor(MetricNames.Cpu, cpuThreshold), CpuFloorPct, CpuFallbackPct, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakCpu, avgCpu;
            long windowSamples;
            DateTime? peakTime;
            Dictionary<string, double>? tileMetadata = null;

            if (tv is { } verdict)
            {
                decision = verdict.Decision;
                baseline = verdict.Bucket;
                peakCpu = verdict.Tile.Peak;
                avgCpu = verdict.Tile.Mean;
                windowSamples = verdict.Tile.Samples;
                peakTime = verdict.Tile.PeakTimeUtc;
                tileMetadata = new Dictionary<string, double>();
                WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
            }
            else
            {
                // Never-blind fallback (design §1): no tile scored — today's whole-window path, unchanged.
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.Cpu, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;
                peakCpu = whole.Peak;
                avgCpu = whole.Mean;
                windowSamples = whole.Samples;
                peakTime = whole.PeakTimeUtc;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakCpu, avgCpu,
                    cpuThreshold, ModifiedZThresholdFor(MetricNames.Cpu, cpuThreshold), CpuFloorPct, CpuFallbackPct, SigmaDisplayCap,
                    window: window);
            }

            if (!decision.Fire) return;

            var effectiveStdDev = baseline.EffectiveStdDev;
            var metadata = new Dictionary<string, double>
            {
                ["peak_cpu"] = peakCpu,
                ["avg_cpu_in_window"] = avgCpu,
                ["baseline_mean"] = baseline.Mean,
                ["baseline_stddev"] = effectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = baseline.SampleCount,
                ["window_samples"] = windowSamples,
                ["peak_time_ticks"] = peakTime?.Ticks ?? 0
            };
            AddBaselineContext(metadata, baseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_CPU_SPIKE",
                Value = peakCpu,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] CPU anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects a shift in the wait PROFILE, the whole-server all-types wait rate (ms/sec) running significantly above its time-bucketed
    /// baseline, and emits ONE ANOMALY_WAIT_PROFILE fact with the top wait types as contrib_&lt;TYPE&gt; metadata. All-types against
    /// all-types on the per-second scale keeps units and aggregation honest, where per-type facts compared a per-hour per-type value to a
    /// per-interval all-types baseline (a ~240x unit inflation) and missed a minority-but-real wait.
    /// </summary>
    private async Task DetectWaitAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            // Current window: all-types wait ms/sec per collection (interval via LAG), tiled by target-local hour (#3653 A8 option B).
            // The ordinals are WaitRateTileWindowSql's column order, pinned.
            // #3653 A8 hygiene: total_wait_ms (ordinal 3) is not a WindowTile field, so it is summed in THIS SAME reader pass from the same rows
            // the tiles are built from, instead of a second command re-running the identical SQL and doubling the round trip. Lite's twin
            // (AnomalyDetector.cs DetectWaitAnomalies) reads once in one loop.
            List<WindowTile> tiles = new();
            double totalWaitMs = 0;
            using (var rateCmd = new NpgsqlCommand(WaitRateTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(rateCmd, context, map);
                using var rateReader = await rateCmd.ExecuteReaderAsync(context.CancellationToken);
                while (await rateReader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(rateReader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 4, peakTimeOrdinal: -1));
                    totalWaitMs += rateReader.IsDBNull(3) ? 0.0 : Convert.ToDouble(rateReader.GetValue(3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return; // no rated collection in the window

            var peakRate = whole.Peak;
            var avgRate = whole.Mean;

            // #3653 A8 option B: the start bucket picks the arm (robust z / classical ratio / no-baseline). Only the
            // robust-z arm uses EvaluateTiles. The ratio and no-baseline arms are whole-window, fed from
            // WholeWindow(tiles), so they need no second SQL read.
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.CancellationToken);

            // #1743: the modified z-score replaces the ratio as the trusted-baseline trigger, since a burst-scarred mean
            // hides sustained deviations under 4x. The floor stays AND-ed because waits are heavy-tailed. Buckets without
            // robust stats keep the ratio trigger, and an untrusted baseline keeps the absolute peak bar, not silence.
            // #3741: PEAK and MEAN must BOTH clear the 5.0 modified-z cutoff, the 250 ms/sec floor on the peak only.
            // EffectiveRobustSigma > 0 makes the classical frame unreachable, so 5.0 is passed as both cutoffs. The mean
            // uses the peak's median/MAD (#3724). The ratio arm asks the same of both ratios, the no-baseline arm only
            // the peak's bar.
            bool isNew;
            // True only when the young-baseline bar fired with the Azure exclusion applied: the contributors it left out
            // are stamped so the finding's text can say they did not count toward the threshold.
            var barExcludedApplied = false;
            double ratio;
            double scoredPeakRate = peakRate;
            double scoredAvgRate = avgRate;
            var scoredBaseline = baseline;
            Dictionary<string, double>? tileMetadata = null;
            WindowTile? firedTile = null;
            double fireThreshold;
            if (baseline.IsTrustworthy && baseline.EffectiveRobustSigma > 0)
            {
                isNew = false;

                /* #3653 A8 option B: a null verdict (no tile scored) falls back to the whole-window
                   EvaluateZScore over WholeWindow(tiles), the never-blind rule. */
                var tv = AnomalyGate.EvaluateTiles(
                    tiles, map,
                    HeavyTailModifiedZThreshold, HeavyTailModifiedZThreshold, WaitProfileFallbackMsPerSec, WaitProfileFallbackMsPerSec, SigmaDisplayCap,
                    window);

                AnomalyGate.ZDecision decision;
                if (tv is { } verdict)
                {
                    decision = verdict.Decision;
                    scoredBaseline = verdict.Bucket;
                    scoredPeakRate = verdict.Tile.Peak;
                    scoredAvgRate = verdict.Tile.Mean;
                    firedTile = verdict.Tile;
                    tileMetadata = new Dictionary<string, double>();
                    WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
                }
                else
                {
                    decision = AnomalyGate.EvaluateZScore(
                        baseline, peakRate, avgRate,
                        HeavyTailModifiedZThreshold, HeavyTailModifiedZThreshold, WaitProfileFallbackMsPerSec, WaitProfileFallbackMsPerSec, SigmaDisplayCap,
                        window: window);
                }
                if (!decision.Fire) return;
                fireThreshold = decision.ThresholdUsed;

                // #7177: the ratio divides the SAME peak by the SAME bucket mean the card prints as current_ms_per_sec and baseline_mean. The whole
                // window's peak over the window-start bucket's mean is a different bucket than the worst tile's whenever the window spans more than
                // one local hour. The never-blind fallback keeps the whole-window peak and start bucket.
                ratio = scoredBaseline.Mean > 0 ? scoredPeakRate / scoredBaseline.Mean : 0;
            }
            else if (baseline.IsTrustworthy && baseline.Mean > 0)
            {
                isNew = false;
                ratio = peakRate / baseline.Mean;
                var meanRatio = avgRate / baseline.Mean;
                if (ratio < DefaultRatioThreshold || meanRatio < DefaultRatioThreshold) return;
                fireThreshold = DefaultRatioThreshold;
            }
            else
            {
                isNew = true;
                // On an Azure SQL Database the bar leaves out YoungBaselineBarExcludedWaitsAzureSqlDatabase
                // (a steady platform timer); the reported rates below stay the all-types figures.
                var barPeak = peakRate;
                if (await IsAzureSqlDatabaseAsync(connection, context))
                {
                    barPeak = await ReadYoungBaselineBarPeakAsync(connection, context);
                    barExcludedApplied = true;
                }
                ratio = barPeak >= WaitProfileFallbackMsPerSec ? NoBaselineRatio : 0;
                if (ratio < DefaultRatioThreshold) return;
                fireThreshold = 0;
            }

            var modifiedZ = BaselineMath.ModifiedZScore(scoredBaseline, scoredPeakRate);
            var meanModifiedZ = BaselineMath.ModifiedZScore(scoredBaseline, scoredAvgRate);

            // current_ms_per_sec stays the PEAK (what the story leads with and the ratio is taken on). avg_ms_per_sec is the window mean beside
            // it and mean_modified_z its deviation in the same uncapped frame as modified_z, the wait profile's own vocabulary (the other
            // families' deviation_sigma / mean_deviation_sigma pair is capped, #3741). Both are stamped on every arm: 0 modified z on a
            // robust-less bucket, as modified_z is. #3653 A8 option B: on the robust-z arm these are the WORST TILE's values (the whole
            // window's on the never-blind fallback), and the ratio and no-baseline arms keep the whole-window peak/mean.
            var metadata = new Dictionary<string, double>
            {
                ["current_ms_per_sec"] = scoredPeakRate,
                ["avg_ms_per_sec"] = scoredAvgRate,
                ["baseline_mean"] = scoredBaseline.Mean,
                ["total_wait_ms"] = totalWaitMs, // the whole window's total, not the scored tile's
                ["ratio"] = ratio,
                ["modified_z"] = modifiedZ,
                ["mean_modified_z"] = meanModifiedZ,
                ["is_new"] = isNew ? 1 : 0,
                ["fire_threshold"] = fireThreshold,
                // #3871 rider: the DefaultRatioThreshold this detector gates on is measured (its own distribution, p99 3.14), and the stamp tells a
                // reader a measured bar from an inherited one without opening the source. The frozen Dashboard mirror does NOT stamp it: its private
                // copy of the constant is pinned as unmeasured on that tier.
                ["threshold_lineage"] = 1
            };
            AddBaselineContext(metadata, scoredBaseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            // Top 6 contributors — named in the metadata KEY (a Dictionary<string,double> can't hold
            // the type name in the value), value = the type's total wait ms in the hour that fired (#13567), or in the
            // whole window on the arms that score the whole window.
            using (var contribCmd = new NpgsqlCommand(firedTile is null ? WaitContribWindowSql : WaitContribTileSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                if (firedTile is { } hour)
                {
                    BindTiledWindow(contribCmd, context, map);
                    contribCmd.Parameters.AddWithValue(AsNaive(hour.LocalHour));
                }
                else
                {
                    contribCmd.Parameters.AddWithValue(context.ServerId);
                    contribCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                    contribCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                }

                using var contribReader = await contribCmd.ExecuteReaderAsync(context.CancellationToken);
                while (await contribReader.ReadAsync(context.CancellationToken))
                {
                    var waitType = contribReader.GetString(0);
                    metadata[$"contrib_{waitType}"] = Convert.ToDouble(contribReader.GetValue(1));
                    if (barExcludedApplied && AnomalyThresholds.YoungBaselineBarExcludedWaitsAzureSqlDatabase.Contains(waitType))
                        metadata[$"{AnomalyThresholds.BarExcludedMetadataPrefix}{waitType}"] = 1;
                }
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_WAIT_PROFILE",
                Value = totalWaitMs, // the whole window's wait total
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Wait anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects blocking/deadlock anomalies — event rates significantly above
    /// baseline for this time bucket. Uses ratio-based scoring.
    /// </summary>
    private async Task DetectBlockingAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            /* The baselines below stay server-wide: a server-wide baseline against a filtered count can only
               make a master spike less likely, which is accepted. */
            var separate = PgFactCollector.SeparateDatabases(context);
            long currentBlocking, currentDeadlocks;
            bool blockingFromDmv;
            /* #7588: this connection closes before the baselines are fetched. A baseline compute opens its own connection on a
               cache miss, so holding this one across the calls put two pooled connections on every blocking pass. */
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            {
                using var cmd = new NpgsqlCommand(separate is null ? BlockingWindowSql : BlockingSkippingSeparateCountSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                /* The scoped read keeps its list at $4 and takes the floor as $5; the plain read has the floor at $4. */
                if (separate is not null) cmd.Parameters.AddWithValue(separate);
                cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

                using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
                {
                    if (!await reader.ReadAsync(context.CancellationToken)) return;
                    currentBlocking = Convert.ToInt64(reader.GetValue(0));
                    currentDeadlocks = Convert.ToInt64(reader.GetValue(1));
                    blockingFromDmv = Convert.ToBoolean(reader.GetValue(2)); // #7537: the count is DMV snapshots, not blocked process reports
                }
                if (separate is not null)
                    currentDeadlocks = await PgFactCollector.CountDeadlocksSkippingSeparateAsync(
                        connection, DeadlockOutsideCountSql, DeadlockGraphsCountSql, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                        separate, context.CancellationToken, DarlingAnalysisService.AnalysisCommandTimeoutSeconds);
            }
            /* #7588: the baseline follows the arm the window counted. Report rows are judged against report history and
               snapshot rows against snapshot history, so the ratio never divides one unit by the other. */
            var blockingBaseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, blockingFromDmv ? MetricNames.BlockingSnapshot : MetricNames.Blocking, context.TimeRangeStart, context.CancellationToken);
            var deadlockBaseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.Deadlock, context.TimeRangeStart, context.CancellationToken);

            /* Baseline mean is events per hour-of-day/dow bucket (≈ events per hour at this time of
               day). current_* are raw counts over the whole analysis window (hoursBack, default 4),
               so normalize them to per-hour before the ratio — otherwise the ratio scales with the
               window length, not the workload, and a steady event rate trips the spike threshold. */
            var windowHours = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours;
            if (windowHours <= 0) windowHours = 1;
            var currentBlockingPerHour = currentBlocking / windowHours;
            var currentDeadlocksPerHour = currentDeadlocks / windowHours;

            // Baseline mean = events per hour for this hour+dow bucket. Gate on IsTrustworthy (not just SampleCount>0): a thin/zero-history
            // baseline falls back to the absolute event count rather than an inflated ratio. is_new marks that fallback so the composer renders
            // it as a first occurrence, never "spiked to 100x".
            // #4731: CountFamilyMetadata (one function for both products) assembles the fact's keys and, beside is_new, stamps
            // baseline_zero_history, so a MEASURED zero is worded as one rather than as a first occurrence.
            var blockingTrust = blockingBaseline.IsTrustworthy;
            var deadlockTrust = deadlockBaseline.IsTrustworthy;
            var baselineBlockingRate = blockingBaseline.SampleCount > 0 ? blockingBaseline.Mean : 0;
            var baselineDeadlockRate = deadlockBaseline.SampleCount > 0 ? deadlockBaseline.Mean : 0;

            // Blocking spike: at least BlockingSpikeMinEvents in the window AND (trustworthy → per-hour rate
            // >= 3x the bucket's real mean; untrustworthy → fire on the count alone). #7885: the divisor is the
            // mean itself, floored only at EventBaselineRateEpsilon against a zero; the count gate bounds the
            // numerator, so a small mean cannot turn a handful of events into an unbounded ratio.
            if (currentBlocking >= BlockingSpikeMinEvents && (!blockingTrust || currentBlockingPerHour / Math.Max(baselineBlockingRate, EventBaselineRateEpsilon) >= DefaultEventRatioThreshold))
            {
                var metadata = CountFamilyMetadata.Build(currentBlocking, currentBlockingPerHour, baselineBlockingRate, blockingBaseline, blockingFromDmv);
                AddBaselineContext(metadata, blockingBaseline);

                anomalies.Add(new Fact
                {
                    Source = "anomaly",
                    Key = "ANOMALY_BLOCKING_SPIKE",
                    Value = currentBlocking,
                    ServerId = context.ServerId,
                    Metadata = metadata
                });
            }

            // Deadlock spike: at least DeadlockSpikeMinEvents in the window AND (trustworthy → per-hour rate
            // >= 3x the bucket's real mean; untrustworthy → fire on the count alone). Same divisor rule as the
            // blocking arm (#7885).
            if (currentDeadlocks >= DeadlockSpikeMinEvents && (!deadlockTrust || currentDeadlocksPerHour / Math.Max(baselineDeadlockRate, EventBaselineRateEpsilon) >= DefaultEventRatioThreshold))
            {
                var metadata = CountFamilyMetadata.Build(currentDeadlocks, currentDeadlocksPerHour, baselineDeadlockRate, deadlockBaseline);
                AddBaselineContext(metadata, deadlockBaseline);

                anomalies.Add(new Fact
                {
                    Source = "anomaly",
                    Key = "ANOMALY_DEADLOCK_SPIKE",
                    Value = currentDeadlocks,
                    ServerId = context.ServerId,
                    Metadata = metadata
                });
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Blocking anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>#7417: the read and write I/O operation counts of one <see cref="IoTileWindowSql"/> row (ordinals 7 and 8).
    /// Not the sample counts at ordinals 3 and 6, which count file rows.</summary>
    internal static (long Reads, long Writes) ReadIoOps(System.Data.IDataRecord reader) =>
        (reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)), reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)));

    /// <summary>
    /// #4731: turns one <see cref="IoTileWindowSql"/> row into the read tile and the write tile, each with its OWN sample count
    /// (ordinals 3 and 6). Lite's twin makes the same two <see cref="WindowTiles.ReadTile"/> calls, and the parity pin in
    /// <c>DarlingAnomalyBaselineTests</c> holds the two products to it. Static and internal so a unit test can feed it a row with
    /// unequal read and write counts.
    /// </summary>
    internal static void ReadIoTiles(System.Data.IDataRecord reader, List<WindowTile> readTiles, List<WindowTile> writeTiles)
    {
        readTiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
        writeTiles.Add(WindowTiles.ReadTile(reader, 0, 4, 5, 6));
    }

    /// <summary>
    /// Detects I/O latency anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectIoAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var readMap = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.IoLatency, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            // #3653 A8 option B: ONE tiled read feeds both gates — each
            // family builds its own WindowTile list from the same rows (0 local_hour, 1 peak_read,
            // 2 avg_read, 3 read_sample_count, 4 peak_write, 5 avg_write, 6 write_sample_count - #4731).
            var readTiles = new List<WindowTile>();
            var writeTiles = new List<WindowTile>();
            long windowReads = 0, windowWrites = 0;
            /* This connection closes before the write baseline is fetched: a cache miss there opens its own (#7588, #14245). */
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            using (var cmd = new NpgsqlCommand(IoTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, readMap);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    ReadIoTiles(reader, readTiles, writeTiles);
                    var (rowReads, rowWrites) = ReadIoOps(reader);
                    windowReads += rowReads;
                    windowWrites += rowWrites;
                }
            }

            var ioThreshold = GetDeviationThreshold(MetricNames.IoLatency);
            var modifiedZThreshold = ModifiedZThresholdFor(MetricNames.IoLatency, ioThreshold);

            // Read latency anomaly — the reported value and sigma are the worst tile's peak (#3653 A8 B).
            var wholeRead = WindowTiles.WholeWindow(readTiles);
            // #7417: the I/Os behind the latency, from the rows the tiles came from (IoVolumeFloor).
            if (wholeRead.Samples > 0 && IoVolumeFloor.ReadsClearFloor(windowReads))
            {
                var readTv = AnomalyGate.EvaluateTiles(
                    readTiles, readMap,
                    ioThreshold, modifiedZThreshold, ReadLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                    window);

                AnomalyGate.ZDecision readDecision;
                BaselineBucket readBaseline;
                double peakReadLat, avgReadLat;
                Dictionary<string, double>? readTileMetadata = null;
                if (readTv is { } verdict)
                {
                    readDecision = verdict.Decision;
                    readBaseline = verdict.Bucket;
                    peakReadLat = verdict.Tile.Peak;
                    avgReadLat = verdict.Tile.Mean;
                    readTileMetadata = new Dictionary<string, double>();
                    WindowTiles.AddTileMetadata(readTileMetadata, verdict, readTiles, readMap.WindowClock);
                }
                else
                {
                    readBaseline = await _baselineProvider.GetBaselineAsync(
                        context.ServerId, MetricNames.IoLatency, context.TimeRangeStart, context.CancellationToken);
                    peakReadLat = wholeRead.Peak;
                    avgReadLat = wholeRead.Mean;
                    readDecision = readBaseline.SampleCount == 0
                        ? default
                        : AnomalyGate.EvaluateZScore(
                            readBaseline, peakReadLat, avgReadLat,
                            ioThreshold, modifiedZThreshold, ReadLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                            window: window);
                }

                if (readDecision.Fire)
                {
                    var metadata = new Dictionary<string, double>
                    {
                        ["current_latency_ms"] = peakReadLat,
                        ["avg_latency_ms"] = avgReadLat,
                        ["baseline_mean_ms"] = readBaseline.Mean,
                        ["baseline_stddev_ms"] = readBaseline.EffectiveStdDev,
                        ["deviation_sigma"] = readDecision.Sigma,
                        ["mean_deviation_sigma"] = readDecision.MeanSigma ?? 0,
                        ["fire_threshold"] = readDecision.ThresholdUsed,
                        ["baseline_low_quality"] = readDecision.LowQualityBaseline ? 1 : 0,
                        ["fallback_exceedance"] = readDecision.FallbackExceedance,
                        ["baseline_zero_history"] = readDecision.ZeroHistory ? 1 : 0,
                        ["baseline_samples"] = readBaseline.SampleCount,
                        ["window_io_ops"] = windowReads
                    };
                    AddBaselineContext(metadata, readBaseline);
                    if (readTileMetadata is not null)
                    {
                        foreach (var (k, v) in readTileMetadata) metadata[k] = v;
                    }

                    anomalies.Add(new Fact
                    {
                        Source = "anomaly",
                        Key = "ANOMALY_READ_LATENCY",
                        Value = peakReadLat,
                        ServerId = context.ServerId,
                        Metadata = metadata
                    });
                }
            }

            // Write latency anomaly — its own tile list, its own map lookup (each gate scores independently).
            // #6696: scored against the WRITE-latency baseline (IoWriteLatency), not the read series.
            var writeMap = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.IoWriteLatency, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);
            var writeThreshold = GetDeviationThreshold(MetricNames.IoWriteLatency);
            var writeModifiedZThreshold = ModifiedZThresholdFor(MetricNames.IoWriteLatency, writeThreshold);
            var wholeWrite = WindowTiles.WholeWindow(writeTiles);
            if (wholeWrite.Samples > 0 && IoVolumeFloor.WritesClearFloor(windowWrites))
            {
                var writeTv = AnomalyGate.EvaluateTiles(
                    writeTiles, writeMap,
                    writeThreshold, writeModifiedZThreshold, WriteLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                    window);

                AnomalyGate.ZDecision writeDecision;
                BaselineBucket writeBaseline;
                double peakWriteLat, avgWriteLat;
                Dictionary<string, double>? writeTileMetadata = null;
                if (writeTv is { } verdict)
                {
                    writeDecision = verdict.Decision;
                    writeBaseline = verdict.Bucket;
                    peakWriteLat = verdict.Tile.Peak;
                    avgWriteLat = verdict.Tile.Mean;
                    writeTileMetadata = new Dictionary<string, double>();
                    WindowTiles.AddTileMetadata(writeTileMetadata, verdict, writeTiles, writeMap.WindowClock);
                }
                else
                {
                    writeBaseline = await _baselineProvider.GetBaselineAsync(
                        context.ServerId, MetricNames.IoWriteLatency, context.TimeRangeStart, context.CancellationToken);
                    peakWriteLat = wholeWrite.Peak;
                    avgWriteLat = wholeWrite.Mean;
                    writeDecision = writeBaseline.SampleCount == 0
                        ? default
                        : AnomalyGate.EvaluateZScore(
                            writeBaseline, peakWriteLat, avgWriteLat,
                            writeThreshold, writeModifiedZThreshold, WriteLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                            window: window);
                }

                if (writeDecision.Fire)
                {
                    var metadata = new Dictionary<string, double>
                    {
                        ["current_latency_ms"] = peakWriteLat,
                        ["avg_latency_ms"] = avgWriteLat,
                        ["baseline_mean_ms"] = writeBaseline.Mean,
                        ["baseline_stddev_ms"] = writeBaseline.EffectiveStdDev,
                        ["deviation_sigma"] = writeDecision.Sigma,
                        ["mean_deviation_sigma"] = writeDecision.MeanSigma ?? 0,
                        ["fire_threshold"] = writeDecision.ThresholdUsed,
                        ["baseline_low_quality"] = writeDecision.LowQualityBaseline ? 1 : 0,
                        ["fallback_exceedance"] = writeDecision.FallbackExceedance,
                        ["baseline_zero_history"] = writeDecision.ZeroHistory ? 1 : 0,
                        ["baseline_samples"] = writeBaseline.SampleCount,
                        ["window_io_ops"] = windowWrites
                    };
                    AddBaselineContext(metadata, writeBaseline);
                    if (writeTileMetadata is not null)
                    {
                        foreach (var (k, v) in writeTileMetadata) metadata[k] = v;
                    }

                    anomalies.Add(new Fact
                    {
                        Source = "anomaly",
                        Key = "ANOMALY_WRITE_LATENCY",
                        Value = peakWriteLat,
                        ServerId = context.ServerId,
                        Metadata = metadata
                    });
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] I/O anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects batch requests/sec anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectBatchRequestAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.BatchRequests, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            List<WindowTile> tiles;
            using (var cmd = new NpgsqlCommand(BatchRequestTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, map);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                tiles = await ReadTilesAsync(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4, context.CancellationToken);
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var batchThreshold = GetDeviationThreshold(MetricNames.BatchRequests);
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                batchThreshold, ModifiedZThresholdFor(MetricNames.BatchRequests, batchThreshold), BatchRequestFloor, BatchRequestFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakBatch, avgBatch;
            long windowSamples;
            Dictionary<string, double>? tileMetadata = null;

            if (tv is { } verdict)
            {
                decision = verdict.Decision;
                baseline = verdict.Bucket;
                peakBatch = verdict.Tile.Peak;
                avgBatch = verdict.Tile.Mean;
                windowSamples = verdict.Tile.Samples;
                tileMetadata = new Dictionary<string, double>();
                WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
            }
            else
            {
                // Never-blind fallback (design §1): no tile scored — today's whole-window path, unchanged.
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.BatchRequests, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;
                peakBatch = whole.Peak;
                avgBatch = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakBatch, avgBatch,
                    batchThreshold, ModifiedZThresholdFor(MetricNames.BatchRequests, batchThreshold), BatchRequestFloor, BatchRequestFallback, SigmaDisplayCap,
                    window: window);
            }

            if (!decision.Fire) return;

            var effectiveStdDev = baseline.EffectiveStdDev;
            var metadata = new Dictionary<string, double>
            {
                ["peak_batch_requests"] = peakBatch,
                ["avg_batch_requests"] = avgBatch,
                ["baseline_mean"] = baseline.Mean,
                ["baseline_stddev"] = effectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = baseline.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, baseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_BATCH_REQUESTS",
                Value = peakBatch,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Batch request anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects session/connection count anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectSessionAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.SessionCount, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            List<WindowTile> tiles;
            using (var cmd = new NpgsqlCommand(SessionTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, map);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                tiles = await ReadTilesAsync(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4, context.CancellationToken);
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var sessionThreshold = GetDeviationThreshold(MetricNames.SessionCount);
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                sessionThreshold, ModifiedZThresholdFor(MetricNames.SessionCount, sessionThreshold), SessionCountFloor, SessionCountFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakConnections, avgConnections;
            long windowSamples;
            Dictionary<string, double>? tileMetadata = null;

            if (tv is { } verdict)
            {
                decision = verdict.Decision;
                baseline = verdict.Bucket;
                peakConnections = verdict.Tile.Peak;
                avgConnections = verdict.Tile.Mean;
                windowSamples = verdict.Tile.Samples;
                tileMetadata = new Dictionary<string, double>();
                WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
            }
            else
            {
                // Never-blind fallback (design §1): no tile scored — today's whole-window path, unchanged.
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.SessionCount, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;
                peakConnections = whole.Peak;
                avgConnections = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakConnections, avgConnections,
                    sessionThreshold, ModifiedZThresholdFor(MetricNames.SessionCount, sessionThreshold), SessionCountFloor, SessionCountFallback, SigmaDisplayCap,
                    window: window);
            }

            if (!decision.Fire) return;

            var effectiveStdDev = baseline.EffectiveStdDev;
            var metadata = new Dictionary<string, double>
            {
                ["peak_connections"] = peakConnections,
                ["avg_connections"] = avgConnections,
                ["baseline_mean"] = baseline.Mean,
                ["baseline_stddev"] = effectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = baseline.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, baseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_SESSION_SPIKE",
                Value = peakConnections,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Session anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects query duration aggregate anomalies using z-score against time-bucketed baseline.
    /// Measures total elapsed time across all queries per collection interval.
    /// </summary>
    private async Task DetectQueryDurationAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.QueryDuration, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            List<WindowTile> tiles;
            using (var cmd = new NpgsqlCommand(QueryDurationTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, map);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                tiles = await ReadTilesAsync(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4, context.CancellationToken);
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var queryDurationThreshold = GetDeviationThreshold(MetricNames.QueryDuration);
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                queryDurationThreshold, ModifiedZThresholdFor(MetricNames.QueryDuration, queryDurationThreshold), QueryDurationFloorUs, QueryDurationFallbackUs, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakElapsed, avgElapsed;
            long windowSamples;
            Dictionary<string, double>? tileMetadata = null;

            if (tv is { } verdict)
            {
                decision = verdict.Decision;
                baseline = verdict.Bucket;
                peakElapsed = verdict.Tile.Peak;
                avgElapsed = verdict.Tile.Mean;
                windowSamples = verdict.Tile.Samples;
                tileMetadata = new Dictionary<string, double>();
                WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
            }
            else
            {
                // Never-blind fallback (design §1): no tile scored — today's whole-window path, unchanged.
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.QueryDuration, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;
                peakElapsed = whole.Peak;
                avgElapsed = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakElapsed, avgElapsed,
                    queryDurationThreshold, ModifiedZThresholdFor(MetricNames.QueryDuration, queryDurationThreshold), QueryDurationFloorUs, QueryDurationFallbackUs, SigmaDisplayCap,
                    window: window);
            }

            if (!decision.Fire) return;

            var effectiveStdDev = baseline.EffectiveStdDev;
            var metadata = new Dictionary<string, double>
            {
                ["peak_total_elapsed_us"] = peakElapsed,
                ["avg_total_elapsed_us"] = avgElapsed,
                ["baseline_mean"] = baseline.Mean,
                ["baseline_stddev"] = effectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = baseline.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, baseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_QUERY_DURATION",
                Value = peakElapsed,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Query duration anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Detects memory utilization anomalies using z-score against the time-bucketed baseline, ported from Lite. Measures
    /// total_server_memory_mb / target_server_memory_mb as memory pressure %.
    /// </summary>
    private async Task DetectMemoryAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.Memory, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            List<WindowTile> tiles;
            using (var cmd = new NpgsqlCommand(MemoryTileWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                BindTiledWindow(cmd, context, map);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                tiles = await ReadTilesAsync(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4, context.CancellationToken);
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var memoryThreshold = GetDeviationThreshold(MetricNames.Memory);
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                memoryThreshold, ModifiedZThresholdFor(MetricNames.Memory, memoryThreshold), MemoryPressureFloorPct, MemoryPressureFallbackPct, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakPressure, avgPressure;
            long windowSamples;
            Dictionary<string, double>? tileMetadata = null;

            if (tv is { } verdict)
            {
                decision = verdict.Decision;
                baseline = verdict.Bucket;
                peakPressure = verdict.Tile.Peak;
                avgPressure = verdict.Tile.Mean;
                windowSamples = verdict.Tile.Samples;
                tileMetadata = new Dictionary<string, double>();
                WindowTiles.AddTileMetadata(tileMetadata, verdict, tiles, map.WindowClock);
            }
            else
            {
                // Never-blind fallback (design §1): no tile scored — today's whole-window path, unchanged.
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.Memory, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;
                peakPressure = whole.Peak;
                avgPressure = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakPressure, avgPressure,
                    memoryThreshold, ModifiedZThresholdFor(MetricNames.Memory, memoryThreshold), MemoryPressureFloorPct, MemoryPressureFallbackPct, SigmaDisplayCap,
                    window: window);
            }

            if (!decision.Fire) return;

            var effectiveStdDev = baseline.EffectiveStdDev;
            var metadata = new Dictionary<string, double>
            {
                ["peak_memory_pressure_pct"] = peakPressure,
                ["avg_memory_pressure_pct"] = avgPressure,
                ["baseline_mean"] = baseline.Mean,
                ["baseline_stddev"] = effectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = baseline.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, baseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            anomalies.Add(new Fact
            {
                Source = "anomaly",
                Key = "ANOMALY_MEMORY_PRESSURE",
                Value = peakPressure,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            Logger?.LogError("[PgAnomalyDetector] Memory anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>Kind-Unspecified for query bounds — Npgsql 6+ rejects Kind-Utc against <c>timestamp</c>.</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>True when the newest server_properties row says Azure SQL Database (engine edition 5).</summary>
    private static async Task<bool> IsAzureSqlDatabaseAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(EngineEditionSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        var edition = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return edition is not null and not DBNull
            && Convert.ToInt32(edition) == PerformanceMonitor.Common.ServerHardwareScope.AzureSqlDatabaseEngineEdition;
    }

    /// <summary>Peak ms/sec across the window's collections with the young-baseline excluded waits left out.</summary>
    private static async Task<double> ReadYoungBaselineBarPeakAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(YoungBaselineBarPeakSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        var peak = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return peak is null or DBNull ? 0.0 : Convert.ToDouble(peak);
    }

    /// <summary>
    /// Binds a tiled window statement: $1 server id, $2/$3 window bounds (naive UTC), $4..$6 from
    /// <see cref="BaselineBucketMap.WindowClock"/> in the order <c>PgBaselineProvider.ComputeBucketsAsync</c> binds them.
    /// The map's clock is resolved over the ANALYSIS window, not the cached baseline window.
    /// </summary>
    private static void BindTiledWindow(NpgsqlCommand cmd, AnalysisContext context, BaselineBucketMap map)
    {
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(AsNaive(map.WindowClock.TransitionAtUtc));
        cmd.Parameters.AddWithValue(map.WindowClock.OffsetBeforeMinutes);
        cmd.Parameters.AddWithValue(map.WindowClock.OffsetAfterMinutes);
    }

    /// <summary>
    /// #3653 A8 option B: reads every row of a tiled window statement into a <see cref="WindowTile"/> list through
    /// <see cref="WindowTiles.ReadTile"/>, shared by every tiled family so the ordinal wiring cannot drift.
    /// <paramref name="peakTimeOrdinal"/> defaults to -1 (no peak time column).
    /// </summary>
    private static async Task<List<WindowTile>> ReadTilesAsync(
        NpgsqlDataReader reader,
        int localHourOrdinal,
        int peakOrdinal,
        int meanOrdinal,
        int samplesOrdinal,
        int peakTimeOrdinal,
        CancellationToken cancellationToken)
    {
        var tiles = new List<WindowTile>();
        while (await reader.ReadAsync(cancellationToken))
        {
            tiles.Add(WindowTiles.ReadTile(reader, localHourOrdinal, peakOrdinal, meanOrdinal, samplesOrdinal, peakTimeOrdinal));
        }
        return tiles;
    }
}
