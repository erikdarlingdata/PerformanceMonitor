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
/// Detects anomalies by comparing the analysis window's metrics against
/// time-bucketed baselines (hour-of-day x day-of-week, 30-day rolling window) —
/// Lite's AnomalyDetector (Lite/Analysis/AnomalyDetector.cs) ported for the
/// analysis slice AN2b onto Darling's Postgres store: the same nine detector
/// methods plus the HasBaselineDataAsync gate, the same fact keys, metadata
/// keys, thresholds, and severity inputs, and the same per-detector try/catch
/// tolerance (a failing detector logs and contributes nothing; it never fails
/// the run).
///
/// Two detection patterns:
/// - Z-score: (observed - mean) / stddev — used for continuous metrics
///   (CPU, batch requests, I/O latency, session counts, query duration, memory)
/// - Ratio: currentRate / baselineRate — used for rate/event metrics
///   (wait stats, blocking, deadlocks)
///
/// Baseline computation and caching are handled by <see cref="PgBaselineProvider"/>.
///
/// <para>
/// #3653 (A8, first slice): every z-score family hands the shared <see cref="AnomalyGate"/> the
/// window PEAK and the window MEAN as a pair, and the gate fires only when BOTH clear the existing
/// cutoffs — the peak alone tested a window MAX against a per-sample distribution, so the verdict's
/// null expectation grew with the number of samples in the window (a 24-hour anchored pass reported
/// more anomalies than the 4-hour scheduled pass on identical behaviour; the post-install pages ran
/// 11 → 24/h on the measured population). Every window read here already computed AVG beside MAX
/// except <see cref="IoTileWindowSql"/>, which read AVG ALONE while its siblings read the peak under the
/// same shared cutoffs; it now reads both and reports the peak like the rest. The reported deviation
/// (Value, deviation_sigma) stays the PEAK's; the mean's rides beside it as mean_deviation_sigma.
/// Lite's AnomalyDetector carries the identical reads, verbatim.
/// </para>
///
/// <para>
/// #3741 (the last leg of that slice): the WAIT-PROFILE detector, which never went through the gate,
/// gets the same pair. Its window read computed a peak ms/sec and nothing else, and its inline gate
/// tested that peak alone — modified z on the median/MAD frame at the heavy-tail 5.0 cutoff AND the
/// 250 ms/sec floor — so one hot collection in an otherwise quiet window fired the one metric the
/// fleet measured as heavy-tailed by nature. <see cref="WaitRateTileWindowSql"/> now reads AVG beside MAX
/// and the trustworthy robust arm is ONE <see cref="AnomalyGate"/> pair call: peak and mean both clear
/// the 5.0 cutoff, the floor stays on the peak. The ratio arm (a trustworthy bucket without robust
/// statistics) asks the same of both ratios; the no-baseline arm stays on the peak's absolute bar, as
/// the ruling says. <c>current_ms_per_sec</c> stays the peak; <c>avg_ms_per_sec</c> and
/// <c>mean_modified_z</c> ride beside it.
/// </para>
///
/// <para>
/// Postgres discipline (see PgFindingStore): the SQL is Lite-verbatim against the
/// V4 passthrough views (already dialect-shared — no QUALIFY in the detector
/// queries), with every window bound a naive-UTC Kind-Unspecified parameter.
/// Lite's SQL contains no bare NOW()/CURRENT_TIMESTAMP; the 30-day baseline-data
/// gate in <see cref="HasBaselineDataSql"/>'s $2 is bound as a naive-UTC parameter
/// exactly like Lite binds it, and since #2506 comes off the window's end rather
/// than off the clock, so every bound in this class is window-derived.
/// SQL is exposed const so Darling.Tests can pin the dialect ungated
/// ($N positional parameters, no QUALIFY, no bare now(), no N'' literals) —
/// the PgFindingStore/DarlingAlertReadAdapter pattern.
/// </para>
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
    /// The most detectors one pass runs at once (#9879). A detector holds one pooled connection at a time: it reads its
    /// baseline's bucket map before it opens its own connection, and the baseline it looks up afterwards is the entry
    /// that read cached. The I/O detector is the one exception: it asks for the write-latency bucket map while its own
    /// connection is open, and on a cache miss that compute opens a second one. So the detectors of one pass hold at
    /// most this many connections and one more. On a pass with a detector deadline a baseline compute holds its
    /// connection until it ends, which can be after the pass (<see cref="KeptBaselineComputes"/> limits how many).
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
        /* #3691 lane 41: the DISTINCT-DAY count, which the bucket has always carried and no fact ever showed.
           The zero-history extremity's claim is "N samples across D days of this hour, never once non-zero", and
           a sample count alone cannot say it — 250 samples from two busy afternoons is not a month. Stamped on
           every z-family fact, not only the zero-history ones: it is the same quality signal IsTrustworthy's day
           floor reads, and an operator reading any baseline fact wants it beside baseline_samples. */
        metadata["baseline_distinct_days"] = baseline.DistinctDays;
        /* #3859: on the FLAT tier that count is a CEILING PROXY, not a measurement, and the fact says so.
           CollapseToFlat takes MAX(DistinctDays) over the hour buckets rather than a global DISTINCT-days
           query - a calendar day recurs across the 24 buckets so summing would double-count - and each
           (hour, dow) bucket holds at most ~5 same-weekday dates in a 30-day window, so a Flat bucket
           reports about 5 however much history it actually pooled. The admission lives at the CollapseToFlat
           site, where it is a comment nothing downstream can read; this stamp is what stops a
           get_analysis_facts reader treating the ceiling as a measurement, which is the whole defect. Stamped
           only where it is true - the Full and HourOnly tiers count their own days, and an unconditional flag
           would say nothing. */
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
        /* #2506: the gate's 30 days are measured back from the WINDOW's end, not from the clock. Every
           other bound in this class already comes off context.TimeRangeStart/End, and the baseline this
           gate is guarding is computed at context.TimeRangeStart too — so asking "was anything collected
           in the 30 days before now" while the baseline reads the 30 days before an anchored window was
           the one place the two could disagree. Identical for an unanchored pass, whose TimeRangeEnd IS
           now. */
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
    /// Runs the detectors of one pass (#9879): at the pass's <see cref="AnalysisContext.DetectorParallelism"/>, capped at
    /// <see cref="MaxDetectorParallelism"/>, and on the families' gate for as long as a collector runs this read beside
    /// its family reads (<see cref="AnomalyReadBesideFamilies.FamilyGate"/>).
    /// </summary>
    internal Task RunDetectorsAsync(
        AnalysisContext context, List<Fact> anomalies, IReadOnlyList<Func<AnalysisContext, List<Fact>, Task>> detectors) =>
        RunDetectorsAsync(
            context, anomalies, detectors, Math.Clamp(context.DetectorParallelism, 1, MaxDetectorParallelism),
            context.AnomalyReadBesideFamilies?.FamilyGate);

    /// <summary>
    /// Runs the detectors and appends their facts to <paramref name="anomalies"/> in the order the detectors are listed,
    /// whatever order they finish in (#9879). The detectors do not read each other's facts and each opens its own
    /// connection, so on a long window the wait for nine of them one after another is the sum of their store reads.
    ///
    /// <para>With <paramref name="parallelism"/> at 1 each detector runs against the shared list in turn. Above 1, that
    /// many workers each take the next detector in the list until none is left, so at most that many run at once, each
    /// with a list and a held log of its own, and both are merged in detector order
    /// once every detector has settled: a failing detector's line is written where it is when the detectors run in
    /// turn, and the others still add their facts. If a detector throws (only a stop from the pass's own token gets out
    /// of one), the pass waits for the detectors already running, starts none it has not started, keeps what the
    /// detectors before the failing one produced, and rethrows the failure of the earliest detector in the list.</para>
    ///
    /// <para>With a <paramref name="familyGate"/> the caller is the anomaly read a collector runs beside its family
    /// reads, and it holds one slot of that gate. The first worker runs on that slot, so the first detector starts
    /// without waiting. Every other worker first waits for a slot of the same gate, behind the family reads already
    /// waiting for one, and keeps it until no detector is left. So the family reads and the detectors together never
    /// hold more than the gate's slots, and a second detector runs beside the first only once a family read has given
    /// up its slot. A worker waits only for a slot the family reads or another worker release, and neither of those
    /// waits on a worker, so nothing waits in a circle. A worker still waiting when the last detector is taken stops
    /// waiting, so the anomaly read ends when its detectors have and gives its own slot back to the families. Without a
    /// gate (the detectors after collection, when the family reads are finished) no worker waits for a slot, and the
    /// number of workers is the detectors' own limit.</para>
    ///
    /// <para>When the context carries a <see cref="AnalysisContext.DetectorDeadline"/> (an on-demand pass), each detector
    /// reads through a token that also ends at the deadline. One that has not finished when it fires is stopped, adds no
    /// fact and no failure line, and is named in <see cref="AnalysisContext.DetectorsLeftOutForTime"/>, in detector
    /// order. One not yet started by then is not started and is named the same way. A baseline compute the detector was
    /// waiting for goes on, on the provider's own token (<see cref="PgBaselineProvider.GetOrComputeKeptAsync"/>), and is
    /// stored when it finishes, so the next pass finds it. At most <see cref="KeptBaselineComputes.MaxInFlight"/> such
    /// computes run at once over the store: one past that runs on the detector's token, stops with it and stores nothing.
    /// With no deadline (the scheduled pass) every detector runs to its end on the pass's token, and that token cancels
    /// its baseline computes.</para>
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
    /// Baseline-data gate: wait_stats as canary — if waits are collected, other data is too.
    /// $2 is <c>context.TimeRangeEnd.AddDays(-30)</c>, bound naive-UTC Kind-Unspecified — never a bare
    /// now(), which would be timestamptz. It was <c>DateTime.UtcNow.AddDays(-30)</c> until #2506; the
    /// two are the same value on every unanchored pass, and only the window-derived form stays correct
    /// when the pass is anchored at a past instant.
    /// </summary>
    public const string HasBaselineDataSql = @"
SELECT (SELECT COUNT(*) FROM v_wait_stats
        WHERE server_id = $1 AND collection_time >= $2)
     + (SELECT COUNT(*) FROM v_cpu_utilization_stats
        WHERE server_id = $1 AND collection_time >= $2)";

    /* #3653 A8 option B (lane L2a): the tiled CPU window read — one row per target-local hour
       (WindowTiles.LocalHourSql, $4..$6 bound from the ANALYSIS window's clock, never the cached
       baseline clock — see the recipe doc). The peak-time subquery is dropped for a per-tile
       array_agg ORDER BY, which the correlated LIMIT-1 subquery cannot express per group. Column
       order (0 local_hour, 1 peak, 2 avg, 3 count, 4 peak_time) is the reader's ordinal contract.
       #4731: every peak-time array_agg in the anomaly detectors orders `<value> DESC NULLS LAST,
       collection_time DESC`. PostgreSQL sorts NULLs first under DESC, and the MAX beside it ignores
       them, so without NULLS LAST a sample with no value could be reported as the peak time; the
       collection_time key makes two samples tied on the peak report the later one. */
    public const string CpuTileWindowSql = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(sqlserver_cpu_utilization) AS peak_cpu,
       AVG(sqlserver_cpu_utilization) AS avg_cpu,
       COUNT(*) AS sample_count,
       (array_agg(collection_time ORDER BY sqlserver_cpu_utilization DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2 AND collection_time < $3
GROUP BY local_hour
ORDER BY local_hour";

    /* Wait-profile current window: all-types wait ms/sec per collection (the collection's STORED interval
       since V127, the LAG for pre-V127 collections — never an assumed cadence; mirrors the WaitMsPerSec
       baseline; since #8106 the collection's positive-interval deltas are rated over its cadence, the shortest interval any row measured), then PEAK and MEAN across collections. A restart collection (every row's stored interval
       0) has a NULL interval, so it is neither a peak candidate, nor a term of the mean, nor counted as a
       sample — before #3540 it was a sample worth 0.00 ms/sec. Window bound aligned to the baseline
       (>= $2 AND < $3).

       #3741: the MEAN beside the peak, same arm, same guard — AVG over exactly the collections MAX ranges
       over (a NULL-interval collection contributes NULL to both, and AVG ignores NULL as MAX does), so the
       two statistics describe the same sample set and the pair gate compares like with like. The peak
       alone tested a window MAX against a per-collection distribution, so one hot collection in a quiet
       window read as a profile shift; the mean of N collections drawn from the baseline sits at the
       baseline whatever N is, and requiring it to clear the same bar removes that bias without a new
       number. Column ORDER is the reader's ordinal contract (0 peak, 1 avg, 2 total, 3 count) — pinned. */
    /* #3653 A8 option B (lane L2a): the tiled wait-rate window read. The per_collection CTE is
       unchanged — it must expose collection_time under that name for WindowTiles.LocalHourSql to key
       on — and the OUTER select groups by local_hour instead of collapsing to one row. Column order
       (0 local_hour, 1 peak, 2 avg, 3 total, 4 count) is the reader's ordinal contract. $4..$6 bind
       from the ANALYSIS window's clock. */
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

    /* Top 6 wait-type contributors in the window (named in the metadata KEY). A wait stored with and without the
       trailing space the collector trims from #4884 on is one contributor: the inner query sums per stored
       spelling, the outer query merges the spellings on rtrim(wait_type), once per group rather than per row. */
    public const string WaitContribWindowSql = @"
SELECT rtrim(wait_type) AS wait_type,
       SUM(spelling_ms)::BIGINT AS total_ms
FROM (
    SELECT wait_type,
           SUM(delta_wait_time_ms) AS spelling_ms
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_wait_time_ms > 0
    GROUP BY wait_type
) AS per_spelling
GROUP BY rtrim(wait_type)
ORDER BY total_ms DESC
LIMIT 6";

    /* current_blocking: prefer the blocked-process-report; fall back to the always-on DMV
       snapshot so RDS (where the BPR session is empty) still counts blocking. Mirrors the
       overview/alert path (Lite LocalDataService.Overview.cs / LocalDataService.Blocking.cs).

       the CURRENT window counts report and deadlock events by when they HAPPENED (event_time /
       deadlock_time), so the spike counts the events the grids show; $4 is the EventWindowFloor for $2, the
       partition-column bound with no upper side. The DMV snapshot arm stays on collection_time because a
       snapshot's event_time IS its collection time. The BASELINE this count is judged against comes from the
       continuous aggregates, which bucket the hypertable's own column (collection_time) by design.

       #6645: this CURRENT count leaves out a parallel query's self-waits, and so does the BASELINE aggregate
       (collect.blocked_process_baseline, #6690: its select carries the same BlockingWaits.NotSelfWaitSql), so the
       ratio compares like with like. A store that built the aggregate earlier is rebuilt on start. */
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

    /* #3653 (A8): the I/O window read hands the gate the PEAK and the MEAN per-file-row latency, like every
       sibling family. Until this slice it read AVG ALONE — the one z-score detector judging a window average
       against cutoffs its siblings met with a window MAX, so a single file's stall burst that would have fired
       on CPU or batch requests was diluted here, and an averaged window carried none of the per-sample peak the
       ReadLatencyFloorMs / IoLatencyFallbackMs bars were sized for. The baseline is the per-file-row read ratio
       at this same grain (PgBaselineProvider's io_latency arm), so MAX over the same rows is the statistic the
       other families test. Lite-verbatim. */
    /* #3653 A8 option B (lane L2a): the tiled I/O window read — ONE read feeds both the read-latency
       and write-latency gates, each scored through EvaluateTiles with its own WindowTile list built
       from this one row set (design's I/O row: "ONE tiled read feeds both gates"). Column order
       (0 local_hour, 1 peak_read, 2 avg_read, 3 read_sample_count, 4 peak_write, 5 avg_write,
       6 write_sample_count, 7 read_ops, 8 write_ops - #7417) is the reader's ordinal contract. $4..$6 bind from the ANALYSIS window's clock.

       #4731: each side counts its OWN samples, as Lite's twin does. The one COUNT(*) over the (reads OR
       writes) rows counted a write-only row as a read sample (its read peak and mean NULL, read as 0), so the
       read gate admitted tiles Lite rejects and window_samples differed between the products. A tile whose
       side has no rows now carries 0 samples for that side and never enters that side's gate.

       #6959: the write side reads log files and tempdb data files only. User data files take background checkpoint and lazy-writer writes that no session waits on, so a multi-file database's data rows (a small high group) were the window peak against a baseline median they sat far above. The three write columns carry the filter, the read columns do not change. */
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

    /* #3653 A8 option B (lane L2b): the tiled batch-requests window read — one row per target-local hour
       (WindowTiles.LocalHourSql, $4..$6 bound from the ANALYSIS window's clock via BindTiledWindow).
       Per-second rate per sample (#3527) — delta_cntr_value spans one collection interval, so divide by
       the row's MEASURED sample_interval_seconds (#2234). Interval <= 0 marks an unknowable delta (first
       sighting/reset/gap) and the row is skipped, never read as 0. Keeps the window statistic in the same
       requests/sec unit as the baseline and the BatchRequestFloor/Fallback thresholds. Column order
       (0 local_hour, 1 peak, 2 avg, 3 count, 4 peak_time) is the reader's ordinal contract. */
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

    /* #3653 A8 option B (lane L2b): the tiled session-count window read — the CTE keeps summing per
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

    /* #3653 A8 option B (lane L2b): the tiled query-duration window read — the CTE keeps summing per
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

    /* #3653 A8 option B (lane L2b): the tiled memory-pressure window read — one row per target-local hour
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
    /// Day-over-day object/index detection (delta-based, not stddev-baseline) since the
    /// index_object_stats collector runs daily and its counters are cumulative. The two snapshots compared are
    /// the newest two before the analysis window's end (the window is open at its end, as every read in this
    /// detector is), so a pass as of a past instant compares the snapshots that existed then.
    /// Emits ANOMALY_OBJECT_GROWTH for the biggest table grower over threshold and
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
    /// Detects a shift in the wait PROFILE — the whole-server all-types wait rate (ms/sec) running
    /// significantly above its time-bucketed baseline — and emits ONE ANOMALY_WAIT_PROFILE fact with
    /// the top wait types as contrib_&lt;TYPE&gt; metadata. Replaces the old per-type
    /// ANOMALY_WAIT_&lt;type&gt; facts, which compared a per-hour per-type value to a per-interval
    /// all-types baseline (a ~240x unit inflation) and missed a minority-but-real wait. Comparing
    /// all-types-vs-all-types on the honest per-second scale fixes units, aggregation, and the
    /// per-type cascade together.
    /// </summary>
    private async Task DetectWaitAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            // Current window: all-types wait ms/sec per collection (interval via LAG), tiled by target-local
            // hour (#3653 A8 option B, lane L2a) — the ordinals are WaitRateTileWindowSql's column order, pinned.
            // #3653 A8 hygiene: total_wait_ms (ordinal 3) is not one of WindowTile's fields (it isn't a
            // peak/mean/sample statistic), so it is summed in THIS SAME reader pass, from the same rows the
            // tiles are built from — a second NpgsqlCommand re-running the identical SQL used to do this read,
            // doubling the store round trip every pass took (live-measured: pg_stat_statements showed 2 calls
            // to this statement per pass before this fix, 1 after). Lite's twin (AnomalyDetector.cs
            // DetectWaitAnomalies) already reads once, in one loop; this brings the SQL Server store side to
            // the same shape.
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

            // The coordinator's ruling for this family (#3653 A8 option B, lane L2a): the start-bucket arm
            // choice stays exactly as it is today (robust z / classical ratio / no-baseline). Only the
            // robust-z arm moves onto EvaluateTiles; the ratio and no-baseline arms stay whole-window,
            // unchanged, fed from WholeWindow(tiles) — no second SQL read for them.
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.CancellationToken);

            /* #1743: the modified z-score replaces the ratio as the trusted-baseline trigger —
               fleet-measured, it strictly CONTAINS the ratio's catches at every cutoff (nothing the
               ratio fired on scored under it), and it sees the masked-surge class the ratio cannot:
               a burst-scarred baseline's inflated mean pulled real sustained deviations under 4x
               (worst prod server: stddev 67.9x its robust sigma). The magnitude floor stays AND-ed
               exactly as the ratio path had it — the wait family is heavy-tailed by nature, and the
               floor is what was measured WITH the 5.0 cutoff. The ratio still rides the metadata
               for display and for scoring pre-#1743 facts; a bucket without robust stats keeps the
               classical ratio trigger; an untrustworthy baseline keeps the absolute peak-rate bar
               (NOT silence) so a genuinely heavy profile still surfaces on a young store (is_new).

               #3741 (the last leg of #3653 Q1 / #3724): the trusted robust arm is no longer an inline
               test of the peak alone — it is the shared AnomalyGate PAIR call every other baseline
               detector took in #3724, so the window PEAK and the window MEAN must BOTH clear the 5.0
               modified-z cutoff, with the 250 ms/sec floor on the peak only (the gate's rule: the floor
               is the "trivial value" ceiling for the value the finding reports, sized for a peak). The
               gate speaks the same frame this arm always spoke: DecideRobustFirst judges both statistics
               as modified z against the bucket's median and EffectiveRobustSigma — the exact arithmetic
               of BaselineMath.ModifiedZScore, which still stamps the uncapped modified_z the scorer
               grades — and the EffectiveRobustSigma > 0 guard on this arm means the classical frame
               inside the gate is unreachable here, so the same 5.0 is passed as both cutoffs and the
               absolute bar is the family's one bar. The mean's z is judged against the SAME per-collection
               median/MAD as the peak's, as #3724 did for every other family (one centre, one dispersion,
               one body). Said honestly for a heavy-tailed family: the mean of N draws converges to the
               distribution's MEAN, which sits above its median when the tail is to the right, so the
               mean clause's null expectation is a little above zero and the clause is a little LESS
               strict than a symmetric reading would suggest — a bias toward firing, never toward
               silence, and bounded, because it can only admit a window the peak already admitted; the
               median-centred alternative (option b in #3741) was weighed and the ruling took the engine's
               precedent. The ratio arm asks the same of both ratios (peak/mean AND window-mean/mean over
               DefaultRatioThreshold). The no-baseline arm stays on the peak's absolute bar alone — there
               is no z to trust on either statistic there, and the ruling keeps that bar where it was. */
            bool isNew;
            // True only when the young-baseline bar fired with the Azure exclusion applied: the contributors it left out
            // are stamped so the finding's text can say they did not count toward the threshold.
            var barExcludedApplied = false;
            double ratio;
            double scoredPeakRate = peakRate;
            double scoredAvgRate = avgRate;
            var scoredBaseline = baseline;
            Dictionary<string, double>? tileMetadata = null;
            double fireThreshold;
            if (baseline.IsTrustworthy && baseline.EffectiveRobustSigma > 0)
            {
                isNew = false;

                /* #3653 A8 option B (lane L2a), coordinator ruling: only the robust-z arm moves onto
                   EvaluateTiles. A null verdict (no tile scored) falls back to today's whole-window
                   EvaluateZScore over WholeWindow(tiles) — the never-blind rule. */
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

                /* #7177: the ratio is the card's "x its baseline" multiple, so it divides the SAME peak by the
                   SAME bucket mean the card prints as current_ms_per_sec and baseline_mean. It used to divide the
                   whole window's peak by the window-start bucket's mean, which is a different bucket than the
                   worst tile's whenever the window spans more than one local hour. On the never-blind fallback
                   scoredPeakRate/scoredBaseline are still the whole-window peak and start bucket, as before. */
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

            /* current_ms_per_sec stays the PEAK (the value the story leads with and the ratio is taken
               on); avg_ms_per_sec is the window mean beside it, mean_modified_z its deviation in the
               same uncapped frame as modified_z — the wait profile's own vocabulary, where the other
               families' deviation_sigma / mean_deviation_sigma pair is the capped one (#3741). Both are
               stamped on every arm: 0 modified z on a robust-less bucket, exactly as modified_z is.
               #3653 A8 option B (lane L2a): on the robust-z arm these are the WORST TILE's values (or
               the whole window's, on the never-blind fallback); the ratio and no-baseline arms below
               keep reporting the whole-window peak/mean, unchanged. */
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
                /* #3871 rider: the DefaultRatioThreshold this detector gates on is measured now (its own
                   distribution, 3,655 windows / 14 d / p99 3.14), and the stamp is how a reader tells a
                   measured bar from an inherited one without opening the source. The frozen Dashboard
                   mirror does NOT stamp it: its private copy of the constant is pinned as unmeasured on
                   that tier, and a lineage stamp there would claim what its own comment denies. */
                ["threshold_lineage"] = 1
            };
            AddBaselineContext(metadata, scoredBaseline);
            if (tileMetadata is not null)
            {
                foreach (var (k, v) in tileMetadata) metadata[k] = v;
            }

            // Top 6 contributors — named in the metadata KEY (a Dictionary<string,double> can't hold
            // the type name in the value), value = the type's total wait ms in the window.
            using (var contribCmd = new NpgsqlCommand(WaitContribWindowSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
            {
                contribCmd.Parameters.AddWithValue(context.ServerId);
                contribCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                contribCmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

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

            // Baseline mean = events per hour for this hour+dow bucket. Gate on IsTrustworthy (not just
            // SampleCount>0): a thin/zero-history baseline falls back to the absolute event count rather
            // than an inflated ratio. is_new marks that fallback so the composer renders it honestly as
            // a first occurrence — never the dishonest "spiked to 100×" the sentinel used to render.
            // #4731: CountFamilyMetadata (one function for both products) assembles the fact's keys, and beside
            // is_new it stamps baseline_zero_history, so a MEASURED zero is worded as one rather than as a
            // first occurrence. The firing rule below is unchanged.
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
    /// #4731: turns one <see cref="IoTileWindowSql"/> row into the read tile and the write tile, each with its
    /// OWN sample count (ordinals 3 and 6) - Lite's twin makes the same two <see cref="WindowTiles.ReadTile"/>
    /// calls, and the parity pin in <c>DarlingAnomalyBaselineTests</c> holds the two products to it. Static and
    /// internal so a unit test can feed it a hand-built row with unequal read and write counts.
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

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);

            // #3653 A8 option B (lane L2a): ONE tiled read feeds both gates (design's I/O row) — each
            // family builds its own WindowTile list from the same rows (0 local_hour, 1 peak_read,
            // 2 avg_read, 3 read_sample_count, 4 peak_write, 5 avg_write, 6 write_sample_count - #4731).
            var readTiles = new List<WindowTile>();
            var writeTiles = new List<WindowTile>();
            long windowReads = 0, windowWrites = 0;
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
    /// Detects memory utilization anomalies using z-score against time-bucketed baseline.
    /// Ported from Lite (Darling, Lite, and Dashboard all collect memory metrics).
    /// Measures total_server_memory_mb / target_server_memory_mb as memory pressure %.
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
    /// #3653 A8 option B (lane L2a): binds a tiled window statement's six parameters — $1 server id, $2/$3 the
    /// analysis window bounds (naive UTC, exactly as every non-tiled read here binds them), then $4..$6 from
    /// <paramref name="map"/>'s <see cref="BaselineBucketMap.WindowClock"/> in the SAME order
    /// <c>PgBaselineProvider.ComputeBucketsAsync</c> binds them (transition instant, then
    /// <c>OffsetBeforeMinutes</c>, then <c>OffsetAfterMinutes</c>) — the map's clock is resolved over the
    /// ANALYSIS window (design §1), never the cached 30-day baseline window, so a caller must not substitute
    /// its own. Shared by every tiled family in this file (CPU, waits, I/O; batch/sessions/query/memory follow
    /// in lane L2b) so the bind order cannot drift between them.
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
    /// #3653 A8 option B (lane L2a): reads every row of a tiled window statement into a
    /// <see cref="WindowTile"/> list, through <see cref="WindowTiles.ReadTile"/> — shared by every tiled
    /// family in this file so the ordinal wiring cannot drift between them. <paramref name="peakTimeOrdinal"/>
    /// defaults to -1 (no peak time column) for families that don't track one.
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
