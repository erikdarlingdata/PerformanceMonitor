using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using static PerformanceMonitor.Analysis.Baselines.AnomalyThresholds;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Detects anomalies by comparing the analysis window's metrics against
/// time-bucketed baselines (hour-of-day x day-of-week, 30-day rolling window).
///
/// Two detection patterns:
/// - Z-score: (observed - mean) / stddev — used for continuous metrics
///   (CPU, batch requests, I/O latency, session counts, query duration, memory)
/// - Ratio: currentRate / baselineRate — used for rate/event metrics
///   (wait stats, blocking, deadlocks)
///
/// #3653 (A8, first slice): every z-score family hands the shared <see cref="AnomalyGate"/> the
/// window PEAK and the window MEAN as a pair, and the gate fires only when BOTH clear the existing
/// cutoffs — the peak alone tested a window MAX against a per-sample distribution, so the verdict's
/// null expectation grew with the number of samples in the window (a 24-hour anchored pass reported
/// more anomalies than the 4-hour scheduled pass on identical behaviour). Every window read here
/// already computed AVG beside MAX except I/O latency, which read AVG ALONE while its siblings read
/// the peak under the same shared cutoffs; it now reads both and reports the peak like the rest.
/// The reported deviation (Value, deviation_sigma) stays the PEAK's; the mean's deviation rides
/// beside it as mean_deviation_sigma. Darling's PgAnomalyDetector mirrors every one of these reads.
///
/// #3741 (the last leg of that slice): the WAIT-PROFILE detector, which never went through the gate,
/// gets the same pair. Its window read computed a peak ms/sec and nothing else, and its inline gate
/// tested that peak alone — modified z on the median/MAD frame at the heavy-tail 5.0 cutoff AND the
/// 250 ms/sec floor — so one hot collection in an otherwise quiet window fired the one metric the
/// fleet measured as heavy-tailed by nature. The window read now takes AVG beside MAX and the
/// trustworthy robust arm is ONE <see cref="AnomalyGate"/> pair call: peak and mean both clear the
/// 5.0 cutoff, the floor stays on the peak. The ratio arm (a trustworthy bucket without robust
/// statistics) asks the same of both ratios; the no-baseline arm stays on the peak's absolute bar, as
/// the ruling says. current_ms_per_sec stays the peak; avg_ms_per_sec and mean_modified_z ride beside
/// it. Darling's WaitRateWindowSql is this read, verbatim.
///
/// Baseline computation and caching are handled by BaselineProvider.
/// </summary>
public class AnomalyDetector
{
    private readonly DuckDbInitializer _duckDb;
    private readonly BaselineProvider _baselineProvider;

    /// <summary>
    /// Per-metric deviation thresholds. Metrics not listed use DefaultDeviationThreshold.
    /// </summary>
    private readonly Dictionary<string, double> _deviationThresholds = new();

    public AnomalyDetector(DuckDbInitializer duckDb, BaselineProvider baselineProvider)
    {
        _duckDb = duckDb;
        _baselineProvider = baselineProvider;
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
        /* #1743: the robust frame the modified-z was judged in (zeros for an event-family metric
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

    /// <summary>The archived tables the detectors' window statements read, each bounded below by the window start on
    /// <c>collection_time</c> (#9195). The event tables (deadlocks, blocked process reports) and <c>server_properties</c> and
    /// <c>index_object_stats</c> are not here: their reads are not bounded by the window start, or their views remove copies.</summary>
    private static readonly string[] WindowReadTables =
    [
        "cpu_utilization_stats", "wait_stats", "dmv_blocking_snapshots", "file_io_stats", "perfmon_stats",
        "session_stats", "collection_log", "query_stats", "memory_stats"
    ];

    /// <summary>
    /// Detects anomalies by comparing the analysis window against time-bucketed baselines.
    /// Returns anomaly facts to be merged into the main fact list.
    /// </summary>
    public async Task<List<Fact>> DetectAnomaliesAsync(AnalysisContext context)
    {
        var anomalies = new List<Fact>();

        /* Check if baseline period has any data at all — if not, skip all anomaly detection.

           #2506: the gate's 30 days are measured back from the WINDOW's end, not from the clock. Every
           other bound in this class already comes off context.TimeRangeStart/End, and the baseline this
           gate is guarding is computed at context.TimeRangeStart too — so asking "was anything collected
           in the 30 days before now" while the baseline reads the 30 days before an anchored window was
           the one place the two could disagree. Identical for an unanchored pass, whose TimeRangeEnd IS
           now. */
        /* #11246: each part's own time is logged (Debug), and a slow pass names its three slowest (Info), the way the fact pass does. */
        var timer = new CollectorPassTimer(context.ServerName, context.ServerId,
            passName: "Anomaly detection", partWord: "detectors", logSource: "AnomalyDetector");
        var hasBaselineData = false;
        await timer.RunAsync("baseline gate", async () =>
            hasBaselineData = await HasBaselineDataAsync(context.ServerId, context.TimeRangeEnd, context.CancellationToken), isPart: false);
        if (!hasBaselineData)
            return anomalies;

        /* #9195: every window read below starts at TimeRangeStart, and a v_ view is the hot table UNION ALL every archive
           file, so each statement opened every file's footer even when the whole window sat in the hot table (a 4 h read
           against a week of per-cycle files). A table whose archive holds nothing at or after the window start is read as
           its hot table alone (#7256), judged once here for all the statements. The span is cached per archive view
           generation, so only the first call after a start or an archive move reads the files. A table whose view removes
           copies on a natural key, or whose archive may hold the window, keeps its view. */
        ArchiveReadPlan plan = null!;
        await timer.RunAsync("archive read plan", async () =>
            plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken,
                [.. WindowReadTables.Select(t => new ArchiveWindow(t, "collection_time", context.TimeRangeStart))]), isPart: false);

        (string Name, Func<List<Fact>, Task> Detect)[] detectors =
        [
            // Existing detection methods (upgraded to time-bucketed baselines)
            (nameof(DetectCpuAnomalies), found => DetectCpuAnomalies(context, found, plan)),
            (nameof(DetectWaitAnomalies), found => DetectWaitAnomalies(context, found, plan)),
            (nameof(DetectBlockingAnomalies), found => DetectBlockingAnomalies(context, found, plan)),
            (nameof(DetectIoAnomalies), found => DetectIoAnomalies(context, found, plan)),

            // New detection methods
            (nameof(DetectBatchRequestAnomalies), found => DetectBatchRequestAnomalies(context, found, plan)),
            (nameof(DetectSessionAnomalies), found => DetectSessionAnomalies(context, found, plan)),
            (nameof(DetectQueryDurationAnomalies), found => DetectQueryDurationAnomalies(context, found, plan)),
            (nameof(DetectMemoryAnomalies), found => DetectMemoryAnomalies(context, found, plan)),
            (nameof(DetectObjectStatsAnomalies), found => DetectObjectStatsAnomalies(context, found))
        ];

        if (context.DetectorParallelism > 1)
        {
            /* #11246: an on-demand pass runs the detectors beside each other, each into a list of its own that is put in place in the
               serial order. Every detector reads its own baseline (a cold one is a 30-day scan) and its own window, and writes only its
               own facts, so the answer is the serial pass's. */
            await RunDetectorsBesideEachOtherAsync(context, timer, detectors, anomalies, context.AnomalyReadBesideFamilies?.FamilyGate);
        }
        else
        {
            foreach (var (name, detect) in detectors)
                await timer.RunAsync(name, () => detect(anomalies));
        }

        timer.Finish();
        return anomalies;
    }

    /// <summary>The most detectors an on-demand pass runs at once (#11246). Their reads share DuckDB's thread pool.</summary>
    internal const int MaxDetectorParallelism = 4;

    /// <summary>A test seam: runs as each detector of a pass starts, with its name. Null in production.</summary>
    internal Action<string>? DetectorStartedForTests { get; set; }

    /// <summary>A test seam: runs as each detector of a pass ends, with its name. Null in production.</summary>
    internal Action<string>? DetectorFinishedForTests { get; set; }

    /// <summary>
    /// #11246: runs the detectors up to <see cref="MaxDetectorParallelism"/> at a time, each into a list of its own, and puts the lists
    /// in the detectors' order once every worker has settled. A worker takes the next detector in the list until none is left.
    ///
    /// <para>With a <paramref name="familyGate"/> the caller is the anomaly read a collector runs beside its fact collectors
    /// (<see cref="AnomalyReadBesideFamilies"/>), and it holds one slot of that gate. The first worker runs on that slot. Every other
    /// worker first waits for a slot of the same gate, behind the collectors already waiting for one, and keeps it until no detector is
    /// left, so the collectors and the detectors together never hold more slots than the gate has. A worker still waiting when the last
    /// detector is taken stops waiting, so the read ends when its detectors do and gives its own slot back. Without a gate (the
    /// detectors after collection) no worker waits for a slot.</para>
    ///
    /// <para>When a detector throws (only the pass's own cancellation gets out of one) no worker starts another, the detectors already
    /// running finish, the detectors before the failed one keep their facts, and the failure of the first detector in the list is thrown,
    /// as the serial pass would throw it.</para>
    /// </summary>
    private async Task RunDetectorsBesideEachOtherAsync(
        AnalysisContext context, CollectorPassTimer timer,
        (string Name, Func<List<Fact>, Task> Detect)[] detectors, List<Fact> anomalies, SemaphoreSlim? familyGate)
    {
        var lists = new List<Fact>?[detectors.Length];
        var runs = new Task?[detectors.Length];
        var workers = new Task[Math.Min(Math.Min(context.DetectorParallelism, MaxDetectorParallelism), detectors.Length)];
        var stopStarting = 0;
        var taken = 0;
        using var noneLeft = new CancellationTokenSource();

        /* Each worker starts on a pool thread of its own: DuckDB's async reads complete on the calling thread, and the store's read lock
           belongs to the thread that took it. */
        for (var w = 0; w < workers.Length; w++)
        {
            var takesFamilySlot = familyGate is not null && w > 0;
            workers[w] = Task.Run(() => Work(takesFamilySlot));
        }

        /* Waits for every worker, and so every detector it started, to settle, failed or not. The WhenAll task's own exception is looked
           at here: left alone it would reach the unobserved task handler at the next collection and log the same fault twice. */
        await Task.WhenAll(workers).ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);

        var firstFailed = Array.FindIndex(runs, r => r is { IsCompletedSuccessfully: false });
        var merged = firstFailed < 0 ? detectors.Length : firstFailed;
        for (var i = 0; i < merged; i++)
        {
            if (lists[i] is { } own) anomalies.AddRange(own);
        }

        if (firstFailed >= 0)
            await runs[firstFailed]!;

        async Task Work(bool takesFamilySlot)
        {
            if (takesFamilySlot && !await SlotFromTheCollectors())
                return;
            try
            {
                for (var index = Next(); index >= 0; index = Next())
                {
                    var run = runs[index] = RunOne(index);
                    await run.ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);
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

        /* The next detector in the list, or -1 when every one is taken or one has stopped the pass. Taking the last one ends the wait of
           every worker that has no slot yet: it has nothing left to run. */
        int Next()
        {
            if (Volatile.Read(ref stopStarting) != 0)
                return -1;
            var index = Interlocked.Increment(ref taken) - 1;
            if (index >= detectors.Length - 1)
                noneLeft.Cancel();
            return index < detectors.Length ? index : -1;
        }

        void StopStarting()
        {
            Volatile.Write(ref stopStarting, 1);
            noneLeft.Cancel();
        }

        /* True with a slot of the collectors' gate held, false with none once no detector is left to start. The wait either takes the
           slot or is cancelled, never both. */
        Task<bool> SlotFromTheCollectors() =>
            familyGate!.WaitAsync(Timeout.Infinite, noneLeft.Token)
                .ContinueWith(static wait => wait.IsCompletedSuccessfully, TaskScheduler.Default);

        async Task RunOne(int index)
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            var (name, detect) = detectors[index];
            lists[index] = [];
            DetectorStartedForTests?.Invoke(name);
            await timer.RunAsync(name, () => detect(lists[index]!));
            DetectorFinishedForTests?.Invoke(name);
        }
    }

    /// <summary>The newest two distinct <c>index_object_stats</c> collection times before the window's end for the server, and the relation
    /// each snapshot's rows are read from: the hot table alone, the hot table with the archive files that can hold the snapshot, or
    /// <c>v_index_object_stats</c> (#11246). <c>Description</c> names them for the log.</summary>
    private readonly record struct ObjectSnapshotPair(DateTime Latest, DateTime Prior, string LatestSource, string PriorSource, string Description);

    private const string ObjectStatsTable = "index_object_stats";

    /// <summary>
    /// The relation that reads <paramref name="files"/> beside the hot table, the way <c>v_index_object_stats</c> does (#11246): the hot
    /// table <c>UNION ALL BY NAME</c> a <c>read_parquet</c> of the listed files with <c>union_by_name</c>. No files read the hot table alone.
    /// </summary>
    private static string ObjectStatsSource(List<ArchiveFileStamp> files)
    {
        var hot = LiteTextDimensions.HotSource(ObjectStatsTable);
        return files.Count == 0
            ? hot
            : $"(SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList())}, union_by_name=true))";
    }

    /// <summary>
    /// The newest two distinct snapshot times of the server before the window's end, however old they are (#9195): a server
    /// that stopped reporting still compares its last two. Null when there are fewer than two. The hot table answers alone
    /// when it holds two and the archive's newest time is no newer than the second of them, so the pair is the same one the
    /// <c>v_</c> view would give. Otherwise (the pair straddles the stores, or sits wholly in the archive right after a reset,
    /// or the archive generation moved since its span was read) the pair is read through the archive.
    ///
    /// <para>#11246: a statement over the view binds the footer of every archive file, which DuckDB does again for each statement, and
    /// no filter on the time prunes that. With the span and the file listing current (the generation has not moved), each statement
    /// reads the hot table and only the files whose names allow rows at the time it filters on. A file's name bounds its newest row
    /// but not its oldest, so the file list for a time is every file named after that time. Call with the read lock held.</para>
    /// </summary>
    private async Task<ObjectSnapshotPair?> FindObjectSnapshotsAsync(
        DuckDBConnection connection, AnalysisContext context, long archiveGeneration, ArchiveSpan? archiveSpan,
        List<ArchiveFileStamp>? archiveFiles)
    {
        var times = await ReadSnapshotTimesAsync(connection, context, ObjectStatsTable);
        var generationHolds = archiveGeneration == _duckDb.ArchiveViewGeneration;
        var spanIsCurrent = times.Count == 2 && generationHolds && archiveSpan is not null;
        var archiveCannotBeNewer = spanIsCurrent
            && (archiveSpan!.Value.Newest is not DateTime newest || newest <= times[1]);
        /* A null span is unknown, or a view that removes copies. A null listing could not be read. Either reads the view. */
        var filesAreCurrent = generationHolds && archiveSpan is not null && archiveFiles is not null;
        if (!archiveCannotBeNewer)
        {
            List<DateTime>? fromFiles = filesAreCurrent
                ? await ReadSnapshotTimesFromFilesAsync(connection, context, archiveFiles!)
                : null;
            times = fromFiles ?? await ReadSnapshotTimesAsync(connection, context, "v_" + ObjectStatsTable);
        }

        if (times.Count < 2)
            return null;

        if (!filesAreCurrent)
        {
            /* #11246: the pair's rows are all in the hot table only when the archive holds none at the earlier time. */
            var pairIsHotOnly = archiveCannotBeNewer
                && (archiveSpan!.Value.Newest is not DateTime archived || archived < times[1]);
            var relation = pairIsHotOnly ? ObjectStatsTable : "v_" + ObjectStatsTable;
            return new ObjectSnapshotPair(times[0], times[1], relation, relation, relation);
        }

        var latestFiles = FilesForSnapshot(archiveSpan!.Value, archiveFiles!, times[0]);
        var priorFiles = FilesForSnapshot(archiveSpan.Value, archiveFiles!, times[1]);
        return new ObjectSnapshotPair(times[0], times[1], ObjectStatsSource(latestFiles), ObjectStatsSource(priorFiles),
            $"the hot table with {latestFiles.Count} archive files (latest) and {priorFiles.Count} (prior) of {archiveFiles!.Count}");
    }

    /// <summary>The archive files a statement reads for the snapshot at <paramref name="time"/>: none when the span shows the archive
    /// holds no row at that time, else every file whose name allows one.</summary>
    private static List<ArchiveFileStamp> FilesForSnapshot(ArchiveSpan span, List<ArchiveFileStamp> files, DateTime time) =>
        span.Newest is not DateTime newest || time > newest || (span.Oldest is DateTime oldest && time < oldest)
            ? []
            : DuckDbInitializer.ArchiveFilesThatCanHoldAfter(files, ObjectStatsTable, time);

    /// <summary>
    /// The newest two snapshot times through the hot table and a subset of the archive files (#11246). The subset starts as the files
    /// whose names allow the newest rows. A file left out can add a time to the two only when its name allows a row after the second
    /// time found, so those files are added and the read repeated once.
    ///
    /// <para>#11623: the second read is the last. With fewer than two times found the widening adds every file, so nothing is left out.
    /// With two, the second read is over a superset, so its second time is the same or newer, and the files that could add a time after
    /// it are a subset of those the widening already added.</para>
    /// </summary>
    private static async Task<List<DateTime>> ReadSnapshotTimesFromFilesAsync(
        DuckDBConnection connection, AnalysisContext context, List<ArchiveFileStamp> files)
    {
        var bounds = files.Select(f => DuckDbInitializer.ArchiveFileNewestPossibleRow(f.Name, ObjectStatsTable)).ToList();
        var newestBound = bounds.Max();
        var chosen = files.Where((f, i) => bounds[i] is not DateTime bound || bound == newestBound).ToList();
        var times = await ReadSnapshotTimesAsync(connection, context, ObjectStatsSource(chosen));
        var missing = (times.Count == 2
                ? DuckDbInitializer.ArchiveFilesThatCanHoldAfter(files, ObjectStatsTable, times[1])
                : files.ToList())
            .Where(f => !chosen.Contains(f)).ToList();
        if (missing.Count == 0)
            return times;

        chosen.AddRange(missing);
        return await ReadSnapshotTimesAsync(connection, context, ObjectStatsSource(chosen));
    }

    private static async Task<List<DateTime>> ReadSnapshotTimesAsync(DuckDBConnection connection, AnalysisContext context, string source)
    {
        using var cmd = connection.CreateCommand();
        /* The source is never input. It is one of this class's two constants (the hot table or its v_ view), or the file-list subquery
           from ObjectStatsSource, whose paths go through EscapeSqlPath (#11623). */
        cmd.CommandText = "SELECT DISTINCT collection_time FROM " + source
            + " WHERE server_id = $1 AND collection_time < $2 ORDER BY collection_time DESC LIMIT 2";
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        var times = new List<DateTime>(2);
        using var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-object-snapshots", context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
            times.Add(reader.GetDateTime(0));
        return times;
    }

    /// <summary>
    /// Day-over-day object/index detection (delta-based, not stddev-baseline) since the
    /// index_object_stats collector runs daily and its counters are cumulative. The two snapshots compared are
    /// the newest two before the analysis window's end, so a pass as of a past instant compares the
    /// snapshots that existed then; a snapshot stamped exactly on the end belongs to the next window.
    /// Emits ANOMALY_OBJECT_GROWTH for the biggest table grower over threshold and
    /// ANOMALY_OBJECT_CONTENTION for the index with the largest new lock-wait time.
    /// </summary>
    private async Task DetectObjectStatsAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            /* #9195: the archive's newest snapshot time, read (and cached per archive generation) before the lock, so the
               snapshot probe below knows whether the archive can hold a newer pair than the hot table. */
            var archiveGeneration = _duckDb.ArchiveViewGeneration;
            var archiveSpan = await _duckDb.GetArchiveSpanAsync("index_object_stats", "collection_time", context.CancellationToken);

            /* #11246: the archive files of the table, listed once for the phase (after the generation is sampled, so a move that
               lands between the two is seen under the lock). Each statement below reads only the files that can hold its snapshot. */
            List<ArchiveFileStamp>? archiveFiles = null;
            try
            {
                archiveFiles = _duckDb.ArchiveParquetFiles(ObjectStatsTable);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                AppLogger.Warn("AnomalyDetector", $"Could not list the index_object_stats archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            }

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            /* #9195: both reads compare the newest two snapshots before the window's end, so the pair is found once and bound
               into the statements as plain equalities a Parquet scan can push down (an equality against a subquery's result
               it cannot, so each statement read every row group of the server's archive). Fewer than two snapshots leave
               nothing to compare: no growth and no contention, as before. */
            if (await FindObjectSnapshotsAsync(connection, context, archiveGeneration, archiveSpan, archiveFiles) is not { } snapshots)
                return;

            /* #11246: which relation the pair is read from, so a re-time on a real store can tell the hot-table path from the view path. */
            AppLogger.Debug("AnomalyDetector",
                $"Object stats anomaly pair {snapshots.Prior:O} and {snapshots.Latest:O} read from {snapshots.Description} for {context.ServerName} (server {context.ServerId})");

            // Growth: biggest day-over-day table grower (indexes rolled up) over threshold.
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = @"
WITH cur AS (SELECT database_name, object_id, MAX(schema_name) schema_name, MAX(table_name) table_name, SUM(reserved_mb) mb
        FROM /*SRC_CUR*/ WHERE server_id = $1 AND collection_time = $4 GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb
        FROM /*SRC_PRV*/ WHERE server_id = $1 AND collection_time = $5 GROUP BY database_name, object_id)
SELECT cur.database_name, cur.schema_name, cur.table_name, prv.mb AS prior_mb, cur.mb AS current_mb,
       cur.mb - prv.mb AS growth_mb,
       (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) AS growth_pct
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id
WHERE cur.mb - prv.mb >= $2
AND   (prv.mb <= 0 OR (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) >= $3)
/*SEC*/
ORDER BY growth_mb DESC LIMIT 1".Replace("/*SRC_CUR*/", snapshots.LatestSource, StringComparison.Ordinal).Replace("/*SRC_PRV*/", snapshots.PriorSource, StringComparison.Ordinal);
                /* #7897: a table that held no pages in the earlier snapshot has no percent to clear (growth_pct is NULL), so
                   it passes the percent test and is held to the MB floor alone. */
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = ObjectGrowthMbThreshold });
                cmd.Parameters.Add(new DuckDBParameter { Value = ObjectGrowthPctThreshold });
                cmd.Parameters.Add(new DuckDBParameter { Value = snapshots.Latest });
                cmd.Parameters.Add(new DuckDBParameter { Value = snapshots.Prior });
                /* #5558: object sizes (reserved_mb) mirror the primary, so a secondary copy's growth is the primary's
                   to report. Only this growth query is filtered; the contention anomaly stays node-local. */
                cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "ANOMALY_OBJECT_GROWTH", "cur.database_name", 6);

                using var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-object-growth", context.CancellationToken);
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
                    /* #7897: growth from empty carries no growth_pct, and its ratio against the trip threshold is the growth
                       against the MB floor; the card reads the missing percent as "from empty". */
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
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = @"
WITH cur AS (SELECT database_name, object_id, index_id, schema_name, table_name, index_name,
               COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM /*SRC_CUR*/ WHERE server_id = $1 AND collection_time = $3),
prv AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM /*SRC_PRV*/ WHERE server_id = $1 AND collection_time = $4)
SELECT cur.database_name, cur.schema_name, cur.table_name, cur.index_name,
       cur.ms - prv.ms AS ms_delta, cur.esc - prv.esc AS esc_delta
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
WHERE cur.ms >= prv.ms
AND   cur.ms - prv.ms >= $2
ORDER BY ms_delta DESC LIMIT 1".Replace("/*SRC_CUR*/", snapshots.LatestSource, StringComparison.Ordinal).Replace("/*SRC_PRV*/", snapshots.PriorSource, StringComparison.Ordinal);
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = ObjectLockWaitMsDeltaThreshold });
                cmd.Parameters.Add(new DuckDBParameter { Value = snapshots.Latest });
                cmd.Parameters.Add(new DuckDBParameter { Value = snapshots.Prior });

                using var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-object-contention", context.CancellationToken);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Object stats anomaly detection failed: {ex.Message}");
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
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT (SELECT COUNT(*) FROM v_wait_stats
        WHERE server_id = $1 AND collection_time >= $2)
     + (SELECT COUNT(*) FROM v_cpu_utilization_stats
        WHERE server_id = $1 AND collection_time >= $2)";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = windowEnd.AddDays(-30) });

            var count = Convert.ToInt64(await cmd.ExecuteProfiledScalarAsync("anomaly-baseline-gate", cancellationToken) ?? 0);
            return count > 0;
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            /* No baseline data reads as "skip anomaly detection", which is right — but an
               abandonment is NOT that answer, and swallowing it here would let the pass go on
               through nine detectors under a token that had already fired (#2443). */
            return false;
        }
    }

    /// <summary>
    /// Detects CPU utilization anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectCpuAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.Cpu, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;
            // An untrustworthy/zero-dispersion baseline falls back to the absolute bar (below)
            // rather than going silent, so there is no effective-stddev early return here.

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var cpuThreshold = GetDeviationThreshold(MetricNames.Cpu);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.Cpu, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 A8 option B (lane L4a): one row per target-local hour tile — arg_max replaces the
               ORDER BY … LIMIT 1 peak-time subquery, DuckDB's per-tile twin of Darling's array_agg. $4..$6
               bind BaselineLocalClock's window clock (map.WindowClock), never the cached baseline clock.

               #4731: the peak time orders by value, then collection_time DESC - Darling's
               array_agg(collection_time ORDER BY value DESC NULLS LAST, collection_time DESC)[1], so two rows
               tied on the peak report the later time on every run, and a row with no value is never the peak
               time. The key is a STRUCT; DuckDB compares STRUCTs
               field by field, and treats a NULL field as LARGER than any value. The FILTER keeps a row with a NULL
               value out of the aggregate, as arg_max(arg, val) itself always ignored it. */
            cmd.CommandText = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(sqlserver_cpu_utilization) AS peak_cpu,
       AVG(sqlserver_cpu_utilization) AS avg_cpu,
       COUNT(*) AS sample_count,
       arg_max(collection_time, (sqlserver_cpu_utilization, collection_time)) FILTER (WHERE sqlserver_cpu_utilization IS NOT NULL) AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2 AND collection_time < $3
GROUP BY local_hour
ORDER BY local_hour";

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var tiles = new List<WindowTile>();
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-cpu-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3, 4));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                cpuThreshold, ModifiedZThresholdFor(MetricNames.Cpu, cpuThreshold), CpuFloorPct, CpuFallbackPct, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket bucketUsed;
            double peakCpu;
            double avgCpu;
            long windowSamples;
            DateTime? peakTime;

            if (tv is null)
            {
                // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                // bucket — score today's single-window path against the start bucket, unchanged.
                bucketUsed = baseline;
                peakCpu = whole.Peak;
                avgCpu = whole.Mean;
                windowSamples = whole.Samples;
                peakTime = whole.PeakTimeUtc;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakCpu, avgCpu,
                    cpuThreshold, ModifiedZThresholdFor(MetricNames.Cpu, cpuThreshold), CpuFloorPct, CpuFallbackPct, SigmaDisplayCap,
                    window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                bucketUsed = tv.Value.Bucket;
                peakCpu = tv.Value.Tile.Peak;
                avgCpu = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
                peakTime = tv.Value.Tile.PeakTimeUtc;
            }

            if (!decision.Fire) return;

            var metadata = new Dictionary<string, double>
            {
                ["peak_cpu"] = peakCpu,
                ["avg_cpu_in_window"] = avgCpu,
                ["baseline_mean"] = bucketUsed.Mean,
                ["baseline_stddev"] = bucketUsed.EffectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = bucketUsed.SampleCount,
                ["window_samples"] = windowSamples,
                ["peak_time_ticks"] = peakTime?.Ticks ?? 0
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"CPU anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>Whether the newest <c>server_properties</c> row before the analysis window's end names an Azure SQL
    /// Database, so a pass as of a past instant reads the edition the store held then.</summary>
    internal static async Task<bool> IsAzureSqlDatabaseAsync(DuckDBConnection connection, AnalysisContext context)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT engine_edition
FROM v_server_properties
WHERE server_id = $1
AND   collection_time < $2
ORDER BY collection_time DESC
LIMIT 1";
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        var edition = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return edition is not null and not DBNull
            && Convert.ToInt32(edition) == PerformanceMonitor.Common.ServerHardwareScope.AzureSqlDatabaseEngineEdition;
    }

    /// <summary>
    /// The young-baseline bar's peak: the same window and per-collection shape as the rate read, with the
    /// numerator leaving out <see cref="AnomalyThresholds.YoungBaselineBarExcludedWaitsAzureSqlDatabase"/>.
    /// </summary>
    private static async Task<double> ReadYoungBaselineBarPeakAsync(DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
WITH per_collection AS (
    SELECT collection_time,
           /* #8106: the bar's positive-interval rows over the collection's cadence, as the rate read below rates the window. */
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
SELECT MAX(bar_ms_per_sec)
FROM per_collection";
        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        var peak = await cmd.ExecuteProfiledScalarAsync("anomaly-wait-young-baseline-bar", context.CancellationToken);
        return peak is null or DBNull ? 0.0 : Convert.ToDouble(peak);
    }

    /// <summary>
    /// Detects a shift in the wait PROFILE — the whole-server all-types wait rate (ms/sec) running
    /// significantly above its time-bucketed baseline — and emits ONE ANOMALY_WAIT_PROFILE fact with
    /// the top wait types as contrib_&lt;TYPE&gt; metadata. This replaces the old per-type
    /// ANOMALY_WAIT_&lt;type&gt; facts, which (a) compared a per-hour per-type value to a per-interval
    /// all-types baseline — a ~240x unit inflation — and (b) missed a minority-but-real wait (e.g.
    /// RESOURCE_SEMAPHORE while CX* dominate the summed baseline). Comparing all-types-vs-all-types on
    /// the honest per-second scale fixes units, aggregation, and the per-type cascade together.
    /// </summary>
    private async Task DetectWaitAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.CancellationToken);

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.WaitMsPerSec, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            // Current window: all-types wait ms/sec per collection (interval via LAG, never an assumed
            // cadence — mirrors the WaitMsPerSec baseline), then PEAK across collections (matching the
            // z-detectors' peak-representative value) and, since #3741, the MEAN beside it: AVG over exactly
            // the collections MAX ranges over (a NULL-interval collection contributes NULL to both and both
            // aggregates ignore it), so the pair gate compares like with like. The per_collection CTE is kept
            // (design's rule for a CTE-shaped family) and grouped a second time, by the OUTER select, into one
            // row per target-local hour tile (#3653 A8 option B, lane L4a-2) — the CTE exposes collection_time
            // under that name for WindowTiles.LocalHourSql to read. $4..$6 bind map.WindowClock, never the
            // cached baseline clock (WindowTiles.LocalHourSql's own doc comment).
            var tiles = new List<WindowTile>();
            double windowTotalWaitMs = 0;
            using (var rateCmd = connection.CreateCommand())
            {
                rateCmd.CommandText = $@"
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
              row is 0 (a restart) has no cadence, no rate, and is not a sample. A pre-v60 collection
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
                rateCmd.CommandText = plan.Apply(rateCmd.CommandText);
                rateCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                rateCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
                rateCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
                rateCmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
                rateCmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
                rateCmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

                using var rateReader = await rateCmd.ExecuteProfiledReaderAsync("anomaly-wait-rate", context.CancellationToken);
                while (await rateReader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(rateReader, 0, 1, 2, 4));
                    windowTotalWaitMs += rateReader.IsDBNull(3) ? 0.0 : Convert.ToDouble(rateReader.GetValue(3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return; // no rated collection in the window

            var peakRate = whole.Peak;
            var avgRate = whole.Mean;
            /* total_wait_ms and the fact's Value are the WHOLE window's wait total, summed over every tile; the peak and mean
               beside them are the scored tile's on the tiled path. The PostgreSQL-target twin reports the scored tile's total. */
            var totalWaitMs = windowTotalWaitMs;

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
            /* Coordinator ruling on wait families (#3653 A8 option B, DETECTORS-COMMON § final): the arm
               choice STAYS on the START bucket (baseline, above), exactly as before this lane. Only arm 1
               (the trusted robust z) moves onto tiles — AnomalyGate.EvaluateTiles, and when it returns
               null, today's whole-window EvaluateZScore over WindowTiles.WholeWindow(tiles) (the never-blind
               fallback). Arms 2 (classical ratio) and 3 (no-baseline) stay whole-window and unchanged, fed
               from whole.Peak / whole.Mean — no second SQL read. modified_z / mean_modified_z / ratio /
               current_ms_per_sec and the baseline keys below come from the bucket and values ACTUALLY
               scored: the worst tile's on the tiled path, the start bucket's (and whole-window peak/mean)
               on every other arm. */
            bool isNew;
            // True only when the young-baseline bar fired with the Azure exclusion applied: the contributors it left out
            // are stamped so the finding's text can say they did not count toward the threshold.
            var barExcludedApplied = false;
            double ratio;
            double reportPeak;
            double reportAvg;
            double modifiedZ;
            double meanModifiedZ;
            BaselineBucket bucketUsed;
            AnomalyGate.TileVerdict? tv = null;
            double fireThreshold;

            if (baseline.IsTrustworthy && baseline.EffectiveRobustSigma > 0)
            {
                isNew = false;
                tv = AnomalyGate.EvaluateTiles(
                    tiles, map,
                    HeavyTailModifiedZThreshold, HeavyTailModifiedZThreshold, WaitProfileFallbackMsPerSec, WaitProfileFallbackMsPerSec, SigmaDisplayCap,
                    window);

                if (tv is null)
                {
                    // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                    // bucket — score today's single-window path against the start bucket, unchanged.
                    var decision = AnomalyGate.EvaluateZScore(
                        baseline, peakRate, avgRate,
                        HeavyTailModifiedZThreshold, HeavyTailModifiedZThreshold, WaitProfileFallbackMsPerSec, WaitProfileFallbackMsPerSec, SigmaDisplayCap,
                        window: window);
                    if (!decision.Fire) return;
                    bucketUsed = baseline;
                    reportPeak = whole.Peak;
                    reportAvg = whole.Mean;
                    fireThreshold = decision.ThresholdUsed;
                }
                else
                {
                    if (!tv.Value.Decision.Fire) return;
                    bucketUsed = tv.Value.Bucket;
                    reportPeak = tv.Value.Tile.Peak;
                    reportAvg = tv.Value.Tile.Mean;
                    fireThreshold = tv.Value.Decision.ThresholdUsed;
                }

                ratio = bucketUsed.Mean > 0 ? reportPeak / bucketUsed.Mean : 0;
                modifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportPeak);
                meanModifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportAvg);
            }
            else if (baseline.IsTrustworthy && baseline.Mean > 0)
            {
                isNew = false;
                bucketUsed = baseline;
                reportPeak = whole.Peak;
                reportAvg = whole.Mean;
                ratio = peakRate / baseline.Mean;
                var meanRatio = avgRate / baseline.Mean;
                if (ratio < DefaultRatioThreshold || meanRatio < DefaultRatioThreshold) return;
                modifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportPeak);
                meanModifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportAvg);
                fireThreshold = DefaultRatioThreshold;
            }
            else
            {
                isNew = true;
                bucketUsed = baseline;
                reportPeak = whole.Peak;
                reportAvg = whole.Mean;
                // On an Azure SQL Database the bar leaves out YoungBaselineBarExcludedWaitsAzureSqlDatabase
                // (a steady platform timer); the reported rates stay the all-types figures.
                var barPeak = peakRate;
                if (await IsAzureSqlDatabaseAsync(connection, context))
                {
                    barPeak = await ReadYoungBaselineBarPeakAsync(connection, context, plan);
                    barExcludedApplied = true;
                }
                ratio = barPeak >= WaitProfileFallbackMsPerSec ? NoBaselineRatio : 0;
                if (ratio < DefaultRatioThreshold) return;
                modifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportPeak);
                meanModifiedZ = BaselineMath.ModifiedZScore(bucketUsed, reportAvg);
                fireThreshold = 0;
            }

            /* current_ms_per_sec stays the PEAK (the value the story leads with and the ratio is taken
               on); avg_ms_per_sec is the window mean beside it, mean_modified_z its deviation in the
               same uncapped frame as modified_z — the wait profile's own vocabulary, where the other
               families' deviation_sigma / mean_deviation_sigma pair is the capped one (#3741). Both are
               stamped on every arm: 0 modified z on a robust-less bucket, exactly as modified_z is. */
            var metadata = new Dictionary<string, double>
            {
                ["current_ms_per_sec"] = reportPeak,
                ["avg_ms_per_sec"] = reportAvg,
                ["baseline_mean"] = bucketUsed.Mean,
                ["total_wait_ms"] = totalWaitMs, // the whole window's total, not the scored tile's
                ["ratio"] = ratio,
                ["modified_z"] = modifiedZ,
                ["mean_modified_z"] = meanModifiedZ,
                ["is_new"] = isNew ? 1 : 0,
                ["fire_threshold"] = fireThreshold,
                /* #3871 rider: the DefaultRatioThreshold this detector gates on is measured now (its own
                   distribution, 3,655 windows / 14 d / p99 3.14), and the stamp is how a reader tells a
                   measured bar from an inherited one without opening the source. */
                ["threshold_lineage"] = 1
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
            }

            // Top 6 contributors — named in the metadata KEY (a Dictionary<string,double> can't hold
            // the type name in the value), value = the type's total wait ms in the window.
            using (var contribCmd = connection.CreateCommand())
            {
                /* Keyed on rtrim(wait_type), as the wait facts are: a name stored with the DMV's trailing space
                   is one contributor with its clean name. */
                contribCmd.CommandText = @"
SELECT rtrim(wait_type) AS wait_type,
       SUM(delta_wait_time_ms)::BIGINT AS total_ms
FROM v_wait_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
AND   delta_wait_time_ms > 0
GROUP BY rtrim(wait_type)
ORDER BY total_ms DESC
LIMIT 6";
                contribCmd.CommandText = plan.Apply(contribCmd.CommandText);
                contribCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                contribCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
                contribCmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

                using var contribReader = await contribCmd.ExecuteProfiledReaderAsync("anomaly-wait-contribution", context.CancellationToken);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Wait anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects blocking/deadlock anomalies — event rates significantly above
    /// baseline for this time bucket. Uses ratio-based scoring.
    /// </summary>
    private async Task DetectBlockingAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            long currentBlocking;
            bool blockingFromDmv;
            long currentDeadlocks;
            /* #7588: the store read is its own block, closed before the baselines are fetched. The baseline follows the arm the window
               counted, and the provider takes the same store read lock, so it cannot be fetched while this one is held. */
            using (var readLock = _duckDb.AcquireReadLock(context.CancellationToken))
            using (var connection = _duckDb.CreateConnection())
            {
                await connection.OpenAsync(context.CancellationToken);

                using var cmd = connection.CreateCommand();
                /* On an Azure SQL Database master target, events of databases monitored as their own targets
                   are skipped (their findings come from those targets). Only the current-window counts are
                   filtered; the baseline stays server-wide, which can only make a master spike less likely,
                   an accepted trade because master is not those databases' alerting home.
                   The DMV arm below stays on collection_time because a snapshot's event_time IS its collection time. */
                var scopeList = context.SeparatelyMonitoredDatabases;
                var scoped = scopeList is { Count: > 0 };
                var rowScope = SeparatelyMonitoredScope.BprFilter(scopeList, 4);
                /* #6645: a row whose blocked and blocking spid are the same is a parallel query waiting on itself, not blocking.
                   current_blocking: prefer the blocked-process-report; fall back to the always-on DMV
                   snapshot so RDS (where the BPR session is empty) still counts blocking. Mirrors the
                   overview/alert path (LocalDataService.Overview.cs / LocalDataService.Blocking.cs). */
                cmd.CommandText = (@"
SELECT
    COALESCE(NULLIF(b.bpr_count, 0),
        (SELECT COUNT(*) FROM v_dmv_blocking_snapshots
         WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + @"{SCOPE})) AS current_blocking,
    (SELECT " + StoredEventCopies.DeadlockDistinctCount + @" FROM v_deadlocks AS dl WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3) AS current_deadlocks,
    b.bpr_count = 0 AS from_dmv
FROM (SELECT (SELECT COUNT(*) FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time < $3 AND " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + "{SCOPE}") + @" AS ev) AS bpr_count) AS b")
                    .Replace("{SCOPE}", rowScope);

                cmd.CommandText = plan.Apply(cmd.CommandText);
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
                SeparatelyMonitoredScope.AddParameters(cmd, scopeList);

                using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-blocking-window", context.CancellationToken))
                {
                    if (!await reader.ReadAsync(context.CancellationToken)) return;
                    currentBlocking = Convert.ToInt64(reader.GetValue(0));
                    currentDeadlocks = Convert.ToInt64(reader.GetValue(1));
                    blockingFromDmv = Convert.ToBoolean(reader.GetValue(2)); // #7537: the count is DMV snapshots, not blocked process reports
                }

                if (scoped)
                {
                    currentDeadlocks = await SeparatelyMonitoredScope.CountDeadlocksAsync(
                        connection, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                        inclusiveEnd: false, scopeList!, context.CancellationToken);
                }
            }

            /* #7588: the baseline follows the arm the window counted. Report rows are judged against report history and snapshot rows
               against snapshot history, so the ratio never divides one unit by the other. */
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Blocking anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects I/O latency anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectIoAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.IoLatency, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var ioThreshold = GetDeviationThreshold(MetricNames.IoLatency);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.IoLatency, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            /* #6696: the write baseline and map are fetched here, beside the read ones and BEFORE the store read lock.
               On the first pass of a UTC day each is a cold 30-day file_io scan (the daily cache tier), and run inside
               the lock they would sit against the command wall. */
            var writeBaseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.IoWriteLatency, context.TimeRangeStart, context.CancellationToken);
            var writeMap = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.IoWriteLatency, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 A8 option B (lane L4a-2): one row per target-local hour tile, read latency and write
               latency both carried per tile — arg_max replaces the old PEAK's implicit "whichever row" tie
               (there was no peak-time column here before; none is added now, since no existing metadata key
               reads one). $4..$6 bind map.WindowClock, never the cached baseline clock. Until #3653's earlier
               slice this read AVG ALONE for read/write; MAX was added THEN so a single file's stall burst
               fires the way CPU or batch requests would — this slice keeps that PEAK/MEAN pair, per tile. */
            cmd.CommandText = @"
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

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var readTiles = new List<WindowTile>();
            var writeTiles = new List<WindowTile>();
            long windowReads = 0, windowWrites = 0;
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-io-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    readTiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
                    writeTiles.Add(WindowTiles.ReadTile(reader, 0, 4, 5, 6));
                    windowReads += reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7));
                    windowWrites += reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8));
                }
            }

            var wholeRead = WindowTiles.WholeWindow(readTiles);
            var wholeWrite = WindowTiles.WholeWindow(writeTiles);
            if (wholeRead.Samples == 0 && wholeWrite.Samples == 0) return;

            // Read latency anomaly — the reported value and sigma are the worst tile's PEAK, the pair decides.
            // #7417: the I/Os behind the latency, from the rows the tiles came from (IoVolumeFloor).
            if (wholeRead.Samples > 0 && IoVolumeFloor.ReadsClearFloor(windowReads))
            {
                var readTv = AnomalyGate.EvaluateTiles(
                    readTiles, map,
                    ioThreshold, ModifiedZThresholdFor(MetricNames.IoLatency, ioThreshold), ReadLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                    window);

                AnomalyGate.ZDecision readDecision;
                BaselineBucket readBucketUsed;
                double peakReadLat;
                double avgReadLat;

                if (readTv is null)
                {
                    // Never-blind fallback: no tile cleared MinTileSamples or had a non-empty bucket —
                    // score today's single-window path against the start bucket, unchanged.
                    readBucketUsed = baseline;
                    peakReadLat = wholeRead.Peak;
                    avgReadLat = wholeRead.Mean;
                    readDecision = AnomalyGate.EvaluateZScore(
                        baseline, peakReadLat, avgReadLat,
                        ioThreshold, ModifiedZThresholdFor(MetricNames.IoLatency, ioThreshold), ReadLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                        window: window);
                }
                else
                {
                    readDecision = readTv.Value.Decision;
                    readBucketUsed = readTv.Value.Bucket;
                    peakReadLat = readTv.Value.Tile.Peak;
                    avgReadLat = readTv.Value.Tile.Mean;
                }

                if (readDecision.Fire)
                {
                    var metadata = new Dictionary<string, double>
                    {
                        ["current_latency_ms"] = peakReadLat,
                        ["avg_latency_ms"] = avgReadLat,
                        ["baseline_mean_ms"] = readBucketUsed.Mean,
                        ["baseline_stddev_ms"] = readBucketUsed.EffectiveStdDev,
                        ["deviation_sigma"] = readDecision.Sigma,
                        ["mean_deviation_sigma"] = readDecision.MeanSigma ?? 0,
                        ["fire_threshold"] = readDecision.ThresholdUsed,
                        ["baseline_low_quality"] = readDecision.LowQualityBaseline ? 1 : 0,
                        ["fallback_exceedance"] = readDecision.FallbackExceedance,
                        ["baseline_zero_history"] = readDecision.ZeroHistory ? 1 : 0,
                        ["baseline_samples"] = readBucketUsed.SampleCount,
                        ["window_io_ops"] = windowReads
                    };
                    AddBaselineContext(metadata, readBucketUsed);
                    if (readTv is not null)
                    {
                        WindowTiles.AddTileMetadata(metadata, readTv.Value, readTiles, map.WindowClock);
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

            // Write latency anomaly — #6696: scored against the WRITE-latency baseline (IoWriteLatency), not the read series.
            if (wholeWrite.Samples > 0 && IoVolumeFloor.WritesClearFloor(windowWrites))
            {
                var writeThreshold = GetDeviationThreshold(MetricNames.IoWriteLatency);
                var writeModifiedZThreshold = ModifiedZThresholdFor(MetricNames.IoWriteLatency, writeThreshold);

                var writeTv = AnomalyGate.EvaluateTiles(
                    writeTiles, writeMap,
                    writeThreshold, writeModifiedZThreshold, WriteLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                    window);

                AnomalyGate.ZDecision writeDecision;
                BaselineBucket writeBucketUsed;
                double peakWriteLat;
                double avgWriteLat;

                if (writeTv is null)
                {
                    writeBucketUsed = writeBaseline;
                    peakWriteLat = wholeWrite.Peak;
                    avgWriteLat = wholeWrite.Mean;
                    // The write baseline can be empty while the read one is not (a server whose files have not written yet).
                    writeDecision = writeBaseline.SampleCount == 0
                        ? default
                        : AnomalyGate.EvaluateZScore(
                            writeBaseline, peakWriteLat, avgWriteLat,
                            writeThreshold, writeModifiedZThreshold, WriteLatencyFloorMs, IoLatencyFallbackMs, SigmaDisplayCap,
                            window: window);
                }
                else
                {
                    writeDecision = writeTv.Value.Decision;
                    writeBucketUsed = writeTv.Value.Bucket;
                    peakWriteLat = writeTv.Value.Tile.Peak;
                    avgWriteLat = writeTv.Value.Tile.Mean;
                }

                if (writeDecision.Fire)
                {
                    var metadata = new Dictionary<string, double>
                    {
                        ["current_latency_ms"] = peakWriteLat,
                        ["avg_latency_ms"] = avgWriteLat,
                        ["baseline_mean_ms"] = writeBucketUsed.Mean,
                        ["baseline_stddev_ms"] = writeBucketUsed.EffectiveStdDev,
                        ["deviation_sigma"] = writeDecision.Sigma,
                        ["mean_deviation_sigma"] = writeDecision.MeanSigma ?? 0,
                        ["fire_threshold"] = writeDecision.ThresholdUsed,
                        ["baseline_low_quality"] = writeDecision.LowQualityBaseline ? 1 : 0,
                        ["fallback_exceedance"] = writeDecision.FallbackExceedance,
                        ["baseline_zero_history"] = writeDecision.ZeroHistory ? 1 : 0,
                        ["baseline_samples"] = writeBucketUsed.SampleCount,
                        ["window_io_ops"] = windowWrites
                    };
                    AddBaselineContext(metadata, writeBucketUsed);
                    if (writeTv is not null)
                    {
                        WindowTiles.AddTileMetadata(metadata, writeTv.Value, writeTiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"I/O anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects batch requests/sec anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectBatchRequestAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.BatchRequests, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var batchThreshold = GetDeviationThreshold(MetricNames.BatchRequests);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.BatchRequests, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* Per-second rate per sample (#3527) — delta_cntr_value spans one collection interval, so
               divide by the row's MEASURED sample_interval_seconds (#2234). Interval <= 0 marks an
               unknowable delta (first sighting/reset/gap) and the row is skipped, never read as 0.
               Keeps the window statistic in the same requests/sec unit as the baseline and the
               BatchRequestFloor/Fallback thresholds.
               #3653 A8 option B (lane L4b): one row per target-local hour tile — arg_max replaces the
               implicit peak-time tie (there was none before; none is added now, since no existing
               metadata key reads one). $4..$6 bind map.WindowClock, never the cached baseline clock. */
            cmd.CommandText = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0)) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS peak_batch,
       AVG(delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0)) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS avg_batch,
       COUNT(*) FILTER (WHERE delta_cntr_value >= 0 AND sample_interval_seconds > 0) AS sample_count,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_perfmon_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
AND   counter_name = 'Batch Requests/sec'
GROUP BY local_hour
ORDER BY local_hour";

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var tiles = new List<WindowTile>();
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-batch-requests-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                batchThreshold, ModifiedZThresholdFor(MetricNames.BatchRequests, batchThreshold), BatchRequestFloor, BatchRequestFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket bucketUsed;
            double peakBatch;
            double avgBatch;
            long windowSamples;

            if (tv is null)
            {
                // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                // bucket — score today's single-window path against the start bucket, unchanged.
                bucketUsed = baseline;
                peakBatch = whole.Peak;
                avgBatch = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakBatch, avgBatch,
                    batchThreshold, ModifiedZThresholdFor(MetricNames.BatchRequests, batchThreshold), BatchRequestFloor, BatchRequestFallback, SigmaDisplayCap,
                    window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                bucketUsed = tv.Value.Bucket;
                peakBatch = tv.Value.Tile.Peak;
                avgBatch = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
            }

            if (!decision.Fire) return;

            var metadata = new Dictionary<string, double>
            {
                ["peak_batch_requests"] = peakBatch,
                ["avg_batch_requests"] = avgBatch,
                ["baseline_mean"] = bucketUsed.Mean,
                ["baseline_stddev"] = bucketUsed.EffectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = bucketUsed.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Batch request anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects session/connection count anomalies using z-score against time-bucketed baseline.
    /// </summary>
    private async Task DetectSessionAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.SessionCount, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var sessionThreshold = GetDeviationThreshold(MetricNames.SessionCount);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.SessionCount, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 A8 option B (lane L4b): the per_collection CTE keeps grouping by collection_time (design's
               rule for a CTE-shaped family), and the OUTER select groups a second time into one row per
               target-local hour tile — arg_max replaces the implicit peak-time tie (there was none before;
               none is added now, since no existing metadata key reads one). $4..$6 bind map.WindowClock,
               never the cached baseline clock. */
            cmd.CommandText = @"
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
    FROM v_collection_log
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
       " + WindowTiles.CoverageColumnsSql + @"
FROM instants
GROUP BY local_hour
ORDER BY local_hour";

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var tiles = new List<WindowTile>();
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-sessions-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                sessionThreshold, ModifiedZThresholdFor(MetricNames.SessionCount, sessionThreshold), SessionCountFloor, SessionCountFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket bucketUsed;
            double peakConnections;
            double avgConnections;
            long windowSamples;

            if (tv is null)
            {
                // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                // bucket — score today's single-window path against the start bucket, unchanged.
                bucketUsed = baseline;
                peakConnections = whole.Peak;
                avgConnections = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakConnections, avgConnections,
                    sessionThreshold, ModifiedZThresholdFor(MetricNames.SessionCount, sessionThreshold), SessionCountFloor, SessionCountFallback, SigmaDisplayCap,
                    window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                bucketUsed = tv.Value.Bucket;
                peakConnections = tv.Value.Tile.Peak;
                avgConnections = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
            }

            if (!decision.Fire) return;

            var metadata = new Dictionary<string, double>
            {
                ["peak_connections"] = peakConnections,
                ["avg_connections"] = avgConnections,
                ["baseline_mean"] = bucketUsed.Mean,
                ["baseline_stddev"] = bucketUsed.EffectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = bucketUsed.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Session anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects query duration aggregate anomalies using z-score against time-bucketed baseline.
    /// Measures total elapsed time across all queries per collection interval.
    /// </summary>
    private async Task DetectQueryDurationAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.QueryDuration, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var queryDurationThreshold = GetDeviationThreshold(MetricNames.QueryDuration);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.QueryDuration, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 A8 option B (lane L4b): the per_collection CTE keeps grouping by collection_time (design's
               rule for a CTE-shaped family), and the OUTER select groups a second time into one row per
               target-local hour tile — arg_max replaces the implicit peak-time tie (there was none before;
               none is added now, since no existing metadata key reads one). $4..$6 bind map.WindowClock,
               never the cached baseline clock. */
            cmd.CommandText = @"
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
    FROM v_collection_log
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
       " + WindowTiles.CoverageColumnsSql + @"
FROM instants
GROUP BY local_hour
ORDER BY local_hour";

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var tiles = new List<WindowTile>();
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-query-duration-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                queryDurationThreshold, ModifiedZThresholdFor(MetricNames.QueryDuration, queryDurationThreshold), QueryDurationFloorUs, QueryDurationFallbackUs, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket bucketUsed;
            double peakElapsed;
            double avgElapsed;
            long windowSamples;

            if (tv is null)
            {
                // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                // bucket — score today's single-window path against the start bucket, unchanged.
                bucketUsed = baseline;
                peakElapsed = whole.Peak;
                avgElapsed = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakElapsed, avgElapsed,
                    queryDurationThreshold, ModifiedZThresholdFor(MetricNames.QueryDuration, queryDurationThreshold), QueryDurationFloorUs, QueryDurationFallbackUs, SigmaDisplayCap,
                    window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                bucketUsed = tv.Value.Bucket;
                peakElapsed = tv.Value.Tile.Peak;
                avgElapsed = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
            }

            if (!decision.Fire) return;

            var metadata = new Dictionary<string, double>
            {
                ["peak_total_elapsed_us"] = peakElapsed,
                ["avg_total_elapsed_us"] = avgElapsed,
                ["baseline_mean"] = bucketUsed.Mean,
                ["baseline_stddev"] = bucketUsed.EffectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = bucketUsed.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Query duration anomaly detection failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Detects memory utilization anomalies using z-score against time-bucketed baseline.
    /// Dashboard and Darling collect memory metrics too; mirror any change across all three.
    /// Measures total_server_memory_mb / target_server_memory_mb as memory pressure %.
    /// </summary>
    private async Task DetectMemoryAnomalies(AnalysisContext context, List<Fact> anomalies, ArchiveReadPlan plan)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.Memory, context.TimeRangeStart, context.CancellationToken);

            if (baseline.SampleCount == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var memoryThreshold = GetDeviationThreshold(MetricNames.Memory);
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.Memory, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 A8 option B (lane L4b): one row per target-local hour tile — arg_max replaces the
               implicit peak-time tie (there was none before; none is added now, since no existing
               metadata key reads one). $4..$6 bind map.WindowClock, never the cached baseline clock. */
            cmd.CommandText = @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100) FILTER (WHERE target_server_memory_mb > 0) AS peak_pressure,
       AVG(total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100) FILTER (WHERE target_server_memory_mb > 0) AS avg_pressure,
       COUNT(*) FILTER (WHERE target_server_memory_mb > 0) AS sample_count,
       " + WindowTiles.CoverageColumnsSql + @"
FROM v_memory_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
GROUP BY local_hour
ORDER BY local_hour";

            cmd.CommandText = plan.Apply(cmd.CommandText);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = map.WindowClock.OffsetAfterMinutes });

            var tiles = new List<WindowTile>();
            using (var reader = await cmd.ExecuteProfiledReaderAsync("anomaly-memory-window", context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, 0, 1, 2, 3));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                memoryThreshold, ModifiedZThresholdFor(MetricNames.Memory, memoryThreshold), MemoryPressureFloorPct, MemoryPressureFallbackPct, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket bucketUsed;
            double peakPressure;
            double avgPressure;
            long windowSamples;

            if (tv is null)
            {
                // Never-blind fallback (design §1): no tile cleared MinTileSamples or had a non-empty
                // bucket — score today's single-window path against the start bucket, unchanged.
                bucketUsed = baseline;
                peakPressure = whole.Peak;
                avgPressure = whole.Mean;
                windowSamples = whole.Samples;
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peakPressure, avgPressure,
                    memoryThreshold, ModifiedZThresholdFor(MetricNames.Memory, memoryThreshold), MemoryPressureFloorPct, MemoryPressureFallbackPct, SigmaDisplayCap,
                    window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                bucketUsed = tv.Value.Bucket;
                peakPressure = tv.Value.Tile.Peak;
                avgPressure = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
            }

            if (!decision.Fire) return;

            var metadata = new Dictionary<string, double>
            {
                ["peak_memory_pressure_pct"] = peakPressure,
                ["avg_memory_pressure_pct"] = avgPressure,
                ["baseline_mean"] = bucketUsed.Mean,
                ["baseline_stddev"] = bucketUsed.EffectiveStdDev,
                ["deviation_sigma"] = decision.Sigma,
                ["mean_deviation_sigma"] = decision.MeanSigma ?? 0,
                ["fire_threshold"] = decision.ThresholdUsed,
                ["baseline_low_quality"] = decision.LowQualityBaseline ? 1 : 0,
                ["fallback_exceedance"] = decision.FallbackExceedance,
                ["baseline_zero_history"] = decision.ZeroHistory ? 1 : 0,
                ["baseline_samples"] = bucketUsed.SampleCount,
                ["window_samples"] = windowSamples
            };
            AddBaselineContext(metadata, bucketUsed);
            if (tv is not null)
            {
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Error("AnomalyDetector", $"Memory anomaly detection failed: {ex.Message}");
        }
    }
}
