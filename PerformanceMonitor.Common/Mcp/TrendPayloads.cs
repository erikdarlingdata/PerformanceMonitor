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
using System.Text.Json;

namespace PerformanceMonitor.Common;

/// <summary>One file I/O series the window saw activity on, in rank order (#3897): a (database, file type)
/// pair, or one file when the read is scoped to a database (<see cref="FileName"/> is null in the first grain).
/// Both SKUs' readers return this shape, so the payload built from it is one builder's output.</summary>
internal sealed record FileIoSeries(
    string DatabaseName, string FileType, string? FileName, long Files, long StallMs, long Ops, long SeriesRank);

/// <summary>One bucketed file I/O point for one series (#3897). Latencies are the bucket's summed stall over
/// its summed operations — null over no operations — and the peaks are the worst single collection's.</summary>
internal sealed record FileIoPoint(
    DateTime BucketStart, string DatabaseName, string FileType, string? FileName,
    long Reads, long Writes, double StallReadMs, double StallWriteMs,
    double? AvgReadLatencyMs, double? AvgWriteLatencyMs, double? PeakReadLatencyMs, double? PeakWriteLatencyMs);

/// <summary>One LCK% wait type over the whole window (#3897): its summed wait over the collections whose
/// interval was knowable, the seconds those covered, and its worst single collection's rate.</summary>
internal sealed record LockWaitType(string WaitType, double TotalWaitMs, double RatedSeconds, double? PeakWaitTimeMsPerSecond);

/// <summary>One bucketed point of the lock-wait FAMILY (#3897): every LCK% type's wait summed per collection,
/// rated over the collection's interval, then time-weighted across the bucket; the peak is the worst single
/// collection's family rate.</summary>
internal sealed record LockWaitPoint(DateTime BucketStart, double WaitTimeMsPerSecond, double? PeakWaitTimeMsPerSecond);

/// <summary>One bucket of one wait type (#3960): the bucket's summed wait and signal wait over the seconds its
/// rated collections covered, and the worst single collection's wait rate.</summary>
internal sealed record WaitBucketPoint(DateTime BucketStart, double WaitTimeMsPerSecond, double SignalWaitTimeMsPerSecond, double? PeakWaitTimeMsPerSecond);

/// <summary>One bucket of one wait type on <c>get_current_waits_trend</c> (#7877, #7904, #7974): the wait type's total wait across its
/// waiting tasks in ONE collection, averaged over EVERY collection that ran in the bucket (a collection in which it was not waiting
/// counts 0), the largest single collection, and how many collections ran (<paramref name="CollectionCount"/>, the same for every series
/// of the bucket).</summary>
internal sealed record CurrentWaitsWaitPoint(DateTime BucketStart, string WaitType, long AvgWaitMs, long PeakWaitMs, long CollectionCount);

/// <summary>One bucket of one database's blocked sessions on <c>get_current_waits_trend</c> (#7877, #7904, #7974): the distinct blocked
/// sessions in ONE collection, averaged over EVERY collection that ran in the bucket (a collection with none blocked counts 0), the most
/// any one of them saw, and how many collections ran (<paramref name="CollectionCount"/>).</summary>
internal sealed record CurrentWaitsBlockedPoint(DateTime BucketStart, string DatabaseName, double AvgBlockedCount, long PeakBlockedCount, long CollectionCount);

/// <summary>One bucket of CPU samples (#3960): each percentage averaged over the samples in the bucket, the busiest
/// single sample's SQL and total CPU, and how many samples the bucket held. The other, total, idle and peak-total figures are
/// null for a bucket whose samples all lack an other-process reading (#7682: SQL Server on Linux before 2025 CU1 cannot report host CPU).</summary>
internal sealed record CpuBucketPoint(
    DateTime BucketStart, double SqlServerCpu, double? OtherProcessCpu, double? TotalCpu, double? IdleCpu,
    int PeakSqlServerCpu, int? PeakTotalCpu, long Samples);

/// <summary>One bucket of tempdb samples (#3960): each space figure averaged, the fullest collection's reserved and
/// version-store space, and the most sessions and the single largest consumer any collection in it saw. The two log figures are
/// the fullest the tempdb log was in the bucket (#8881); the log's total size, reuse wait and holder are stated once for the window.</summary>
internal sealed record TempDbBucketPoint(
    DateTime BucketStart, double UserObjectsMb, double InternalObjectsMb, double VersionStoreMb, double TotalReservedMb,
    double UnallocatedMb, double PeakTotalReservedMb, double PeakVersionStoreMb, long SessionsUsingTempDb,
    int TopConsumerSessionId, double TopConsumerMb,
    double? PeakLogUsedPercent = null, double? PeakLogUsedMb = null);

/// <summary>One bucket of memory samples (#3960): each level averaged over the samples in the bucket.</summary>
internal sealed record MemoryBucketPoint(DateTime BucketStart, double TotalServerMemoryMb, double TargetServerMemoryMb, double BufferPoolMb, double PlanCacheMb);

/// <summary>One bucket of the memory-grant series (#3960): the average and the largest total granted across the grant
/// snapshots that fell inside it.</summary>
internal sealed record GrantBucketPoint(DateTime BucketStart, double AvgGrantedMb, double PeakGrantedMb);

/// <summary>
/// One bucket of a perfmon counter (#3960), its instances summed per collection first. The bucket carries every
/// reading the envelope may need, because which one a point publishes depends on the counter's kind
/// (<see cref="DeltaSeriesShaping.BasisFor(string?, int?)"/>): the average and the largest reading for a level, the
/// last reading for a cumulative counter, and the deltas over the seconds they accrued — the rated collections'
/// (interval &gt; 0) where any exist, the unknowable collections' (interval 0) where only those do, and the unrecorded
/// ones' (interval NULL, a pre-V127 row) otherwise, each the class's own sum so a caller's delta / interval stays
/// the formula it always was.
/// <para><c>ArtifactsSetAside</c> (#4476): how many instance rows this bucket excluded as an isolated
/// single-sample Wait Statistics spike, before the SUMs/AVG/MAX above ran — defaulted to 0 so Lite, which
/// does not yet carry the exclusion, constructs this record unchanged.</para>
/// </summary>
internal sealed record PerfmonBucketPoint(
    DateTime BucketStart, double AvgValue, long MaxValue, long LastValue,
    long? RatedDelta, long? RatedSeconds, long UnknowableCollections, long? UnknowableDelta, long? UnrecordedDelta,
    double? PeakPerSecond, int? CntrType, long ArtifactsSetAside = 0);

/// <summary>
/// The wire shapes of the bucketed trends both SKUs serve with the same fields — <c>get_file_io_trend</c> and
/// <c>get_lock_wait_trend</c> (#3897), the wait, CPU, tempdb, memory and perfmon trends (#3960), and one row of
/// <c>get_perfmon_stats</c>' latest snapshot, which states a rate the way the perfmon trend does. Built here,
/// once, from the records above, so Lite and Darling cannot publish different keys, orders or sentences for the
/// same read: the parity their tool bodies used to keep by copying is now kept by construction.
/// </summary>
internal static class TrendPayloads
{
    /// <summary>How many ranked file I/O series keep their own line; the rest fold into one "(other)" line.</summary>
    public const int ChartedSeries = 5;

    /// <summary>The label every dimension of the folded line takes — the custom-view composer's residual label
    /// (<c>ComposeCompiler.OtherSeriesLabel</c>), so the web viewer names a residual one way.</summary>
    public const string OtherLabel = "(other)";

    /// <summary>
    /// How many ranked series keep their own line: all of them when folding would leave a single series in the
    /// "(other)" line — a line pooling one series is that series under a worse name — else <see cref="ChartedSeries"/>.
    /// </summary>
    public static int ChartedFor(int activeSeries) =>
        activeSeries <= ChartedSeries + 1 ? activeSeries : ChartedSeries;

    /// <summary>How many lines the answer draws: the charted series, plus the "(other)" line when anything folds.</summary>
    public static int LinesFor(int activeSeries) =>
        ChartedFor(activeSeries) + (activeSeries > ChartedFor(activeSeries) ? 1 : 0);

    /// <summary>
    /// <c>get_file_io_trend</c>'s data envelope. <paramref name="scope"/> is the database the read was narrowed
    /// to (per-file grain), null for the per-(database, file type) grain. <paramref name="databaseEcho"/> (#5244) is the
    /// <c>database_name</c> the answer reports when it differs from <paramref name="scope"/>: Darling's "the chosen
    /// databases" for a read limited to two or more databases, which keeps the per-database grain. The <c>series</c> legend's totals are
    /// summed from the served points, so the legend and the lines cannot disagree about a series; its file counts
    /// come from the ranking.
    /// </summary>
    public static string FileIoTrend(
        string serverName, int hoursBack, string? scope, IReadOnlyList<FileIoSeries> series, IReadOnlyList<FileIoPoint> points,
        int bucketMinutes, bool requested, int autoBudget, object discontinuities, string? databaseEcho = null)
    {
        var charted = ChartedFor(series.Count);
        var folded = series.Count - charted;
        var perFile = scope is not null;

        var legend = new List<object>();
        foreach (var s in series.Take(charted))
        {
            legend.Add(Legend(s.DatabaseName, s.FileType, s.FileName, s.Files, perFile,
                points.Where(p => p.DatabaseName == s.DatabaseName && p.FileType == s.FileType && p.FileName == s.FileName)));
        }

        if (folded > 0)
        {
            legend.Add(Legend(OtherLabel, OtherLabel, perFile ? OtherLabel : null, series.Skip(charted).Sum(s => s.Files), perFile,
                points.Where(p => p.DatabaseName == OtherLabel && p.FileType == OtherLabel)));
        }

        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["database_name"] = databaseEcho ?? scope,
            ["series_grain"] = perFile ? "file" : "database_file_type",
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.AggregateNote(bucketMinutes, requested, autoBudget),
            ["series_active"] = series.Count,
            ["series_charted"] = charted,
            ["series_folded"] = folded,
            ["series_note"] = FileIoSeriesNote(charted, folded, perFile),
            ["series"] = legend,
            ["trend"] = points.Select(p => perFile
                ? (object)new
                {
                    time = Stamp(p.BucketStart),
                    database_name = p.DatabaseName,
                    file_type = p.FileType,
                    file_name = p.FileName,
                    reads = p.Reads,
                    writes = p.Writes,
                    avg_read_latency_ms = Round2(p.AvgReadLatencyMs),
                    avg_write_latency_ms = Round2(p.AvgWriteLatencyMs),
                    peak_read_latency_ms = Round2(p.PeakReadLatencyMs),
                    peak_write_latency_ms = Round2(p.PeakWriteLatencyMs),
                }
                : new
                {
                    time = Stamp(p.BucketStart),
                    database_name = p.DatabaseName,
                    file_type = p.FileType,
                    reads = p.Reads,
                    writes = p.Writes,
                    avg_read_latency_ms = Round2(p.AvgReadLatencyMs),
                    avg_write_latency_ms = Round2(p.AvgWriteLatencyMs),
                    peak_read_latency_ms = Round2(p.PeakReadLatencyMs),
                    peak_write_latency_ms = Round2(p.PeakWriteLatencyMs),
                }),
            /* #3653 A5: trailing, after the points, on the data envelope only. */
            ["discontinuities"] = discontinuities,
        };

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>What a line is and how the lines were chosen — the one place the ranking and the fold are said.</summary>
    private static string FileIoSeriesNote(int charted, int folded, bool perFile)
    {
        var grain = perFile
            ? "Each line is one file of the requested database"
            : "Each line is one database's data or log files, pooled (file_type ROWS or LOG); pass database_name to chart one database per file";
        var fold = folded > 0
            ? $" The {charted.ToString(CultureInfo.InvariantCulture)} with the most I/O stall in the window (read + write ms) {(charted == 1 ? "has its" : "have their")} own line; the other {folded.ToString(CultureInfo.InvariantCulture)} {(folded == 1 ? "is" : "are")} folded into one '{OtherLabel}' line, pooled collection by collection, so its latency is theirs combined."
            : " Every line that did I/O in the window is shown, heaviest stall first.";
        return grain + "." + fold;
    }

    /// <summary>One legend row: the series' window totals, summed from its own served points.</summary>
    private static object Legend(string databaseName, string fileType, string? fileName, long files, bool perFile, IEnumerable<FileIoPoint> ownPoints)
    {
        var mine = ownPoints.ToList();
        var reads = mine.Sum(p => p.Reads);
        var writes = mine.Sum(p => p.Writes);
        var stallRead = mine.Sum(p => p.StallReadMs);
        var stallWrite = mine.Sum(p => p.StallWriteMs);
        var avgRead = reads > 0 ? stallRead / reads : (double?)null;
        var avgWrite = writes > 0 ? stallWrite / writes : (double?)null;
        var peakRead = mine.Max(p => p.PeakReadLatencyMs);
        var peakWrite = mine.Max(p => p.PeakWriteLatencyMs);

        return perFile
            ? new
            {
                database_name = databaseName,
                file_type = fileType,
                file_name = fileName,
                files,
                reads,
                writes,
                avg_read_latency_ms = Round2(avgRead),
                avg_write_latency_ms = Round2(avgWrite),
                peak_read_latency_ms = Round2(peakRead),
                peak_write_latency_ms = Round2(peakWrite),
            }
            : new
            {
                database_name = databaseName,
                file_type = fileType,
                files,
                reads,
                writes,
                avg_read_latency_ms = Round2(avgRead),
                avg_write_latency_ms = Round2(avgWrite),
                peak_read_latency_ms = Round2(peakRead),
                peak_write_latency_ms = Round2(peakWrite),
            };
    }

    /// <summary>
    /// The empty answer for a read scoped to one database that saw no I/O in the window. The unscoped empty
    /// answers keep their sentences (the collector-level two states); this one is about the NAME, because a
    /// misspelt database and an idle one both land here and only a list of the real names tells them apart.
    /// </summary>
    public static string FileIoScopeEmptyMessage(string serverName, string scope, int hoursBack) =>
        $"No read or write activity was recorded for database '{scope}' on {serverName} in the last {CountText.Plural(hoursBack, "hour")}. The name must match a collected database exactly (get_file_io_stats lists them); omit database_name for every database.";

    /// <summary>
    /// <c>get_lock_wait_trend</c>'s data envelope: the family's bucketed rate, and the per-type legend that says
    /// which LCK types made it up. <paramref name="types"/> is every LCK% type collected in the window; the ones
    /// that never waited are counted, not listed.
    /// </summary>
    public static string LockWaitTrend(
        string serverName, int hoursBack, IReadOnlyList<LockWaitType> types, IReadOnlyList<LockWaitPoint> points,
        int bucketMinutes, bool requested, int autoBudget)
    {
        var waited = types.Where(t => t.TotalWaitMs > 0)
            .OrderByDescending(t => t.TotalWaitMs)
            .ThenBy(t => t.WaitType, StringComparer.Ordinal)
            .ToList();
        var idle = types.Count - waited.Count;

        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.AggregateNote(bucketMinutes, requested, autoBudget),
            ["wait_types_idle"] = idle,
            ["wait_types_note"] = waited.Count > 0
                ? $"trend is the whole LCK% family summed; wait_types lists every type that waited in the window, heaviest first{(idle > 0 ? $", and {idle.ToString(CultureInfo.InvariantCulture)} more were collected and never waited" : string.Empty)}. Hand one to get_wait_trend to chart it alone."
                : $"No LCK% type waited in this window: the {idle.ToString(CultureInfo.InvariantCulture)} collected all stayed at zero, so the trend below is a measured zero, not missing data.",
            ["wait_types"] = waited.Select(t => new
            {
                wait_type = t.WaitType,
                total_wait_ms = Math.Round(t.TotalWaitMs, 0),
                /* Four places, not the trend's three: a type that waited 24 ms across a day is 0.0003 ms/sec, and
                   rounded to three it would read as a type that never waited — which is what wait_types_idle
                   counts. */
                wait_time_ms_per_second = t.RatedSeconds > 0 ? Math.Round(t.TotalWaitMs / t.RatedSeconds, 4) : (double?)null,
                peak_wait_time_ms_per_second = t.PeakWaitTimeMsPerSecond is { } peak ? Math.Round(peak, 4) : (double?)null,
            }),
            ["trend"] = points.Select(p => new
            {
                collection_time = Stamp(p.BucketStart),
                wait_time_ms_per_second = Math.Round(p.WaitTimeMsPerSecond, 3),
                peak_wait_time_ms_per_second = p.PeakWaitTimeMsPerSecond is { } peak ? Math.Round(peak, 3) : (double?)null,
            }),
        };

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <c>get_wait_trend</c>'s answer when the asked wait type has no rows in the window (#6446), both SKUs. The caller has
    /// already ruled out an engine that does not collect wait stats, and passes what the window did collect. A wait type
    /// on the ignored list (<paramref name="ignoredWaitTypes"/>, the benign list the collector skips; matched the way the
    /// collector matches it, trailing space trimmed and case ignored) is <c>not_collected</c>: the collector skips it, and
    /// rows stored for it before it was ignored are hidden at read time, so the gap is permanent (#7880). Any
    /// other wait type is one the collector WOULD store, so no rows means we looked and nothing waited: <c>empty</c>
    /// (a misspelled name reads the same, which is what the <c>collected_wait_types</c> hint is for). Nothing collected
    /// at all stays <c>unavailable</c>.
    /// </summary>
    public static string WaitTrendMiss(
        string waitType, int hoursBack, IReadOnlySet<string> ignoredWaitTypes, IReadOnlyList<string> collectedWaitTypes)
    {
        if (collectedWaitTypes.Count == 0)
        {
            return McpHelpers.Status(
                "unavailable",
                $"No trend data for wait type '{waitType}'. No wait stats have been collected for this server in the last {hoursBack}h yet " +
                "(the collector may not have run, or delta wait stats need a second collection cycle).");
        }

        if (ignoredWaitTypes.Contains(waitType.Trim()))
        {
            return McpHelpers.Status(
                "not_collected",
                $"No trend data for wait type '{waitType}'. It is on the ignored (benign) wait list, so it is not shown: the collector skips it, " +
                "and rows stored for it before it was ignored are left out of this answer. " +
                $"See hints.collected_wait_types for the {collectedWaitTypes.Count} that have data.",
                new { collected_wait_types = collectedWaitTypes });
        }

        return McpHelpers.Status(
            "empty",
            $"No trend data for wait type '{waitType}' in the last {hoursBack}h. The collector stores this wait type, so there was no waiting on it in this window " +
            $"(or the name is misspelled: hints.collected_wait_types lists the {collectedWaitTypes.Count} that do have data).",
            new { collected_wait_types = collectedWaitTypes });
    }

    /// <summary>
    /// <c>get_wait_trend</c>'s data envelope (#3960), both SKUs: one wait type's bucketed rate, its signal share, and
    /// the worst single collection as the peak. The keys the per-collection payload carried keep their names; a
    /// point is now a bucket, and the disclosure block says so.
    /// </summary>
    public static string WaitTrend(
        string serverName, string waitType, int hoursBack, IReadOnlyList<WaitBucketPoint> points,
        int bucketMinutes, bool requested, int autoBudget, object discontinuities)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["wait_type"] = waitType,
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.AggregateNote(bucketMinutes, requested, autoBudget),
            ["trend"] = points.Select(p => new
            {
                time = Stamp(p.BucketStart),
                /* #8572: the same three places the wait-stats rate above carries, where the reply is built (257.70384995064165 otherwise). */
                wait_time_ms_per_second = Math.Round(p.WaitTimeMsPerSecond, 3),
                signal_wait_time_ms_per_second = Math.Round(p.SignalWaitTimeMsPerSecond, 3),
                peak_wait_time_ms_per_second = McpHelpers.RoundTo(p.PeakWaitTimeMsPerSecond, 3),
            }),
            /* #3653 A5: trailing, after the points, on the data envelope only. */
            ["discontinuities"] = discontinuities,
        };

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>The source-cadence sentence <c>get_cpu_utilization</c> has carried since #3653 A15/A16, now beside
    /// the bucket disclosure: the one place both SKUs spell it.</summary>
    public const string CpuCadenceNote =
        "Source cadence: one RING_BUFFER_SCHEDULER_MONITOR record per minute on-prem, Managed Instance and RDS; one sys.dm_db_resource_stats row per 15 seconds on Azure SQL DB. samples_in_bucket is the measured count per bucket.";

    /// <summary>What <c>sample_time</c> is on Lite's <c>get_cpu_utilization</c> (#11487): the monitored server's wall clock, with no zone.</summary>
    public const string CpuServerClockNote =
        "sample_time is the monitored server's local clock and carries no zone, so it is not UTC. get_server_properties has its utc_offset_minutes.";

    /// <summary>
    /// #11913: the basis note any read carries beside a field on the monitored server's wall clock (#11487 did it for
    /// <c>get_cpu_utilization</c>). <see cref="CpuServerClockNote"/> is this sentence for <c>sample_time</c>.
    /// </summary>
    public static string ServerClockNote(string field) =>
        field + " is the monitored server's local clock and carries no zone, so it is not UTC. get_server_properties has its utc_offset_minutes.";

    /// <summary>What <c>get_plan_cache_bloat</c> says of <c>oldest_plan_create_time</c> (#11913): the DMV's creation_time, on the monitored server's clock.</summary>
    public static readonly string PlanCacheServerClockNote = ServerClockNote("oldest_plan_create_time");

    /// <summary>The <c>time_basis</c> value for a field on the monitored server's wall clock.</summary>
    public const string ServerLocalBasis = "server_local";

    /// <summary>Said on <c>get_cpu_utilization</c> when any bucket has no host figure (#7682): the null fields are not zeros.</summary>
    public const string HostCpuUnavailableNote =
        "other_process_cpu, total_cpu, idle_cpu and peak_total_cpu are null for buckets where the server cannot report host CPU (SQL Server on Linux before 2025 CU1). Only sql_server_cpu is measured there; null is not 0.";

    /// <summary>
    /// <c>get_cpu_utilization</c>'s data envelope (#3960), both SKUs. The percentages are the bucket's averages,
    /// rounded to whole percents as they always were; the peaks keep the busiest sample, so a one-minute spike
    /// survives a ten-minute bucket. A point sits on its samples' own clock, and the first is stamped at the window's start (#11218).
    /// </summary>
    public static string CpuUtilization(
        string serverName, int hoursBack, IReadOnlyList<CpuBucketPoint> points, int bucketMinutes, bool requested, int autoBudget,
        bool serverClock = false)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.LevelNote(bucketMinutes, requested, autoBudget),
            ["note"] = CpuCadenceNote,
        };
        if (serverClock)
        {
            /* #11487: Lite stamps sample_time on the monitored server's own clock. It stays zone-less, because a Z would
               claim an instant it is not, and the basis is said in the reply so a reader does not take it for UTC. */
            envelope["time_basis"] = "server_local";
            envelope["time_basis_note"] = CpuServerClockNote;
        }

        envelope["samples"] = points.Select(p => new
            {
                sample_time = serverClock ? ServerClockStamp(p.BucketStart) : Stamp(p.BucketStart),
                sql_server_cpu = (int)Math.Round(p.SqlServerCpu),
                other_process_cpu = p.OtherProcessCpu is { } other ? (int)Math.Round(other) : (int?)null,
                total_cpu = p.TotalCpu is { } total ? (int)Math.Round(total) : (int?)null,
                idle_cpu = p.IdleCpu is { } idle ? (int)Math.Round(idle) : (int?)null,
                peak_sql_server_cpu = p.PeakSqlServerCpu,
                peak_total_cpu = p.PeakTotalCpu,
                samples_in_bucket = p.Samples,
            });
        if (points.Any(p => p.OtherProcessCpu is null))
        {
            envelope["host_cpu_note"] = HostCpuUnavailableNote;
        }

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>What a tempdb point's session and consumer fields are (#3960): the one sentence the level note cannot
    /// say for them, because they are the bucket's busiest collection, not averages.</summary>
    public const string TempDbFiguresNote =
        "sessions_using_tempdb is the most sessions any collection in the bucket saw, and top_consumer_* the single largest consumer. "
        + "peak_log_used_percent and peak_log_used_mb are the fullest the tempdb LOG was in the bucket, and are left out of a point where the engine could not report them or the row predates them. "
        + "The rest of the log picture is stated once for the window: log_total_mb, log_reuse_wait_desc, and log_truncation_holdup_reason are always as of the newest collection in the window. "
        + "log_holder_session_id, log_holder_login_name, and log_holder_note name the oldest open tempdb log transaction (captured only while the log is 50 percent used or more); "
        + "log_holder_source is latest_sample when the newest collection captured a holder, otherwise peak_in_window, and the holder is then the worst-ranked sample in the window that has one, captured at log_holder_captured_at. "
        + "peak_log_holder is the fullest sample by log_used_percent that passes the holder gate (a captured holder, or 50% used or more with a log reuse wait other than NOTHING), emitted when fuller than the reported holder or when none is reported. "
        + "worst_log_holder names the worst sample that has a holder, emitted only when the newest collection has a holder and that fuller, older holder sits behind a peak that has none. These holder fields are null when no holder was captured.";

    /// <summary>One tempdb point. The two log peaks (#8881) are written only where the bucket has a value: a store with no log reading, or rows stored before the log
    /// columns, spends nothing on them. The log's size, reuse wait and holder repeat on nearly every point, so they are stated once for the window instead.</summary>
    private static Dictionary<string, object?> TempDbPoint(TempDbBucketPoint p)
    {
        var point = new Dictionary<string, object?>
        {
            ["time"] = Stamp(p.BucketStart),
            ["user_objects_mb"] = Math.Round(p.UserObjectsMb, 1),
            ["internal_objects_mb"] = Math.Round(p.InternalObjectsMb, 1),
            ["version_store_mb"] = Math.Round(p.VersionStoreMb, 1),
            ["total_reserved_mb"] = Math.Round(p.TotalReservedMb, 1),
            ["unallocated_mb"] = Math.Round(p.UnallocatedMb, 1),
            ["peak_total_reserved_mb"] = Math.Round(p.PeakTotalReservedMb, 1),
            ["peak_version_store_mb"] = Math.Round(p.PeakVersionStoreMb, 1),
            ["sessions_using_tempdb"] = p.SessionsUsingTempDb,
            ["top_consumer_session_id"] = p.TopConsumerSessionId,
            ["top_consumer_mb"] = Math.Round(p.TopConsumerMb, 1),
        };
        if (p.PeakLogUsedPercent is { } lp) point["peak_log_used_percent"] = Math.Round(lp, 1);
        if (p.PeakLogUsedMb is { } lm) point["peak_log_used_mb"] = Math.Round(lm, 1);
        return point;
    }

    /// <summary>The companion object peak_log_holder and worst_log_holder share (#10369): one holder sample, its login under the <c>login_name</c> key so metadataOnly masks it.</summary>
    private static Dictionary<string, object?> HolderCompanion(TempDbLogHolder holder, string openingWord) => new()
    {
        ["captured_at"] = Stamp(holder.AsOfUtc),
        ["log_used_percent"] = holder.LogUsedPercent is { } pct ? Math.Round(pct, 1) : null,
        ["log_reuse_wait_desc"] = holder.LogReuseWaitDesc,
        ["log_truncation_holdup_reason"] = holder.HoldupReason,
        ["session_id"] = holder.SessionId,
        ["login_name"] = holder.LoginName,
        ["note"] = TempDbLogHolderLine.BuildHistorical(holder, openingWord: openingWord),
    };

    /// <summary><c>get_tempdb_trend</c>'s data envelope (#3960, #8881, #10350), both SKUs.</summary>
    public static string TempDbTrend(
        string serverName, int hoursBack, IReadOnlyList<TempDbBucketPoint> points, int bucketMinutes, bool requested, int autoBudget,
        TempDbLogHolder? newestHolder = null, TempDbLogHolder? peakHolder = null, TempDbLogHolder? worstHolder = null)
    {
        /* #10369: peakHolder is the window's highest-percent sample and may carry no holder columns. worstHolder is the worst sample that has one,
           read beside it, and is the fallback holder when the newest collection has none. */
        var windowHolder = TempDbLogHolderLine.HasHolder(worstHolder) ? worstHolder : peakHolder;
        var newestHasHolder = TempDbLogHolderLine.HasHolder(newestHolder);
        var windowHasHolder = TempDbLogHolderLine.HasHolder(windowHolder);
        var reportedHolder = newestHasHolder ? newestHolder : (windowHasHolder ? windowHolder : null);
        var holderSource = newestHasHolder ? "latest_sample" : (windowHasHolder ? "peak_in_window" : null);
        /* A fuller sample than the reported holder is the peak and is named by peak_log_holder. The reported holder is then the worst sample that
           has a holder, not the peak, so its note says "Worst". The test is the one that emits peak_log_holder below (#10369). */
        var peakIsWorse = peakHolder is not null && reportedHolder is not null && (peakHolder.LogUsedPercent ?? -1) > (reportedHolder.LogUsedPercent ?? -1);

        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.LevelNote(bucketMinutes, requested, autoBudget),
            ["note"] = TempDbFiguresNote,
            /* #8881: the log's size, reuse wait and holder stated once for the window. log_holder_note is the one line the web page draws under the tempdb chart, null (so the page draws nothing) when no holder is reported.
               #10350: when the newest collection has no holder, fall back to the worst log-pressure holder in the window so historical spikes do not vanish when pressure clears; log_holder_source distinguishes latest_sample vs peak_in_window. */
            ["log_total_mb"] = newestHolder?.LogTotalMb is { } total ? Math.Round(total, 1) : null,
            ["log_reuse_wait_desc"] = newestHolder?.LogReuseWaitDesc,
            ["log_truncation_holdup_reason"] = newestHolder?.HoldupReason,
            ["log_holder_session_id"] = reportedHolder?.SessionId,
            ["log_holder_login_name"] = reportedHolder?.LoginName,
            ["log_holder_note"] = holderSource == "peak_in_window"
                ? TempDbLogHolderLine.BuildHistorical(reportedHolder, openingWord: peakIsWorse ? "Worst" : "Peak")
                : TempDbLogHolderLine.Build(reportedHolder),
            ["log_holder_source"] = holderSource,
            ["log_holder_captured_at"] = reportedHolder is not null ? Stamp(reportedHolder.AsOfUtc) : null,
        };

        /* #10350: when the window saw a worse log-pressure sample than the reported holder (or pressure with no holder columns),
           surface peak_log_holder as a companion object so neither the active holder nor the window peak is lost.
           #10369: worse means a higher log_used_percent. A tie, or an older sample no fuller than the reported holder, is not worse. */
        if (peakHolder is not null && (reportedHolder is null || peakIsWorse))
        {
            envelope["peak_log_holder"] = HolderCompanion(peakHolder, "Peak");
        }

        /* #10369: a newest-sample holder and a fuller peak that has no holder columns leave a worse older holder named nowhere, since the
           peak names no session and the reported holder is the newest one. worst_log_holder names it, only when it is a different, fuller
           sample than the newest holder. Every other case already names the worst holder through log_holder_* or peak_log_holder. */
        if (holderSource == "latest_sample" && TempDbLogHolderLine.HasHolder(worstHolder) && !TempDbLogHolderLine.HasHolder(peakHolder)
            && (worstHolder!.LogUsedPercent ?? -1) > (newestHolder!.LogUsedPercent ?? -1))
        {
            envelope["worst_log_holder"] = HolderCompanion(worstHolder!, "Worst");
        }

        envelope["trend"] = points.Select(TempDbPoint);

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>Why a memory point's grant figures are null, stated once per payload and only when one is (#3548,
    /// #3960): the grant series is joined by bucket now, not by the nearest snapshot.</summary>
    public const string GrantGapNote =
        "total_granted_mb is the average of the memory-grant snapshots inside the bucket and peak_granted_mb the largest; both are null where no snapshot fell inside the bucket - memory_grant_stats is collected on its own schedule, so a gap means no grant measurement then, not zero granted. Use get_memory_grants for the full grant picture.";

    /// <summary>
    /// <c>get_memory_trend</c>'s data envelope (#3960), both SKUs: the memory levels averaged per bucket, and the
    /// memory-grant series gathered into the SAME buckets and joined on them (#3548's join, by bucket rather than by
    /// the nearest snapshot within 30 seconds): average and peak granted, null — never 0 — where no grant snapshot fell
    /// inside the bucket.
    /// </summary>
    public static string MemoryTrend(
        string serverName, int hoursBack, IReadOnlyList<MemoryBucketPoint> points, IReadOnlyList<GrantBucketPoint> grants,
        int bucketMinutes, bool requested, int autoBudget, object discontinuities)
    {
        var granted = grants.ToDictionary(g => g.BucketStart);
        var trend = points.Select(p =>
        {
            granted.TryGetValue(p.BucketStart, out var g);
            return new
            {
                time = Stamp(p.BucketStart),
                total_server_memory_mb = Math.Round(p.TotalServerMemoryMb, 2),
                target_server_memory_mb = Math.Round(p.TargetServerMemoryMb, 2),
                buffer_pool_mb = Math.Round(p.BufferPoolMb, 2),
                plan_cache_mb = Math.Round(p.PlanCacheMb, 2),
                total_granted_mb = g is null ? (double?)null : Math.Round(g.AvgGrantedMb, 2),
                peak_granted_mb = g is null ? (double?)null : Math.Round(g.PeakGrantedMb, 2),
            };
        }).ToList();

        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = TrendBuckets.LevelNote(bucketMinutes, requested, autoBudget),
        };

        /* The note exists to explain null points; a fully covered window gets no note at all rather than a
           null-valued key (JsonOptions writes nulls). */
        if (trend.Any(t => t.total_granted_mb is null))
        {
            envelope["granted_note"] = GrantGapNote;
        }

        envelope["trend"] = trend;
        envelope["discontinuities"] = discontinuities;
        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <c>get_perfmon_trend</c>'s data envelope (#3960), both SKUs. The series' kind decides what a point's number
    /// is (<see cref="DeltaSeriesShaping.BasisFor(string?, int?)"/>): a LEVEL (a gauge) publishes the bucket's
    /// average reading as <c>value</c> and its largest as <c>peak_value</c>, with the null delta and interval a
    /// gauge always carried; anything cumulative publishes the bucket's LAST reading as <c>value</c> and its deltas
    /// summed over the seconds they accrued as <c>delta_value</c> / <c>sample_interval_seconds</c>, so the
    /// per-second figure is still delta over interval and a bucket whose every collection was unknowable still says
    /// so with an interval of 0; a RATE adds <c>per_second</c>, that delta over those seconds through the division
    /// both desktop charts rate a point with (<see cref="DeltaSeriesShaping.PerSecond"/>, null where the interval is
    /// 0 or missing), and <c>peak_per_second</c>, its busiest single collection. Both rates are rounded by
    /// <see cref="RoundRate"/>, so a nonzero delta never publishes as a rate of 0, even over a bucket a day wide.
    /// </summary>
    public static string PerfmonTrend(
        string serverName, string counterName, int hoursBack, IReadOnlyList<PerfmonBucketPoint> points,
        int bucketMinutes, bool requested, int autoBudget, object discontinuities, long artifactsSetAside = -1)
    {
        var seriesType = points.Select(p => p.CntrType).LastOrDefault(t => t.HasValue);
        var basis = DeltaSeriesShaping.BasisFor(counterName, seriesType);
        /* -1 (the default) means the caller has no separate total — points that were fully set aside never
           got dropped before reaching here, so summing the published points' own counts is complete. A
           caller (get_perfmon_trend) that CAN drop a fully-set-aside bucket passes its own pre-drop total,
           since summing the survivors would then undercount. */
        if (artifactsSetAside < 0)
        {
            artifactsSetAside = points.Sum(p => p.ArtifactsSetAside);
        }

        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["counter_name"] = counterName,
            ["cntr_type"] = seriesType,
            ["counter_kind"] = PerfmonCounterTypes.Word(seriesType),
            ["hours_back"] = hoursBack,
            ["bucket"] = TrendBuckets.Word(bucketMinutes),
            ["bucket_minutes"] = bucketMinutes,
            ["aggregate_note"] = basis == DeltaBasis.Level
                ? TrendBuckets.LevelNote(bucketMinutes, requested, autoBudget)
                : TrendBuckets.AggregateNote(bucketMinutes, requested, autoBudget),
            ["trend"] = points.Select(p => PerfmonPoint(p, basis)),
            ["discontinuities"] = discontinuities,
            ["artifacts_set_aside"] = artifactsSetAside,
        };

        if (artifactsSetAside > 0)
        {
            envelope["notes"] = WaitStatisticsArtifact.ChartCaption(artifactsSetAside) +
                " (SQL Server reported a cumulative-sized value for one sample; the stored value is unchanged)";
        }

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>One perfmon point in its counter kind's shape: the per-second and peak keys only where the kind has
    /// them, so a caller never reads a null as a measured absence.</summary>
    private static Dictionary<string, object?> PerfmonPoint(PerfmonBucketPoint p, DeltaBasis basis)
    {
        if (basis == DeltaBasis.Level)
        {
            return new Dictionary<string, object?>
            {
                ["time"] = Stamp(p.BucketStart),
                ["value"] = Math.Round(p.AvgValue, 2),
                ["delta_value"] = null,
                ["sample_interval_seconds"] = null,
                ["peak_value"] = p.MaxValue,
            };
        }

        var (delta, seconds) = PerfmonDeltas(p);
        var point = new Dictionary<string, object?>
        {
            ["time"] = Stamp(p.BucketStart),
            ["value"] = p.LastValue,
            ["delta_value"] = delta,
            ["sample_interval_seconds"] = seconds,
        };

        if (basis == DeltaBasis.PerSecond)
        {
            point["per_second"] = DeltaSeriesShaping.PerSecond(delta, seconds) is { } rate ? RoundRate(rate) : null;
            point["peak_per_second"] = p.PeakPerSecond is { } peak ? RoundRate(peak) : null;
        }

        return point;
    }

    /// <summary>
    /// The whole <c>get_perfmon_stats</c> reply, both SKUs (#6180): the leading counters that fit the shared response
    /// target, with <c>truncated</c>, <c>counters_returned</c>, <c>counters_total</c> and a <c>size_note</c> (null when
    /// nothing was left off).
    /// </summary>
    public static string PerfmonLatestReply(string server, string capturedAt, IReadOnlyList<Dictionary<string, object?>> counters)
    {
        /* #6180: a busy instance holds hundreds of counters (545 measured, 82 KB), so the whole set is over the shared
           response target at DEFAULT arguments. The reply keeps the leading counters that fit and says how many were left
           off and how to narrow to the rest; a counter is never cut mid-row. */
        return McpResponseBudget.FitPrefix(counters.Count, count =>
        {
            var cut = count < counters.Count;
            return JsonSerializer.Serialize(new
            {
                server,
                captured_at = capturedAt,
                truncated = cut,
                counters_returned = count,
                counters_total = counters.Count,
                size_note = cut
                    ? $"{counters.Count - count} of {counters.Count} counters were left off the end to keep this answer within about 32 KB. Pass counter_name (e.g. 'Batch Requests/sec') and/or instance_name (e.g. a database name) to read a narrower set in full."
                    : null,
                counters = counters.Take(count)
            }, McpHelpers.JsonOptions);
        }).Json;
    }

    /// <summary>
    /// <c>get_perfmon_stats</c>' answer when the <c>counter_name</c> / <c>instance_name</c> filter matches nothing in the latest
    /// snapshot (#8090), both SKUs. The caller has already ruled out an engine that does not collect counters and an empty
    /// snapshot, so <c>counters: []</c> with no word would read as "nothing to report". A counter name no counter carries is
    /// <c>not_collected</c> and lists the snapshot's counters, the word <c>get_perfmon_trend</c> answers for the same name; a
    /// known counter whose <paramref name="counterInstances"/> hold no match for the instance filter is <c>empty</c> and lists
    /// them. <c>captured_at</c> rides in the hints so the answer still says when the snapshot was taken.
    /// </summary>
    public static string PerfmonLatestMiss(
        string? counterName, string? instanceName, string capturedAt, IReadOnlyList<string> collectedCounters, IReadOnlyList<string> counterInstances)
    {
        if (counterInstances.Count == 0)
        {
            return McpHelpers.Status(
                "not_collected",
                $"No counter named '{counterName}' is in the latest snapshot. It may not be a counter this server collects: hints.collected_counters lists {HintCount(collectedCounters)}.",
                new { captured_at = capturedAt, collected_counters = collectedCounters.Take(PerfmonMissHintNames), collected_counters_total = collectedCounters.Count });
        }

        var scope = counterName is null ? "No counter in the latest snapshot has" : $"Counter '{counterName}' has no";
        return McpHelpers.Status(
            "empty",
            $"{scope} an instance named '{instanceName}': hints.instance_names lists {HintCount(counterInstances)}.",
            new { captured_at = capturedAt, instance_names = counterInstances.Take(PerfmonMissHintNames), instance_names_total = counterInstances.Count });
    }

    /// <summary>
    /// How many names a <see cref="PerfmonLatestMiss"/> hint list carries (#8090). A busy instance holds hundreds of counters and, with
    /// <c>instance_name</c> set and no <c>counter_name</c>, every instance of every counter, which would put the miss envelope over the
    /// response target <see cref="PerfmonLatestReply"/> keeps (#6180). The list is cut here and its <c>*_total</c> says how many there are.
    /// </summary>
    public const int PerfmonMissHintNames = 100;

    private static string HintCount(IReadOnlyList<string> names) =>
        names.Count > PerfmonMissHintNames ? $"the first {PerfmonMissHintNames} of the {names.Count} there are" : $"the {names.Count} there are";

    /// <summary>
    /// One row of <c>get_perfmon_stats</c>' latest snapshot, both SKUs. <c>value</c> is the stored counter (a rate
    /// counter's running total, a gauge's reading), <c>delta_value</c> its change over the last collection interval
    /// (null on a gauge, which stores none), and <c>counter_kind</c> the stored type's word
    /// (<see cref="PerfmonCounterTypes.Word"/>). A row the desktop charts plot per second
    /// (<see cref="DeltaSeriesShaping.BasisFor(string?, int?)"/>: a rate type, or a row with no stored type whose
    /// name says <c>/sec</c>) adds <c>per_second</c>: its delta over the seconds since the previous collection
    /// (<see cref="DeltaSeriesShaping.PerSecond"/>, rounded by <see cref="RoundRate"/>), null when no delta was
    /// knowable. No other row has the key, as with <see cref="PerfmonTrend"/>'s rate-only keys, so a reader never
    /// takes a gauge's null for an unknown rate.
    /// </summary>
    public static Dictionary<string, object?> PerfmonLatestRow(
        string counterName, string instanceName, long value, long? deltaValue, long? sampleIntervalSeconds, int? cntrType, string? objectName = null)
    {
        var row = new Dictionary<string, object?>
        {
            ["counter_name"] = counterName,
            ["instance_name"] = instanceName,
            ["value"] = value,
            ["delta_value"] = deltaValue,
            ["cntr_type"] = cntrType,
            ["counter_kind"] = PerfmonCounterTypes.Word(cntrType),
        };

        if (DeltaSeriesShaping.BasisFor(counterName, cntrType) == DeltaBasis.PerSecond)
        {
            row["per_second"] = DeltaSeriesShaping.PerSecond(deltaValue, sampleIntervalSeconds) is { } rate
                ? RoundRate(rate)
                : null;
        }

        /* #7416: the perfmon object the counter belongs to, added last so every key published before keeps its place. The same counter and
           instance can come from two objects (Transaction Delay, _Total), and without this the two rows read alike. */
        row["object_name"] = objectName;

        return row;
    }

    /// <summary>
    /// A per-second figure as a perfmon payload publishes it: four decimals, and two significant digits where four
    /// decimals would keep fewer. A rate under 0.001 is a count or two over a long span (one count in a day-wide bucket
    /// of 86,400 s is 0.0000116 a second), and four decimals print it as 0.0001, or as 0 once it is under 0.00005, which
    /// says nothing happened. Only a true 0 publishes as 0. Every rate <see cref="PerfmonTrend"/> and
    /// <see cref="PerfmonLatestRow"/> publish is rounded here, so Lite and Darling publish the same number for the same
    /// count over the same span.
    /// </summary>
    internal static double RoundRate(double rate, int minDecimals = 4)
    {
        if (rate == 0 || !double.IsFinite(rate))
        {
            return rate;
        }

        var decimals = Math.Clamp(1 - (int)Math.Floor(Math.Log10(Math.Abs(rate))), minDecimals, 15);
        return Math.Round(rate, decimals);
    }

    /// <summary><see cref="RoundRate(double, int)"/> for a rate that may be absent: null stays null (#8572).</summary>
    internal static double? RoundRate(double? rate, int minDecimals = 4) => rate is { } r ? RoundRate(r, minDecimals) : null;

    /// <summary>A cumulative counter's delta and the seconds it accrued over, one class at a time: the rated
    /// collections' where any exist; else the unknowable ones' with an interval of 0, the marker a caller must not
    /// divide by; else the unrecorded (pre-V127) ones' with no interval at all. Each delta is the class's own sum,
    /// null where the collector stored none.</summary>
    private static (long? Delta, long? Seconds) PerfmonDeltas(PerfmonBucketPoint p) =>
        p.RatedSeconds is > 0 ? (p.RatedDelta, p.RatedSeconds)
        : p.UnknowableCollections > 0 ? (p.UnknowableDelta, 0)
        : (p.UnrecordedDelta, null);

    /// <summary>What a <c>get_current_waits_trend</c> point means (#7877, #7904), said once in the payload because the same keys meant
    /// "one collection" before the read was bucketed.</summary>
    public const string CurrentWaitsFiguresNote =
        "total_wait_ms is the wait type's total across its waiting tasks in ONE collection, averaged over EVERY collection that ran in the bucket; "
        + "blocked_count is the distinct blocked sessions of a database in ONE collection, averaged the same way. "
        + "A collection in which a wait type or database had nothing waiting or blocked writes no row but still counts as 0, so a series seen in 1 of 60 collections reads about 1/60 of one seen in all 60 (blocked_count is given to three decimals so that stays visible). "
        + "peak_wait_ms and peak_blocked_count are the largest single collection in the bucket, so a spike survives the rollup, and collection_count is how many collections ran in the bucket, the divisor of the average. "
        + "A bucket that holds one collection is that collection's own figure. "
        /* #11474: the engine's health-diagnostics task (sp_server_diagnostics) is always waiting by design. */
        + "Idle background waits are left out: the wait types wait statistics ignores, and any wait type with SP_SERVER_DIAGNOSTICS in its name (the engine's health-diagnostics task, which is always waiting).";

    /// <summary>
    /// <c>get_current_waits_trend</c>'s data envelope (#7877, #7904), both SKUs: the waiting-task series per wait type and the
    /// blocked-session series per database, each point one bucket stamped at the bucket's start under the existing
    /// <c>collection_time</c> key. <paramref name="head"/> carries the keys the product puts first (its window notice fields,
    /// the database echo); the bucket width, the figures note and the two series follow it.
    /// </summary>
    public static string CurrentWaitsTrend(
        Dictionary<string, object?> head, IReadOnlyList<CurrentWaitsWaitPoint> waits, IReadOnlyList<CurrentWaitsBlockedPoint> blocked,
        int bucketMinutes, bool requested, int autoBudget, int? pointsOverTarget = null)
    {
        head["bucket"] = TrendBuckets.Word(bucketMinutes);
        head["bucket_minutes"] = bucketMinutes;
        head["aggregate_note"] = TrendBuckets.Sizing(requested, autoBudget, pointsOverTarget);
        head["note"] = $"Each point is one {TrendBuckets.Adjective(bucketMinutes)} bucket stamped at the bucket's start (a point in the window's first bucket at the window's start). {CurrentWaitsFiguresNote}";
        /* Two series in one payload because they are read together: a wait-type spike with no blocked sessions is a resource wait,
           and the same spike WITH them is contention. */
        head["waiting_tasks"] = waits.Select(w => new
        {
            collection_time = Stamp(w.BucketStart),
            wait_type = w.WaitType,
            total_wait_ms = w.AvgWaitMs,
            peak_wait_ms = w.PeakWaitMs,
            collection_count = w.CollectionCount,
        });
        head["blocked_sessions"] = blocked.Select(b => new
        {
            collection_time = Stamp(b.BucketStart),
            database_name = b.DatabaseName,
            /* #7974: a bucket mean over every collection that ran, so 1 of 60 is 0.017; one decimal would print it as 0. */
            blocked_count = Math.Round(b.AvgBlockedCount, 3),
            peak_blocked_count = b.PeakBlockedCount,
            collection_count = b.CollectionCount,
        });
        return JsonSerializer.Serialize(head, McpHelpers.JsonOptions);
    }

    /// <summary>A point's stamp: the store's naive UTC bucket start, printed as UTC with the trailing Z like every collection time
    /// (#11487, #11469: a zone-less stamp read as local time is off by the reader's offset).</summary>
    private static string Stamp(DateTime value) => McpHelpers.FormatUtcInstant(value);

    /// <summary>A stamp on the monitored server's own clock: no zone, because it is not an instant in UTC.</summary>
    private static string ServerClockStamp(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified).ToString("o", CultureInfo.InvariantCulture);

    private static double? Round2(double? value) => value.HasValue ? Math.Round(value.Value, 2) : null;
}
