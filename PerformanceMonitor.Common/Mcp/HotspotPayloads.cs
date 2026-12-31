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
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitor.Common;

/// <summary>
/// Shared envelope, validation, scoring, #9247 log-reuse gating and 32 KB response-budget enforcement for the
/// <c>find_hotspots</c> and <c>analyze_window</c> MCP tool pair (#10353, #10346). Starts with <c>area = "tempdb"</c>.
/// Returns raw ranked evidence only, never suggests killing or terminating sessions (#8881).
/// </summary>
public static class HotspotPayloads
{
    public const string AreaTempDb = "tempdb";

    /// <summary>#10520: the analyze_window tempdb coverage note, returned only when the cap dropped something. Names this payload's keys.
    /// The dropped count is read by cycle time, and a cycle is stamped after its events, so the note says a cycle at either edge can
    /// hold grows from the neighbouring window: on a short analyze_window window that is a large part of the count.</summary>
    public const string DefaultTraceGrowthEventsDroppedNote =
        "Stored sub-second tempdb auto-grows are capped at 50 per collection cycle. default_trace_growth_events_dropped is how many the cap dropped in the collection cycles stamped inside this window, so add it to default_trace_growth_events for the full count. A cycle is stamped after its events, so the dropped grows of a cycle at either edge can belong to the neighbouring window.";
    public static readonly IReadOnlyList<string> SupportedAreas = [AreaTempDb];
    public static readonly IReadOnlyList<string> ValidFocusValues = ["BOTH", "DATA", "LOG"];

    public const int DefaultHoursBack = 36;
    public const int DefaultFindBucketMinutes = 5;
    public const int DefaultAnalyzeBucketMinutes = 1;
    public const int DefaultTop = 20;
    public const int MaxTop = 100;
    public const int DefaultPadMinutes = 1;
    public const int MaxPadMinutes = 60;
    public const int DefaultPressureFreePct = 50;
    public const int MaxAnalyzeWindowHours = 168;
    public const int MaxBucketMinutes = 1440;
    public const int MaxMergedEpisodeMinutes = 360;
    public const int MaxAutoAnalyzeMinutes = 60;
    public const int MaxCollapsedQuerySnapshotRows = 20_000;
    public const int AnalyzeTimelineTargetPoints = 60;
    public const int DefaultQueryTextPreviewLength = 400;
    public const int CompactQueryTextPreviewLength = 160;

    private static readonly int[] CleanBucketSteps = [1, 2, 5, 10, 15, 30, 60, 120, 240, 360, 720, 1440];

    /// <summary>
    /// Snaps a minimum bucket width (in minutes) up to a clean step so a window of <paramref name="spanMinutes"/>
    /// fits within <paramref name="targetPoints"/> buckets without silently dropping the newest end.
    /// </summary>
    public static int ChooseCleanBucketMinutes(double spanMinutes, int minBucketMinutes = 1, int targetPoints = AnalyzeTimelineTargetPoints)
    {
        int floor = Math.Max(1, minBucketMinutes);
        if (spanMinutes <= 0 || targetPoints <= 0)
        {
            return Math.Min(floor, MaxBucketMinutes);
        }

        int needed = Math.Max(floor, (int)Math.Ceiling(spanMinutes / targetPoints));
        foreach (var step in CleanBucketSteps)
        {
            if (step >= needed)
            {
                return step;
            }
        }

        return Math.Min(needed, MaxBucketMinutes);
    }

    /// <summary>
    /// Halves a timeline by pairs (0 and 1, 2 and 3, and so on), keeping the worse point of each so a peak never drops out.
    /// The worse point is the lower <c>unallocated_mb</c>. Under a LOG focus (<paramref name="logFocus"/>) it is the higher
    /// <c>peak_log_used_percent</c> (or <c>peak_log_used_mb</c> when a point has no percent), because data-file free space is
    /// not what that focus is about (#10373). A tie, or a point with no value for the measure, keeps the earlier one. The newest
    /// point is always kept. Kept points are real samples with their real times, never merged. Always shrinks a non-empty array.
    /// </summary>
    private static void ThinTimelineKeepingTheWorsePoint(JsonArray timeline, bool logFocus = false)
    {
        if (timeline.Count <= 1)
        {
            timeline.Clear();
            return;
        }

        var drop = new List<int>();
        for (var a = 0; a + 1 < timeline.Count; a += 2)
        {
            var b = a + 1;
            var keepLater = b == timeline.Count - 1 || LaterPointIsWorse(timeline[a], timeline[b], logFocus);
            drop.Add(keepLater ? a : b);
        }

        for (var i = drop.Count - 1; i >= 0; i--)
        {
            timeline.RemoveAt(drop[i]);
        }
    }

    private static bool LaterPointIsWorse(JsonNode? earlierPoint, JsonNode? laterPoint, bool logFocus)
    {
        if (logFocus)
        {
            var earlierUsed = TimelineNumber(earlierPoint, "peak_log_used_percent");
            var laterUsed = TimelineNumber(laterPoint, "peak_log_used_percent");
            if (earlierUsed is null || laterUsed is null)
            {
                earlierUsed = TimelineNumber(earlierPoint, "peak_log_used_mb");
                laterUsed = TimelineNumber(laterPoint, "peak_log_used_mb");
            }

            return earlierUsed is { } e && laterUsed is { } l && l > e;
        }

        return TimelineNumber(laterPoint, "unallocated_mb") is { } later
            && TimelineNumber(earlierPoint, "unallocated_mb") is { } earlier
            && later < earlier;
    }

    private static double? TimelineNumber(JsonNode? point, string name)
    {
        if (point is JsonObject obj && obj[name] is JsonValue v)
        {
            if (v.TryGetValue<double>(out var d))
            {
                return d;
            }

            if (v.TryGetValue<int>(out var n))
            {
                return n;
            }
        }

        return null;
    }

    private static int NextCoarserBucketMinutes(int current, double windowSpanMinutes)
    {
        int maxUseful = Math.Max(1, (int)Math.Ceiling(windowSpanMinutes));
        if (current >= maxUseful)
        {
            return current;
        }

        foreach (var step in CleanBucketSteps)
        {
            if (step > current)
            {
                return Math.Min(step, maxUseful);
            }
        }

        return Math.Min(current * 2, maxUseful);
    }

    /// <summary>
    /// Maps a sample timestamp into a bucket index in <c>[0, bucketCount - 1]</c> over <c>(windowStartUtc, windowEndUtc]</c>, so a
    /// sample at <paramref name="windowEndUtc"/> cannot create a zero-length trailing bucket when the span divides evenly by
    /// <paramref name="bucketMinutes"/>.
    /// </summary>
    private static long BucketIndex(DateTime sampleUtc, DateTime windowStartUtc, DateTime windowEndUtc, int bucketMinutes)
    {
        var spanMinutes = Math.Max(0.0, (windowEndUtc - windowStartUtc).TotalMinutes);
        long bucketCount = Math.Max(1L, (long)Math.Ceiling(spanMinutes / bucketMinutes));
        var minutesFromStart = (sampleUtc - windowStartUtc).TotalMinutes;
        var idx = (long)Math.Floor(minutesFromStart / bucketMinutes);
        if (idx < 0) return 0;
        if (idx >= bucketCount) return bucketCount - 1;
        return idx;
    }

    /// <summary>Minimum version store MB (or share of reserved) before version store perfmon rates are surfaced.</summary>
    public const double ElevatedVersionStoreMb = 100.0;
    public const double ElevatedVersionStoreShare = 0.10;

    /* ───────────────────────── Input row models ───────────────────────── */

    public sealed record TempDbHotspotSample(
        DateTime CollectionTimeUtc,
        double UserObjectReservedMb,
        double InternalObjectReservedMb,
        double VersionStoreReservedMb,
        double TotalReservedMb,
        double UnallocatedMb,
        double? MaxSizeMb,
        long TotalSessionsUsingTempDb,
        int? TopSessionId,
        double TopSessionTempDbMb,
        double? LogTotalMb,
        double? LogUsedMb,
        double? LogUsedPercent,
        string? LogReuseWaitDesc,
        string? LogTruncationHoldupReason,
        int? HolderSessionId,
        string? HolderLoginName,
        string? HolderProgramName,
        DateTime? HolderBeginTimeUtc,
        long? HolderLogBytesUsed,
        long? HolderLogBytesReserved);

    public sealed record TempDbFileGrowthState(
        DateTime CollectionTimeUtc,
        string FileName,
        string FileTypeDesc,
        double? TotalSizeMb,
        double? UsedSizeMb,
        double? AutoGrowthMb,
        double? MaxSizeMb,
        bool? IsPercentGrowth,
        double? GrowthPct,
        string? VolumeMountPoint,
        double? VolumeTotalMb,
        double? VolumeFreeMb,
        int FileId = 0,
        bool? IsAutogrowAllFiles = null)
    {
        /// <summary>The same file as the TempDB Growth Won't Fit alert reads it, so the alert's rule judges it (#10373).</summary>
        public TempDbFileInfo ToFileInfo() => new()
        {
            FileId = FileId,
            FileName = FileName,
            FileTypeDesc = FileTypeDesc,
            TotalSizeMb = TotalSizeMb,
            AutoGrowthMb = AutoGrowthMb,
            IsPercentGrowth = IsPercentGrowth == true,
            GrowthPct = GrowthPct,
            MaxSizeMb = MaxSizeMb,
            VolumeMountPoint = VolumeMountPoint,
            VolumeTotalMb = VolumeTotalMb,
            VolumeFreeMb = VolumeFreeMb,
            IsAutogrowAllFiles = IsAutogrowAllFiles,
            CollectionTimeUtc = CollectionTimeUtc,
        };
    }

    /// <summary>
    /// What the alert's growth rule (<see cref="TempDbGrowthFit"/>, #8882) says about one file snapshot (#10373).
    /// <see cref="DataWillFail"/> is a data-file shortfall or no data file able to grow, <see cref="LogWillFail"/> a log
    /// shortfall or a log file that cannot grow. A file with no growth figure is unknown, not failing.
    /// <see cref="FilesWillFail"/> names the files behind either flag.
    /// </summary>
    public sealed record TempDbGrowthJudgement(bool DataWillFail, bool LogWillFail, IReadOnlySet<string> FilesWillFail)
    {
        public static TempDbGrowthJudgement None { get; } = new(false, false, new HashSet<string>(StringComparer.OrdinalIgnoreCase));
    }

    /// <summary>Judges one file snapshot with <see cref="TempDbGrowthFit.Evaluate"/>, the rule the TempDB Growth Won't Fit alert fires on.</summary>
    public static TempDbGrowthJudgement JudgeTempDbGrowth(IReadOnlyList<TempDbFileGrowthState> files)
    {
        if (files.Count == 0)
        {
            return TempDbGrowthJudgement.None;
        }

        var fit = TempDbGrowthFit.Evaluate(files.Select(f => f.ToFileInfo()).ToList());
        var failing = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        bool dataFails = false;
        bool logFails = false;

        foreach (var shortfall in fit.Shortfalls)
        {
            if (shortfall.IsLog)
            {
                logFails = true;
            }
            else
            {
                dataFails = true;
            }

            foreach (var name in shortfall.FileNames)
            {
                failing.Add(name);
            }
        }

        foreach (var file in files)
        {
            if (!fit.FilesUnableToGrow.Contains(file.FileName, StringComparer.OrdinalIgnoreCase))
            {
                continue;
            }

            bool isLog = string.Equals(file.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase);
            if (isLog)
            {
                logFails = true;
                failing.Add(file.FileName);
            }
            else if (fit.NoDataFileCanGrow)
            {
                dataFails = true;
                failing.Add(file.FileName);
            }
        }

        return new TempDbGrowthJudgement(dataFails, logFails, failing);
    }

    public sealed record TempDbPerfmonVersionRate(
        DateTime CollectionTimeUtc,
        string CounterName,
        long CntrValue,
        long? DeltaCntrValue,
        int? SampleIntervalSeconds,
        int? CntrType);

    public sealed record TempDbQuerySnapshotRow(
        DateTime CollectionTimeUtc,
        int SessionId,
        string? DatabaseName,
        string? LoginName,
        string? HostName,
        string? ProgramName,
        string? Status,
        string? WaitType,
        int? BlockingSessionId,
        long? TotalElapsedTimeMs,
        long? CpuTimeMs,
        double? TempDbCurrentMb,
        double? TempDbAllocationsMb,
        double? TranLogUsedMb,
        int? OpenTransactionCount,
        string? QueryHash,
        string? QueryText,
        /* What SessionId is unique in beside its capture (#13661): the database on Azure SQL Database, else empty. */
        string SessionScope = "");

    public sealed record TempDbDefaultTraceGrowthEvent(
        DateTime? EventTimeUtc,
        string? EventName,
        string? Filename,
        long? DurationUs,
        long? IntegerData,
        string? LoginName,
        string? ApplicationName,
        int? Spid);

    /* ───────────────────────── Validation ───────────────────────── */

    public static string? ValidateArea(string? area, out string normalizedArea)
    {
        normalizedArea = string.Empty;
        if (string.IsNullOrWhiteSpace(area))
        {
            return McpHelpers.Refusal("area", $"area is required. Valid areas: {string.Join(", ", SupportedAreas)}.");
        }

        var trimmed = area.Trim().ToLowerInvariant();
        if (!SupportedAreas.Contains(trimmed, StringComparer.Ordinal))
        {
            return McpHelpers.Refusal("area", $"Unsupported area '{area}'. Valid areas: {string.Join(", ", SupportedAreas)}.");
        }

        normalizedArea = trimmed;
        return null;
    }

    public static string? ValidateFocus(string? focus, out string normalizedFocus)
    {
        normalizedFocus = "BOTH";
        if (string.IsNullOrWhiteSpace(focus))
        {
            return null;
        }

        var upper = focus.Trim().ToUpperInvariant();
        if (!ValidFocusValues.Contains(upper, StringComparer.Ordinal))
        {
            return McpHelpers.Refusal("focus", $"Invalid focus '{focus}'. Accepted values: {string.Join(", ", ValidFocusValues)}.");
        }

        normalizedFocus = upper;
        return null;
    }

    public static string? ValidateFindHotspotsArgs(
        string? area,
        int bucketMinutes,
        int top,
        string? focus,
        int padMinutes,
        int dataPressureFreePct,
        int logPressureFreePct,
        out string normalizedArea,
        out string normalizedFocus)
    {
        normalizedFocus = "BOTH";
        var areaErr = ValidateArea(area, out normalizedArea);
        if (areaErr != null) return areaErr;

        var focusErr = ValidateFocus(focus, out normalizedFocus);
        if (focusErr != null) return focusErr;

        if (bucketMinutes < 1 || bucketMinutes > MaxBucketMinutes)
        {
            return McpHelpers.Refusal("bucket_minutes", $"bucket_minutes must be between 1 and {MaxBucketMinutes} (got {bucketMinutes}).");
        }

        var topErr = McpHelpers.ValidateTop(top, MaxTop, "top");
        if (topErr != null) return topErr;

        if (padMinutes < 0 || padMinutes > MaxPadMinutes)
        {
            return McpHelpers.Refusal("pad_minutes", $"pad_minutes must be between 0 and {MaxPadMinutes} (got {padMinutes}).");
        }

        if (dataPressureFreePct < 1 || dataPressureFreePct > 99)
        {
            return McpHelpers.Refusal("data_pressure_free_pct", $"data_pressure_free_pct must be between 1 and 99 (got {dataPressureFreePct}).");
        }

        if (logPressureFreePct < 1 || logPressureFreePct > 99)
        {
            return McpHelpers.Refusal("log_pressure_free_pct", $"log_pressure_free_pct must be between 1 and 99 (got {logPressureFreePct}).");
        }

        return null;
    }

    public static string? ValidateAnalyzeWindowArgs(
        string? area,
        string? startUtcText,
        string? endUtcText,
        int? sessionId,
        string? focus,
        int bucketMinutes,
        int top,
        out string normalizedArea,
        out string normalizedFocus,
        out DateTime startUtc,
        out DateTime endUtc)
    {
        normalizedFocus = "BOTH";
        startUtc = default;
        endUtc = default;

        var areaErr = ValidateArea(area, out normalizedArea);
        if (areaErr != null) return areaErr;

        var focusErr = ValidateFocus(focus, out normalizedFocus);
        if (focusErr != null) return focusErr;

        if (!TryParseUtcTimestamp(startUtcText, out startUtc))
        {
            return McpHelpers.Refusal("start_utc", $"start_utc '{startUtcText}' is not a valid UTC ISO-8601 timestamp (e.g. '2026-04-15T14:00:00Z').");
        }

        if (!TryParseUtcTimestamp(endUtcText, out endUtc))
        {
            return McpHelpers.Refusal("end_utc", $"end_utc '{endUtcText}' is not a valid UTC ISO-8601 timestamp (e.g. '2026-04-15T14:15:00Z').");
        }

        if (startUtc >= endUtc)
        {
            return McpHelpers.Refusal("start_utc", "start_utc must be strictly earlier than end_utc.");
        }

        if ((endUtc - startUtc).TotalHours > MaxAnalyzeWindowHours)
        {
            return McpHelpers.Refusal("end_utc", $"Window span exceeds the {MaxAnalyzeWindowHours}-hour maximum for analyze_window. Narrow start_utc and end_utc.");
        }

        if (sessionId is <= 0)
        {
            return McpHelpers.Refusal("session_id", $"session_id must be a positive integer (got {sessionId}).");
        }

        if (bucketMinutes < 1 || bucketMinutes > MaxBucketMinutes)
        {
            return McpHelpers.Refusal("bucket_minutes", $"bucket_minutes must be between 1 and {MaxBucketMinutes} (got {bucketMinutes}).");
        }

        var topErr = McpHelpers.ValidateTop(top, MaxTop, "top");
        if (topErr != null) return topErr;

        return null;
    }

    private static readonly string[] IsoUtcFormats =
    [
        "yyyy-MM-ddTHH:mm:ssZ",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFZ",
        "yyyy-MM-ddTHH:mm:ssK",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFK",
        "yyyy-MM-dd HH:mm:ssZ",
        "yyyy-MM-dd HH:mm:ss",
    ];

    public static bool TryParseUtcTimestamp(string? text, out DateTime utc)
    {
        utc = default;
        if (string.IsNullOrWhiteSpace(text))
        {
            return false;
        }

        if (!DateTime.TryParseExact(text.Trim(), IsoUtcFormats, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed))
        {
            return false;
        }

        utc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
        return true;
    }

    public static string FormatUtc(DateTime dt) =>
        DateTime.SpecifyKind(dt, DateTimeKind.Utc).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);

    /* ───────────────────────── #9247 gate & bucket scoring ───────────────────────── */

    public sealed record TempDbHotspotBucket(
        DateTime BucketStartUtc,
        DateTime BucketEndUtc,
        DateTime PaddedStartUtc,
        DateTime PaddedEndUtc,
        int SeverityScore,
        IReadOnlyDictionary<string, int> SeverityBreakdown,
        int DurationBuckets,
        int Samples,
        double MinUnallocatedMb,
        double MinDataFreePct,
        double PeakTotalReservedMb,
        double PeakVersionStoreMb,
        double? PeakLogUsedPercent,
        double? PeakLogUsedMb,
        double? LogGrowthMb,
        long PeakSessionsUsingTempDb,
        bool HasLogHolder,
        string? LogReuseWaitDesc,
        DateTime? PeakBucketStartUtc = null,
        DateTime? PeakBucketEndUtc = null);

    /// <summary>
    /// Computes the bounded UTC window for <c>auto_analyze_single</c> inside <c>find_hotspots</c>. Episodes longer than
    /// <see cref="MaxAutoAnalyzeMinutes"/> are centered on the peak bucket and clamped to the padded episode bounds, so chronic
    /// plateaus never trigger unbounded multi-hour drills.
    /// </summary>
    public static (DateTime StartUtc, DateTime EndUtc, bool Capped, double EpisodeMinutes) ComputeAutoAnalyzeWindow(
        TempDbHotspotBucket bucket)
    {
        var episodeMinutes = Math.Max(0, (bucket.PaddedEndUtc - bucket.PaddedStartUtc).TotalMinutes);
        if (episodeMinutes <= MaxAutoAnalyzeMinutes)
        {
            return (bucket.PaddedStartUtc, bucket.PaddedEndUtc, false, episodeMinutes);
        }

        var peakStart = bucket.PeakBucketStartUtc ?? bucket.BucketStartUtc;
        var peakEnd = bucket.PeakBucketEndUtc ?? bucket.BucketEndUtc;
        var peakMid = peakStart.AddSeconds((peakEnd - peakStart).TotalSeconds / 2.0);
        var halfSpan = TimeSpan.FromMinutes(MaxAutoAnalyzeMinutes / 2.0);
        var start = peakMid - halfSpan;
        var end = peakMid + halfSpan;

        if (start < bucket.PaddedStartUtc)
        {
            start = bucket.PaddedStartUtc;
            end = start.AddMinutes(MaxAutoAnalyzeMinutes);
        }
        else if (end > bucket.PaddedEndUtc)
        {
            end = bucket.PaddedEndUtc;
            start = end.AddMinutes(-MaxAutoAnalyzeMinutes);
        }

        if (start < bucket.PaddedStartUtc) start = bucket.PaddedStartUtc;
        if (end > bucket.PaddedEndUtc) end = bucket.PaddedEndUtc;
        return (start, end, true, episodeMinutes);
    }

    internal static bool HasCapturedHolder(TempDbHotspotSample s) =>
        s.HolderSessionId.HasValue || s.HolderBeginTimeUtc.HasValue || s.HolderLogBytesUsed.HasValue;

    internal static bool IsNothingWait(string? logReuseWaitDesc)
    {
        var trimmed = logReuseWaitDesc?.Trim();
        return string.IsNullOrEmpty(trimmed) || string.Equals(trimmed, "NOTHING", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Scores and merges qualifying tempdb hotspot buckets from raw <c>v_tempdb_stats</c> samples and nearest
    /// <c>v_database_size_stats</c> file states: the #9247 log-reuse gate, additive severity tiers, contiguous-bucket merging
    /// and a duration bonus.
    /// </summary>
    public static List<TempDbHotspotBucket> ScoreTempDbHotspots(
        IReadOnlyList<TempDbHotspotSample> samples,
        IReadOnlyList<TempDbFileGrowthState> nearestFileStates,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int bucketMinutes,
        string focus,
        int padMinutes,
        int dataPressureFreePct,
        int logPressureFreePct,
        int top) =>
        ScoreTempDbHotspotsWithTotal(
            samples, nearestFileStates, windowStartUtc, windowEndUtc,
            bucketMinutes, focus, padMinutes, dataPressureFreePct, logPressureFreePct, top).Buckets;

    /// <summary>
    /// Scores and merges qualifying tempdb hotspot buckets, returning both the top-capped list and the total
    /// number of merged episodes found before applying <paramref name="top"/>.
    /// </summary>
    public static (List<TempDbHotspotBucket> Buckets, int TotalFound) ScoreTempDbHotspotsWithTotal(
        IReadOnlyList<TempDbHotspotSample> samples,
        IReadOnlyList<TempDbFileGrowthState> nearestFileStates,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int bucketMinutes,
        string focus,
        int padMinutes,
        int dataPressureFreePct,
        int logPressureFreePct,
        int top)
    {
        if (samples.Count == 0)
        {
            return ([], 0);
        }

        bool scoreData = focus is "BOTH" or "DATA";
        bool scoreLog = focus is "BOTH" or "LOG";

        var scoringGrowth = JudgeTempDbGrowth(nearestFileStates);
        bool dataGrowthWillFail = scoringGrowth.DataWillFail;
        bool logGrowthWillFail = scoringGrowth.LogWillFail;

        double minLogUsedPctForHoldup = 100.0 - logPressureFreePct;

        /* Group samples into fixed buckets over (windowStartUtc, windowEndUtc]. */
        var grouped = new SortedDictionary<long, List<TempDbHotspotSample>>();
        foreach (var s in samples)
        {
            var idx = BucketIndex(s.CollectionTimeUtc, windowStartUtc, windowEndUtc, bucketMinutes);
            if (!grouped.TryGetValue(idx, out var list))
            {
                list = [];
                grouped[idx] = list;
            }
            list.Add(s);
        }

        /* Score each individual bucket. The previous log size carries across buckets (#10373), so growth over a bucket edge counts
           and a bucket with one sample can show growth against the sample before it. The carry spans a bucket edge but not a
           collection hole longer than two bucket widths: grouped holds only buckets that have samples, so after an outage the first
           sample would otherwise be credited with all the growth during the gap and pass the NOTHING gate with no growth inside
           the bucket. The cut is two widths, not one, because the Low-Impact schedule collects tempdb_stats every 5 minutes, equal
           to the default 5-minute bucket, and jitter puts about half the gaps over one width, which would drop that carry (#10373). */
        double? prevLogTotalMb = null;
        DateTime prevLogSampleUtc = default;
        var maxLogCarryGap = TimeSpan.FromMinutes(2 * bucketMinutes);
        var rawQualifying = new List<(long Index, TempDbHotspotBucket Bucket)>();
        foreach (var (idx, bucketSamples) in grouped)
        {
            var bStart = windowStartUtc.AddMinutes(idx * bucketMinutes);
            var bEnd = bStart.AddMinutes(bucketMinutes);
            if (bEnd > windowEndUtc) bEnd = windowEndUtc;

            double minUnalloc = double.MaxValue;
            double minDataFreePct = 100.0;
            double peakReserved = 0;
            double peakVersion = 0;
            long peakSessions = 0;

            double? peakLogUsedPct = null;
            double? peakLogUsedMb = null;
            double positiveLogGrowthMb = 0;
            bool anyHolder = false;
            bool allNothing = true;
            bool anyNonNothingAboveThreshold = false;
            string? worstWaitDesc = null;

            foreach (var s in bucketSamples.OrderBy(x => x.CollectionTimeUtc))
            {
                if (s.UnallocatedMb < minUnalloc) minUnalloc = s.UnallocatedMb;
                var totalDataMb = s.TotalReservedMb + s.UnallocatedMb;
                var freePct = totalDataMb > 0 ? (s.UnallocatedMb / totalDataMb) * 100.0 : 100.0;
                if (freePct < minDataFreePct) minDataFreePct = freePct;
                if (s.TotalReservedMb > peakReserved) peakReserved = s.TotalReservedMb;
                if (s.VersionStoreReservedMb > peakVersion) peakVersion = s.VersionStoreReservedMb;
                if (s.TotalSessionsUsingTempDb > peakSessions) peakSessions = s.TotalSessionsUsingTempDb;

                if (s.LogUsedPercent is { } lup && (peakLogUsedPct is null || lup > peakLogUsedPct.Value))
                {
                    peakLogUsedPct = lup;
                }
                if (s.LogUsedMb is { } lum && (peakLogUsedMb is null || lum > peakLogUsedMb.Value))
                {
                    peakLogUsedMb = lum;
                }
                if (s.LogTotalMb is { } ltm)
                {
                    if (prevLogTotalMb is { } prev && s.CollectionTimeUtc - prevLogSampleUtc <= maxLogCarryGap && ltm > prev + 0.01)
                    {
                        positiveLogGrowthMb += ltm - prev;
                    }
                    prevLogTotalMb = ltm;
                    prevLogSampleUtc = s.CollectionTimeUtc;
                }

                if (HasCapturedHolder(s))
                {
                    anyHolder = true;
                }

                var isNothing = IsNothingWait(s.LogReuseWaitDesc);
                if (!isNothing)
                {
                    allNothing = false;
                    worstWaitDesc ??= s.LogReuseWaitDesc?.Trim();
                    if ((s.LogUsedPercent ?? 0) >= minLogUsedPctForHoldup)
                    {
                        anyNonNothingAboveThreshold = true;
                    }
                }
            }

            if (minUnalloc == double.MaxValue) minUnalloc = 0;
            double? logGrowthMb = positiveLogGrowthMb > 0.01
                ? Math.Round(positiveLogGrowthMb, 2)
                : null;
            bool logGrew = logGrowthMb is > 0;

            var breakdown = new Dictionary<string, int>(StringComparer.Ordinal);
            int score = 0;

            /* Data file pressure scoring */
            if (scoreData && minDataFreePct < dataPressureFreePct)
            {
                if (dataGrowthWillFail)
                {
                    breakdown["data_growth_will_fail"] = 40;
                    score += 40;
                }

                if (minDataFreePct < 10.0)
                {
                    breakdown["data_free_lt_10pct"] = 30;
                    score += 30;
                }
                else if (minDataFreePct < 25.0)
                {
                    breakdown["data_free_lt_25pct"] = 20;
                    score += 20;
                }
                else
                {
                    breakdown["data_free_lt_threshold"] = 10;
                    score += 10;
                }
            }

            /* #9247 log-reuse gate:
               Ignore log pressure in buckets where log_reuse_wait_desc = 'NOTHING' AND no holder was captured
               AND log_total_mb did not grow inside the bucket.
               Also gate non-holder log_reuse_wait_desc <> 'NOTHING' pressure on log_used_percent >= (100 - log_pressure_free_pct). */
            bool logGatePasses = !(allNothing && !anyHolder && !logGrew);
            bool logHasQualifyingSignal = anyHolder || logGrew || anyNonNothingAboveThreshold;

            if (scoreLog && logGatePasses && logHasQualifyingSignal)
            {
                double? minLogFreePct = peakLogUsedPct.HasValue ? Math.Max(0, 100.0 - peakLogUsedPct.Value) : null;

                if (logGrowthWillFail && (minLogFreePct is null || minLogFreePct.Value < logPressureFreePct || logGrew || anyHolder))
                {
                    breakdown["log_growth_will_fail"] = 40;
                    score += 40;
                }

                if (minLogFreePct is { } lfp && lfp < logPressureFreePct)
                {
                    if (lfp < 10.0)
                    {
                        breakdown["log_free_lt_10pct"] = 30;
                        score += 30;
                    }
                    else if (lfp < 25.0)
                    {
                        breakdown["log_free_lt_25pct"] = 20;
                        score += 20;
                    }
                    else
                    {
                        breakdown["log_free_lt_threshold"] = 10;
                        score += 10;
                    }
                }

                if (anyHolder || anyNonNothingAboveThreshold)
                {
                    breakdown["log_holdup"] = 15;
                    score += 15;
                }

                if (logGrew)
                {
                    breakdown["log_grew"] = 10;
                    score += 10;
                }
            }

            if (score <= 0)
            {
                continue;
            }

            rawQualifying.Add((idx, new TempDbHotspotBucket(
                BucketStartUtc: bStart,
                BucketEndUtc: bEnd,
                PaddedStartUtc: bStart.AddMinutes(-padMinutes),
                PaddedEndUtc: bEnd.AddMinutes(padMinutes),
                SeverityScore: score,
                SeverityBreakdown: breakdown,
                DurationBuckets: 1,
                Samples: bucketSamples.Count,
                MinUnallocatedMb: Math.Round(minUnalloc, 2),
                MinDataFreePct: Math.Round(minDataFreePct, 1),
                PeakTotalReservedMb: Math.Round(peakReserved, 2),
                PeakVersionStoreMb: Math.Round(peakVersion, 2),
                PeakLogUsedPercent: peakLogUsedPct.HasValue ? Math.Round(peakLogUsedPct.Value, 1) : null,
                PeakLogUsedMb: peakLogUsedMb.HasValue ? Math.Round(peakLogUsedMb.Value, 2) : null,
                LogGrowthMb: logGrowthMb,
                PeakSessionsUsingTempDb: peakSessions,
                HasLogHolder: anyHolder,
                LogReuseWaitDesc: worstWaitDesc,
                PeakBucketStartUtc: bStart,
                PeakBucketEndUtc: bEnd)));
        }

        if (rawQualifying.Count == 0)
        {
            return ([], 0);
        }

        /* Merge contiguous qualifying buckets so sustained crunches form one hotspot span and earn a duration bonus,
           capped at MaxMergedEpisodeMinutes so chronic multi-day plateaus split into bounded episodes. */
        var merged = new List<TempDbHotspotBucket>();
        int i = 0;
        while (i < rawQualifying.Count)
        {
            var runStart = i;
            var runEnd = i;
            var runStartTime = rawQualifying[runStart].Bucket.BucketStartUtc;
            while (runEnd + 1 < rawQualifying.Count
                   && rawQualifying[runEnd + 1].Index == rawQualifying[runEnd].Index + 1
                   && (rawQualifying[runEnd + 1].Bucket.BucketEndUtc - runStartTime).TotalMinutes <= MaxMergedEpisodeMinutes)
            {
                runEnd++;
            }

            int durationBuckets = runEnd - runStart + 1;
            var first = rawQualifying[runStart].Bucket;
            var last = rawQualifying[runEnd].Bucket;

            /* Take peak severity breakdown from the highest-scoring bucket in the contiguous span. */
            var peakBucket = rawQualifying[runStart].Bucket;
            int totalSamples = 0;
            double minUnalloc = first.MinUnallocatedMb;
            double minDataFreePct = first.MinDataFreePct;
            double peakReserved = first.PeakTotalReservedMb;
            double peakVersion = first.PeakVersionStoreMb;
            double? peakLogUsedPct = first.PeakLogUsedPercent;
            double? peakLogUsedMb = first.PeakLogUsedMb;
            double totalLogGrowth = 0;
            long peakSessions = first.PeakSessionsUsingTempDb;
            bool anyHolder = false;
            string? waitDesc = null;

            for (int j = runStart; j <= runEnd; j++)
            {
                var b = rawQualifying[j].Bucket;
                if (b.SeverityScore > peakBucket.SeverityScore) peakBucket = b;
                totalSamples += b.Samples;
                if (b.MinUnallocatedMb < minUnalloc) minUnalloc = b.MinUnallocatedMb;
                if (b.MinDataFreePct < minDataFreePct) minDataFreePct = b.MinDataFreePct;
                if (b.PeakTotalReservedMb > peakReserved) peakReserved = b.PeakTotalReservedMb;
                if (b.PeakVersionStoreMb > peakVersion) peakVersion = b.PeakVersionStoreMb;
                if (b.PeakLogUsedPercent is { } lp && (peakLogUsedPct is null || lp > peakLogUsedPct.Value)) peakLogUsedPct = lp;
                if (b.PeakLogUsedMb is { } lm && (peakLogUsedMb is null || lm > peakLogUsedMb.Value)) peakLogUsedMb = lm;
                if (b.LogGrowthMb is { } lg) totalLogGrowth += lg;
                if (b.PeakSessionsUsingTempDb > peakSessions) peakSessions = b.PeakSessionsUsingTempDb;
                if (b.HasLogHolder) anyHolder = true;
                waitDesc ??= b.LogReuseWaitDesc;
            }

            var mergedBreakdown = new Dictionary<string, int>(peakBucket.SeverityBreakdown, StringComparer.Ordinal);
            int durationBonus = Math.Min(30, Math.Min((durationBuckets - 1) * 5, peakBucket.SeverityScore));
            if (durationBonus > 0)
            {
                mergedBreakdown["duration_bonus"] = durationBonus;
            }

            merged.Add(new TempDbHotspotBucket(
                BucketStartUtc: first.BucketStartUtc,
                BucketEndUtc: last.BucketEndUtc,
                PaddedStartUtc: first.BucketStartUtc.AddMinutes(-padMinutes),
                PaddedEndUtc: last.BucketEndUtc.AddMinutes(padMinutes),
                SeverityScore: peakBucket.SeverityScore + durationBonus,
                SeverityBreakdown: mergedBreakdown,
                DurationBuckets: durationBuckets,
                Samples: totalSamples,
                MinUnallocatedMb: Math.Round(minUnalloc, 2),
                MinDataFreePct: Math.Round(minDataFreePct, 1),
                PeakTotalReservedMb: Math.Round(peakReserved, 2),
                PeakVersionStoreMb: Math.Round(peakVersion, 2),
                PeakLogUsedPercent: peakLogUsedPct,
                PeakLogUsedMb: peakLogUsedMb,
                LogGrowthMb: totalLogGrowth > 0 ? Math.Round(totalLogGrowth, 2) : null,
                PeakSessionsUsingTempDb: peakSessions,
                HasLogHolder: anyHolder,
                LogReuseWaitDesc: waitDesc,
                PeakBucketStartUtc: peakBucket.BucketStartUtc,
                PeakBucketEndUtc: peakBucket.BucketEndUtc));

            i = runEnd + 1;
        }

        var ranked = merged
            .OrderByDescending(b => b.SeverityScore)
            .ThenByDescending(b => b.DurationBuckets)
            .ThenByDescending(b => b.BucketStartUtc)
            .ToList();

        return (ranked.Take(top).ToList(), ranked.Count);
    }

    /* ───────────────────────── Envelope builders (<= 32 KB) ───────────────────────── */

    public static string BuildFindHotspotsEnvelope(
        string area,
        string serverDisplayName,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        DateTime? earliestRetainedUtc,
        int bucketMinutes,
        string focus,
        int totalTempDbSnapshots,
        int snapshotsWithLogHolder,
        DateTime? nearestDbSizeStatsUtc,
        IReadOnlyList<TempDbHotspotBucket> buckets,
        JsonObject? embeddedWindowAnalysis = null,
        int budgetBytes = McpResponseBudget.DefaultBytes,
        int? totalHotspotsFound = null,
        bool autoAnalyzeWindowCapped = false,
        double? autoAnalyzeEpisodeMinutes = null)
    {
        bool windowTruncated = earliestRetainedUtc.HasValue && earliestRetainedUtc.Value > windowStartUtc;
        DateTime effectiveStartUtc = windowTruncated ? earliestRetainedUtc!.Value : windowStartUtc;

        double? dbSizeAgeMinutes = nearestDbSizeStatsUtc.HasValue
            ? Math.Round(Math.Abs((windowEndUtc - nearestDbSizeStatsUtc.Value).TotalMinutes), 1)
            : null;

        object[] BuildBucketItems(int count) => buckets.Take(count).Select(b =>
        {
            var paddedSpanMinutes = (b.PaddedEndUtc - b.PaddedStartUtc).TotalMinutes;
            var nextArgs = new JsonObject
            {
                ["area"] = area,
                ["server_name"] = serverDisplayName,
                ["start_utc"] = FormatUtc(b.PaddedStartUtc),
                ["end_utc"] = FormatUtc(b.PaddedEndUtc),
                ["focus"] = focus,
            };
            if (paddedSpanMinutes > AnalyzeTimelineTargetPoints)
            {
                nextArgs["bucket_minutes"] = ChooseCleanBucketMinutes(paddedSpanMinutes);
            }

            return (object)new
            {
                bucket_start_utc = FormatUtc(b.BucketStartUtc),
                bucket_end_utc = FormatUtc(b.BucketEndUtc),
                padded_start_utc = FormatUtc(b.PaddedStartUtc),
                padded_end_utc = FormatUtc(b.PaddedEndUtc),
                severity_score = b.SeverityScore,
                severity_breakdown = b.SeverityBreakdown,
                duration_buckets = b.DurationBuckets,
                samples = b.Samples,
                peak_metrics = new
                {
                    min_unallocated_mb = b.MinUnallocatedMb,
                    min_data_free_pct = b.MinDataFreePct,
                    peak_total_reserved_mb = b.PeakTotalReservedMb,
                    peak_version_store_mb = b.PeakVersionStoreMb,
                    peak_log_used_percent = b.PeakLogUsedPercent,
                    peak_log_used_mb = b.PeakLogUsedMb,
                    log_growth_mb = b.LogGrowthMb,
                    peak_sessions_using_tempdb = b.PeakSessionsUsingTempDb,
                    has_log_holder = b.HasLogHolder,
                    log_reuse_wait_desc = b.LogReuseWaitDesc,
                },
                next_call = new
                {
                    tool = "analyze_window",
                    arguments = nextArgs,
                },
            };
        }).ToArray();

        string Serialize(int bucketCount, JsonNode? analysisNode, bool budgetTrimmed, string? budgetNote)
        {
            var root = new JsonObject
            {
                ["area"] = area,
                ["server_name"] = serverDisplayName,
                ["window_start_utc"] = FormatUtc(windowStartUtc),
                ["window_end_utc"] = FormatUtc(windowEndUtc),
                ["effective_start_utc"] = FormatUtc(effectiveStartUtc),
                ["window_truncated"] = windowTruncated,
                ["bucket_minutes"] = bucketMinutes,
                ["focus"] = focus,
                ["coverage"] = JsonSerializer.SerializeToNode(new
                {
                    tempdb_snapshots = totalTempDbSnapshots,
                    snapshots_with_log_holder = snapshotsWithLogHolder,
                    nearest_database_size_stats_utc = nearestDbSizeStatsUtc.HasValue ? FormatUtc(nearestDbSizeStatsUtc.Value) : null,
                    nearest_database_size_stats_age_minutes = dbSizeAgeMinutes,
                }, McpHelpers.JsonOptions),
                ["hotspots_total"] = totalHotspotsFound ?? buckets.Count,
                ["hotspots_found"] = buckets.Count,
                ["buckets_returned"] = bucketCount,
                ["buckets"] = JsonSerializer.SerializeToNode(BuildBucketItems(bucketCount), McpHelpers.JsonOptions),
            };

            if (analysisNode is not null)
            {
                root["window_analysis"] = analysisNode.DeepClone();
                if (autoAnalyzeWindowCapped)
                {
                    root["auto_analyze_window_capped"] = true;
                    if (autoAnalyzeEpisodeMinutes.HasValue)
                    {
                        root["auto_analyze_episode_minutes"] = Math.Round(autoAnalyzeEpisodeMinutes.Value, 1);
                    }
                }
            }

            if (budgetTrimmed)
            {
                root["budget_trimmed"] = true;
                root["budget_note"] = budgetNote;
            }

            return root.ToJsonString(McpHelpers.JsonOptions);
        }

        /* First try the full payload as-is. */
        var full = Serialize(buckets.Count, embeddedWindowAnalysis, false, null);
        if (Encoding.UTF8.GetByteCount(full) <= budgetBytes)
        {
            return full;
        }

        /* If an embedded window_analysis pushed us over budget, compact its detail arrays progressively. */
        if (embeddedWindowAnalysis is not null)
        {
            var compact = embeddedWindowAnalysis.DeepClone().AsObject();
            string[] trimOrder = ["concurrent_statements", "active_requests", "default_trace_growth_events", "capacity_timeline", "log_holders", "database_size_context"];
            foreach (var key in trimOrder)
            {
                if (compact[key] is JsonArray arr && arr.Count > 0)
                {
                    /* Halve, then empty if still over budget. */
                    while (arr.Count > 0)
                    {
                        if (key == "capacity_timeline")
                        {
                            /* #10373: coarsen the timeline the way analyze_window does (fewer, wider points over the whole window)
                               instead of cutting its newest half off. */
                            ThinTimelineKeepingTheWorsePoint(arr, focus == "LOG");
                        }
                        else
                        {
                            var keep = arr.Count / 2;
                            while (arr.Count > keep)
                            {
                                arr.RemoveAt(arr.Count - 1);
                            }

                            if (compact.ContainsKey(key + "_truncated"))
                            {
                                compact[key + "_truncated"] = true;
                            }
                        }

                        compact["budget_trimmed"] = true;
                        compact["budget_note"] = "Embedded window_analysis trimmed to fit the 32 KB response budget. Call analyze_window with next_call arguments for full detail.";
                        var candidate = Serialize(buckets.Count, compact, true,
                            "Embedded window_analysis detail arrays were trimmed to stay within the 32 KB response budget.");
                        if (Encoding.UTF8.GetByteCount(candidate) <= budgetBytes)
                        {
                            return candidate;
                        }
                    }
                }
            }

            /* Still over budget: drop embedded window_analysis and point to next_call. */
            var withoutEmbedded = Serialize(buckets.Count, null, true,
                "Embedded window_analysis was omitted to stay within the 32 KB response budget. Call analyze_window using buckets[0].next_call.");
            if (Encoding.UTF8.GetByteCount(withoutEmbedded) <= budgetBytes)
            {
                return withoutEmbedded;
            }
        }

        /* Fit buckets using McpResponseBudget.FitPrefix so the reply always stays under budgetBytes. */
        var (kept, json) = McpResponseBudget.FitPrefix(
            buckets.Count,
            n => Serialize(n, null, n < buckets.Count,
                $"Returned {n} of {buckets.Count} hotspot buckets to stay within the {budgetBytes:#,0}-byte response budget."),
            budgetBytes,
            minimum: 1);
        _ = kept;
        return json;
    }

    public static JsonObject BuildAnalyzeWindowTempDbObject(
        string serverDisplayName,
        DateTime startUtc,
        DateTime endUtc,
        int? sessionId,
        string focus,
        int bucketMinutes,
        int top,
        IReadOnlyList<TempDbHotspotSample> tempDbSamples,
        IReadOnlyList<TempDbFileGrowthState> beforeOrStartFiles,
        IReadOnlyList<TempDbFileGrowthState> afterOrEndFiles,
        IReadOnlyList<TempDbPerfmonVersionRate> versionRates,
        IReadOnlyList<TempDbQuerySnapshotRow> collapsedQuerySnapshots,
        IReadOnlyList<TempDbDefaultTraceGrowthEvent> defaultTraceEvents,
        DateTime? earliestTempDbUtc,
        DateTime? earliestQuerySnapshotUtc,
        long tempDbAutoGrowsDropped = 0,
        int budgetBytes = McpResponseBudget.DefaultBytes)
    {
        /* Determine effective_start_utc and window_truncated across tempdb_stats and query_snapshots. */
        bool tempDbTruncated = earliestTempDbUtc.HasValue && earliestTempDbUtc.Value > startUtc;
        bool querySnapshotsTruncated = earliestQuerySnapshotUtc.HasValue && earliestQuerySnapshotUtc.Value > startUtc;
        bool tempDbAfterWindow = earliestTempDbUtc.HasValue && earliestTempDbUtc.Value > endUtc;
        bool querySnapshotsAfterWindow = earliestQuerySnapshotUtc.HasValue && earliestQuerySnapshotUtc.Value > endUtc;

        DateTime? latestRetentionFloor = null;
        if (tempDbTruncated)
        {
            latestRetentionFloor = earliestTempDbUtc!.Value;
        }
        if (querySnapshotsTruncated)
        {
            if (latestRetentionFloor is null || earliestQuerySnapshotUtc!.Value > latestRetentionFloor.Value)
            {
                latestRetentionFloor = earliestQuerySnapshotUtc!.Value;
            }
        }

        bool windowTruncated = latestRetentionFloor.HasValue;
        DateTime effectiveStartUtc = latestRetentionFloor.HasValue
            ? (latestRetentionFloor.Value > endUtc ? endUtc : latestRetentionFloor.Value)
            : startUtc;

        string? truncationNote = null;
        if (tempDbTruncated && querySnapshotsTruncated)
        {
            truncationNote = querySnapshotsAfterWindow
                ? $"tempdb_stats retention starts at {FormatUtc(earliestTempDbUtc!.Value)} (later than requested start_utc {FormatUtc(startUtc)}); no query_snapshots rows exist in this window because query_snapshots retention starts at {FormatUtc(earliestQuerySnapshotUtc!.Value)}, later than end_utc {FormatUtc(endUtc)}."
                : $"tempdb_stats retention starts at {FormatUtc(earliestTempDbUtc!.Value)} and query_snapshots retention starts at {FormatUtc(earliestQuerySnapshotUtc!.Value)}, both later than requested start_utc {FormatUtc(startUtc)}; combined coverage begins at {FormatUtc(effectiveStartUtc)}.";
        }
        else if (querySnapshotsTruncated)
        {
            truncationNote = querySnapshotsAfterWindow
                ? $"No query_snapshots rows exist in this window because query_snapshots retention starts at {FormatUtc(earliestQuerySnapshotUtc!.Value)}, later than requested end_utc {FormatUtc(endUtc)}; active request attribution is unavailable for this window."
                : $"query_snapshots retention starts at {FormatUtc(earliestQuerySnapshotUtc!.Value)}, later than requested start_utc {FormatUtc(startUtc)}; active request attribution is only available from that point forward.";
        }
        else if (tempDbTruncated)
        {
            truncationNote = tempDbAfterWindow
                ? $"No tempdb_stats rows exist in this window because tempdb_stats retention starts at {FormatUtc(earliestTempDbUtc!.Value)}, later than requested end_utc {FormatUtc(endUtc)}."
                : $"tempdb_stats retention starts at {FormatUtc(earliestTempDbUtc!.Value)}, later than requested start_utc {FormatUtc(startUtc)}.";
        }

        /* Enforce query_snapshots row cap loudly (readers query LIMIT MaxCollapsedQuerySnapshotRows + 1). */
        bool querySnapshotsCapped = collapsedQuerySnapshots.Count > MaxCollapsedQuerySnapshotRows;
        IReadOnlyList<TempDbQuerySnapshotRow> effectiveQuerySnapshots = querySnapshotsCapped
            ? collapsedQuerySnapshots.Take(MaxCollapsedQuerySnapshotRows).ToList()
            : collapsedQuerySnapshots;

        /* 1. Global summary (NEVER filtered by session_id). */
        double peakReserved = 0, peakUser = 0, peakInternal = 0, peakVersion = 0;
        double minUnalloc = tempDbSamples.Count > 0 ? double.MaxValue : 0;
        double minDataFreePct = 100.0;
        long peakSessions = 0;
        double? peakLogUsedMb = null, peakLogUsedPct = null;
        double? firstLogTotalMb = null, lastLogTotalMb = null, prevLogTotalMb = null;
        double positiveLogGrowthMb = 0;
        int snapshotsWithHolder = 0;
        var waitDescs = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var s in tempDbSamples.OrderBy(x => x.CollectionTimeUtc))
        {
            if (s.TotalReservedMb > peakReserved) peakReserved = s.TotalReservedMb;
            if (s.UserObjectReservedMb > peakUser) peakUser = s.UserObjectReservedMb;
            if (s.InternalObjectReservedMb > peakInternal) peakInternal = s.InternalObjectReservedMb;
            if (s.VersionStoreReservedMb > peakVersion) peakVersion = s.VersionStoreReservedMb;
            if (s.UnallocatedMb < minUnalloc) minUnalloc = s.UnallocatedMb;

            var totalData = s.TotalReservedMb + s.UnallocatedMb;
            var freePct = totalData > 0 ? (s.UnallocatedMb / totalData) * 100.0 : 100.0;
            if (freePct < minDataFreePct) minDataFreePct = freePct;
            if (s.TotalSessionsUsingTempDb > peakSessions) peakSessions = s.TotalSessionsUsingTempDb;

            if (s.LogUsedMb is { } lum && (peakLogUsedMb is null || lum > peakLogUsedMb.Value)) peakLogUsedMb = lum;
            if (s.LogUsedPercent is { } lup && (peakLogUsedPct is null || lup > peakLogUsedPct.Value)) peakLogUsedPct = lup;
            if (s.LogTotalMb is { } ltm)
            {
                firstLogTotalMb ??= ltm;
                if (prevLogTotalMb is { } prev && ltm > prev + 0.01)
                {
                    positiveLogGrowthMb += ltm - prev;
                }
                prevLogTotalMb = ltm;
                lastLogTotalMb = ltm;
            }
            if (HasCapturedHolder(s)) snapshotsWithHolder++;
            if (!string.IsNullOrWhiteSpace(s.LogReuseWaitDesc)) waitDescs.Add(s.LogReuseWaitDesc.Trim());
        }

        var allBracketFiles = beforeOrStartFiles.Concat(afterOrEndFiles).ToList();
        var newestBracketFiles = afterOrEndFiles.Count > 0 ? afterOrEndFiles : beforeOrStartFiles;
        var beforeGrowth = JudgeTempDbGrowth(beforeOrStartFiles);
        var afterGrowth = JudgeTempDbGrowth(afterOrEndFiles);
        var newestGrowth = afterOrEndFiles.Count > 0 ? afterGrowth : beforeGrowth;
        bool dataGrowthWillFail = newestGrowth.DataWillFail;
        bool logGrowthWillFail = newestGrowth.LogWillFail;

        DateTime? nearestDbSizeUtc = allBracketFiles.Count > 0
            ? allBracketFiles.OrderBy(f => Math.Abs((f.CollectionTimeUtc - endUtc).TotalSeconds)).First().CollectionTimeUtc
            : null;
        double? nearestDbSizeAgeMinutes = nearestDbSizeUtc.HasValue
            ? Math.Round(Math.Abs((endUtc - nearestDbSizeUtc.Value).TotalMinutes), 1)
            : null;

        bool versionStoreElevated = peakVersion >= ElevatedVersionStoreMb
            || (peakReserved > 0 && (peakVersion / peakReserved) >= ElevatedVersionStoreShare);

        /* 2. Global capacity timeline (NEVER filtered by session_id; auto-widens bucket_minutes for long windows). */
        double windowSpanMinutes = Math.Max(0.0, (endUtc - startUtc).TotalMinutes);
        int effectiveBucketMinutes = windowSpanMinutes > 0 && (windowSpanMinutes / bucketMinutes) > AnalyzeTimelineTargetPoints
            ? ChooseCleanBucketMinutes(windowSpanMinutes, bucketMinutes, AnalyzeTimelineTargetPoints)
            : bucketMinutes;

        List<JsonObject> BuildTimeline(int tlBucketMinutes)
        {
            var versionRatesByBucket = new Dictionary<long, (double GenDelta, long GenSeconds, double CleanDelta, long CleanSeconds)>();
            if (versionStoreElevated && versionRates.Count > 0)
            {
                foreach (var r in versionRates)
                {
                    if (DeltaSeriesShaping.BasisFor(r.CounterName, r.CntrType) != DeltaBasis.PerSecond
                        || r.DeltaCntrValue is not { } delta
                        || r.SampleIntervalSeconds is not > 0)
                    {
                        continue;
                    }

                    var idx = BucketIndex(r.CollectionTimeUtc, startUtc, endUtc, tlBucketMinutes);
                    versionRatesByBucket.TryGetValue(idx, out var acc);
                    if (r.CounterName.Contains("Generation", StringComparison.OrdinalIgnoreCase))
                    {
                        acc = (acc.GenDelta + delta, acc.GenSeconds + r.SampleIntervalSeconds.Value, acc.CleanDelta, acc.CleanSeconds);
                    }
                    else if (r.CounterName.Contains("Cleanup", StringComparison.OrdinalIgnoreCase))
                    {
                        acc = (acc.GenDelta, acc.GenSeconds, acc.CleanDelta + delta, acc.CleanSeconds + r.SampleIntervalSeconds.Value);
                    }
                    versionRatesByBucket[idx] = acc;
                }
            }

            return tempDbSamples
                .GroupBy(s => BucketIndex(s.CollectionTimeUtc, startUtc, endUtc, tlBucketMinutes))
                .OrderBy(g => g.Key)
                .Select(g =>
                {
                    var bStart = startUtc.AddMinutes(g.Key * tlBucketMinutes);
                    var list = g.ToList();
                    versionRatesByBucket.TryGetValue(g.Key, out var vr);

                    var pt = new JsonObject
                    {
                        ["bucket_start_utc"] = FormatUtc(bStart),
                        ["samples"] = list.Count,
                        ["user_objects_mb"] = Math.Round(list.Average(x => x.UserObjectReservedMb), 2),
                        ["internal_objects_mb"] = Math.Round(list.Average(x => x.InternalObjectReservedMb), 2),
                        ["version_store_mb"] = Math.Round(list.Average(x => x.VersionStoreReservedMb), 2),
                        ["total_reserved_mb"] = Math.Round(list.Average(x => x.TotalReservedMb), 2),
                        ["peak_total_reserved_mb"] = Math.Round(list.Max(x => x.TotalReservedMb), 2),
                        ["unallocated_mb"] = Math.Round(list.Min(x => x.UnallocatedMb), 2),
                        ["sessions_using_tempdb"] = list.Max(x => x.TotalSessionsUsingTempDb),
                    };

                    var logPcts = list.Where(x => x.LogUsedPercent.HasValue).Select(x => x.LogUsedPercent!.Value).ToList();
                    var logMbs = list.Where(x => x.LogUsedMb.HasValue).Select(x => x.LogUsedMb!.Value).ToList();
                    var logTotals = list.Where(x => x.LogTotalMb.HasValue).Select(x => x.LogTotalMb!.Value).ToList();
                    if (logPcts.Count > 0) pt["peak_log_used_percent"] = Math.Round(logPcts.Max(), 1);
                    if (logMbs.Count > 0) pt["peak_log_used_mb"] = Math.Round(logMbs.Max(), 2);
                    if (logTotals.Count > 0) pt["log_total_mb"] = Math.Round(logTotals.Max(), 2);
                    var nonNothing = list.Select(x => x.LogReuseWaitDesc?.Trim()).FirstOrDefault(w => !IsNothingWait(w));
                    if (nonNothing != null) pt["log_reuse_wait_desc"] = nonNothing;

                    if (versionStoreElevated)
                    {
                        if (vr.GenSeconds > 0) pt["version_generation_kb_per_sec"] = Math.Round(vr.GenDelta / vr.GenSeconds, 1);
                        if (vr.CleanSeconds > 0) pt["version_cleanup_kb_per_sec"] = Math.Round(vr.CleanDelta / vr.CleanSeconds, 1);
                    }

                    return pt;
                })
                .ToList();
        }

        var timeline = BuildTimeline(effectiveBucketMinutes);

        /* 3. Historical log holders (distinct (holder_session_id, holder_begin_time), filtered by session_id if provided). */
        var logHolders = tempDbSamples
            .Where(HasCapturedHolder)
            .Where(s => !sessionId.HasValue || s.HolderSessionId == sessionId.Value)
            .GroupBy(s => (s.HolderSessionId, s.HolderBeginTimeUtc))
            .Select(g =>
            {
                var first = g.OrderBy(x => x.CollectionTimeUtc).First();
                var last = g.OrderBy(x => x.CollectionTimeUtc).Last();
                var peakUsed = g.Where(x => x.HolderLogBytesUsed.HasValue).Select(x => x.HolderLogBytesUsed!.Value).DefaultIfEmpty().Max();
                var hasUsed = g.Any(x => x.HolderLogBytesUsed.HasValue);
                var peakRes = g.Where(x => x.HolderLogBytesReserved.HasValue).Select(x => x.HolderLogBytesReserved!.Value).DefaultIfEmpty().Max();
                var hasRes = g.Any(x => x.HolderLogBytesReserved.HasValue);
                var reasons = g.Select(x => x.LogTruncationHoldupReason?.Trim())
                    .Where(r => !string.IsNullOrEmpty(r) && !string.Equals(r, "NOTHING", StringComparison.OrdinalIgnoreCase))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToArray();

                return new
                {
                    session_id = g.Key.HolderSessionId,
                    begin_time_utc = g.Key.HolderBeginTimeUtc.HasValue ? FormatUtc(g.Key.HolderBeginTimeUtc.Value) : null,
                    login_name = g.Select(x => x.HolderLoginName).FirstOrDefault(x => !string.IsNullOrWhiteSpace(x)),
                    program_name = g.Select(x => x.HolderProgramName).FirstOrDefault(x => !string.IsNullOrWhiteSpace(x)),
                    snapshots = g.Count(),
                    first_seen_utc = FormatUtc(first.CollectionTimeUtc),
                    last_seen_utc = FormatUtc(last.CollectionTimeUtc),
                    peak_log_bytes_used = hasUsed ? (long?)peakUsed : null,
                    peak_log_bytes_reserved = hasRes ? (long?)peakRes : null,
                    holdup_reasons = reasons,
                };
            })
            .OrderByDescending(h => h.peak_log_bytes_used ?? -1)
            .ThenByDescending(h => h.snapshots)
            .Take(top)
            .ToList();

        /* 4. Active requests from already-collapsed per-(collection_time, session_id) query_snapshots. */
        var holderBytesBySession = new Dictionary<int, long>();
        foreach (var h in logHolders)
        {
            if (h.session_id is { } spid)
            {
                var bytes = h.peak_log_bytes_used ?? 0;
                if (!holderBytesBySession.TryGetValue(spid, out var existing) || bytes > existing)
                {
                    holderBytesBySession[spid] = bytes;
                }
            }
        }

        var filteredSnapshots = sessionId.HasValue
            ? effectiveQuerySnapshots.Where(q => q.SessionId == sessionId.Value).ToList()
            : effectiveQuerySnapshots;

        (List<JsonObject> Rows, int Total) BuildActiveRequests(int maxRows, int previewLen)
        {
            var grouped = filteredSnapshots
                .GroupBy(q => (q.SessionId, q.SessionScope))
                .Select(g =>
                {
                    var ordered = (focus == "LOG"
                            ? g.OrderByDescending(x => x.TranLogUsedMb ?? 0).ThenByDescending(x => x.TempDbCurrentMb ?? 0)
                            : g.OrderByDescending(x => x.TempDbCurrentMb ?? 0).ThenByDescending(x => x.TranLogUsedMb ?? 0))
                        .ThenByDescending(x => x.CollectionTimeUtc)
                        .ToList();
                    var peak = ordered[0];
                    var peakTempDbCurrent = g.Max(x => x.TempDbCurrentMb ?? 0);
                    var peakTempDbAlloc = g.Max(x => x.TempDbAllocationsMb ?? 0);
                    var peakTranLog = g.Max(x => x.TranLogUsedMb ?? 0);
                    var isLogHolder = holderBytesBySession.TryGetValue(g.Key.SessionId, out var holderPeakBytes);
                    var queryText = peak.QueryText;

                    return new
                    {
                        SessionId = g.Key.SessionId,
                        IsLogHolder = isLogHolder,
                        HolderPeakBytes = holderPeakBytes,
                        PeakTempDbCurrent = peakTempDbCurrent,
                        PeakTranLog = peakTranLog,
                        Samples = g.Count(),
                        Node = new JsonObject
                        {
                            ["session_id"] = g.Key.SessionId,
                            ["database_name"] = peak.DatabaseName,
                            ["login_name"] = peak.LoginName,
                            ["host_name"] = peak.HostName,
                            ["program_name"] = peak.ProgramName,
                            ["samples"] = g.Count(),
                            ["first_seen_utc"] = FormatUtc(g.Min(x => x.CollectionTimeUtc)),
                            ["last_seen_utc"] = FormatUtc(g.Max(x => x.CollectionTimeUtc)),
                            ["peak_tempdb_current_mb"] = Math.Round(peakTempDbCurrent, 2),
                            ["peak_tempdb_allocations_mb"] = Math.Round(peakTempDbAlloc, 2),
                            ["peak_all_databases_tran_log_used_mb"] = Math.Round(peakTranLog, 2),
                            ["peak_elapsed_ms"] = g.Max(x => x.TotalElapsedTimeMs ?? 0),
                            ["peak_cpu_ms"] = g.Max(x => x.CpuTimeMs ?? 0),
                            ["max_open_transaction_count"] = g.Max(x => x.OpenTransactionCount ?? 0),
                            ["wait_type"] = peak.WaitType,
                            ["blocking_session_id"] = peak.BlockingSessionId,
                            ["query_hash"] = peak.QueryHash,
                            ["query_text"] = McpHelpers.TruncateStatement(queryText, previewLen),
                            ["query_text_truncated"] = queryText != null && queryText.Length > previewLen,
                        },
                    };
                });

            var ranked = focus == "LOG"
                ? grouped.OrderByDescending(x => x.IsLogHolder).ThenByDescending(x => x.HolderPeakBytes).ThenByDescending(x => x.PeakTranLog).ThenByDescending(x => x.PeakTempDbCurrent).ThenByDescending(x => x.Samples)
                : grouped.OrderByDescending(x => x.PeakTempDbCurrent).ThenByDescending(x => x.PeakTranLog).ThenByDescending(x => x.Samples);

            var all = ranked.Select(x => x.Node).ToList();
            return (all.Take(maxRows).ToList(), all.Count);
        }

        /* 5. Concurrent statements grouped by query_hash. */
        (List<JsonObject> Rows, int Total) BuildConcurrentStatements(int maxRows, int previewLen)
        {
            var grouped = filteredSnapshots
                .Where(q => !string.IsNullOrWhiteSpace(q.QueryHash))
                .GroupBy(q => q.QueryHash!, StringComparer.OrdinalIgnoreCase)
                .Select(g =>
                {
                    var peakTempDbCurrent = g.Max(x => x.TempDbCurrentMb ?? 0);
                    var peakSumAtSnapshot = g.GroupBy(x => x.CollectionTimeUtc).Max(sg => sg.Sum(x => x.TempDbCurrentMb ?? 0));
                    var peakTranLog = g.Max(x => x.TranLogUsedMb ?? 0);
                    var sample = g.OrderByDescending(x => x.TempDbCurrentMb ?? 0).First();
                    var queryText = sample.QueryText;

                    return new
                    {
                        PeakSum = peakSumAtSnapshot,
                        PeakTempDbCurrent = peakTempDbCurrent,
                        PeakTranLog = peakTranLog,
                        DistinctSessions = g.Select(x => (x.SessionId, x.SessionScope)).Distinct().Count(),
                        Node = new JsonObject
                        {
                            ["query_hash"] = g.Key,
                            ["database_name"] = sample.DatabaseName,
                            ["distinct_sessions"] = g.Select(x => (x.SessionId, x.SessionScope)).Distinct().Count(),
                            ["samples"] = g.Count(),
                            ["peak_tempdb_current_mb"] = Math.Round(peakTempDbCurrent, 2),
                            ["sum_tempdb_current_mb_at_peak_snapshot"] = Math.Round(peakSumAtSnapshot, 2),
                            ["peak_all_databases_tran_log_used_mb"] = Math.Round(peakTranLog, 2),
                            ["query_text"] = McpHelpers.TruncateStatement(queryText, previewLen),
                            ["query_text_truncated"] = queryText != null && queryText.Length > previewLen,
                        },
                    };
                });

            var ranked = focus == "LOG"
                ? grouped.OrderByDescending(x => x.PeakTranLog).ThenByDescending(x => x.PeakSum)
                : grouped.OrderByDescending(x => x.PeakSum).ThenByDescending(x => x.PeakTempDbCurrent);

            var all = ranked.Select(x => x.Node).ToList();
            return (all.Take(maxRows).ToList(), all.Count);
        }

        /* 6. Bracketing database_size_stats context for tempdb. */
        static JsonObject MapFileState(TempDbFileGrowthState f, TempDbGrowthJudgement growth) => new()
        {
            ["collection_time_utc"] = FormatUtc(f.CollectionTimeUtc),
            ["file_name"] = f.FileName,
            ["file_type_desc"] = f.FileTypeDesc,
            ["total_size_mb"] = f.TotalSizeMb.HasValue ? Math.Round(f.TotalSizeMb.Value, 2) : null,
            ["used_size_mb"] = f.UsedSizeMb.HasValue ? Math.Round(f.UsedSizeMb.Value, 2) : null,
            ["auto_growth_mb"] = f.AutoGrowthMb.HasValue ? Math.Round(f.AutoGrowthMb.Value, 2) : null,
            ["is_percent_growth"] = f.IsPercentGrowth,
            ["growth_pct"] = f.GrowthPct,
            ["max_size_mb"] = f.MaxSizeMb.HasValue ? Math.Round(f.MaxSizeMb.Value, 2) : null,
            ["volume_mount_point"] = f.VolumeMountPoint,
            ["volume_free_mb"] = f.VolumeFreeMb.HasValue ? Math.Round(f.VolumeFreeMb.Value, 2) : null,
            ["growth_will_fail"] = growth.FilesWillFail.Contains(f.FileName),
        };

        var dbSizeContext = new JsonArray();
        foreach (var f in beforeOrStartFiles)
        {
            var fileObj = MapFileState(f, beforeGrowth);
            fileObj["bracket"] = "before_or_start";
            dbSizeContext.Add(fileObj);
        }
        foreach (var f in afterOrEndFiles)
        {
            var fileObj = MapFileState(f, afterGrowth);
            fileObj["bracket"] = "after_or_end";
            dbSizeContext.Add(fileObj);
        }

        JsonArray BuildCondensedDbSizeContext(int maxEntries)
        {
            var condensed = new JsonArray();
            if (maxEntries <= 0)
            {
                return condensed;
            }

            string bracketLabel = afterOrEndFiles.Count > 0 ? "after_or_end" : "before_or_start";
            var prioritized = newestBracketFiles
                .Where(f => string.Equals(f.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase) || newestGrowth.FilesWillFail.Contains(f.FileName))
                .OrderByDescending(f => string.Equals(f.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase))
                .ThenByDescending(f => newestGrowth.FilesWillFail.Contains(f.FileName))
                .ThenBy(f => f.FileName, StringComparer.OrdinalIgnoreCase)
                .Take(maxEntries);

            foreach (var f in prioritized)
            {
                var fileObj = MapFileState(f, newestGrowth);
                fileObj["bracket"] = bracketLabel;
                condensed.Add(fileObj);
            }

            return condensed;
        }

        /* 7. Global default_trace_events for tempdb (never filtered by session_id). */
        var traceEvents = defaultTraceEvents
            .Take(top)
            .Select(e => new JsonObject
            {
                ["event_time_utc"] = e.EventTimeUtc.HasValue ? FormatUtc(e.EventTimeUtc.Value) : null,
                ["event_name"] = e.EventName,
                ["filename"] = e.Filename,
                ["duration_ms"] = e.DurationUs.HasValue ? Math.Round(e.DurationUs.Value / 1000.0, 1) : null,
                ["integer_data"] = e.IntegerData,
                ["login_name"] = e.LoginName,
                ["application_name"] = e.ApplicationName,
                ["spid"] = e.Spid,
            })
            .ToList();

        double? logGrewMb = positiveLogGrowthMb > 0.01
            ? Math.Round(positiveLogGrowthMb, 2)
            : (firstLogTotalMb.HasValue && lastLogTotalMb.HasValue ? 0.0 : null);

        JsonObject Assemble(
            int reqCount,
            int stmtCount,
            List<JsonObject> currentTimeline,
            int currentBucketMinutes,
            int traceCount,
            int holderCount,
            int previewLen,
            JsonArray currentDbSizeContext,
            bool dbSizeCondensed,
            bool trimmed,
            string? note)
        {
            var summaryObj = new JsonObject
            {
                ["peak_total_reserved_mb"] = tempDbSamples.Count > 0 ? Math.Round(peakReserved, 2) : null,
                ["min_unallocated_mb"] = tempDbSamples.Count > 0 ? Math.Round(minUnalloc, 2) : null,
                ["min_data_free_pct"] = tempDbSamples.Count > 0 ? Math.Round(minDataFreePct, 1) : null,
                ["peak_user_objects_mb"] = tempDbSamples.Count > 0 ? Math.Round(peakUser, 2) : null,
                ["peak_internal_objects_mb"] = tempDbSamples.Count > 0 ? Math.Round(peakInternal, 2) : null,
                ["peak_version_store_mb"] = tempDbSamples.Count > 0 ? Math.Round(peakVersion, 2) : null,
                ["peak_sessions_using_tempdb"] = tempDbSamples.Count > 0 ? peakSessions : (long?)null,
                ["peak_log_used_mb"] = peakLogUsedMb.HasValue ? Math.Round(peakLogUsedMb.Value, 2) : null,
                ["peak_log_used_percent"] = peakLogUsedPct.HasValue ? Math.Round(peakLogUsedPct.Value, 1) : null,
                ["log_total_mb_start"] = firstLogTotalMb.HasValue ? Math.Round(firstLogTotalMb.Value, 2) : null,
                ["log_total_mb_end"] = lastLogTotalMb.HasValue ? Math.Round(lastLogTotalMb.Value, 2) : null,
                ["log_grew_mb"] = logGrewMb,
                ["log_reuse_wait_descs"] = JsonSerializer.SerializeToNode(waitDescs.OrderBy(x => x, StringComparer.Ordinal).ToArray(), McpHelpers.JsonOptions),
                /* #10373: a flag answers null, not false, when its input is missing: no file snapshot for the growth flags, no tempdb sample for the version store. */
                ["data_growth_will_fail"] = newestBracketFiles.Count > 0 ? dataGrowthWillFail : (bool?)null,
                ["log_growth_will_fail"] = newestBracketFiles.Count > 0 ? logGrowthWillFail : (bool?)null,
                ["version_store_elevated"] = tempDbSamples.Count > 0 ? versionStoreElevated : (bool?)null,
            };

            if (tempDbSamples.Count == 0)
            {
                /* #10373: the shared status word, not a private one. The server has other data in this window (query snapshots or trace
                   events) but no tempdb_stats sample, so tempdb data it could hold is not retrievable now. The engine and precondition
                   checks that pick not_collected or precondition for a window with no data at all run in the tools, not here. */
                summaryObj["data_status"] = "unavailable";
                summaryObj["data_status_message"] = "No tempdb_stats samples in this window, so the tempdb capacity, log and version store fields are not available. Check collection health for tempdb_stats.";
            }

            if (sessionId.HasValue)
            {
                summaryObj["session_filter_note"] = $"summary and capacity_timeline reflect server-wide tempdb capacity; log_holders, active_requests, and concurrent_statements are filtered to session_id {sessionId.Value}.";
            }

            /* #13742: how many sessions and statements the rows read hold. When the read hit its own row cap there can be more, so truncated is true
               then too and query_snapshots_truncated_note says the totals are of the rows read. */
            var (requests, requestsTotal) = BuildActiveRequests(reqCount, previewLen);
            var (statements, statementsTotal) = BuildConcurrentStatements(stmtCount, previewLen);

            var root = new JsonObject
            {
                ["area"] = AreaTempDb,
                ["server_name"] = serverDisplayName,
                ["start_utc"] = FormatUtc(startUtc),
                ["end_utc"] = FormatUtc(endUtc),
                ["effective_start_utc"] = FormatUtc(effectiveStartUtc),
                ["window_truncated"] = windowTruncated,
                ["session_id"] = sessionId,
                ["focus"] = focus,
                ["bucket_minutes"] = currentBucketMinutes,
                ["summary"] = summaryObj,
                ["coverage"] = JsonSerializer.SerializeToNode(new
                {
                    tempdb_snapshots = tempDbSamples.Count,
                    snapshots_with_log_holder = snapshotsWithHolder,
                    query_snapshots_in_window = effectiveQuerySnapshots.Count,
                    query_snapshots_truncated = querySnapshotsCapped,
                    default_trace_growth_events = defaultTraceEvents.Count,
                    /* #10520: the collector stores at most 50 sub-second tempdb auto-grows per cycle, so the stored count above reads a
                       grow storm as fewer grows than happened. The count comes from the callers. The note is this payload's own wording,
                       not TempDbAutoGrowsDropped.Note, which names get_default_trace_events' keys (tempdb_autogrows_dropped, by_event). */
                    default_trace_growth_events_dropped = tempDbAutoGrowsDropped,
                    default_trace_growth_events_note = tempDbAutoGrowsDropped > 0 ? DefaultTraceGrowthEventsDroppedNote : null,
                    nearest_database_size_stats_utc = nearestDbSizeUtc.HasValue ? FormatUtc(nearestDbSizeUtc.Value) : null,
                    nearest_database_size_stats_age_minutes = nearestDbSizeAgeMinutes,
                    query_snapshots_effective_start_utc = earliestQuerySnapshotUtc.HasValue ? FormatUtc(earliestQuerySnapshotUtc.Value) : null,
                }, McpHelpers.JsonOptions),
                ["tran_log_used_mb_note"] = "peak_all_databases_tran_log_used_mb reflects sys.dm_tran_database_transactions across ALL databases on the instance, not tempdb alone.",
                ["default_trace_scope_note"] = "default_trace_growth_events are server-wide tempdb file events and are not attributed to individual sessions.",
                ["capacity_timeline"] = new JsonArray(currentTimeline.Select(n => n.DeepClone()).ToArray()),
                ["log_holders"] = JsonSerializer.SerializeToNode(logHolders.Take(holderCount).ToList(), McpHelpers.JsonOptions),
                ["active_requests_total"] = requestsTotal,
                ["active_requests_truncated"] = requests.Count < requestsTotal || querySnapshotsCapped,
                ["active_requests"] = new JsonArray(requests.Select(n => (JsonNode)n).ToArray()),
                ["concurrent_statements_total"] = statementsTotal,
                ["concurrent_statements_truncated"] = statements.Count < statementsTotal || querySnapshotsCapped,
                ["concurrent_statements"] = new JsonArray(statements.Select(n => (JsonNode)n).ToArray()),
                ["database_size_context"] = currentDbSizeContext.DeepClone(),
                ["default_trace_growth_events"] = new JsonArray(traceEvents.Take(traceCount).Select(n => n.DeepClone()).ToArray()),
            };

            if (dbSizeCondensed)
            {
                root["database_size_context_summary"] = new JsonObject
                {
                    ["condensed_for_budget"] = true,
                    ["total_file_entries"] = dbSizeContext.Count,
                    ["before_or_start_files"] = beforeOrStartFiles.Count,
                    ["after_or_end_files"] = afterOrEndFiles.Count,
                    ["files_with_growth_will_fail"] = newestBracketFiles.Count(f => newestGrowth.FilesWillFail.Contains(f.FileName)),
                };
            }

            if (querySnapshotsCapped)
            {
                root["query_snapshots_truncated_note"] =
                    $"query_snapshots attribution hit the {MaxCollapsedQuerySnapshotRows.ToString("N0", CultureInfo.InvariantCulture)}-row cap; the snapshots with the least tempdb use in this window were omitted, so the peak snapshots are kept but the sample counts and first_seen_utc and last_seen_utc of lighter sessions can be short. The lightest snapshot kept at the cut can be missing sessions, so its concurrent count can read low. active_requests_total and concurrent_statements_total count the rows read, so they can read low too. Narrow start_utc..end_utc for complete attribution.";
            }

            if (truncationNote != null)
            {
                root["truncation_note"] = truncationNote;
            }

            if (trimmed)
            {
                root["budget_trimmed"] = true;
                root["budget_note"] = note;
            }

            return root;
        }

        /* Enforce 32 KB response budget progressively (coarsen timeline buckets instead of dropping newest points). */
        int reqCap = top;
        int stmtCap = top;
        int trCap = traceEvents.Count;
        int holderCap = logHolders.Count;
        int preview = DefaultQueryTextPreviewLength;
        JsonArray activeDbSizeContext = dbSizeContext;
        bool dbSizeCondensed = false;
        int currentBucketMinutes = effectiveBucketMinutes;
        var currentTimeline = timeline;

        static int ByteCount(JsonObject node) => Encoding.UTF8.GetByteCount(node.ToJsonString(McpHelpers.JsonOptions));

        var obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, false, null);
        if (ByteCount(obj) <= budgetBytes)
        {
            return obj;
        }

        /* Step 1: tighten statement text preview length. */
        preview = CompactQueryTextPreviewLength;
        obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Statement previews were shortened to fit the 32 KB response budget.");
        if (ByteCount(obj) <= budgetBytes)
        {
            return obj;
        }

        /* Step 2: coarsen timeline buckets (preserving full window coverage including newest end) before trimming attribution arrays. */
        while (currentTimeline.Count > 16 && ByteCount(obj) > budgetBytes)
        {
            int nextBucket = NextCoarserBucketMinutes(currentBucketMinutes, windowSpanMinutes);
            if (nextBucket == currentBucketMinutes)
            {
                break;
            }

            currentBucketMinutes = nextBucket;
            currentTimeline = BuildTimeline(currentBucketMinutes);
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Timeline buckets were coarsened to fit the 32 KB response budget.");
        }

        /* Step 2b: when a multi-file tempdb emits a large database_size_context (> 16 bracket entries),
           condense it to log + growth_will_fail files + summary BEFORE crushing attribution arrays. */
        if (ByteCount(obj) > budgetBytes && dbSizeContext.Count > 16)
        {
            dbSizeCondensed = true;
            activeDbSizeContext = BuildCondensedDbSizeContext(8);
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "database_size_context was condensed to fit the 32 KB response budget.");
        }

        /* Step 3: trim concurrent_statements, active_requests, log_holders, then trace events. */
        while (stmtCap > 1 && ByteCount(obj) > budgetBytes)
        {
            stmtCap /= 2;
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed to fit the 32 KB response budget.");
        }
        while (reqCap > 1 && ByteCount(obj) > budgetBytes)
        {
            reqCap /= 2;
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed to fit the 32 KB response budget.");
        }
        while (holderCap > 1 && ByteCount(obj) > budgetBytes)
        {
            holderCap /= 2;
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed to fit the 32 KB response budget.");
        }
        while (trCap > 0 && ByteCount(obj) > budgetBytes)
        {
            trCap /= 2;
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed to fit the 32 KB response budget.");
        }

        /* Step 4: condense database_size_context to log file + growth_will_fail files + file count summary. */
        if (ByteCount(obj) > budgetBytes && dbSizeContext.Count > 0)
        {
            dbSizeCondensed = true;
            int dbCap = 8;
            while (ByteCount(obj) > budgetBytes)
            {
                activeDbSizeContext = BuildCondensedDbSizeContext(dbCap);
                obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays and database_size_context were condensed to fit the 32 KB response budget.");
                if (dbCap == 0)
                {
                    break;
                }
                dbCap = dbCap > 1 ? dbCap / 2 : 0;
            }
        }

        /* Step 5: coarsen timeline further (down to a single full-window bucket, never dropping the newest end). */
        while (currentTimeline.Count > 1 && ByteCount(obj) > budgetBytes)
        {
            int nextBucket = NextCoarserBucketMinutes(currentBucketMinutes, windowSpanMinutes);
            if (nextBucket == currentBucketMinutes)
            {
                break;
            }

            currentBucketMinutes = nextBucket;
            currentTimeline = BuildTimeline(currentBucketMinutes);
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed and timeline buckets were coarsened to fit the 32 KB response budget.");
        }

        /* Step 6: last-resort zeroing of attribution arrays to uphold the hard 32 KB response budget. */
        if (ByteCount(obj) > budgetBytes && (stmtCap > 0 || reqCap > 0 || holderCap > 0))
        {
            stmtCap = 0;
            reqCap = 0;
            holderCap = 0;
            obj = Assemble(reqCap, stmtCap, currentTimeline, currentBucketMinutes, trCap, holderCap, preview, activeDbSizeContext, dbSizeCondensed, true, "Detail arrays were trimmed to fit the 32 KB response budget.");
        }

        return obj;
    }
}
