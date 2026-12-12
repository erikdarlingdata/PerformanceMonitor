using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Provides time-bucketed baselines (hour-of-day x day-of-week) computed from
/// 30-day rolling history in DuckDB. Replaces the flat 24-hour lookback used
/// by the previous anomaly detection implementation.
///
/// Each baseline bucket contains mean, stddev, and sample count for a metric
/// at a specific (hour, day-of-week) combination. When a bucket has insufficient
/// samples, the provider collapses to less-specific tiers:
///   Full (hour+dow) -> Hour-only -> Flat (global mean/stddev)
///
/// Baselines are cached in memory with a 1-hour TTL to avoid redundant
/// recomputation during rapid re-analysis. Since #3941 the cache has a second tier
/// per store (<see cref="BaselineCache"/>) that the scheduler's per-pass services,
/// the MCP host, the Recommendations tab and the overview lanes share, and the
/// window ends on the analysis HOUR the cache keys on, so a shared entry is the
/// answer a fresh compute would give.
///
/// <para>
/// <b>The bucket key is the TARGET's local hour-of-week, not UTC (#3653 item 12, Q6).</b> <c>collection_time</c>
/// is this host's <c>DateTime.UtcNow</c>, and keying <c>EXTRACT(HOUR/DOW FROM collection_time)</c> on it pooled two
/// local hours into one bucket across a DST change — the "Tue 22:00" a finding named was 17:00 on the server in
/// winter and 18:00 in summer. Three more parameters follow the window bounds: <c>$4</c> the offset transition
/// inside the window (the window end when there is none), <c>$5</c>/<c>$6</c> the offset minutes before/after it,
/// resolved ONCE per compute by <see cref="BaselineLocalClock"/> from the newest <c>v_server_properties</c> row's
/// <c>time_zone_id</c> (preferred — it knows WHEN the offset changed) or <c>utc_offset_minutes</c> (a fixed shift),
/// and 0/0 — the old UTC keying — when the server has no row. <see cref="RobustTierScaffold"/> and the two
/// event-family arms extract from <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, and
/// <see cref="GetBaselineAsync"/> looks the analysis time up through the SAME three numbers
/// (<see cref="LocalClockWindow.LocalKey"/>), cached beside the buckets. Nothing keyed is stored, so the
/// re-bucketing the ruling asks for is simply the next compute after the cache expires. DuckDB does not reject a
/// statement that ignores <c>$4..$6</c> (measured on 1.5.5), so an arm that bypassed the scaffold would key on UTC
/// silently — <c>LocalClockBucketKeyTests</c>' local-clock census is what forbids it. Darling's
/// <c>PgBaselineProvider</c> carries the twin of this paragraph over the store table.
/// </para>
/// </summary>
public class BaselineProvider
{
    private readonly DuckDbInitializer _duckDb;

    /// <summary>Cache TTL — baselines are recomputed after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    private readonly ConcurrentDictionary<string, CachedBaseline> _cache = new();

    /* Information, not Warning: "this host cannot resolve that zone id" is a statement about the host's
       configuration, made once per zone per process by the resolver itself — see BaselineLocalClock. */
    private readonly BaselineLocalClock _localClock = new(message => AppLogger.Info("Baselines", message));

    /* #3941: the store's shared tier (see BaselineCache for the invalidation rule), or null for a private cache. */
    private readonly BaselineCache? _shared;

    /// <param name="duckDb">The store.</param>
    /// <param name="sharedCache">#3941: the store's <see cref="BaselineCache"/> (<see cref="BaselineCache.For"/>),
    /// consulted on a miss in this provider's own cache and handed every successful compute. Null (every caller before
    /// #3941, and every test) keeps a private cache and nothing else.</param>
    public BaselineProvider(DuckDbInitializer duckDb, BaselineCache? sharedCache = null)
    {
        _duckDb = duckDb;
        _shared = sharedCache;
    }

    /// <summary>
    /// Gets the baseline for a specific metric, server, and time bucket.
    /// Returns the most specific bucket available, collapsing as needed.
    /// </summary>
    public async Task<BaselineBucket> GetBaselineAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken = default)
    {
        var cached = await GetOrComputeBaselinesAsync(serverId, metricName, analysisTime, cancellationToken);
        var baselines = cached.Buckets;
        if (baselines == null || baselines.Count == 0)
            return BaselineBucket.Empty;

        /* #3653 Q6: the lookup key is the analysis time on the TARGET's clock, through the same three numbers
           the SQL keyed the buckets with (cached beside them, so a cache hit and its lookup agree even if the
           server's stored clock changed since) — Sunday=0 matches EXTRACT(DOW). */
        var (hourOfDay, dayOfWeek) = cached.Clock.LocalKey(analysisTime);

        return BaselineMath.SelectBucket(baselines, hourOfDay, dayOfWeek);
    }

    /// <summary>#7644: one local hour of a window and the bucket that hour's local hour-of-week key picks. <c>FromUtc</c> is the start of
    /// the local hour (before the window start for the first step), <c>ToUtc</c> its end. Darling's PgBaselineProvider.BaselineStep, twinned.</summary>
    public sealed record BaselineStep(DateTime FromUtc, DateTime ToUtc, BaselineBucket Bucket);

    /// <summary>
    /// #7644: the band the Overview lanes draw, one step per local hour the window crosses, from the same cached entry
    /// <see cref="GetBaselineAsync"/> reads at <paramref name="computeTime"/>. Steps include hours whose bucket is empty: the caller
    /// decides which are usable. Darling's PgBaselineProvider.GetBaselineStepsSharedAsync, twinned.
    /// </summary>
    public async Task<IReadOnlyList<BaselineStep>> GetBaselineStepsAsync(
        int serverId, string metricName, DateTime windowStartUtc, DateTime windowEndUtc, DateTime computeTime, CancellationToken cancellationToken = default)
    {
        var entry = await GetOrComputeBaselinesAsync(serverId, metricName, computeTime, cancellationToken);
        return StepsFor(entry, windowStartUtc, windowEndUtc, _localClock);
    }

    /// <summary>The local-hour walk of <see cref="GetBaselineStepsAsync"/>. Hours are the zone's: the walk goes through
    /// <see cref="LocalClockWindow.ToLocal"/>, so a +5:30 zone steps at :30 UTC, and a step ends where the clock's offset changes.
    /// The clock is re-resolved over the window being drawn from the entry's own zone id and offset, as <see cref="GetBucketMapAsync"/>
    /// does (#7644), never the entry's <see cref="CachedBaseline.Clock"/>: that one covers the compute window, the 30 days before
    /// the compute time, so a custom range older than that would walk on a fixed offset and cut every step after a daylight-saving
    /// change an hour off.</summary>
    internal static List<BaselineStep> StepsFor(CachedBaseline entry, DateTime windowStartUtc, DateTime windowEndUtc, BaselineLocalClock localClock)
    {
        var steps = new List<BaselineStep>();
        if (entry.Buckets is null || entry.Buckets.Count == 0 || windowEndUtc <= windowStartUtc)
            return steps;

        var clock = localClock.Resolve(entry.TimeZoneId, entry.UtcOffsetMinutes, windowStartUtc, windowEndUtc);
        var t = windowStartUtc;
        while (t < windowEndUtc)
        {
            var local = clock.ToLocal(t);
            var intoHour = TimeSpan.FromTicks(local.Ticks % TimeSpan.TicksPerHour);
            var next = t + (TimeSpan.FromHours(1) - intoHour);
            var transition = DateTime.SpecifyKind(clock.TransitionAtUtc, t.Kind);
            if (clock.HasTransition && t < transition && transition < next)
                next = transition;
            var from = steps.Count == 0 ? t - intoHour : t;
            var (hourOfDay, dayOfWeek) = clock.LocalKey(t);
            steps.Add(new BaselineStep(from, next, BaselineMath.SelectBucket(entry.Buckets, hourOfDay, dayOfWeek)));
            t = next;
        }

        return steps;
    }

    /// <summary>
    /// #3653 A8 option B (lane L1b): the per-hour bucket map for a tiled window
    /// <c>[<paramref name="windowStart"/>, <paramref name="windowEnd"/>]</c>, plus a clock re-resolved over that
    /// window rather than the cached 30-day baseline window (design §1's Darling twin — Darling's
    /// <c>PgBaselineProvider.GetBucketMapAsync</c> is not referenced from Lite, so this method mirrors it rather
    /// than sharing code with it).
    ///
    /// <para>It calls <see cref="GetOrComputeBaselinesAsync"/> with <paramref name="windowStart"/> as the analysis
    /// time — the SAME instant <see cref="GetBaselineAsync"/> is called with for the same pass, so this is the
    /// SAME cache key and costs no second compute. The raw <c>(UtcOffsetMinutes, TimeZoneId)</c> the compute read
    /// (<see cref="ReadServerClockAsync"/>) rides on the cached entry for exactly this: re-resolving in memory,
    /// never re-reading the store.</para>
    ///
    /// <para>A failed compute (<c>Buckets</c> null) returns <see cref="BaselineBucketMap.Empty"/>, never throws —
    /// the tile gate then skips every tile and the caller falls back to <c>EvaluateZScore</c>.</para>
    /// </summary>
    public async Task<BaselineBucketMap> GetBucketMapAsync(
        int serverId, string metricName, DateTime windowStart, DateTime windowEnd, CancellationToken cancellationToken = default)
    {
        var entry = await GetOrComputeBaselinesAsync(serverId, metricName, windowStart, cancellationToken);
        if (entry.Buckets is null || entry.Buckets.Count == 0)
        {
            return BaselineBucketMap.Empty(windowEnd);
        }

        var windowClock = _localClock.Resolve(entry.TimeZoneId, entry.UtcOffsetMinutes, windowStart, windowEnd);
        return new BaselineBucketMap(entry.Buckets, windowClock);
    }

    /// <summary>Forces cache eviction for a server — used during testing. Both tiers (#3941): a shared entry left
    /// behind would answer the very next lookup and defeat the eviction.</summary>
    public void InvalidateCache(int serverId)
    {
        var keysToRemove = _cache.Keys.Where(k => k.StartsWith($"{serverId}:", StringComparison.Ordinal)).ToList();
        foreach (var key in keysToRemove)
            _cache.TryRemove(key, out _);
        _shared?.Invalidate(serverId);
    }

    /// <summary>Forces full cache clear — used during testing. Both tiers (#3941).</summary>
    public void ClearCache()
    {
        _cache.Clear();
        _shared?.Clear();
    }

    /// <summary>The analysis hour: the cache key's time AND, since #3941, the end of the compute's window
    /// (<see cref="ComputeBaselinesAsync"/>), so the key names the rows its entry was computed from.</summary>
    internal static DateTime RoundedHour(DateTime analysisTime)
        => new(analysisTime.Year, analysisTime.Month, analysisTime.Day, analysisTime.Hour, 0, 0);

    /// <summary>Midnight UTC of <paramref name="analysisTime"/>'s day (#4248) — Darling's PgBaselineProvider.RoundedDay,
    /// twinned. The key time and window end for an arm that reads a RAW table at full grain over the 30-day window
    /// (<see cref="IsDailyCacheMetric"/>), playing <see cref="RoundedHour"/>'s role at day grain instead of hour grain.</summary>
    internal static DateTime RoundedDay(DateTime analysisTime)
        => new(analysisTime.Year, analysisTime.Month, analysisTime.Day, 0, 0, 0);

    /// <summary>#4248, widened by #4731: the six arms that read a RAW table at full grain over the 30-day window —
    /// the <c>clean</c> CTE of Cpu, IoLatency, IoLatencyChart and IoWriteLatency (<c>v_cpu_utilization_stats</c>, <c>v_file_io_stats</c> three times, #6696, #7644) and the
    /// <c>logged</c> CTE of Blocking and Deadlock (<see cref="EventBaselineSql"/>, over <c>v_collection_log</c>) —
    /// rather than an already-aggregated one. Darling's PgBaselineProvider.IsDailyCacheMetric, twinned, so the two
    /// products flag the same anomalies off the same cache grain. See that method's remarks for why these four and
    /// not the other seven RobustTierScaffold arms.</summary>
    internal static bool IsDailyCacheMetric(string metricName)
        => metricName is MetricNames.Cpu or MetricNames.IoLatency or MetricNames.IoLatencyChart or MetricNames.IoWriteLatency or MetricNames.Blocking or MetricNames.BlockingSnapshot or MetricNames.Deadlock;

    /// <summary>The cache key's time AND the compute's window end (#3941, restated for #4248): the day for a
    /// raw-table arm (<see cref="IsDailyCacheMetric"/>), the hour for every other one — the one seam both read so
    /// they can never diverge.</summary>
    internal static DateTime RoundedKeyTime(string metricName, DateTime analysisTime)
        => IsDailyCacheMetric(metricName) ? RoundedDay(analysisTime) : RoundedHour(analysisTime);

    /// <summary>#4248: is <paramref name="entry"/> still good to return? Darling's PgBaselineProvider.IsFresh,
    /// twinned — see its remarks for why <see cref="CachedBaseline.FreshUntilUtc"/> is a 24-hour backstop and not
    /// itself the day boundary.</summary>
    internal static bool IsFresh(CachedBaseline entry, DateTime nowUtc)
        => entry.FreshUntilUtc is DateTime freshUntil
            ? nowUtc < freshUntil
            : (nowUtc - entry.RealTime) < CacheTtl;

    private async Task<CachedBaseline> GetOrComputeBaselinesAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken)
    {
        var cacheKey = $"{serverId}:{metricName}";
        var roundedHour = RoundedKeyTime(metricName, analysisTime);

        /* #3941, Darling's PgBaselineProvider.TryGetFresh twinned: a local SUCCESS; then the store's shared tier (copied
           in, so the rest of this provider's life is a local hit); then a local FAILURE — "no baseline this pass", as
           before. A shared success beats a local failure because it is the answer the failed compute was after. */
        var local = _cache.TryGetValue(cacheKey, out var cached) &&
                    cached.ComputedAt == roundedHour &&
                    IsFresh(cached, DateTime.UtcNow);
        if (local && cached!.Buckets is not null)
        {
            return cached;
        }

        if (_shared is not null && _shared.TryGet(serverId, cacheKey, roundedHour, out var shared))
        {
            _cache[cacheKey] = shared;
            return shared;
        }

        if (local)
        {
            return cached!;
        }

        var computeStarted = Stopwatch.GetTimestamp();
        var (buckets, clock, utcOffsetMinutes, timeZoneId, siblingMetric, siblingBuckets) =
            await ComputeBaselinesAsync(serverId, metricName, analysisTime, cancellationToken);
        /* #11246: a cold baseline is the largest single read of an anomaly pass, and the pass's per-detector line cannot say which of
           its reads that was. One Debug line per compute names the metric and how long it took. */
        AppLogger.Debug("BaselineProvider",
            $"Baseline {metricName} computed in {(long)Stopwatch.GetElapsedTime(computeStarted).TotalMilliseconds} ms (server {serverId})");

        var realTime = DateTime.UtcNow;
        var entry = new CachedBaseline
        {
            ComputedAt = roundedHour,
            RealTime = realTime,
            Buckets = buckets,
            FreshUntilUtc = buckets is not null && IsDailyCacheMetric(metricName) ? realTime.AddDays(1) : null,
            Clock = clock,
            UtcOffsetMinutes = utcOffsetMinutes,
            TimeZoneId = timeZoneId
        };
        _cache[cacheKey] = entry;

        /* Only a SUCCESS is shared: a failed compute (null buckets) is this caller's "no baseline this pass". */
        if (buckets is not null)
        {
            _shared?.Put(serverId, cacheKey, entry);
        }

        /* #11246: the I/O read and write baselines come out of one scan, so the metric the scan also answered is cached now, as a
           compute of its own would have cached it, and its own lookup finds it. */
        if (siblingMetric is not null && siblingBuckets is not null)
        {
            var siblingKey = $"{serverId}:{siblingMetric}";
            var sibling = new CachedBaseline
            {
                ComputedAt = roundedHour,
                RealTime = realTime,
                Buckets = siblingBuckets,
                FreshUntilUtc = realTime.AddDays(1),
                Clock = clock,
                UtcOffsetMinutes = utcOffsetMinutes,
                TimeZoneId = timeZoneId
            };
            _cache[siblingKey] = sibling;
            _shared?.Put(serverId, siblingKey, sibling);
        }

        return entry;
    }

    /// <summary>
    /// The newest <c>server_properties</c> row that carries an offset, for the clock the buckets key on (#3653 Q6) —
    /// <c>LocalDataService.GetServerClockAsync</c>'s read (<c>time_zone_id</c>, v42, rides along), and
    /// its reason for skipping NULL offsets: the column is nullable and a store migrated from earlier holds snapshots
    /// that predate it. One row, on the compute's own connection, once per metric per cache period. A server with no
    /// row reads (NULL, NULL), which <see cref="BaselineLocalClock.Resolve"/> turns into UTC keying — exactly what
    /// every bucket was before Q6. Darling's <c>PgBaselineProvider.ServerClockSql</c> is this text over
    /// <c>server_properties</c>; a source pin holds the two to that one-token difference.
    /// </summary>
    internal const string ServerClockSql = @"
SELECT utc_offset_minutes, time_zone_id
FROM v_server_properties
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    internal static async Task<(int? UtcOffsetMinutes, string? TimeZoneId)> ReadServerClockAsync(
        DuckDBConnection connection, int serverId, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = ServerClockSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null);
        }

        return (reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0)),
                reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    /// <summary>The statement a baseline compute is about to run, with its metric: a test seam for counting the scans of a store table (#11246). Null in production.</summary>
    internal Action<string, string>? StatementObserver { get; set; }

    private async Task<(Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>? Buckets, LocalClockWindow Clock, int? UtcOffsetMinutes, string? TimeZoneId,
        string? SiblingMetric, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>? SiblingBuckets)> ComputeBaselinesAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken)
    {
        /* #3941: the window ends at the analysis HOUR, not the analysis instant. The cache has always keyed an entry on
           that hour, but computed it over whichever instant inside the hour asked first, so a later caller in the same
           hour was answered from a window up to 59 minutes off its own. Ending the window on the key makes every caller
           in the hour ask for the SAME rows — what lets the store's callers share one compute (BaselineCache) without
           changing anyone's answer. The lookup still keys the bucket on the analysis instant; its hour-of-week is the
           hour's. Darling's PgBaselineProvider.ComputeBucketsAsync is the twin. */
        var windowEnd = RoundedKeyTime(metricName, analysisTime);
        var query = GetBaselineQuery(metricName);
        var clock = LocalClockWindow.Utc(windowEnd);
        if (query == null) return (null, clock, null, null, null, null);

        var absStdDevFloor = BaselineMath.AbsStdDevFloorFor(metricName);
        var windowStart = windowEnd.AddDays(-BaselineMath.BaselineWindowDays);
        int? rawUtcOffsetMinutes = null;
        string? rawTimeZoneId = null;

        try
        {
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            /* #3653 Q6: the target's clock over this window, read on the same connection and INSIDE this try on
               purpose — a store that cannot answer a one-row read of v_server_properties cannot answer the 30-day
               scan either, and one catch is the right number of places for "no baseline this pass" to be said. */
            var (utcOffsetMinutes, timeZoneId) = await ReadServerClockAsync(connection, serverId, cancellationToken);
            rawUtcOffsetMinutes = utcOffsetMinutes;
            rawTimeZoneId = timeZoneId;
            clock = _localClock.Resolve(timeZoneId, utcOffsetMinutes, windowStart, windowEnd);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = query;
            StatementObserver?.Invoke(metricName, query);
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = windowStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = windowEnd });
            /* $4..$6: the clock BaselineLocalClock.LocalCollectionTimeSql keys on — the transition instant and the
               offset minutes before/after it. Every statement this method runs must reference all three; DuckDB
               will not say so if one does not. */
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.OffsetAfterMinutes });

            var buckets = new Dictionary<(int, int), BaselineBucket>();

            /* #11246: the I/O pair's statement answers both metrics, each row led by metric_idx (0 read, 1 write). The rows of the
               metric asked for fill its buckets and the other's fill the sibling's, which the caller caches beside it. */
            var isPair = ReferenceEquals(query, IoLatencyPairSql);
            var askedIdx = metricName == MetricNames.IoWriteLatency ? 1 : 0;
            var siblingMetric = isPair ? (askedIdx == 0 ? MetricNames.IoWriteLatency : MetricNames.IoLatency) : null;
            var siblingBuckets = isPair ? new Dictionary<(int, int), BaselineBucket>() : null;
            var siblingFloor = siblingMetric is null ? 0.0 : BaselineMath.AbsStdDevFloorFor(siblingMetric);
            var skip = isPair ? 1 : 0;

            using var reader = await cmd.ExecuteProfiledReaderAsync($"baseline-{metricName}", cancellationToken);
            /* #1743: the robust-scaffold metrics return eight columns (…, median_val, mad_val)
               and carry sentinel tier rows — every Lite arm except the two event-family ones,
               which keep the six-column classical shape (detected by column count) and whose
               buckets read Median=0/Mad=0, degrading the robust path to the classical one. */
            var hasRobustColumns = reader.FieldCount - skip >= 8;
            while (await reader.ReadAsync(cancellationToken))
            {
                var isSibling = isPair && Convert.ToInt32(reader.GetValue(0)) != askedIdx;
                var hour = Convert.ToInt32(reader.GetValue(skip));
                var dow = Convert.ToInt32(reader.GetValue(skip + 1));
                var mean = reader.IsDBNull(skip + 2) ? 0.0 : Convert.ToDouble(reader.GetValue(skip + 2));
                var stddev = reader.IsDBNull(skip + 3) ? 0.0 : Convert.ToDouble(reader.GetValue(skip + 3));
                var count = reader.IsDBNull(skip + 4) ? 0L : Convert.ToInt64(reader.GetValue(skip + 4));
                var distinctDays = reader.IsDBNull(skip + 5) ? 0L : Convert.ToInt64(reader.GetValue(skip + 5));
                var median = hasRobustColumns && !reader.IsDBNull(skip + 6) ? Convert.ToDouble(reader.GetValue(skip + 6)) : 0.0;
                var mad = hasRobustColumns && !reader.IsDBNull(skip + 7) ? Convert.ToDouble(reader.GetValue(skip + 7)) : 0.0;

                (isSibling ? siblingBuckets! : buckets)[(hour, dow)] = new BaselineBucket
                {
                    HourOfDay = hour,
                    DayOfWeek = dow,
                    Mean = mean,
                    StdDev = stddev,
                    SampleCount = count,
                    DistinctDays = distinctDays,
                    AbsStdDevFloor = isSibling ? siblingFloor : absStdDevFloor,
                    Median = median,
                    Mad = mad,
                    /* Sentinel rows from the GROUPING SETS scaffold carry their tier in their key:
                       (-1,-1) = the exact flat tier, (hour,-1) = the exact hour-only tier. A real
                       (hour, dow) bucket is Full even when sparse — SelectBucket's thresholds
                       decide whether it is USED, not what it IS. (Was a copy-paste of two identical
                       Full branches that mislabeled sparse buckets HourOnly in baseline_tier.) */
                    Tier = hour < 0 ? BaselineTier.Flat
                         : dow < 0 ? BaselineTier.HourOnly
                         : BaselineTier.Full
                };
            }

            return (buckets, clock, rawUtcOffsetMinutes, rawTimeZoneId, siblingMetric, siblingBuckets);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            /* #2443: a baseline that could not be computed leaves its metric with no anomaly
               detection, which is worth an ERROR. An abandoned one is not that — it is the pass we
               called off, and five of the seven lines #2299 was filed about came from exactly this
               catch on the Darling twin. */
            AppLogger.Error("BaselineProvider", $"Failed to compute baselines for {metricName}: {ex.Message}");
            return (null, clock, rawUtcOffsetMinutes, rawTimeZoneId, null, null);
        }
    }

    /// <summary>
    /// #1743: the shared robust-tier scaffold appended to every metric's cleaned rowset. The arm
    /// contributes a CTE chain ending in <c>clean(collection_time, v)</c> — its existing
    /// window-bound/QUALIFY restart-exclusion semantics untouched — and this scaffold computes
    /// mean, stddev, median, and MAD EXACTLY at all three tiers via GROUPING SETS: (hh,dw) = Full,
    /// (hh) = the hour-only sentinel row (day_of_week -1), () = the flat sentinel row (-1,-1).
    /// Medians cannot be pooled from per-bucket medians, which is why the tiers are computed in
    /// SQL — see BaselineMath.SelectBucket's sentinel-key contract. DuckDB's native median()/mad()
    /// make this single-pass (mad() is the RAW median absolute deviation, matching
    /// BaselineBucket.Mad's unscaled contract — pinned by test against a hand-computed set);
    /// Darling's Postgres twin spells the same tiers with percentile_cont and a second pass.
    /// <para>#3653 Q6: hh, dw and d are extracted from <see cref="LocalCollectionTime"/> — collection_time
    /// shifted onto the target's clock by the $4..$6 step function — not from bare collection_time. That ONE
    /// substitution re-keys every arm ending in <c>clean(collection_time, v)</c>; d is the LOCAL date, so
    /// distinct_days counts the server's days and a Wednesday 03:00Z row at UTC−5 is a Tuesday-22h sample with
    /// a Tuesday date. Internal (was private) so the tests can run the real text over a fixture.</para>
    /// </summary>
    internal const string RobustTierScaffold = RobustTierKeyedCte + RobustTierAggregate;

    /// <summary>The first half of <see cref="RobustTierScaffold"/>: the CTE that keys <c>clean</c>'s rows by local hour, day of week and date.</summary>
    private const string RobustTierKeyedCte = @"
keyed AS (
    SELECT v,
           EXTRACT(HOUR FROM " + LocalCollectionTime + @")::INT AS hh,
           EXTRACT(DOW FROM " + LocalCollectionTime + @")::INT AS dw,
           " + LocalCollectionTime + @"::DATE AS d
    FROM clean
)";

    /// <summary>The second half of <see cref="RobustTierScaffold"/>: the aggregate over <c>keyed</c> at the three tiers.</summary>
    private const string RobustTierAggregate = @"
SELECT COALESCE(hh, -1) AS hour_of_day,
       COALESCE(dw, -1) AS day_of_week,
       AVG(v) AS mean_val,
       STDDEV_SAMP(v) AS stddev_val,
       COUNT(*) AS sample_count,
       COUNT(DISTINCT d) AS distinct_days,
       median(v) AS median_val,
       mad(v) AS mad_val
FROM keyed
GROUP BY GROUPING SETS ((hh, dw), (hh), ())";

    /// <summary>
    /// The bucket key's time source (#3653 Q6): <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, the shared
    /// assembly's ONE spelling, aliased here so the arms read as SQL. Never spell the shift by hand in an arm.
    /// </summary>
    internal const string LocalCollectionTime = BaselineLocalClock.LocalCollectionTimeSql;

    /// <summary>
    /// The blocking and deadlock baselines (#4731): events per COVERED hour, by the target's local hour and day of
    /// week. The collector name, the two source views and the event-count expression are the caller's, so the blocking
    /// and deadlock arms cannot drift apart. Darling's <c>PgBaselineProvider.EventBaselineSql</c> is the twin, and a
    /// source pin (<c>DarlingEventBaselineCoveredDaysTests</c> in Darling.Tests) holds the two bodies byte-identical:
    /// only the four arguments the caller passes differ.
    ///
    /// <para><b>Covered slots.</b> A slot is one local (date, hour). It is covered when the event's OWN collector
    /// (<paramref name="collector"/>) logged a run with <c>status = 'SUCCESS'</c> in it, or when it holds events —
    /// the collector plainly ran there, even if its log row is gone (a collection reset wipes the hot log, and the
    /// archive keeps only what it exported). A bucket's mean is its events over the days
    /// that covered the bucket's hour, and <c>sample_count</c> = <c>distinct_days</c> is that same number of days.
    /// Before this the mean divided by the days that HAD events, so an hour of a quiet month returned no row at all
    /// and a spike into it read as "first occurrence"; now the hour returns a row with mean 0, which the detector's
    /// <see cref="BaselineBucket.IsZeroHistory"/> reads as the measured zero it is. A slot the collector never
    /// logged, or logged only failures in, and that holds no events is NOT covered: silence from a collector that
    /// was not running is not a zero. A successful run proves the collector ran, not that its source could see
    /// events (a blocked process threshold of 0, or an event session that never captured), so covered quiet slots
    /// count only on a server whose source holds at least one event in the window; with none, the arm returns no
    /// rows, as it did before covered days. A server that truly never blocks therefore keeps no baseline, and a
    /// threshold set to 0 partway through the window still counts the later quiet hours as measured zeros.</para>
    ///
    /// <para>A run the whole-cycle budget abandoned stored nothing, so it is not coverage either:
    /// <c>AND NOT</c> <see cref="EnumeratedCollectorDriver.AbandonedByNotePredicateSql"/> drops the rows a status of
    /// <c>SUCCESS</c> can still carry beside that note (the collection-health rollup excludes them the same way), and
    /// on Lite it never matches, since Lite logs those cycles with a status other than <c>SUCCESS</c>.</para>
    ///
    /// <para><b>Shape.</b> Each source has its own CTE, so the unqualified <c>collection_time</c> inside
    /// <see cref="LocalCollectionTime"/> is unambiguous, and each CTE extracts hour, dow AND the date from it by hand
    /// (the census in <c>LocalClockBucketKeyTests</c> forbids a bare <c>collection_time</c>). The log rows arrive
    /// with a zero count and the event rows with theirs, so one <c>GROUP BY</c> yields the mean and the day count.
    /// Six-column shape, no tiers: <c>stddev_val</c> stays 0 and the bucket's tier is picked in C#.</para>
    ///
    /// <para><b>Cost.</b> One extra pass over the server's 30-day window of <c>v_collection_log</c> (hot table plus
    /// archive), on <c>idx_collection_log_time (server_id, collection_time)</c>; the log has no collector_name key in
    /// Lite, so the collector filter runs after the range scan. That full-grain pass makes both families raw-table
    /// arms (<see cref="IsDailyCacheMetric"/>, #4731 after #4248): the compute is cached per (server, metric) at the
    /// UTC day, with the store's shared tier, so each family reads it at most once per server per UTC day.</para>
    /// </summary>
    /// <param name="collector">The event's collector name in <c>collection_log</c>.</param>
    /// <param name="logSource">The collection log view.</param>
    /// <param name="eventSource">The event rows' relation: a view, or a parenthesized read with its alias.</param>
    /// <param name="eventCount">The aggregate that counts one slot's events.</param>
    internal static string EventBaselineSql(string collector, string logSource, string eventSource, string eventCount) => @"
WITH logged AS (
    SELECT EXTRACT(HOUR FROM " + LocalCollectionTime + @")::INT AS hh,
           EXTRACT(DOW FROM " + LocalCollectionTime + @")::INT AS dw,
           " + LocalCollectionTime + @"::DATE AS d
    FROM " + logSource + @"
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   collector_name = '" + collector + @"'
    AND   status = 'SUCCESS'
    AND   NOT " + EnumeratedCollectorDriver.AbandonedByNotePredicateSql + @"
    GROUP BY hh, dw, d
),
events AS (
    SELECT EXTRACT(HOUR FROM " + LocalCollectionTime + @")::INT AS hh,
           EXTRACT(DOW FROM " + LocalCollectionTime + @")::INT AS dw,
           " + LocalCollectionTime + @"::DATE AS d,
           " + eventCount + @" AS n
    FROM " + eventSource + @"
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY hh, dw, d
),
slots AS (
    SELECT hh, dw, d, 0 AS n FROM logged
    WHERE EXISTS (SELECT 1 FROM events)
    UNION ALL
    SELECT hh, dw, d, n FROM events
)
SELECT hh AS hour_of_day,
       dw AS day_of_week,
       SUM(n)::DOUBLE PRECISION / COUNT(DISTINCT d) AS mean_val,
       0::DOUBLE PRECISION AS stddev_val,
       COUNT(DISTINCT d) AS sample_count,
       COUNT(DISTINCT d) AS distinct_days
FROM slots
GROUP BY hh, dw";

    /// <summary>
    /// Moves <see cref="EventBaselineSql"/>'s EVENT rows (the <c>events</c> CTE) from the collection time to the time
    /// the event happened, so a slot counts the events that occurred in that local hour, not those collected in it.
    /// The log CTE stays on <c>collection_time</c>: coverage is when the collector ran. The same
    /// <see cref="LocalCollectionTime"/> expression is used, with only its column swapped, so the server-local clock
    /// conversion cannot differ; both columns are naive UTC. Applied here rather than in the helper because the helper
    /// body is pinned byte-identical to Darling's, whose baseline is a continuous aggregate on collection time.
    /// Only the CTE's own keys and window are swapped, so an event source that uses <c>collection_time</c> itself
    /// keeps it: the blocking arm reads through <see cref="StoredEventCopies"/>, whose copy rule is on that column.
    /// </summary>
    internal static string OnEventTime(string eventBaselineSql, string eventColumn)
    {
        const string EventsStart = "events AS (";
        const string SlotsStart = "slots AS (";
        const string Window = "WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3";
        var start = eventBaselineSql.IndexOf(EventsStart, StringComparison.Ordinal);
        var end = eventBaselineSql.IndexOf(SlotsStart, StringComparison.Ordinal);
        if (start < 0 || end < start) throw new InvalidOperationException("EventBaselineSql lost its events CTE");
        var events = eventBaselineSql[start..end];
        if (!events.Contains(LocalCollectionTime, StringComparison.Ordinal) || !events.Contains(Window, StringComparison.Ordinal))
            throw new InvalidOperationException("EventBaselineSql's events CTE lost its local-clock keys or its window");
        return eventBaselineSql[..start]
            + events
                .Replace(LocalCollectionTime, LocalCollectionTime.Replace("collection_time", eventColumn, StringComparison.Ordinal), StringComparison.Ordinal)
                .Replace(Window, Window.Replace("collection_time", eventColumn, StringComparison.Ordinal), StringComparison.Ordinal)
            + eventBaselineSql[end..];
    }

    /// <summary>
    /// The twelve per-metric baseline queries. Internal (was private) since #3653 Q6 so Lite.Tests can pin every
    /// arm to the local-clock key and run the real text over a DuckDB fixture; null for a metric with no baseline.
    /// </summary>
    internal static string? GetBaselineQuery(string metricName)
    {
        // All queries return: hour_of_day, day_of_week, mean_val, stddev_val, sample_count
        // Cumulative metrics (batch requests, wait stats, query duration) use CTEs for
        // restart poisoning exclusion — exclude samples where value drops to near-zero
        // when the prior sample was significantly higher.
        // Multi-row-per-collection metrics (waits, sessions, queries) aggregate per
        // collection_time first, then bucket by hour+dow.
        return metricName switch
        {
            // Point-in-time metric — no restart exclusion needed
            MetricNames.Cpu => @"
WITH clean AS (
    SELECT collection_time, sqlserver_cpu_utilization AS v
    FROM v_cpu_utilization_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)," + RobustTierScaffold,

            // Cumulative counter. #3527: v is the per-second rate — the per-interval delta divided by the
            // row's measured sample_interval_seconds — so the baseline population is in the same
            // requests/sec unit as the detector's window statistic. Interval <= 0 rows (unknowable delta:
            // first sighting, counter reset, gap past the policy — the collector's stored 0) are skipped,
            // never read as 0.
            /* #3653 (A10): the QUALIFY restart heuristic this arm carried — NOT (delta = 0 AND LAG(delta) > 1000)
               — is RETIRED here, because every row that survives `sample_interval_seconds > 0` has a measured
               interval, and the interval is the collector's own verdict on the restart question: a counter
               reset (which is what a restart is to a cumulative counter) is written as delta 0 WITH interval 0
               (CollectorDeltaCalculator: interval 0 <=> no delta knowable), so it never reaches this text. A
               delta-0 row that does reach it, whatever the prior sample, is a MEASURED idle interval — a real
               sample the heuristic was wrongly dropping whenever it followed a busy one. perfmon_stats has
               carried the column since Lite's first schema, so there is no pre-column (NULL) state for the
               heuristic to keep guarding, unlike the wait-stats arms below. Darling's twin arm over its
               interval-honest supply gates the same heuristic on NULL for the same reason. */
            MetricNames.BatchRequests => @"
WITH clean AS (
    SELECT collection_time, delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0) AS v
    FROM v_perfmon_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   counter_name = 'Batch Requests/sec'
    AND   delta_cntr_value >= 0
    AND   sample_interval_seconds > 0
)," + RobustTierScaffold,

            // Cumulative counter, multiple rows per collection (per wait type) —
            // aggregate to total wait ms per collection first, then QUALIFY for restart exclusion
            /* #3540: sample_interval_seconds IS DISTINCT FROM 0 drops the calculator's unknowable rows (a
               stored 0: first sighting, counter reset, gap past the policy) BEFORE the sum, so a restart
               collection whose every row is (0, 0) produces no per-collection row at all rather than a
               total_wait_ms = 0 sample that drags the mean down and the stddev up. Pre-v60 rows (NULL,
               interval never recorded) are kept, and for them the QUALIFY restart signature below remains
               the guard it always was — and ONLY for them (#3653, A10): the heuristic is gated on
               MAX(sample_interval_seconds) IS NULL, because a collection with a measured interval that
               survived the filter is, by the collector's verdict, a real sample whose zero is idle rather
               than a restart (a restart's rows carry interval 0 and form no per-collection row here), and
               the magnitude test would wrongly drop a real quiet minute after a busy one. MAX rather than
               ANY: a collection's rows are all pre-v60 or all post-v60, so MAX IS NULL is "no row has a
               verdict". Spelled as the aggregate itself in the QUALIFY rather than through an alias: an
               alias that shadows the raw column's name resolves to the RAW column there, which is not in
               the GROUP BY. Darling's twin reads the wait_stats_interval_baseline continuous aggregate,
               which bakes this WHERE in and carries the same MAX (#3653). */
            MetricNames.WaitStats => @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(delta_wait_time_ms) AS total_wait_ms
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_wait_time_ms >= 0
    AND   sample_interval_seconds IS DISTINCT FROM 0
    GROUP BY collection_time
    QUALIFY NOT (total_wait_ms = 0
        AND COALESCE(LAG(total_wait_ms) OVER (ORDER BY collection_time), 0) > 10000
        AND MAX(sample_interval_seconds) IS NULL)
),
clean AS (
    SELECT collection_time, total_wait_ms AS v
    FROM per_collection
)," + RobustTierScaffold,

            // Point-in-time, multiple rows per collection (per program_name) —
            // aggregate to total connections per collection first
            MetricNames.SessionCount => @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(connection_count) AS total_connections
    FROM v_session_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY collection_time
),
clean AS (
    SELECT collection_time, total_connections AS v
    FROM per_collection
)," + RobustTierScaffold,

            // Cumulative (plan cache), multiple rows per collection (per query) —
            // use delta columns, aggregate total elapsed per collection, QUALIFY for restart exclusion
            MetricNames.QueryDuration => @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(delta_elapsed_time) AS total_elapsed
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_execution_count > 0
    AND   delta_elapsed_time >= 0
    GROUP BY collection_time
    QUALIFY NOT (total_elapsed = 0
        AND COALESCE(LAG(total_elapsed) OVER (ORDER BY collection_time), 0) > 100000)
),
clean AS (
    SELECT collection_time, total_elapsed AS v
    FROM per_collection
)," + RobustTierScaffold,

            /* #11246: the read and the write latency baselines are one 30-day scan of the file I/O rows, read once for both
               (see IoLatencyPairSql). */
            MetricNames.IoLatency or MetricNames.IoWriteLatency => IoLatencyPairSql,

            /* #7644: the Overview strip's unit, Darling's PgBaselineProvider IoLatencyChart arm twinned. The arm above judges each FILE ROW, so a
               file with ten slow reads weighs as much as the busy file with ten thousand fast ones, and the band sat far from the line the
               lane draws (reads-weighted per collection: the files' stall summed over their reads summed). Same source, and rows with reads
               only, so v is never null and sample_count is the number of collections that read. */
            MetricNames.IoLatencyChart => @"
WITH clean AS (
    SELECT collection_time, SUM(delta_stall_read_ms) * 1.0 / SUM(delta_reads) AS v
    FROM v_file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_reads > 0
    GROUP BY collection_time
)," + RobustTierScaffold,

            // #6645: the baseline counts the same reports the current window does (BlockingWaits.NotSelfWaitSql), so the 3x ratio
            // compares like with like. The Darling twin's stored aggregate leaves them out too (#6705).
            // Event-based — mean = events per covered hour for this bucket, sample_count = covered days.
            // No restart exclusion needed (event counts, not cumulative). See EventBaselineSql (#4731).
            MetricNames.Blocking => OnEventTime(EventBaselineSql("blocked_process_report", "v_collection_log",
                StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time < $3 AND " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql) + " AS ev", "COUNT(*)"), "event_time"),

            /* #7588: the DMV snapshot arm of the blocking spike. Its window counts v_dmv_blocking_snapshots rows (same self-wait
               filter), so its history is those rows, covered by the snapshot collector's own runs. A snapshot's event_time IS its
               collection_time, so the events keep the helper's collection_time key and need no OnEventTime. */
            MetricNames.BlockingSnapshot => EventBaselineSql("dmv_blocking_snapshot", "v_collection_log",
                "(SELECT * FROM v_dmv_blocking_snapshots WHERE " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + ") AS snap", "COUNT(*)"),

            // Event-based — same approach as blocking
            MetricNames.Deadlock => OnEventTime(EventBaselineSql("deadlocks", "v_collection_log",
                "v_deadlocks", StoredEventCopies.DeadlockDistinctCount), "deadlock_time"),

            // Point-in-time metric (memory pressure %) — no restart exclusion needed
            MetricNames.Memory => @"
WITH clean AS (
    SELECT collection_time,
           total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100 AS v
    FROM v_memory_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   target_server_memory_mb > 0
)," + RobustTierScaffold,

            // ── Chart-unit baselines (for UI bands — units match what the chart displays) ──

            // Wait ms per second (chart shows this, not total ms per collection)
            /* #3540: the collection's STORED interval where it has one, the LAG only for pre-v60 collections;
               a restart collection has no rate and the with_rate WHERE drops it exactly as it always dropped
               the window's first row. #8106: the rate is the collection's positive-interval deltas over its cadence.
               #3653 (A10): the QUALIFY restart heuristic is gated on the collection having NO stored
               interval — the WaitStats arm's reasoning: a measured zero rate is idle, and the restart the
               heuristic hunts for was already dropped as an interval-0 collection one CTE up. */
            MetricNames.WaitMsPerSec => @"
WITH per_collection AS (
    SELECT collection_time,
           MAX(sample_interval_seconds) AS stored_interval_seconds,
           /* #8106: the collection's positive-interval deltas over its cadence, the shortest stored interval any of
              its rows measured, so the total equals the sum of its parts (the anomaly's window read takes the same
              shape, so the window and the baseline it is scored against agree); a restart collection (every row 0)
              has no cadence and is dropped by with_rate's WHERE, a pre-v60 collection rates its summed delta over
              the LAG. */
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
with_rate AS (
    SELECT collection_time,
           stored_interval_seconds,
           ms_per_sec
    FROM per_collection
    WHERE ms_per_sec IS NOT NULL
    QUALIFY NOT (ms_per_sec = 0
        AND COALESCE(LAG(ms_per_sec) OVER (ORDER BY collection_time), 0) > 100
        AND stored_interval_seconds IS NULL)
),
clean AS (
    SELECT collection_time, ms_per_sec AS v
    FROM with_rate
)," + RobustTierScaffold,

            // Blocked-process reports per minute (the chart shows report bars bucketed by minute)
            MetricNames.BlockingPerMinute => @"
WITH per_minute AS (
    SELECT DATE_TRUNC('minute', event_time) AS minute_bucket,
           COUNT(*)::DOUBLE PRECISION AS event_count
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time < $3 AND " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql) + @" AS ev
    GROUP BY minute_bucket
),
clean AS (
    SELECT minute_bucket AS collection_time, event_count AS v
    FROM per_minute
)," + RobustTierScaffold,

            _ => null
        };
    }

    /// <summary>
    /// #11246: the I/O read latency and write latency baselines from ONE scan of <c>v_file_io_stats</c>. They were two statements
    /// over the same 30 days of the same table (an archived store pays each read of every file twice), and a baseline compute is the
    /// largest single read of an anomaly pass. The window's rows are read once into <c>io</c>, and each metric keeps the filter its own
    /// statement had. The result is the robust-tier scaffold's eight columns for each metric, with <c>metric_idx</c> ahead of them: 0 is
    /// <see cref="MetricNames.IoLatency"/>, 1 is <see cref="MetricNames.IoWriteLatency"/>.
    ///
    /// <para>Read: <c>v</c> stays NULLABLE (a write-only row has no read latency): AVG/STDDEV always ignored those rows and
    /// median()/mad() do the same, while COUNT(*) keeps counting them, so sample_count keeps the semantics it had before #1743.</para>
    ///
    /// <para>Write (#6696, the write-latency twin of the read arm, for the ANOMALY_WRITE_LATENCY gate, which used to be scored against
    /// the read series): WHERE delta_writes > 0 keeps v non-null, so sample_count counts write-bearing file rows. #6959: the write side
    /// reads log files and tempdb data files only. User data files take background checkpoint and lazy-writer writes that no session
    /// waits on, so a multi-file database's data rows (a small high group) were the window peak against a baseline median they sat far
    /// above.</para>
    /// </summary>
    internal static readonly string IoLatencyPairSql = @"
WITH io AS MATERIALIZED (
    SELECT collection_time, delta_stall_read_ms, delta_reads, delta_stall_write_ms, delta_writes, file_type, database_name
    FROM v_file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   (delta_reads > 0 OR delta_writes > 0)
),
clean AS (
    SELECT collection_time, delta_stall_read_ms * 1.0 / NULLIF(delta_reads, 0) AS v
    FROM io
),
write_clean AS (
    SELECT collection_time, delta_stall_write_ms * 1.0 / NULLIF(delta_writes, 0) AS v
    FROM io
    WHERE delta_writes > 0
    AND   (file_type = 'LOG' OR lower(database_name) = 'tempdb')
)," + RobustTierKeyedCte + "," + RobustTierKeyedCte.Replace("keyed", "write_keyed").Replace("FROM clean", "FROM write_clean") + @"
SELECT 0 AS metric_idx, * FROM (" + RobustTierAggregate + @")
UNION ALL
SELECT 1 AS metric_idx, * FROM (" + RobustTierAggregate.Replace("FROM keyed", "FROM write_keyed") + ")";

    /// <summary>One computed series. Internal, not private, since #3941: <see cref="BaselineCache"/> holds the same
    /// objects, and an entry is never mutated after it is built, so two tiers can share it.</summary>
    internal sealed class CachedBaseline
    {
        public DateTime ComputedAt { get; init; }
        public DateTime RealTime { get; init; }
        public Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>? Buckets { get; init; }

        /// <summary>#4248: for a successful compute of a daily-cache metric, <see cref="RealTime"/> plus 24 hours —
        /// null for every hourly-cache metric and for a failed compute of any metric. Darling's
        /// PgBaselineProvider.CachedBaseline.FreshUntilUtc, twinned — see <see cref="IsFresh"/>.</summary>
        public DateTime? FreshUntilUtc { get; init; }

        /// <summary>The clock the buckets were keyed with (#3653 Q6) — the lookup must use the SAME one.</summary>
        public LocalClockWindow Clock { get; init; } = LocalClockWindow.Utc(DateTime.MinValue);

        /// <summary>The raw offset <see cref="ReadServerClockAsync"/> read for this compute, beside the resolved
        /// <see cref="Clock"/> (#3653 A8 option B, lane L1b) — see <see cref="GetBucketMapAsync"/>'s remarks.</summary>
        public int? UtcOffsetMinutes { get; init; }

        /// <summary>The raw time zone id <see cref="ReadServerClockAsync"/> read for this compute, beside
        /// <see cref="UtcOffsetMinutes"/> — see its remarks.</summary>
        public string? TimeZoneId { get; init; }
    }
}
