/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Time-bucketed baselines (hour-of-day x day-of-week) from 30-day rolling history in Darling's Postgres store. Ported from Lite's
/// BaselineProvider (Lite/Analysis/BaselineProvider.cs) over the V4 passthrough views so the metric SQL stays Lite-verbatim where
/// the dialects agree. Sparse buckets collapse Full (hour+dow), Hour-only, Flat. Cached 1 hour, plus a process-wide tier
/// (<see cref="BaselineCache"/>, #3941) that is safe to share because the window ends on the analysis hour the keys use.
///
/// <para>
/// Window bounds are naive-UTC Kind-Unspecified parameters ($1 server_id, $2 start, $3 end), never a bare <c>now()</c>, which is
/// timestamptz and compares in the PG server's time zone.
/// </para>
///
/// <para>
/// <b>The bucket key is the TARGET's local hour-of-week, not UTC (#3653 item 12).</b> Keying on UTC pooled two local hours across
/// a DST change. <c>$4</c> is the offset transition in the window (the end when none), <c>$5</c>/<c>$6</c> the offset minutes
/// before/after. <see cref="BaselineLocalClock"/> resolves them from <c>server_properties</c> (0/0 when absent).
/// <see cref="PgTargetBaselineProvider"/> overrides <see cref="ReadServerClockAsync"/> (#3691) because a PostgreSQL target has no
/// such row. Every arm must extract from <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>: neither PostgreSQL nor Npgsql
/// rejects a statement that ignores <c>$4..$6</c>, so a bypassing arm would key on UTC silently.
/// </para>
///
/// <para>
/// <b>Keyed series (#3691).</b> The five-argument <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>
/// scopes a bucket map to one member (a <c>queryid</c> as text), resolved through <see cref="ResolveKeyedBaselineQuery"/> and bound
/// as <c>$7</c>. The base declares no keyed metric. <see cref="GetBaselinesAsync"/> (#3901) takes a set as <c>text[]</c>.
/// </para>
///
/// <para>
/// DuckDB's QUALIFY does not exist in Postgres. <see cref="GetBaselineQuery"/> uses a window function in a CTE plus the identical
/// predicate in an outer WHERE, as the Dashboard twin (SqlServerBaselineProvider) does for T-SQL.
/// </para>
///
/// <para>
/// <b>Two supplies for perfmon and wait stats (#3653).</b> The interval-honest successors (<c>perfmon_interval_baseline</c>,
/// <c>wait_stats_interval_baseline</c>) are created <c>WITH NO DATA</c> and backfilled, so they can hold less history than the legacy
/// aggregate. <see cref="GetBaselineQuery"/> targets the successor, <see cref="GetLegacyBaselineQuery"/> the legacy relation, and
/// <see cref="ChooseSupplyAsync"/> picks the successor when it reaches as far back as the legacy (or the legacy is gone).
/// <c>TimescaleSupport.SupersededBaselineRelations</c> retires the choice.
/// </para>
///
/// <para>
/// <b>Three-state interval rule in the successor arms</b> (Lite's, #3540): 0 means the collector found no knowable delta (first
/// sighting, counter reset, gap) and the aggregate drops it. NULL is a pre-column collection, kept, guarded only by the
/// <c>LAG &gt; N</c> magnitude heuristic. n is a measured interval and authoritative, so a 0 over it is a real idle sample.
/// The heuristic stays gated on <c>sample_interval_seconds IS NULL</c> because a bring-your-own store may carry NULL rows.
/// <c>PlanCacheAnomalyDetector.IsRealDeltaRow</c> applies the same predicate to in-memory rows.
/// </para>
/// </summary>
public class PgBaselineProvider
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;
    private readonly BaselineLocalClock _localClock;

    /* #6706: the clock the plain-view event arms measure the purge horizon from. Tests set it; the service never does. */
    private readonly TimeProvider _time;

    /// <summary>Cache TTL — baselines are recomputed after this interval.</summary>
    public static TimeSpan CacheTtl { get; set; } = TimeSpan.FromHours(1);

    /// <summary>#7644: how long a FAULTED compute (timeout or connection fault) stays in the provider's own cache. Covers the
    /// detector's back-to-back double read of one key, and is under the 5 minute analysis-interval floor so a timeout is never
    /// "no baseline" for the hour. <see cref="GetOrComputeSharedAsync"/> ignores a faulted entry.</summary>
    internal static readonly TimeSpan FaultedEntryTtl = TimeSpan.FromMinutes(2);

    private readonly ConcurrentDictionary<string, CachedBaseline> _cache = new();

    /* #3941: the process's shared tier (see BaselineCache for the invalidation rule), or null for a private cache. */
    private readonly BaselineCache? _shared;

    /* #9972: the computes that run on a provider's own token for a pass with a detector deadline (GetOrComputeKeptAsync).
       The shared tier's set when there is one, so every provider of the process joins and counts the same computes. */
    private readonly KeptBaselineComputes _keptComputes;

    /* #9972: true on the async flow of a pass whose detectors read under a detector deadline (KeepComputesForThisFlow). */
    private readonly AsyncLocal<bool> _keepsComputesForThisFlow = new();

    /// <summary>#9972: the computes running on a provider's own token, for a test to wait on.</summary>
    internal KeptBaselineComputes KeptComputes => _keptComputes;

    /// <summary>#9972 test seam: awaited by every compute (an unkeyed series, or one chunk of a keyed set) before it reads the
    /// store, with the metric and the token the compute runs on. Tests set it to hold a compute. The service never does.</summary>
    internal Func<string, CancellationToken, Task>? BeforeCompute { get; set; }

    /* #3691 lane 33: the keyed-cardinality note's once-per-cache-period gate (NoteKeyedCardinality). */
    private readonly object _keyedWarnGate = new();
    private DateTime? _keyedCardinalityWarnedAt;

    /// <param name="postgres">The store, read as whatever role this data source connects as.</param>
    /// <param name="logger">Optional.</param>
    /// <param name="sharedCache">#3941: the process's <see cref="BaselineCache"/>, consulted on a miss and handed every successful
    /// compute. Null keeps a private cache.</param>
    /// <param name="timeProvider">#6706: the clock the Blocking and Deadlock arms measure the raw tables' purge horizon from. Null is
    /// <see cref="TimeProvider.System"/>.</param>
    public PgBaselineProvider(NpgsqlDataSource postgres, ILogger? logger = null, BaselineCache? sharedCache = null, TimeProvider? timeProvider = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        _shared = sharedCache;
        _keptComputes = sharedCache?.KeptComputes ?? new KeptBaselineComputes();
        _time = timeProvider ?? TimeProvider.System;
        /* Information, not Warning: "this host cannot resolve that zone id" is a statement about the host's
           configuration, made once per zone per process by the resolver itself — see BaselineLocalClock. */
        _localClock = new BaselineLocalClock(message => _logger?.LogInformation("{Message}", message));
    }

    /// <summary>
    /// The baseline for a metric, server and time bucket, the most specific one available. The UNKEYED series, one per (server,
    /// metric): delegates to the keyed overload with <c>key: null</c>.
    /// </summary>
    public Task<BaselineBucket> GetBaselineAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken = default)
        => GetBaselineAsync(serverId, metricName, key: null, analysisTime, cancellationToken);

    /// <summary>
    /// The KEYED series (#3691): one hour x day-of-week bucket map per (server, metric, <paramref name="key"/>), scoped to ONE
    /// member of a population (a statement's <c>queryid</c> as text), so a statement is graded against its OWN baseline.
    ///
    /// <para>The key is a third segment of the cache key (<see cref="CacheKeyFor"/>). The SQL resolves through
    /// <see cref="ResolveKeyedBaselineQuery"/>, a seam separate from <see cref="ResolveBaselineQuery"/>, so a keyed call for a metric
    /// with no keyed shape is "no baseline", never a server-wide bucket. Keys bind as <c>$7</c> (<c>text[]</c>) after <c>$1..$6</c>.
    /// A keyed arm reads its table once for the set, feeds <see cref="RobustTierScaffold"/> through <see cref="PerMemberScaffold"/>
    /// (#3901) and casts the keys to its column type. Nothing complains about an unreferenced bound parameter (#3749), so the census in
    /// <c>LocalClockBucketKeyTests</c> is two-armed: an unkeyed statement references exactly <c>$1..$6</c>, a keyed one <c>$1..$7</c>.</para>
    ///
    /// <para>Cardinality: one cache entry per (server, metric, key). The CONSUMER bounds the population (top-N members, never every
    /// statement). Entries above <see cref="KeyedBaselineCacheWarnCount"/> log once per cache period
    /// (<see cref="ShouldWarnKeyedCardinality"/>). No key travels into <c>BaselineBucket</c> or <c>BaselineMath</c>.</para>
    /// </summary>
    public async Task<BaselineBucket> GetBaselineAsync(
        int serverId, string metricName, string? key, DateTime analysisTime, CancellationToken cancellationToken = default)
    {
        if (key is not null)
        {
            /* #3901: one member is a set of one — the keyed arms are set-based, so there is ONE keyed path. */
            return (await GetBaselinesAsync(serverId, metricName, [key], analysisTime, cancellationToken))[key];
        }

        return LookUp(await GetOrComputeBaselinesAsync(serverId, metricName, analysisTime, cancellationToken), analysisTime);
    }

    /// <summary>
    /// #3653 A8: the per-hour bucket map for a tiled window <c>[<paramref name="windowStart"/>, <paramref name="windowEnd"/>]</c>, with
    /// the clock re-resolved over that window, because a DST step inside a short window can fall outside the cached 30-day window.
    ///
    /// <para>It uses <paramref name="windowStart"/> as the analysis time, as <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>
    /// does for the same pass, so it shares the cache key. The raw <c>(UtcOffsetMinutes, TimeZoneId)</c> rides on the cached entry.</para>
    ///
    /// <para>A failed compute returns <see cref="BaselineBucketMap.Empty"/>, never throws: the tile gate skips every tile and the
    /// caller falls back to <c>EvaluateZScore</c>.</para>
    /// </summary>
    public async Task<BaselineBucketMap> GetBucketMapAsync(
        int serverId, string metricName, DateTime windowStart, DateTime windowEnd, CancellationToken cancellationToken = default)
    {
        var entry = await GetOrComputeBaselinesAsync(serverId, metricName, windowStart, cancellationToken);
        if (entry.Buckets is null || entry.Buckets.Count == 0)
        {
            return BaselineBucketMap.Empty(windowEnd);
        }

        var windowClock = _localClock.Resolve(entry.TimeZoneId, entry.UtcOffsetMinutes, AsNaive(windowStart), AsNaive(windowEnd));
        return new BaselineBucketMap(entry.Buckets, windowClock);
    }

    /// <summary>
    /// The KEYED series of a member SET in one read (#3901): for each key in <paramref name="keys"/>, the bucket the five-argument
    /// <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/> returns, keyed ordinally. Cached keys are
    /// hits and all misses compute in ONE statement (<c>$7</c> bound as <c>text[]</c>).
    ///
    /// <para>A keyed arm cannot narrow its read to one member (the only index is (server_id, collection_time)), so per-member computes
    /// scanned the whole 30-day <c>pg_statement_stats</c> slice each, about 70 % of a cold <c>analyze_server</c> (#3901).</para>
    ///
    /// <para>Duplicate keys are asked once, an empty set reads nothing, and more misses than <see cref="KeyedSetWidth"/> compute in
    /// chunks of that size. A failed compute caches "no baseline" for every miss in it for the pass.</para>
    /// </summary>
    public async Task<IReadOnlyDictionary<string, BaselineBucket>> GetBaselinesAsync(
        int serverId, string metricName, IReadOnlyCollection<string> keys, DateTime analysisTime, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(keys);

        var entries = await GetOrComputeKeyedBaselinesAsync(serverId, metricName, keys, analysisTime, cancellationToken);
        var buckets = new Dictionary<string, BaselineBucket>(entries.Count, StringComparer.Ordinal);
        foreach (var (key, cached) in entries)
        {
            buckets[key] = LookUp(cached, analysisTime);
        }

        return buckets;
    }

    /// <summary>The one lookup body, for both series: the entry's buckets at the analysis time's hour-of-week, or
    /// <see cref="BaselineBucket.Empty"/> when the compute found nothing (or failed).</summary>
    private static BaselineBucket LookUp(CachedBaseline cached, DateTime analysisTime)
    {
        var baselines = cached.Buckets;
        if (baselines == null || baselines.Count == 0)
            return BaselineBucket.Empty;

        /* #3653 Q6: the lookup key is the analysis time on the TARGET's clock, through the same three numbers
           the SQL keyed the buckets with (cached beside them, so a cache hit and its lookup agree even if the
           server's stored clock changed since) — Sunday=0 matches EXTRACT(DOW) in both engines. */
        var (hourOfDay, dayOfWeek) = cached.Clock.LocalKey(analysisTime);

        return BaselineMath.SelectBucket(baselines, hourOfDay, dayOfWeek);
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

    /// <summary>
    /// The cache identity of a series: <c>{server}:{metric}</c> unkeyed, <c>{server}:{metric}:{key}</c> keyed, both found by
    /// <see cref="InvalidateCache"/>'s <c>{server}:</c> prefix sweep. <c>""</c> is a key like any other: "no key" is <c>null</c>.
    /// </summary>
    internal static string CacheKeyFor(int serverId, string metricName, string? key)
        => key is null ? $"{serverId}:{metricName}" : $"{serverId}:{metricName}:{key}";

    /// <summary>
    /// The keyed-entry count above which the provider logs the cache size (#3691), so a consumer that asks for every statement
    /// instead of its top-N is visible. A ceiling, not a cap: the provider refuses nothing.
    /// </summary>
    internal const int KeyedBaselineCacheWarnCount = 500;

    /// <summary>How many keyed series the cache holds right now — the number the cardinality note reports.</summary>
    internal int KeyedEntryCount => _cache.Count(pair => pair.Value.Key is not null);

    /// <summary>
    /// Pure: whether the keyed cache is over <see cref="KeyedBaselineCacheWarnCount"/> and the note was never logged or was logged a
    /// full <see cref="CacheTtl"/> ago.
    /// </summary>
    internal static bool ShouldWarnKeyedCardinality(int keyedEntries, DateTime? lastWarnedAt, DateTime nowUtc)
        => keyedEntries > KeyedBaselineCacheWarnCount
           && (lastWarnedAt is null || nowUtc - lastWarnedAt.Value >= CacheTtl);

    private async Task<CachedBaseline> GetOrComputeBaselinesAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken)
    {
        var cacheKey = CacheKeyFor(serverId, metricName, key: null);
        var roundedHour = RoundedKeyTime(metricName, analysisTime);
        if (_keepsComputesForThisFlow.Value)
        {
            return await GetOrComputeKeptAsync(
                serverId, cacheKey, roundedHour, ownToken => BuildEntryAsync(serverId, metricName, analysisTime, roundedHour, ownToken),
                SharedComputeTimeout, cancellationToken);
        }

        return await GetOrComputeUnsharedAsync(
            serverId, cacheKey, roundedHour, () => BuildEntryAsync(serverId, metricName, analysisTime, roundedHour, cancellationToken));
    }

    /// <summary>
    /// #9972: makes every baseline compute this async flow starts run on the provider's own token (<see cref="GetOrComputeKeptAsync"/>,
    /// <see cref="GetKeyedChunkKeptAsync"/>), or on the caller's token when false. The anomaly detectors set it for a pass with a
    /// detector deadline, so the deadline stops the wait and the compute is stored for the next pass.
    /// </summary>
    internal void KeepComputesForThisFlow(bool keep) => _keepsComputesForThisFlow.Value = keep;

    /// <summary>
    /// #9972: the cache half of an unkeyed read on a pass with a detector deadline. A fresh entry (faulted included, as
    /// <see cref="GetOrComputeUnsharedAsync"/> returns it) is returned. Otherwise the caller joins the compute running for the key, or
    /// starts it on a token the caller cannot cancel, for at most <paramref name="timeout"/>. The caller's own cancellation throws from
    /// the wait and leaves the compute running for the next pass.
    ///
    /// <para>A caller still waiting files the answer in its own cache, a faulted one for <see cref="FaultedEntryTtl"/>.</para>
    ///
    /// <para>At most <see cref="KeptBaselineComputes.MaxInFlight"/> run at once, each holding one pooled connection after its pass
    /// returned. One past that runs on the caller's token through <see cref="GetOrComputeUnsharedAsync"/> and stores nothing.</para>
    /// </summary>
    internal async Task<CachedBaseline> GetOrComputeKeptAsync(
        int serverId, string cacheKey, DateTime roundedKey,
        Func<CancellationToken, Task<CachedBaseline>> compute, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (TryGetFresh(serverId, cacheKey, roundedKey, out var cached))
        {
            return cached;
        }

        var flightKey = new KeptBaselineComputes.FlightKey(_postgres, SharedKind, cacheKey, roundedKey);
        var flight = _keptComputes.JoinOrStart(flightKey, async () =>
        {
            try
            {
                using var own = new CancellationTokenSource(timeout);
                var entry = await compute(own.Token);
                /* A faulted compute is answered to the callers still waiting and not kept past them: the next pass
                   starts a compute again. */
                if (!entry.Faulted)
                {
                    Store(serverId, cacheKey, entry);
                }

                return (IReadOnlyList<CachedBaseline>?)new[] { entry };
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("[PgBaselineProvider] Baseline compute for {CacheKey} did not finish: {Message}", cacheKey, ex.Message);
                return null;
            }
        });

        if (flight is null)
        {
            return await GetOrComputeUnsharedAsync(serverId, cacheKey, roundedKey, () => compute(cancellationToken));
        }

        var answer = (await flight.WaitAsync(cancellationToken))?[0]
                     ?? new CachedBaseline { ComputedAt = roundedKey, RealTime = DateTime.UtcNow, Faulted = true };
        Store(serverId, cacheKey, answer);
        return answer;
    }

    /// <summary>The cache half of <see cref="GetOrComputeBaselinesAsync"/>. A faulted entry is kept for <see cref="FaultedEntryTtl"/>
    /// only (#7644): long enough that the detector's second read of the key is a hit, short enough that the next pass computes
    /// again. It never reaches the shared tier. A genuine "no data" entry is stored for the hour.</summary>
    internal async Task<CachedBaseline> GetOrComputeUnsharedAsync(
        int serverId, string cacheKey, DateTime roundedHour, Func<Task<CachedBaseline>> build)
    {
        if (TryGetFresh(serverId, cacheKey, roundedHour, out var cached))
        {
            return cached;
        }

        var entry = await build();
        Store(serverId, cacheKey, entry);
        return entry;
    }

    /// <summary>The compute half of <see cref="GetOrComputeBaselinesAsync"/>, without the cache: one unkeyed series,
    /// built and not yet stored.</summary>
    private async Task<CachedBaseline> BuildEntryAsync(
        int serverId, string metricName, DateTime analysisTime, DateTime roundedHour, CancellationToken cancellationToken)
    {
        if (BeforeCompute is { } beforeCompute)
        {
            await beforeCompute(metricName, cancellationToken);
        }

        var (byMember, clock, utcOffsetMinutes, timeZoneId, faulted) = await ComputeBaselinesAsync(serverId, metricName, keys: null, analysisTime, cancellationToken);

        var buckets = BucketsOf(byMember, UnkeyedMember);
        var realTime = DateTime.UtcNow;
        return new CachedBaseline
        {
            ComputedAt = roundedHour,
            RealTime = realTime,
            Buckets = buckets,
            FreshUntilUtc = buckets is not null && IsDailyCacheArm(metricName) ? realTime.AddDays(1) : null,
            Clock = clock,
            UtcOffsetMinutes = utcOffsetMinutes,
            TimeZoneId = timeZoneId,
            Faulted = faulted
        };
    }

    /// <summary>#7644: the longest a shared compute (<see cref="GetBaselineSharedAsync"/>) may run. It is the compute's
    /// own limit, not a caller's: the busiest server's I/O arm took 16 to 23 s, and the statement's own command timeout
    /// is <see cref="DarlingAnalysisService.AnalysisCommandTimeoutSeconds"/> seconds, so this only has to cover that
    /// plus the connection and the clock read.</summary>
    internal static readonly TimeSpan SharedComputeTimeout = TimeSpan.FromSeconds(DarlingAnalysisService.AnalysisCommandTimeoutSeconds + 30);

    /// <summary>#7644: the computes this provider has started for <see cref="GetBaselineSharedAsync"/> and that have not
    /// finished, one per (cache key, key time). A caller joins the running one instead of starting another.</summary>
    private readonly ConcurrentDictionary<(string CacheKey, DateTime KeyTime), Lazy<Task<CachedBaseline?>>> _flights = new();

    /// <summary>
    /// #7644: the web Overview's read. The series is computed and cached at <paramref name="computeTime"/> (the web passes "now", so a
    /// daily-cache arm lands on the key the worker's pass uses), and the bucket is picked at <paramref name="lookupTime"/>. The entry
    /// holds all 168 hour-of-week buckets, so one serves any lookup instant.
    ///
    /// <para>One compute runs at a time per key, on its own token with <see cref="SharedComputeTimeout"/>. A caller that gives up
    /// stops waiting and the compute still stores its result. A compute that fails or times out answers <see cref="BaselineBucket.Empty"/>
    /// to its waiters and is not stored.</para>
    /// </summary>
    public async Task<BaselineBucket> GetBaselineSharedAsync(
        int serverId, string metricName, DateTime lookupTime, DateTime computeTime, CancellationToken cancellationToken = default)
    {
        var entry = await GetSharedEntryAsync(serverId, metricName, computeTime, cancellationToken);
        return entry is null ? BaselineBucket.Empty : LookUp(entry, lookupTime);
    }

    private Task<CachedBaseline?> GetSharedEntryAsync(int serverId, string metricName, DateTime computeTime, CancellationToken cancellationToken)
    {
        var cacheKey = CacheKeyFor(serverId, metricName, key: null);
        var roundedKey = RoundedKeyTime(metricName, computeTime);
        return GetOrComputeSharedAsync(
            serverId, cacheKey, roundedKey,
            ct => BuildEntryAsync(serverId, metricName, computeTime, roundedKey, ct),
            SharedComputeTimeout, cancellationToken);
    }

    /// <summary>#7644: one local hour of a window and the bucket that hour's local hour-of-week key picks. <c>FromUtc</c> is the
    /// start of the local hour (before the window start for the first step), <c>ToUtc</c> its end.</summary>
    public sealed record BaselineStep(DateTime FromUtc, DateTime ToUtc, BaselineBucket Bucket);

    /// <summary>
    /// #7644: the band the web Overview draws, one step per local hour the window crosses, from the same shared entry
    /// <see cref="GetBaselineSharedAsync"/> reads. Steps include hours whose bucket is empty: the caller decides which are usable.
    /// </summary>
    public async Task<IReadOnlyList<BaselineStep>> GetBaselineStepsSharedAsync(
        int serverId, string metricName, DateTime windowStartUtc, DateTime windowEndUtc, DateTime computeTime, CancellationToken cancellationToken = default)
    {
        var entry = await GetSharedEntryAsync(serverId, metricName, computeTime, cancellationToken);
        return entry is null ? [] : StepsFor(entry, windowStartUtc, windowEndUtc, _localClock);
    }

    /// <summary>
    /// #10435: the Overview lanes whose baseline the service stores once a day in <see cref="OverviewBaselineEntries.Table"/>, in the
    /// order the writer fills them. Both are daily arms (<see cref="IsDailyCacheMetric"/>) whose window ends at UTC midnight.
    /// </summary>
    internal static readonly IReadOnlyList<string> StoredOverviewMetrics = [MetricNames.IoLatencyChart, MetricNames.Cpu];

    /// <summary>
    /// #10435: the band from the stored entry when this build can use one (<see cref="ReadStoredEntryAsync"/>), otherwise from the
    /// compute. <paramref name="storeHasEntries"/> false means a store too old to have the table, so it is never read.
    /// </summary>
    public async Task<IReadOnlyList<BaselineStep>> GetBaselineStepsStoredFirstAsync(
        int serverId, string metricName, DateTime windowStartUtc, DateTime windowEndUtc, DateTime computeTime, bool storeHasEntries,
        CancellationToken cancellationToken = default)
    {
        if (storeHasEntries && await ReadStoredEntryAsync(serverId, metricName, computeTime, cancellationToken) is { } stored)
        {
            return StepsFor(stored, windowStartUtc, windowEndUtc, _localClock);
        }

        return await GetBaselineStepsSharedAsync(serverId, metricName, windowStartUtc, windowEndUtc, computeTime, cancellationToken);
    }

    /// <summary>
    /// #10435: the stored entry for <paramref name="metricName"/> at <paramref name="computeTime"/>'s key. Null, so the caller
    /// computes, when the metric is not a stored lane, there is no row, <c>compute_version</c> differs from
    /// <see cref="OverviewBaselineEntries.ComputeVersion"/>, or the window is not the 30 days before the key day.
    /// </summary>
    internal async Task<CachedBaseline?> ReadStoredEntryAsync(int serverId, string metricName, DateTime computeTime, CancellationToken cancellationToken)
    {
        if (!StoredOverviewMetrics.Contains(metricName) || !IsDailyCacheArm(metricName))
        {
            return null;
        }

        var keyDay = RoundedKeyTime(metricName, computeTime);
        var windowStart = keyDay.AddDays(-BaselineMath.BaselineWindowDays);

        await using var connection = await _postgres.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(OverviewBaselineEntries.ReadSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(metricName);
        command.Parameters.AddWithValue(AsNaive(keyDay));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        if (reader.GetInt16(0) != OverviewBaselineEntries.ComputeVersion || reader.GetDateTime(1) != AsNaive(windowStart))
        {
            return null;
        }

        int? utcOffsetMinutes = reader.IsDBNull(2) ? null : reader.GetInt32(2);
        var timeZoneId = reader.IsDBNull(3) ? null : reader.GetString(3);
        var hours = reader.GetFieldValue<int[]>(4);
        var days = reader.GetFieldValue<int[]>(5);
        var means = reader.GetFieldValue<double[]>(6);
        var stddevs = reader.GetFieldValue<double[]>(7);
        var counts = reader.GetFieldValue<long[]>(8);
        var distinctDays = reader.GetFieldValue<long[]>(9);
        var medians = reader.GetFieldValue<double[]>(10);
        var mads = reader.GetFieldValue<double[]>(11);
        var n = hours.Length;
        if (days.Length != n || means.Length != n || stddevs.Length != n || counts.Length != n || distinctDays.Length != n || medians.Length != n || mads.Length != n)
        {
            return null;
        }

        var absStdDevFloor = BaselineMath.AbsStdDevFloorFor(metricName);
        var buckets = new Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>(n);
        for (var i = 0; i < n; i++)
        {
            buckets[(hours[i], days[i])] = new BaselineBucket
            {
                HourOfDay = hours[i],
                DayOfWeek = days[i],
                Mean = means[i],
                StdDev = stddevs[i],
                SampleCount = counts[i],
                DistinctDays = distinctDays[i],
                AbsStdDevFloor = absStdDevFloor,
                Median = medians[i],
                Mad = mads[i],
                Tier = TierFor(hours[i], days[i])
            };
        }

        return new CachedBaseline
        {
            ComputedAt = keyDay,
            RealTime = DateTime.UtcNow,
            Buckets = buckets,
            Clock = _localClock.Resolve(timeZoneId, utcOffsetMinutes, AsNaive(windowStart), AsNaive(keyDay)),
            UtcOffsetMinutes = utcOffsetMinutes,
            TimeZoneId = timeZoneId
        };
    }

    /// <summary>
    /// #10435: the writer's compute for one stored entry, through the same single flight and shared tier as the web Overview's read
    /// (<see cref="GetBaselineStepsSharedAsync"/>). Null on a timeout or throw, and a faulted entry is returned as is: neither is stored.
    /// </summary>
    internal Task<CachedBaseline?> ComputeEntryToStoreAsync(int serverId, string metricName, DateTime computeTime, CancellationToken cancellationToken)
        => GetSharedEntryAsync(serverId, metricName, computeTime, cancellationToken);

    /// <summary>The tier a scaffold row is, from its key: (-1,-1) is the exact flat tier, (hour,-1) the exact hour-only tier. A real (hour, dow)
    /// bucket is Full even when sparse; SelectBucket's thresholds decide whether it is used, not what it is.</summary>
    internal static BaselineTier TierFor(int hour, int dow)
        => hour < 0 ? BaselineTier.Flat
         : dow < 0 ? BaselineTier.HourOnly
         : BaselineTier.Full;

    /// <summary>The local-hour walk of <see cref="GetBaselineStepsSharedAsync"/>, through <see cref="LocalClockWindow.ToLocal"/>, so a
    /// +5:30 zone steps at :30 UTC and a step ends where the offset changes. The clock is re-resolved over the drawn window from the
    /// entry's zone id and offset (#7644), never <see cref="CachedBaseline.Clock"/>, which covers the compute window: a fixed offset
    /// there cuts every step after a daylight-saving change an hour off.</summary>
    internal static List<BaselineStep> StepsFor(CachedBaseline entry, DateTime windowStartUtc, DateTime windowEndUtc, BaselineLocalClock localClock)
    {
        var steps = new List<BaselineStep>();
        if (entry.Buckets is null || entry.Buckets.Count == 0 || windowEndUtc <= windowStartUtc)
            return steps;

        var clock = localClock.Resolve(entry.TimeZoneId, entry.UtcOffsetMinutes, AsNaive(windowStartUtc), AsNaive(windowEndUtc));
        // The lookups key on the same re-resolved clock as the cuts, through an entry that carries it.
        var walked = new CachedBaseline { Buckets = entry.Buckets, Clock = clock };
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
            steps.Add(new BaselineStep(from, next, LookUp(walked, t)));
            t = next;
        }

        return steps;
    }

    /// <summary>The single-flight body of <see cref="GetBaselineSharedAsync"/>, with the compute passed in. A fresh entry
    /// is returned as it is; otherwise the caller joins the running compute for the key or starts it. The compute runs on
    /// a token the caller cannot cancel, and stores its entry before it completes. Null when the compute timed out or
    /// threw; the caller's own cancellation throws from the wait and leaves the compute running.</summary>
    internal async Task<CachedBaseline?> GetOrComputeSharedAsync(
        int serverId, string cacheKey, DateTime roundedKey,
        Func<CancellationToken, Task<CachedBaseline>> compute, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (TryGetFresh(serverId, cacheKey, roundedKey, out var cached) && !cached.Faulted)
        {
            return cached;
        }

        var flightKey = (cacheKey, roundedKey);
        var flight = _flights.GetOrAdd(flightKey, newKey => new Lazy<Task<CachedBaseline?>>(() => Task.Run(async () =>
        {
            try
            {
                using var own = new CancellationTokenSource(timeout);
                var entry = await compute(own.Token);
                /* A faulted compute (the statement's own command timeout fires at 60 s, before this token's 90 s) is
                   answered to the callers waiting on it and not kept: stored, it would read as "no baseline" for the
                   whole CacheTtl on the busiest server. The next request starts a compute again. */
                if (!entry.Faulted)
                {
                    Store(serverId, cacheKey, entry);
                }

                return (CachedBaseline?)entry;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("[PgBaselineProvider] Shared baseline compute for {CacheKey} did not finish: {Message}", cacheKey, ex.Message);
                return null;
            }
            finally
            {
                _flights.TryRemove(flightKey, out _);
            }
        }, CancellationToken.None)));

        return await flight.Value.WaitAsync(cancellationToken);
    }

    /// <summary>
    /// The most members one keyed compute carries (#3901). Every keyed arm has this many member slots (slot <c>i</c> aggregates the
    /// <c>i</c>-th key of <c>$7</c>), so the provider packs a set's misses into computes of at most this many keys. Each slot costs
    /// every scanned row one more predicate. Chosen, not measured.
    /// </summary>
    internal const int KeyedSetWidth = 8;

    /// <summary>The keyed half of the cache (#3901): fresh entries for <paramref name="keys"/> as they are, and the misses in computes of
    /// up to <see cref="KeyedSetWidth"/> keys whose rows the arm numbers by member (the key's 1-based position in that compute's <c>$7</c>).
    /// Each miss is cached as its own entry with its compute's clock and time.</summary>
    private Task<Dictionary<string, CachedBaseline>> GetOrComputeKeyedBaselinesAsync(
        int serverId, string metricName, IReadOnlyCollection<string> keys, DateTime analysisTime, CancellationToken cancellationToken)
        => GetOrComputeKeyedBaselinesAsync(
            serverId, metricName, keys, analysisTime,
            async (set, token) =>
            {
                if (BeforeCompute is { } beforeCompute)
                {
                    await beforeCompute(metricName, token);
                }

                return await ComputeBaselinesAsync(serverId, metricName, set, analysisTime, token);
            },
            _keepsComputesForThisFlow.Value, SharedComputeTimeout, cancellationToken);

    /// <summary>One chunk's compute result, the shape <see cref="ComputeBaselinesAsync"/> returns.</summary>
    internal delegate Task<(Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>? ByMember, LocalClockWindow Clock, int? UtcOffsetMinutes, string? TimeZoneId, bool Faulted)> KeyedChunkCompute(string[] set);

    /// <summary>One chunk's compute with the token it runs on: the caller's, or the provider's own for a kept compute (#9972).</summary>
    internal delegate Task<(Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>? ByMember, LocalClockWindow Clock, int? UtcOffsetMinutes, string? TimeZoneId, bool Faulted)> KeyedChunkComputeOn(string[] set, CancellationToken token);

    /// <summary>The keyed read with the chunk compute passed in, every chunk computed by the caller.</summary>
    internal Task<Dictionary<string, CachedBaseline>> GetOrComputeKeyedBaselinesAsync(
        int serverId, string metricName, IReadOnlyCollection<string> keys, DateTime analysisTime, KeyedChunkCompute computeChunk)
        => GetOrComputeKeyedBaselinesAsync(
            serverId, metricName, keys, analysisTime, (set, _) => computeChunk(set), keep: false, SharedComputeTimeout, CancellationToken.None);

    /// <summary>The keyed read with the chunk compute passed in. A member of a faulted chunk is answered and not stored (#7644), so the
    /// next call computes it again. A member of a chunk that answered with no rows is stored. With <paramref name="keep"/> (#9972) each
    /// chunk is a kept compute (<see cref="GetKeyedChunkKeptAsync"/>): the token stops the caller's wait and the chunk is stored when it
    /// finishes. Without it the chunk computes on the token.</summary>
    internal async Task<Dictionary<string, CachedBaseline>> GetOrComputeKeyedBaselinesAsync(
        int serverId, string metricName, IReadOnlyCollection<string> keys, DateTime analysisTime,
        KeyedChunkComputeOn computeChunk, bool keep, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var roundedHour = RoundedKeyTime(metricName, analysisTime);
        var entries = new Dictionary<string, CachedBaseline>(StringComparer.Ordinal);
        var misses = new List<string>();
        var asked = new HashSet<string>(StringComparer.Ordinal);

        foreach (var key in keys)
        {
            /* "No key" is the unkeyed overload's null; inside a set it is a caller defect, not a member. */
            ArgumentNullException.ThrowIfNull(key, nameof(keys));
            if (!asked.Add(key))
            {
                continue;
            }

            var cacheKey = CacheKeyFor(serverId, metricName, key);
            if (TryGetFresh(serverId, cacheKey, roundedHour, out var cached))
            {
                entries[key] = cached;
            }
            else
            {
                misses.Add(key);
            }
        }

        if (misses.Count == 0)
        {
            return entries;
        }

        foreach (var set in misses.Chunk(KeyedSetWidth))
        {
            var members = keep
                ? await GetKeyedChunkKeptAsync(serverId, metricName, set, roundedHour, computeChunk, timeout, cancellationToken)
                : await BuildKeyedChunkAsync(metricName, set, roundedHour, computeChunk, cancellationToken);

            for (var member = 1; member <= set.Length; member++)
            {
                var key = set[member - 1];
                var entry = members[member - 1];
                /* A faulted chunk is kept for FaultedEntryTtl only (see IsFresh): the second read of the key in this pass is a hit. */
                Store(serverId, CacheKeyFor(serverId, metricName, key), entry);
                entries[key] = entry;
            }
        }

        NoteKeyedCardinality(serverId, metricName);

        return entries;
    }

    /// <summary>One chunk's compute on <paramref name="token"/> and its members' entries in the set's order, each with its
    /// compute's clock and time, built and not yet stored.</summary>
    internal async Task<CachedBaseline[]> BuildKeyedChunkAsync(
        string metricName, string[] set, DateTime roundedHour, KeyedChunkComputeOn computeChunk, CancellationToken token)
    {
        var (byMember, clock, utcOffsetMinutes, timeZoneId, faulted) = await computeChunk(set, token);

        var computedAt = DateTime.UtcNow;
        var members = new CachedBaseline[set.Length];
        for (var member = 1; member <= set.Length; member++)
        {
            var memberBuckets = BucketsOf(byMember, member);
            members[member - 1] = new CachedBaseline
            {
                ComputedAt = roundedHour,
                RealTime = computedAt,
                Buckets = memberBuckets,
                FreshUntilUtc = memberBuckets is not null && IsDailyCacheArm(metricName) ? computedAt.AddDays(1) : null,
                Clock = clock,
                UtcOffsetMinutes = utcOffsetMinutes,
                TimeZoneId = timeZoneId,
                Key = set[member - 1],
                Faulted = faulted
            };
        }

        return members;
    }

    /// <summary>
    /// #9972: one chunk of keyed misses on a pass with a detector deadline, the keyed twin of <see cref="GetOrComputeKeptAsync"/>.
    /// The caller joins the compute running for the same keys in the same order (<see cref="KeyedFlightKeyFor"/>), or starts it on a
    /// token the caller cannot cancel, for at most <paramref name="timeout"/>. A throw or timeout answers a faulted entry per member.
    /// Past <see cref="KeptBaselineComputes.MaxInFlight"/> the chunk computes on the caller's token and stores nothing.
    /// </summary>
    internal async Task<IReadOnlyList<CachedBaseline>> GetKeyedChunkKeptAsync(
        int serverId, string metricName, string[] set, DateTime roundedHour, KeyedChunkComputeOn computeChunk,
        TimeSpan timeout, CancellationToken cancellationToken)
    {
        var flightKey = new KeptBaselineComputes.FlightKey(_postgres, SharedKind, KeyedFlightKeyFor(serverId, metricName, set), roundedHour);
        var flight = _keptComputes.JoinOrStart(flightKey, async () =>
        {
            try
            {
                using var own = new CancellationTokenSource(timeout);
                var members = await BuildKeyedChunkAsync(metricName, set, roundedHour, computeChunk, own.Token);
                foreach (var entry in members)
                {
                    /* A faulted chunk is answered to the callers still waiting and not kept past them. */
                    if (!entry.Faulted)
                    {
                        Store(serverId, CacheKeyFor(serverId, metricName, entry.Key), entry);
                    }
                }

                return (IReadOnlyList<CachedBaseline>?)members;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(
                    "[PgBaselineProvider] Keyed baseline compute for {MetricName} on server {ServerId} did not finish: {Message}",
                    metricName, serverId, ex.Message);
                return null;
            }
        });

        if (flight is null)
        {
            return await BuildKeyedChunkAsync(metricName, set, roundedHour, computeChunk, cancellationToken);
        }

        return await flight.WaitAsync(cancellationToken)
               ?? Array.ConvertAll(set, key => new CachedBaseline { ComputedAt = roundedHour, RealTime = DateTime.UtcNow, Key = key, Faulted = true });
    }

    /// <summary>#9972: a keyed chunk's identity among the kept computes: the series and its keys in the order asked, each
    /// with its length ahead of it so two sets never spell one string. The same pass again asks for the same keys in the
    /// same order and joins.</summary>
    internal static string KeyedFlightKeyFor(int serverId, string metricName, IReadOnlyList<string> set)
        => $"{serverId}:{metricName}:[{string.Join(",", set.Select(key => $"{key.Length}:{key}"))}]";

    /// <summary>The analysis hour: the cache key's time AND, since #3941, the end of the compute's window
    /// (<see cref="ComputeBucketsAsync"/>), so the key names the rows its entry was computed from.</summary>
    internal static DateTime RoundedHour(DateTime analysisTime)
        => new(analysisTime.Year, analysisTime.Month, analysisTime.Day, analysisTime.Hour, 0, 0);

    /// <summary>Midnight UTC of <paramref name="analysisTime"/>'s day (#4248) — the key time and window end for an
    /// arm that reads a RAW hypertable at full grain over the 30-day window (<see cref="IsDailyCacheArm"/>),
    /// playing <see cref="RoundedHour"/>'s role at day grain instead of hour grain. The underlying rows move by
    /// about 1/720 an hour, so an hourly key bought nothing but 24x the recomputes.</summary>
    internal static DateTime RoundedDay(DateTime analysisTime)
        => new(analysisTime.Year, analysisTime.Month, analysisTime.Day, 0, 0, 0);

    /// <summary>#4248, #4731: the arms of THIS class that read a RAW hypertable at full grain over the 30-day window (the <c>clean</c>
    /// CTE of Cpu, IoLatency and IoWriteLatency, and the <c>logged</c> CTE of Blocking and Deadlock, see <see cref="EventBaselineSql"/>).
    /// They key the cache by day, not hour, because an hourly full-grain recompute cost about 50 MB of temp per
    /// <see cref="MetricNames.IoLatency"/> call. A derived provider reads <see cref="IsDailyCacheArm"/> instead.</summary>
    internal static bool IsDailyCacheMetric(string metricName)
        => metricName is MetricNames.Cpu or MetricNames.IoLatency or MetricNames.IoWriteLatency or MetricNames.IoLatencyChart or MetricNames.Blocking or MetricNames.BlockingSnapshot or MetricNames.Deadlock;

    /// <summary>The seam a derived provider overrides (#4298): does the arm use the day-grain key from <see cref="RoundedKeyTime"/>
    /// (and <see cref="CachedBaseline.FreshUntilUtc"/>)? The base answers from <see cref="IsDailyCacheMetric"/>.
    /// <see cref="PgTargetBaselineProvider"/> returns true for every arm: each reads a raw PostgreSQL-target hypertable at full grain,
    /// measured up to 2.45 s and 262 MB of temp per hourly recompute (<c>pg_statement_mean_ms</c> keyed).</summary>
    protected virtual bool IsDailyCacheArm(string metricName) => IsDailyCacheMetric(metricName);

    /// <summary>The cache key's time AND the compute's window end (#3941, #4248, #4298): the day for a daily-cache arm
    /// (<see cref="IsDailyCacheArm"/>), the hour for every other. Both the key and the window read this ONE seam, because a key naming a
    /// different instant than the window would share an answer a fresh compute at that key would not give. An instance method so the
    /// decision dispatches through <see cref="IsDailyCacheArm"/>.</summary>
    internal DateTime RoundedKeyTime(string metricName, DateTime analysisTime)
        => IsDailyCacheArm(metricName) ? RoundedDay(analysisTime) : RoundedHour(analysisTime);

    /// <summary>This provider's engine in the shared tier's key (#3941): a SQL Server series and a PostgreSQL-target
    /// series of one server id are never each other's.</summary>
    private string SharedKind => GetType().FullName ?? GetType().Name;

    /// <summary>A fresh entry for the analysis hour, from this provider's own cache or, on a miss, the process's shared tier (#3941).
    /// Precedence: a local success, then a shared one (copied locally), then a local failure, "no baseline this pass", kept for
    /// <see cref="FaultedEntryTtl"/> (#7644) so the detector's second read is a hit. A shared success beats a local failure because it is
    /// the answer the failed compute was after.</summary>
    private bool TryGetFresh(int serverId, string cacheKey, DateTime roundedHour, [NotNullWhen(true)] out CachedBaseline? cached)
    {
        var local = _cache.TryGetValue(cacheKey, out var own)
                    && own.ComputedAt == roundedHour
                    && IsFresh(own, DateTime.UtcNow);
        if (local && own!.Buckets is not null)
        {
            cached = own;
            return true;
        }

        if (_shared is not null && _shared.TryGet(SharedKind, serverId, cacheKey, roundedHour, out var shared))
        {
            _cache[cacheKey] = shared;
            cached = shared;
            return true;
        }

        cached = local ? own : null;
        return local;
    }

    /// <summary>The cache key's time AND the compute's window end (#3941, #4248, #4298): the day for a daily-cache arm
    /// (<see cref="IsDailyCacheArm"/>), the hour for every other. Key and window read this ONE seam so a key never names a different
    /// instant than its window.</summary>
    internal static bool IsFresh(CachedBaseline entry, DateTime nowUtc)
        => entry.Faulted
            ? (nowUtc - entry.RealTime) < FaultedEntryTtl
            : entry.FreshUntilUtc is DateTime freshUntil
                ? nowUtc < freshUntil
                : (nowUtc - entry.RealTime) < CacheTtl;

    /// <summary>Files a compute in this provider's cache and, when it SUCCEEDED, in the shared tier (#3941). A failed
    /// compute (null buckets) is this caller's "no baseline this pass" and nobody else's.</summary>
    private void Store(int serverId, string cacheKey, CachedBaseline entry)
    {
        _cache[cacheKey] = entry;
        if (entry.Buckets is not null)
        {
            _shared?.Put(SharedKind, serverId, cacheKey, entry);
        }

        SweepIfDue(DateTime.UtcNow);
    }

    private long _lastSweepTicks = DateTime.UtcNow.Ticks;

    /// <summary>The shared tier's sweep over this provider's own cache (#3941): at most once per quarter of <see cref="CacheTtl"/>, drops
    /// entries no lookup can take. Long-lived providers (the MCP and web singletons, the viewer's) otherwise keep every keyed series ever
    /// asked for, since keys follow each server's top statements, and <see cref="KeyedEntryCount"/> would count dead series toward the
    /// cardinality note's bar.</summary>
    internal void SweepIfDue(DateTime nowUtc)
    {
        if (BaselineCache.SweepIsDue(ref _lastSweepTicks, nowUtc))
        {
            BaselineCache.RemoveDead(_cache, nowUtc);
        }
    }

    /// <summary>The member an UNKEYED compute's rows are filed under — keyed members are numbered from 1, so it can
    /// never collide with one.</summary>
    private const long UnkeyedMember = 0;

    /// <summary>One member's buckets out of a compute (#3901): null when the compute failed or the metric has no arm ("no baseline"), an
    /// EMPTY map when it ran and found no rows for this member, which a per-member compute also returned, so the lookup and cache cannot
    /// tell them apart.</summary>
    private static Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>? BucketsOf(
        Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>? byMember, long member)
    {
        if (byMember is null)
        {
            return null;
        }

        return byMember.TryGetValue(member, out var buckets) ? buckets : new Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>();
    }

    /// <summary>The cardinality note itself (#3691 lane 33): Warning, because a consumer over the bar is a defect in
    /// the consumer, not a statement about the host — the opposite of the clock resolver's Information note.</summary>
    private void NoteKeyedCardinality(int serverId, string metricName)
    {
        var keyedEntries = KeyedEntryCount;
        var now = DateTime.UtcNow;
        lock (_keyedWarnGate)
        {
            /* #4732: a stamp ahead of the clock (it stepped back since the warning) is replaced by this reading. */
            if (_keyedCardinalityWarnedAt is DateTime warnedAt)
            {
                _keyedCardinalityWarnedAt = PerformanceMonitor.Common.LastFiredStamp.Settle(warnedAt, now);
            }

            if (!ShouldWarnKeyedCardinality(keyedEntries, _keyedCardinalityWarnedAt, now))
            {
                return;
            }

            _keyedCardinalityWarnedAt = now;
        }

        _logger?.LogWarning(
            "[PgBaselineProvider] {KeyedEntries} keyed baseline series are cached (bar {WarnCount}; latest server {ServerId}, metric {MetricName}): each is a month of per-member buckets computed per cache period, so a consumer of the keyed overload is not bounding itself to its window's top-N (#3691 lane 33). Noted once per cache period.",
            keyedEntries, KeyedBaselineCacheWarnCount, serverId, metricName);
    }

    private async Task<(Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>? ByMember, LocalClockWindow Clock, int? UtcOffsetMinutes, string? TimeZoneId, bool Faulted)> ComputeBaselinesAsync(
        int serverId, string metricName, IReadOnlyList<string>? keys, DateTime analysisTime, CancellationToken cancellationToken)
    {
        /* Two seams, never one: a keyed lookup resolves ONLY through the keyed seam, so a metric with an unkeyed arm
           and no keyed one answers "no baseline" to a keyed call rather than the population's buckets under a member's
           name — and the reverse, so lane 27's server-wide arm keeps answering the unkeyed call it always answered. */
        var query = keys is null ? ResolveBaselineQuery(metricName) : ResolveKeyedBaselineQuery(metricName);
        if (query == null) return (null, LocalClockWindow.Utc(analysisTime), null, null, false);

        return await ComputeBucketsAsync(serverId, metricName, keys, analysisTime, query, cancellationToken);
    }

    /// <summary>#4248: is <paramref name="entry"/> still good to return? A successful daily-cache compute
    /// (<see cref="CachedBaseline.FreshUntilUtc"/> set) is not eroded by <see cref="CacheTtl"/>: its key stops matching when the UTC day
    /// rolls over. Hourly metrics use <see cref="CachedBaseline.RealTime"/> plus <see cref="CacheTtl"/>. A FAULTED entry (#7644) is
    /// fresh for <see cref="FaultedEntryTtl"/> only. Shared with <see cref="BaselineCache"/>'s live check and sweep so the shared tier
    /// never evicts a fresh daily entry early.</summary>
    internal const string ServerClockSql = @"
SELECT utc_offset_minutes, time_zone_id
FROM server_properties
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>The newest <c>server_properties</c> row with an offset, for the clock the buckets key on (#3653), with
    /// <c>time_zone_id</c> (V134). Skips NULL offsets: a store migrated from before the column holds older snapshots. A PostgreSQL
    /// target has no such row (UTC keying), so <see cref="PgTargetBaselineProvider"/> overrides <see cref="ReadServerClockAsync"/> (#3691).</summary>
    protected virtual async Task<(int? UtcOffsetMinutes, string? TimeZoneId)> ReadServerClockAsync(
        NpgsqlConnection connection, int serverId, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(ServerClockSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(serverId);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null);
        }

        return (reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0)),
                reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    /// <summary>The seam (#3691) for WHERE the target's clock comes from. The base reads <see cref="ServerClockSql"/>.
    /// <see cref="PgTargetBaselineProvider"/> reads the PostgreSQL collector's <c>pg_server_config</c> <c>TimeZone</c> row. The contract
    /// is the tuple <see cref="BaselineLocalClock.Resolve"/> takes: a zone id (preferred, it knows WHEN the offset changes), a fixed
    /// offset in minutes, or (null, null) for UTC keying. <paramref name="windowEndUtc"/> is the analysis time, naive UTC, so an
    /// override can anchor at or before an anchored pass's window (#2506). The base ignores it.</summary>
    protected virtual string? ResolveBaselineQuery(string metricName) => GetBaselineQuery(metricName);

    /// <summary>The seam (#3691) for which SQL computes <paramref name="metricName"/>'s buckets for the MEMBERS of a population. The
    /// base declares none, so a keyed call is "no baseline" as an unknown name is. <see cref="PgTargetBaselineProvider"/> overrides it
    /// for the statement family. An override reads its table once for every key in <c>$7</c> (<c>text[]</c> of up to
    /// <see cref="KeyedSetWidth"/> keys) and ends in <see cref="PerMemberScaffold"/> (#3901).</summary>
    protected virtual string? ResolveKeyedBaselineQuery(string metricName) => null;

    /// <summary>
    /// Did this failure mean "the statement ran out of time" rather than "the connection broke"? Npgsql enforces its command timeout by
    /// CANCELLING the statement, so the client reports a torn stream, "Exception while reading from stream", which reads as a network
    /// failure.
    ///
    /// <para>Structural, not message matching: <c>57014</c> is <c>query_canceled</c>, and a <see cref="TimeoutException"/> anywhere in
    /// the chain is Npgsql's own deadline. Everything else stays "failed".</para>
    ///
    /// <para>PostgreSQL raises <c>57014</c> for the target's <c>statement_timeout</c>, for <c>pg_cancel_backend()</c> and for Npgsql's
    /// own CancelRequest, so only the message tells WHOSE clock ran out. <c>CollectorFaultCancelOrigin</c> reads it for that and treats
    /// every unrecognised wording as unproven (#3118).</para>
    /// </summary>
    internal static bool IsCommandTimeout(Exception ex) =>
        ex is PostgresException { SqlState: "57014" }
        || ex is TimeoutException
        || ex.InnerException is TimeoutException;

    /// <summary>The (legacy, successor) supply pair a metric reads, or <c>null</c> for metrics whose supply was never superseded. Keyed on
    /// the METRIC, not the relation, because each arm's legacy text differs from its successor text (BatchRequests reads perfmon, WaitStats
    /// and WaitMsPerSec read wait_stats).</summary>
    internal static (string Legacy, string Successor)? SupersededSupplyFor(string metricName) => metricName switch
    {
        MetricNames.BatchRequests => (TimescaleSupport.LegacyPerfmonBaselineView, TimescaleSupport.PerfmonIntervalBaselineView),
        /* #8106: the wait pair's legacy is now #3653's interval-honest aggregate, superseded by the cadence supply. */
        MetricNames.WaitStats or MetricNames.WaitMsPerSec => (TimescaleSupport.WaitStatsIntervalBaselineView, TimescaleSupport.WaitStatsCadenceBaselineView),
        _ => null,
    };

    /// <summary>THE SUPPLY RULE (#3653) per metric against THIS server's reach into the two supplies: read the successor when the
    /// legacy relation is absent or the successor reaches at least as far back into the server's window. The rule lives once on
    /// <see cref="TimescaleSupport.PrefersSuccessor"/>, which the hourly rollup readers call too. The per-server inputs
    /// (<see cref="SupplyOldestBucketSql"/>) stay here.</summary>
    internal static bool PrefersSuccessor(bool legacyExists, DateTime? legacyOldest, DateTime? successorOldest, DateTime windowStart)
        => TimescaleSupport.PrefersSuccessor(legacyExists, legacyOldest, successorOldest, windowStart);

    /// <summary>
    /// One server's oldest bucket in a baseline relation. <c>WHERE server_id = $1</c> keeps this cheap on a real-time continuous
    /// aggregate: the materialized half answers off its <c>(server_id, bucket)</c> index, and the un-materialized tail is one
    /// server's last hour or two of rows.
    /// </summary>
    internal static string SupplyOldestBucketSql(string relation)
        => $"SELECT min(bucket) FROM {relation} WHERE server_id = $1";

    /// <summary>
    /// Picks the SQL for this compute: <paramref name="query"/> unchanged for a metric without a superseded supply, else the
    /// successor or legacy text by <see cref="PrefersSuccessor"/>. Only swaps when <paramref name="query"/> IS this class's own
    /// successor text, so a derived provider's own SQL (<see cref="ResolveBaselineQuery"/>) is kept.
    ///
    /// <para>Two sequential probes: the legacy relation is absent on a store first installed at or after this build or one that
    /// retired it, and a statement naming a missing relation fails at parse time, so existence is asked before <c>min(bucket)</c>.
    /// The successor always exists once the ensure sweep has run, so a failure there is real and left to the caller's catch.</para>
    /// </summary>
    private async Task<string> ChooseSupplyAsync(
        NpgsqlConnection connection, int serverId, string metricName, string query, DateTime windowStart, CancellationToken cancellationToken)
    {
        var pair = SupersededSupplyFor(metricName);
        if (pair is null || !string.Equals(query, GetBaselineQuery(metricName), StringComparison.Ordinal))
        {
            return query;
        }

        var legacyQuery = GetLegacyBaselineQuery(metricName);
        if (legacyQuery is null)
        {
            return query;
        }

        var (legacy, successor) = pair.Value;

        bool legacyExists;
        using (var probe = new NpgsqlCommand(TimescaleSupport.BaselineRelationExistsSql(legacy), connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
        {
            legacyExists = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (!legacyExists)
        {
            return query;
        }

        var legacyOldest = await OldestBucketAsync(connection, legacy, serverId, cancellationToken);
        var successorOldest = await OldestBucketAsync(connection, successor, serverId, cancellationToken);

        var prefersSuccessor = PrefersSuccessor(legacyExists, legacyOldest, successorOldest, windowStart);
        if (!prefersSuccessor)
        {
            _logger?.LogDebug(
                "[PgBaselineProvider] {MetricName} for server {ServerId} reads the superseded {Legacy} supply this pass: it reaches back to {LegacyOldest} where {Successor} reaches only {SuccessorOldest} against a window from {WindowStart} (#3653; the successor takes over once its backfill and live refresh reach as far).",
                metricName, serverId, legacy, legacyOldest, successor, successorOldest, windowStart);
        }

        return prefersSuccessor ? query : legacyQuery;
    }

    /// <summary>The collector whose raw rows back each event arm, and the baseline relation the arm reads them through (#6706).</summary>
    internal static (string Collector, string View)? EventSupplyFor(string metricName) => metricName switch
    {
        MetricNames.Blocking => ("blocked_process_report", TimescaleSupport.BlockedProcessBaselineView),
        MetricNames.Deadlock => ("deadlocks", TimescaleSupport.DeadlockBaselineView),
        /* #7588: the snapshot arm's view is plain on every store, so it always needs the clamp. */
        MetricNames.BlockingSnapshot => ("dmv_blocking_snapshot", TimescaleSupport.DmvBlockingBaselineView),
        _ => null,
    };

    /// <summary>
    /// #6706: is this baseline relation an ordinary view over the raw table, rather than a continuous aggregate or absent? A
    /// continuous aggregate is itself a <c>relkind='v'</c> view, so the catalog check alone is not enough: the aggregate half is
    /// <see cref="TimescaleSupport.ResolveMaterializationAsync"/> (#3684).
    /// </summary>
    internal static string IsPlainBaselineViewSql(string view)
        => $"SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relname = '{view}' AND c.relkind = 'v')";

    /// <summary>
    /// #6706: when the Blocking or Deadlock arm's event relation is a plain view over the raw table, events reach back only to the raw
    /// purge horizon while the <c>logged</c> side reads <c>collection_log</c>, kept twice as long. With retention below the 30-day
    /// window, every day between the horizon and the window start has logged runs and no events, and would count as a measured zero.
    /// So the window starts no earlier than now minus the retention in force
    /// (<see cref="DarlingRetentionHorizons.FleetRetentionDaysSql"/>, the rule the purge applies). A continuous aggregate keeps 35 days
    /// whatever raw retention is (<see cref="TimescaleSupport.ResolveMaterializationAsync"/> is null for a plain view or a store
    /// without the extension), and every other metric is untouched. The arm's text still reads <c>$2</c>.
    /// </summary>
    private async Task<DateTime> ClampToPlainViewPurgeHorizonAsync(
        NpgsqlConnection connection, string metricName, DateTime windowStart, CancellationToken cancellationToken)
    {
        if (EventSupplyFor(metricName) is not var (collector, view))
        {
            return windowStart;
        }

        using (var plain = new NpgsqlCommand(IsPlainBaselineViewSql(view), connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
        {
            if (await plain.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return windowStart;
            }
        }

        if (await TimescaleSupport.ResolveMaterializationAsync(connection, view, cancellationToken) is not null)
        {
            return windowStart;
        }

        long retentionDays;
        using (var retention = new NpgsqlCommand("SELECT " + DarlingRetentionHorizons.FleetRetentionDaysSql(collector), connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds })
        {
            retentionDays = Convert.ToInt64(await retention.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        var horizon = DateTime.SpecifyKind(_time.GetUtcNow().UtcDateTime.AddDays(-retentionDays), DateTimeKind.Unspecified);
        return horizon > windowStart ? horizon : windowStart;
    }

    private static async Task<DateTime?> OldestBucketAsync(NpgsqlConnection connection, string relation, int serverId, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(SupplyOldestBucketSql(relation), connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        probe.Parameters.AddWithValue(serverId);
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>
    /// Runs one bucket statement and files its rows by MEMBER: every row of an unkeyed statement under <see cref="UnkeyedMember"/>, a
    /// keyed one under its <c>member</c> column, the 1-based position in <paramref name="keys"/> (#3901, <see cref="PerMemberScaffold"/>).
    /// Null on failure, through the one classified catch.
    /// </summary>
    private async Task<(Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>? ByMember, LocalClockWindow Clock, int? UtcOffsetMinutes, string? TimeZoneId, bool Faulted)> ComputeBucketsAsync(
        int serverId, string metricName, IReadOnlyList<string>? keys, DateTime analysisTime, string query, CancellationToken cancellationToken)
    {
        var absStdDevFloor = BaselineMath.AbsStdDevFloorFor(metricName);
        int? rawUtcOffsetMinutes = null;
        string? rawTimeZoneId = null;

        /* #3941: the window ends at the analysis HOUR, not the analysis instant. The cache has always keyed an entry on
           that hour, but computed it over whichever instant inside the hour asked first, so a later caller in the same
           hour was answered from a window up to 59 minutes off its own. Ending the window on the key makes every caller
           in the hour ask for the SAME rows — what lets the process share one compute between the scheduled pass,
           analyze_server and compare_analysis (BaselineCache) without changing anyone's answer. The lookup still keys
           the bucket on the analysis instant (LookUp); its hour-of-week is the hour's. */
        var windowEnd = RoundedKeyTime(metricName, analysisTime);
        var windowStart = windowEnd.AddDays(-BaselineMath.BaselineWindowDays);
        var clock = LocalClockWindow.Utc(windowEnd);

        /* Timed so the failure path can say how long it got, not just that it failed — see the catch. */
        var elapsed = System.Diagnostics.Stopwatch.StartNew();

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, cancellationToken);

            /* The successor/legacy supply swap is the SQL Server pair's (#3653) and compares the text against this
               class's own unkeyed successor arm; a keyed arm's text never matches it, so the swap is inert for a keyed
               compute by construction — skipped explicitly so the two probes are not paid for nothing. */
            if (keys is null)
            {
                query = await ChooseSupplyAsync(connection, serverId, metricName, query, windowStart, cancellationToken);
                windowStart = await ClampToPlainViewPurgeHorizonAsync(connection, metricName, windowStart, cancellationToken);
            }

            /* #6705 (the #3590 trap): the Blocking arm counts a collection_log run with no event as a measured zero, and the
               log is kept twice as long as the events behind blocked_process_baseline. After that aggregate was rebuilt it
               holds only what raw still held, so a day before that would read as a quiet day, not a missing one. The
               start path recorded where its supply begins; the window starts no earlier. Absent or unreadable is no floor,
               and it is never derived from the aggregate's own oldest bucket (a server that rarely blocks has real zero days).
               The text of the arm is unchanged: it still reads $2. */
            if (keys is null && metricName == MetricNames.Blocking
                && await TimescaleSupport.ReadBlockedBaselineSupplyFloorAsync(connection, cancellationToken) is DateTime supplyFloor
                && supplyFloor > windowStart)
            {
                windowStart = supplyFloor;
            }

            /* #9152: a replay whose analysis time falls between now minus the retention and the oldest row the store keeps
               has no window left once the two floors above move the start up: the start lands at or after the end. That
               is the expected answer for such a replay (nothing is kept for the metric that far back), not a fault: it is
               "no baseline for this metric", the way a metric with no arm answers, and it must not reach
               BaselineLocalClock.Resolve (which throws on an end before the start) or the catch below (which logs a
               failed baseline). Not Faulted, so the answer is cached like any other empty one. */
            if (windowStart >= windowEnd)
            {
                _logger?.LogDebug(
                    "[PgBaselineProvider] No baseline for {MetricName}: the retained history starts at {WindowStart:o}, at or after the window end {WindowEnd:o}",
                    metricName, windowStart, windowEnd);
                return (null, clock, null, null, false);
            }


            /* #3653 Q6: the target's clock over this window, read on the same connection and INSIDE this try on
               purpose — a store that cannot answer a one-row indexed read of server_properties cannot answer the
               aggregate scan either, and one classified catch (AnalysisShutdownResidueTests pins exactly one) is
               the right number of places for "this metric has no baseline this pass" to be said. */
            var (utcOffsetMinutes, timeZoneId) = await ReadServerClockAsync(connection, serverId, AsNaive(windowEnd), cancellationToken);
            rawUtcOffsetMinutes = utcOffsetMinutes;
            rawTimeZoneId = timeZoneId;
            clock = _localClock.Resolve(timeZoneId, utcOffsetMinutes, AsNaive(windowStart), AsNaive(windowEnd));

            using var cmd = new NpgsqlCommand(query, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);
            /* Window bounds arrive as bound naive-UTC parameters (Kind-Unspecified so Npgsql
               maps them to `timestamp`, matching the naive-UTC columns) — never bare now(). */
            cmd.Parameters.AddWithValue(AsNaive(windowStart));
            cmd.Parameters.AddWithValue(AsNaive(windowEnd));
            /* $4..$6: the clock BaselineLocalClock.LocalCollectionTimeSql keys on — the transition instant (naive
               UTC, same `timestamp` mapping as the bounds) and the offset minutes before/after it. Every statement
               this method runs must reference all three; the engine will not say so if one does not. */
            cmd.Parameters.AddWithValue(AsNaive(clock.TransitionAtUtc));
            cmd.Parameters.AddWithValue(clock.OffsetBeforeMinutes);
            cmd.Parameters.AddWithValue(clock.OffsetAfterMinutes);
            /* $7 (#3691 lane 33): the member keys, bound as text[] and ONLY on a keyed compute — an unkeyed statement
               never sees a seventh parameter, so the SQL Server pass binds exactly what it bound before this seam
               existed. Since #3901 it is a member SET (up to KeyedSetWidth of the keys the call missed on), so a
               detector's candidates cost one statement; a keyed arm casts the keys to its column's type
               (($7::BIGINT[])[slot]) and numbers its rows by position in the array. The two-armed census in
               LocalClockBucketKeyTests holds keyed text to $1..$7 and unkeyed text to $1..$6, because the engine accepts
               a surplus bind and would run a keyed arm that forgot the clock parameters on UTC without a word. */
            if (keys is not null)
            {
                cmd.Parameters.AddWithValue(keys.ToArray());
            }

            var byMember = new Dictionary<long, Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>>();

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            /* #1743: the robust-scaffold metrics return eight columns (…, median_val, mad_val)
               and carry sentinel tier rows; the two event-family metrics (blocking, deadlock)
               keep the six-column classical shape — detected by column count, so their buckets
               read Median=0/Mad=0 and the robust path degrades for them. */
            var hasRobustColumns = reader.FieldCount >= 8;
            /* #3901: a keyed statement names the member each row belongs to; by name, so the eight ordinals above
               stay the reader's contract for both kinds of statement. */
            var memberOrdinal = keys is null ? -1 : reader.GetOrdinal("member");
            while (await reader.ReadAsync(cancellationToken))
            {
                var member = memberOrdinal < 0 ? UnkeyedMember : Convert.ToInt64(reader.GetValue(memberOrdinal));
                if (!byMember.TryGetValue(member, out var buckets))
                {
                    buckets = new Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>();
                    byMember[member] = buckets;
                }

                var hour = Convert.ToInt32(reader.GetValue(0));
                var dow = Convert.ToInt32(reader.GetValue(1));
                var mean = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
                var stddev = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
                var count = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4));
                var distinctDays = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5));
                var median = hasRobustColumns && !reader.IsDBNull(6) ? Convert.ToDouble(reader.GetValue(6)) : 0.0;
                var mad = hasRobustColumns && !reader.IsDBNull(7) ? Convert.ToDouble(reader.GetValue(7)) : 0.0;

                buckets[(hour, dow)] = new BaselineBucket
                {
                    HourOfDay = hour,
                    DayOfWeek = dow,
                    Mean = mean,
                    StdDev = stddev,
                    SampleCount = count,
                    DistinctDays = distinctDays,
                    AbsStdDevFloor = absStdDevFloor,
                    Median = median,
                    Mad = mad,
                    Tier = TierFor(hour, dow)
                };
            }

            return (byMember, clock, rawUtcOffsetMinutes, rawTimeZoneId, false);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            /* A command TIMEOUT and a genuine connection fault are the same message here, and that cost real
               diagnosis time on the dogfood box: Npgsql surfaces its own client-side timeout as
               "Exception while reading from stream" — it cancels the statement, the server logs
               `canceling statement due to user request`, and the client only sees the torn stream. Read
               literally, that says "the network broke"; what actually happened is that this query outgrew its
               timeout on a store that had grown. Correlating the two logs by timestamp (267 ms apart) is not
               something the next person should have to redo, so the distinction is reported here.

               Detected structurally rather than by message text: 57014 is the server telling us it cancelled,
               and a TimeoutException anywhere in the chain is Npgsql's own deadline. Anything else keeps the
               old wording, because calling a real connection fault a timeout would be the same defect
               pointing the other way. */
            if (IsCommandTimeout(ex))
            {
                _logger?.LogError(
                    "[PgBaselineProvider] Baseline query for {MetricName} did not finish within its command timeout: gave up after {Seconds:F1}s, so this metric has NO baseline this pass and its anomaly detection is silent (the collected data is unaffected). The store side logs this as 'canceling statement due to user request'. If it repeats, the window this query scans has outgrown the timeout: {Message}",
                    metricName, elapsed.Elapsed.TotalSeconds, ex.Message);
            }
            else
            {
                _logger?.LogError(
                    "[PgBaselineProvider] Failed to compute baselines for {MetricName} after {Seconds:F1}s: {Message}",
                    metricName, elapsed.Elapsed.TotalSeconds, ex.Message);
            }

            return (null, clock, rawUtcOffsetMinutes, rawTimeZoneId, true);
        }
    }

    /// <summary>
    /// #1743: the shared robust-tier scaffold appended to every raw-grain metric's cleaned rowset. The arm contributes a CTE chain
    /// ending in <c>clean(collection_time, v)</c>. The scaffold computes mean, stddev, median and MAD EXACTLY at all three tiers via
    /// GROUPING SETS: (hh,dw) = Full, (hh) = the hour-only sentinel row (day_of_week -1), () = the flat sentinel row (-1,-1). Medians
    /// cannot be pooled from per-bucket medians, so the tiers are computed in SQL (see SelectBucket's sentinel-key contract).
    /// </summary>
    /*
       #2820: the tier expansion is written as an explicit UNION ALL feeding an EQUI-join, not as the
       obvious `ON (t.hour_of_day = -1 OR t.hour_of_day = k.hh) AND (t.day_of_week = -1 OR ...)`.
       Both express "every row joins each tier it belongs to" and both return byte-identical rows —
       the OR form was the original, and it is the reason io_latency spent a week timing out on the
       dogfood box. Postgres cannot hash an OR'd non-equi predicate, so it degrades to a join whose
       planner estimate reached cost 596,208,924 for a 193-row result and which spilled to temp;
       measured on use2, one server, 476,431 rows in the 30-day window: 23.7s OR-join vs 4.2s
       expanded, same 193 rows and the same checksum. DuckDB never needed this because it has a
       native mad() aggregate (Lite computes the same answer single-pass, no join at all); this
       scaffold is the Postgres emulation of that, so it has to earn its join shape explicitly.

       Expanding rows before an equi-join is deliberately the cheaper side of the trade: the fanout
       is identical either way (each row belongs to exactly three tiers), so this buys the hash join
       without adding a single row to the percentile sorts.

       #3653 Q6: hh, dw and d are extracted from LocalCollectionTime — collection_time shifted onto the
       target's clock by the $4..$6 step function — not from bare collection_time. That ONE substitution is
       what re-keys every arm ending in clean(collection_time, v): the SQL Server arms here, the legacy arms,
       and every PgTargetBaselineProvider arm, the quarter-hour I/O grain included (every real offset is a
       multiple of 15 minutes, so a date_bin'd sample and its rows shift into the same local hour). d is the
       LOCAL date, so distinct_days counts the server's days, and a Wednesday 03:00Z row at UTC−5 is a
       Tuesday-22h sample with a Tuesday date.
    */
    internal const string RobustTierScaffold = @"
keyed AS (
    SELECT v,
           EXTRACT(HOUR FROM " + LocalCollectionTime + @")::INT AS hh,
           EXTRACT(DOW FROM " + LocalCollectionTime + @")::INT AS dw,
           " + LocalCollectionTime + @"::DATE AS d
    FROM clean
),
tier_stats AS (
    SELECT COALESCE(hh, -1) AS hour_of_day,
           COALESCE(dw, -1) AS day_of_week,
           AVG(v) AS mean_val,
           STDDEV_SAMP(v) AS stddev_val,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS median_val,
           COUNT(*) AS sample_count,
           COUNT(DISTINCT d) AS distinct_days
    FROM keyed
    GROUP BY GROUPING SETS ((hh, dw), (hh), ())
),
keyed_tiers AS (
    SELECT v, hh AS hour_of_day, dw AS day_of_week FROM keyed
    UNION ALL SELECT v, hh, -1 FROM keyed
    UNION ALL SELECT v, -1, -1 FROM keyed
),
tier_mads AS (
    SELECT t.hour_of_day, t.day_of_week,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY ABS(k.v - t.median_val)) AS mad_val
    FROM keyed_tiers AS k
    JOIN tier_stats AS t
      ON t.hour_of_day = k.hour_of_day
     AND t.day_of_week = k.day_of_week
    GROUP BY t.hour_of_day, t.day_of_week
)
SELECT t.hour_of_day, t.day_of_week, t.mean_val, t.stddev_val, t.sample_count, t.distinct_days,
       t.median_val, m.mad_val
FROM tier_stats AS t
JOIN tier_mads AS m
  ON m.hour_of_day = t.hour_of_day
 AND m.day_of_week = t.day_of_week";

    /// <summary>
    /// #8570: <see cref="RobustTierScaffold"/> for the two arms that read a raw hypertable at per-file-row grain over 30 days
    /// (<see cref="MetricNames.IoLatency"/> and <see cref="MetricNames.IoWriteLatency"/>), where a busy server puts about a million
    /// rows through it. Same eight columns for the same rows, with less sorting and spilling:
    /// <list type="bullet">
    /// <item>The MAD pass joins each tier's median to the rows once per tier and stacks the results. The scaffold's form expands every
    /// row three times and merge joins them, the largest sort and temp file of the statement.</item>
    /// <item>The local clock is written once and the hour, day of week and date are read from it, with <c>date_part</c> in place of
    /// <c>EXTRACT</c>, which builds a <c>numeric</c>.</item>
    /// <item>hour and day of week are <c>SMALLINT</c>, so sorted and materialized rows are narrower.</item>
    /// </list>
    /// The <c>-1</c> tier keys come from GROUPING SETS as in the scaffold. An arm ends in the same <c>clean(collection_time, v)</c>
    /// CTE and binds <c>$4</c> to <c>$6</c> like every other arm.
    /// </summary>
    internal const string RobustTierScaffoldWide = @"
local_clock AS (
    SELECT v, " + LocalCollectionTime + @" AS lt
    FROM clean
),
keyed AS (
    SELECT v,
           date_part('hour', lt)::SMALLINT AS hh,
           date_part('dow', lt)::SMALLINT AS dw,
           lt::DATE AS d
    FROM local_clock
),
tier_stats AS (
    SELECT COALESCE(hh, -1)::INT AS hour_of_day,
           COALESCE(dw, -1)::INT AS day_of_week,
           AVG(v) AS mean_val,
           STDDEV_SAMP(v) AS stddev_val,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS median_val,
           COUNT(*) AS sample_count,
           COUNT(DISTINCT d) AS distinct_days
    FROM keyed
    GROUP BY GROUPING SETS ((hh, dw), (hh), ())
),
tier_mads AS (
    SELECT t.hour_of_day, t.day_of_week,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY ABS(k.v - t.median_val)) AS mad_val
    FROM keyed AS k
    JOIN tier_stats AS t
      ON t.hour_of_day = k.hh
     AND t.day_of_week = k.dw
    GROUP BY t.hour_of_day, t.day_of_week
    UNION ALL
    SELECT t.hour_of_day, t.day_of_week,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY ABS(k.v - t.median_val))
    FROM keyed AS k
    JOIN tier_stats AS t
      ON t.hour_of_day = k.hh
     AND t.day_of_week = -1
    GROUP BY t.hour_of_day, t.day_of_week
    UNION ALL
    SELECT t.hour_of_day, t.day_of_week,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY ABS(k.v - t.median_val))
    FROM keyed AS k
    CROSS JOIN tier_stats AS t
    WHERE t.hour_of_day = -1
    AND   t.day_of_week = -1
    GROUP BY t.hour_of_day, t.day_of_week
)
SELECT t.hour_of_day, t.day_of_week, t.mean_val, t.stddev_val, t.sample_count, t.distinct_days,
       t.median_val, m.mad_val
FROM tier_stats AS t
JOIN tier_mads AS m
  ON m.hour_of_day = t.hour_of_day
 AND m.day_of_week = t.day_of_week";

    /// <summary>
    /// The tail of every KEYED arm (#3901): <see cref="RobustTierScaffold"/>, verbatim, run once per MEMBER of the set bound as
    /// <c>$7</c>. The arm's CTEs end with <c>members(member, ...)</c> (the keys unnested <c>WITH ORDINALITY</c>) and whatever it read
    /// once for the set. <paramref name="clean"/> is one member's <c>clean(collection_time, v)</c> body, naming its member as
    /// <c>mem</c>. The statement returns the scaffold's eight columns plus <c>member</c>.
    ///
    /// <para>A LATERAL join, not a member column through the scaffold: the member's buckets must be the per-member arm's buckets, so
    /// the same text runs rather than a second copy of the math. A member-column scaffold returned identical rows in about the same
    /// time on a 444k-row read, and the planner, blind to CTE cardinality, merge-joined its tiers on the member alone and spilled the
    /// MAD sort to disk.</para>
    /// </summary>
    internal static string PerMemberScaffold(string clean) => PerMemberScaffoldHead + clean + @"
)," + RobustTierScaffold + PerMemberScaffoldClose;

    /// <summary>The opening of <see cref="PerMemberScaffold"/> — where a keyed arm's own CTEs end and one member's
    /// <c>clean</c> begins; the census in <c>LocalClockBucketKeyTests</c> finds it in every keyed arm.</summary>
    internal const string PerMemberScaffoldHead = @"
SELECT per_member.*, mem.member
FROM members AS mem
CROSS JOIN LATERAL (
WITH clean AS (";

    /// <summary>The close of <see cref="PerMemberScaffold"/>, after the scaffold: every keyed arm ends in
    /// <see cref="RobustTierScaffold"/> followed by exactly this.</summary>
    internal const string PerMemberScaffoldClose = @"
) AS per_member";

    /// <summary>
    /// The blocking and deadlock baselines (#4731): events per COVERED hour, by the target's local hour and day of week. The caller
    /// supplies the collector name, log and event sources and event-count expression so the two arms cannot drift. Lite's
    /// <c>BaselineProvider.EventBaselineSql</c> is the twin (<c>DarlingEventBaselineCoveredDaysTests</c> holds the bodies identical).
    ///
    /// <para><b>Covered slots.</b> A slot is one local (date, hour), covered when the event's OWN collector
    /// (<paramref name="collector"/>) logged a <c>status = 'SUCCESS'</c> run in it, or when it holds events. A bucket's mean is its
    /// events over the days that covered the hour, and <c>sample_count</c> = <c>distinct_days</c> is that day count. A covered quiet
    /// hour is a row with mean 0, which <see cref="BaselineBucket.IsZeroHistory"/> reads as a measured zero. A slot the collector
    /// never logged, or logged only failures in, with no events is NOT covered: silence from a collector that was not running is not
    /// a zero. A successful run does not prove its source could see events (a blocked process threshold of 0, an event session that
    /// never captured), so covered quiet slots count only on a server whose source holds at least one event in the window. Otherwise
    /// the arm returns no rows.</para>
    ///
    /// <para>A run the whole-cycle budget abandoned stored nothing, so it is not coverage:
    /// <c>AND NOT</c> <see cref="EnumeratedCollectorDriver.AbandonedByNotePredicateSql"/> drops rows a <c>SUCCESS</c> status can still
    /// carry beside that note, as the collection-health rollup does. Lite's twin carries the same text, where it never matches.</para>
    ///
    /// <para><b>Shape.</b> Each source has its own CTE so the unqualified <c>collection_time</c> inside <see cref="LocalCollectionTime"/>
    /// is unambiguous, and each extracts hour, dow AND the date by hand (the census in <c>LocalClockBucketKeyTests</c> forbids a bare
    /// <c>collection_time</c>). Log rows arrive with a zero count, so one <c>GROUP BY</c> yields the mean and the day count. Six
    /// columns, no tiers: <c>stddev_val</c> stays 0 and the tier is picked in C#.</para>
    ///
    /// <para><b>Cost.</b> One more pass over one collector's 30-day <c>collection_log</c> runs, on the prefix of
    /// <c>idx_collection_log_watermark</c>. The log outlives the window (<c>DarlingRetentionHorizons.CollectionLogRetentionDays</c>
    /// is twice the base), so it needs no floor. Both families are raw-table arms (<see cref="IsDailyCacheMetric"/>, #4731), cached
    /// per (server, metric) at the UTC day.</para>
    /// </summary>
    /// <param name="collector">The event's collector name in <c>collection_log</c>.</param>
    /// <param name="logSource">The collection log relation.</param>
    /// <param name="eventSource">The event rows' relation (a baseline aggregate).</param>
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
    /// The per-metric baseline queries: Lite's, verbatim, except the QUALIFY sites rewritten for Postgres. Internal so Darling.Tests
    /// can pin every query's dialect.
    /// <para>#1743: the non-event metrics route their cleaned rowsets through <see cref="RobustTierScaffold"/> and return EIGHT columns
    /// (..., median_val, mad_val). CPU and I/O latency read their RAW hypertables at Lite's grain, because a sum/sumsq rollup cannot
    /// produce a median. Blocking and deadlock are event-family (#4731, <see cref="EventBaselineSql"/>) and the reader detects their
    /// six-column shape by count.</para>
    /// </summary>
    internal static string? GetBaselineQuery(string metricName)
    {
        // Cumulative metrics (batch requests, wait stats, query duration) exclude restart poisoning: samples where the value
        // drops to near-zero after a significantly higher prior sample.
        return metricName switch
        {
            /* #1743 follow-up: CPU reads the RAW hypertable, at Lite's exact per-sample grain, so
               the robust scaffold applies — the old sum/sumsq rollup could reconstruct mean/stddev
               but structurally cannot produce a median. Reading raw here does NOT reopen #1757:
               that finding was 4 days of supply under a 30-day window, and cpu_utilization carries
               its own 30-DAY service-side retention (CollectorScheduleDefaults: 1-minute cadence,
               30-day retention; verified on a production store — no TimescaleDB retention policy
               on the table, service-side purge at 30d, compressed after 1 day). The mean/stddev
               this computes are the SAME per-sample statistics the rollup reconstruction produced.
               The now-unused cpu_utilization_baseline aggregate remains registered for upgrade
               compatibility; retiring it is separate cleanup. */
            MetricNames.Cpu => @"
WITH clean AS (
    SELECT collection_time, sqlserver_cpu_utilization::DOUBLE PRECISION AS v
    FROM cpu_utilization_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)," + RobustTierScaffold,

            /* QUALIFY rewrite 1 of 4 — cumulative counter, restart exclusion.
               Excludes samples where the delta drops to 0 when the prior sample was > 1000
               (restart signature for cumulative counters). Lite's DuckDB original (#3527 unit:
               v is delta / the row's measured sample_interval_seconds — a per-second rate):

                   WITH clean AS (
                       SELECT collection_time, delta_cntr_value * 1.0 / NULLIF(sample_interval_seconds, 0) AS v
                       FROM v_perfmon_stats
                       WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                       AND   counter_name = 'Batch Requests/sec'
                       AND   delta_cntr_value >= 0
                       AND   sample_interval_seconds > 0
                       QUALIFY NOT (delta_cntr_value = 0
                           AND COALESCE(LAG(delta_cntr_value) OVER (ORDER BY collection_time), 0) > 1000)
                   )

               QUALIFY evaluates AFTER window computation: LAG runs over every WHERE-surviving
               row (including rows QUALIFY itself is about to drop), THEN the predicate prunes.
               The rewrite computes the SAME LAG over the SAME WHERE-filtered rowset inside a
               CTE and applies the IDENTICAL predicate in the outer WHERE — window-before-filter
               is preserved, so only the FIRST zero after a >1000 sample is dropped, and a zero
               following another zero keeps LAG = 0 and SURVIVES (genuine idle, not a restart).
               Row selection is exactly the original's.

               #3527 divisor, re-taken by #3653: this arm reads the perfmon_interval_baseline supply
               (CreatePerfmonIntervalBaselineSql), which carries the collection's MEASURED
               sample_interval_seconds and has already dropped every interval-0 (unknowable) row. So v is
               delta / the stored interval — Lite's exact unit — and the LAG(collection_time) gap the
               legacy arm had to derive (GetLegacyBaselineQuery) is now only the fallback for a
               pre-column collection whose interval is NULL. Two row-selection consequences, both
               deliberate: (a) the window's FIRST collection is no longer skipped when it has a stored
               interval (only a NULL-interval first row still lacks a divisor); (b) the > 1000 heuristic is
               GATED on sample_interval_seconds IS NULL — a measured zero after a busy sample is a real
               idle sample (a restart writes interval 0 and never reaches this text), so the heuristic
               guards only the rows for which the collector left no verdict. The ::DOUBLE PRECISION cast
               is the io-arm rule: STDDEV_SAMP over numeric can overflow System.Decimal at
               materialization. */
            MetricNames.BatchRequests => @"
WITH windowed AS (
    SELECT collection_time, delta_cntr_value, sample_interval_seconds,
           COALESCE(LAG(delta_cntr_value) OVER (ORDER BY collection_time), 0) AS prior_delta,
           COALESCE(sample_interval_seconds::DOUBLE PRECISION,
                    extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))) AS interval_sec
    FROM perfmon_interval_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
clean AS (
    SELECT collection_time, delta_cntr_value::DOUBLE PRECISION / interval_sec AS v
    FROM windowed
    WHERE NOT (delta_cntr_value = 0 AND prior_delta > 1000 AND sample_interval_seconds IS NULL)
    AND   interval_sec > 0
)," + RobustTierScaffold,

            /* QUALIFY rewrite 2 of 4 — cumulative counter, multiple rows per collection (per
               wait type): aggregate to total wait ms per collection FIRST, then restart
               exclusion. Lite's DuckDB original applied QUALIFY inside the grouped CTE (since #3540
               Lite's WHERE also carries sample_interval_seconds IS DISTINCT FROM 0, dropping the
               calculator's unknowable rows before the sum; since #3653 this arm reads the
               wait_stats_interval_baseline aggregate, which bakes that same WHERE in and carries the
               interval — the legacy wait_stats_baseline could not, and GetLegacyBaselineQuery keeps the
               text that reads it for the window it still covers):

                   WITH per_collection AS (
                       SELECT collection_time,
                              SUM(delta_wait_time_ms) AS total_wait_ms
                       FROM v_wait_stats
                       WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                       AND   delta_wait_time_ms >= 0
                       GROUP BY collection_time
                       QUALIFY NOT (total_wait_ms = 0
                           AND COALESCE(LAG(total_wait_ms) OVER (ORDER BY collection_time), 0) > 10000)
                   )
                   SELECT ... FROM per_collection GROUP BY hour_of_day, day_of_week

               In DuckDB that QUALIFY's LAG runs over the GROUPED rows (one per collection_time)
               before any exclusion. The rewrite splits grouping (per_collection) from windowing
               (with_lag) so LAG still sees EVERY grouped row — a row the filter drops still
               serves as its successor's LAG value — and the outer WHERE applies the identical
               predicate. Only the first 0-total immediately after a >10000ms collection (the
               restart signature) is excluded; consecutive zeros (genuine idle) survive because
               their LAG is 0, not >10000. Row selection is exactly the original's for every
               NULL-interval collection.

               #3653: the heuristic is GATED on sample_interval_seconds IS NULL. A collection with a
               measured interval that survived the supply's IS DISTINCT FROM 0 filter is, by the
               collector's own verdict, a real sample — its zero is idle, not a restart (a restart's rows
               carry interval 0 and never form a per-collection row here) — so the magnitude test is
               redundant for it and would wrongly drop a real quiet minute after a busy one. The gate
               keeps the heuristic exactly where it is still the only guard: pre-column history. */
            MetricNames.WaitStats => @"
WITH per_collection AS (
    SELECT collection_time, total_wait_ms, sample_interval_seconds
    FROM wait_stats_cadence_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
with_lag AS (
    SELECT collection_time, total_wait_ms, sample_interval_seconds,
           COALESCE(LAG(total_wait_ms) OVER (ORDER BY collection_time), 0) AS prior_total_wait_ms
    FROM per_collection
),
clean AS (
    SELECT collection_time, total_wait_ms AS v
    FROM with_lag
    WHERE NOT (total_wait_ms = 0 AND prior_total_wait_ms > 10000 AND sample_interval_seconds IS NULL)
)," + RobustTierScaffold,

            // Point-in-time, multiple rows per collection (per program_name) —
            // aggregate to total connections per collection first
            MetricNames.SessionCount => @"
WITH clean AS (
    SELECT collection_time, total_connections AS v
    FROM session_stats_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)," + RobustTierScaffold,

            /* QUALIFY rewrite 3 of 4 — cumulative (plan cache), multiple rows per collection
               (per query): delta columns aggregated to total elapsed per collection, then
               restart exclusion. Lite's DuckDB original:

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
                   )
                   SELECT ... FROM per_collection GROUP BY hour_of_day, day_of_week

               Same shape as rewrite 2: group first, window over ALL grouped rows in a separate
               CTE, apply the identical exclusion predicate in the outer WHERE — a 0-total right
               after a >100000us collection is the restart signature and is dropped; zeros after
               zeros survive. Row selection is exactly the original's. */
            MetricNames.QueryDuration => @"
WITH per_collection AS (
    SELECT collection_time, total_elapsed
    FROM query_stats_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
with_lag AS (
    SELECT collection_time, total_elapsed,
           COALESCE(LAG(total_elapsed) OVER (ORDER BY collection_time), 0) AS prior_total_elapsed
    FROM per_collection
),
clean AS (
    SELECT collection_time, total_elapsed AS v
    FROM with_lag
    WHERE NOT (total_elapsed = 0 AND prior_total_elapsed > 100000)
)," + RobustTierScaffold,

            /* #1743 follow-up: same move as CPU — raw hypertable at Lite's per-file-row grain so
               the robust scaffold applies (file_io_stats also carries its own 30-day service-side
               retention; see the CPU arm's note). The stall/reads ratio keeps its DOUBLE PRECISION
               cast so a spurious large delta can't make STDDEV_SAMP produce a numeric that
               overflows System.Decimal when Npgsql materializes the aggregate. v stays NULLABLE
               (a write-only file row has no read latency): AVG/STDDEV/median/mad all ignore those
               rows while COUNT(*) keeps counting them — exactly the row_count-vs-ratio_count
               distinction the retired rollup documented, preserved at the raw grain. */
            MetricNames.IoLatency => @"
WITH clean AS (
    SELECT collection_time, delta_stall_read_ms::DOUBLE PRECISION / NULLIF(delta_reads, 0) AS v
    FROM file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   (delta_reads > 0 OR delta_writes > 0)
)," + RobustTierScaffoldWide,

            /* #7644: the Overview strip's unit. The arm above judges each FILE ROW, so a file with ten slow reads weighs as much as the
               busy file with ten thousand fast ones, and the band sat far from the line the strip draws (reads-weighted per collection:
               the files' stall summed over their reads summed). Same source, same DOUBLE PRECISION cast, and rows with reads only, so v is
               never null and sample_count is the number of collections that read. */
            MetricNames.IoLatencyChart => @"
WITH clean AS (
    SELECT collection_time, SUM(delta_stall_read_ms)::DOUBLE PRECISION / SUM(delta_reads) AS v
    FROM file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_reads > 0
    GROUP BY collection_time
)," + RobustTierScaffold,

            /* #6696: the WRITE-latency twin of the arm above, for the ANOMALY_WRITE_LATENCY gate. That gate used to score
               write windows against the read series (delta_stall_read_ms / delta_reads), whose median sits near 1 ms with
               a narrow MAD, so a nightly write window that matched its own history scored tens of robust sigma. Same
               source, same DOUBLE PRECISION cast (the STDDEV_SAMP-overflows-System.Decimal note above applies verbatim)
               and same scaffold, over the rows that wrote. WHERE delta_writes > 0 keeps v non-null here, so sample_count
               is the count of write-bearing file rows: the detector's write tiles count the same rows
               (write_sample_count).

               #6959: the write side reads log files and tempdb data files only. User data files take background checkpoint and lazy-writer writes that no session waits on, so a multi-file database's data rows (a small high group) were the window peak against a baseline median they sat far above. The baseline reads the raw table at each recompute, so history is re-read through the filter with no migration. */
            MetricNames.IoWriteLatency => @"
WITH clean AS (
    SELECT collection_time, delta_stall_write_ms::DOUBLE PRECISION / NULLIF(delta_writes, 0) AS v
    FROM file_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   delta_writes > 0
    AND   (file_type = 'LOG' OR lower(database_name) = 'tempdb')
)," + RobustTierScaffoldWide,

            // Event-based (#4731): mean = events per COVERED day for the bucket, sample_count = covered days. See EventBaselineSql.
            /* #3653 Q6: the two event arms bypass the scaffold (six-column shape, no tiers), so they are the
               places that must extract from LocalCollectionTime by hand — hour, dow AND the DATE the covered
               days are counted over, in both of EventBaselineSql's source CTEs. A bare collection_time there would
               run without complaint and key on UTC; the local-clock census in LocalClockBucketKeyTests is what
               forbids it. */
            MetricNames.Blocking => EventBaselineSql("blocked_process_report", "collection_log", "blocked_process_baseline", "SUM(event_count)"),

            /* #7588: the DMV snapshot arm of the blocking spike. Its window counts dmv_blocking_snapshots rows, so its history is
               the same rows (dmv_blocking_baseline, a plain view over the raw table with the same self-wait filter, read through the same
               purge-horizon clamp as the report arm, EventSupplyFor), covered by the snapshot collector's own runs. */
            MetricNames.BlockingSnapshot => EventBaselineSql("dmv_blocking_snapshot", "collection_log", "dmv_blocking_baseline", "SUM(event_count)"),

            // Event-based — same approach as blocking; the deadlocks collector's own runs cover the hours.
            MetricNames.Deadlock => EventBaselineSql("deadlocks", "collection_log", "deadlock_baseline", "SUM(event_count)"),

            // Point-in-time metric (memory pressure %) — no restart exclusion needed
            MetricNames.Memory => @"
WITH clean AS (
    SELECT collection_time, memory_pressure_pct AS v
    FROM memory_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
)," + RobustTierScaffold,

            // ── Chart-unit baselines (for UI bands — units match what the chart displays) ──

            /* QUALIFY rewrite 4 of 4 — wait ms per second (chart unit). Lite's DuckDB original (as it stood
               when this rewrite was made; since #3540 Lite's per_collection takes the collection's STORED
               sample_interval_seconds — MAX over its rows — and falls back to this LAG only for pre-v60
               rows, so a restart collection's 0 becomes NULL and is dropped by with_rate's WHERE. Since
               #3653 this arm follows: wait_stats_interval_baseline carries that same MAX and has already
               dropped the restart collection, so per_collection reads the stored interval and derives
               one from LAG(collection_time) only where it is NULL — the legacy text, which had no
               interval to read, is GetLegacyBaselineQuery's):

                   WITH per_collection AS (
                       SELECT collection_time,
                              SUM(delta_wait_time_ms)::DOUBLE PRECISION AS total_wait_ms,
                              extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS interval_sec
                       FROM v_wait_stats
                       WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                       AND   delta_wait_time_ms >= 0
                       GROUP BY collection_time
                   ),
                   with_rate AS (
                       SELECT collection_time,
                              CASE WHEN interval_sec > 0 THEN total_wait_ms / interval_sec ELSE 0 END AS ms_per_sec
                       FROM per_collection
                       WHERE interval_sec IS NOT NULL
                       QUALIFY NOT (ms_per_sec = 0
                           AND COALESCE(LAG(ms_per_sec) OVER (ORDER BY collection_time), 0) > 100)
                   )
                   SELECT ... FROM with_rate GROUP BY hour_of_day, day_of_week

               Two things to preserve exactly:
               (a) per_collection's LAG(collection_time) alongside GROUP BY collection_time is a
                   window over the GROUPED rows — standard SQL both engines share; it carries
                   over verbatim (no QUALIFY there).
               (b) In DuckDB, with_rate's WHERE runs BEFORE its QUALIFY window: the window's
                   first row (interval_sec NULL — no prior collection) is removed FIRST, so the
                   QUALIFY LAG is computed over only the rated rows. The rewrite keeps that
                   WHERE in with_rate, then windows in a LATER CTE (with_lag) over exactly the
                   post-WHERE rowset, then applies the identical predicate in the outer WHERE.
                   As in rewrites 1-3, LAG sees rows the filter drops, so only the first 0-rate
                   after a >100 ms/sec sample (restart signature) is excluded and idle zeros
                   after zeros survive. Row selection is exactly the original's for NULL-interval
                   collections; for measured ones the > 100 heuristic is gated off (the WaitStats
                   arm's reasoning) and the window's first collection is rated off its stored
                   interval rather than dropped for lacking a prior.

               #3653 (#3540 rule 1, readers NULL-not-0 on unknowable): the ms_per_sec arm ends at END,
               not ELSE 0, and with_rate's WHERE carries interval_sec > 0 beside IS NOT NULL — Lite's
               current text, verbatim (Lite/Analysis/BaselineProvider.cs, WaitMsPerSec). Both halves
               are needed together. The stored interval this arm reads is positive by the aggregate's
               own predicate, but the LAG fallback for a pre-column collection is NOT: two collections
               that date_trunc to the same second derive interval_sec = 0, and under IS NOT NULL alone
               that row reached with_rate, where ELSE 0 rated it 0 ms/sec — a fabricated idle sample in
               the baseline's mean and stddev, which the > 100 heuristic only caught after a busy one.
               With END alone the row would instead carry a NULL ms_per_sec into clean (NOT (NULL = 0
               AND …) is TRUE whenever either other conjunct is FALSE, which is the common case) and be
               COUNT(*)ed as a sample of nothing; interval_sec > 0 in with_rate drops it BEFORE the
               restart LAG, so the sample set holds only rated collections and the LAG window is exactly
               the rated rows, as (b) requires. Proven on a PG18 rig with three planted pre-column
               collections, one pair in the same second: old text count 3 / mean 66.7, END alone count 3 /
               mean 100, this text count 2 / mean 100. The same-second row is unknowable, not idle, and a
               baseline has no honest bucket for it. */
            /* #8106: the supply is wait_stats_cadence_baseline, whose sample_interval_seconds is the collection's CADENCE, the
               shortest interval any of its rows measured, where wait_stats_interval_baseline carried the longest. The summed
               delta over the cadence credits a wait type that returned after missing some passes whole, on the collection that
               observed it, so its longer interval no longer divides its siblings' deltas and the baseline's total equals the
               sum of its parts. The text is #3653's, FROM apart. */
            MetricNames.WaitMsPerSec => @"
WITH per_collection AS (
    SELECT collection_time,
           total_wait_ms::DOUBLE PRECISION AS total_wait_ms,
           sample_interval_seconds,
           CASE WHEN sample_interval_seconds IS NULL
                THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
                ELSE sample_interval_seconds
           END AS interval_sec
    FROM wait_stats_cadence_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
with_rate AS (
    SELECT collection_time, sample_interval_seconds,
           CASE WHEN interval_sec > 0 THEN total_wait_ms / interval_sec END AS ms_per_sec
    FROM per_collection
    WHERE interval_sec IS NOT NULL AND interval_sec > 0
),
with_lag AS (
    SELECT collection_time, ms_per_sec, sample_interval_seconds,
           COALESCE(LAG(ms_per_sec) OVER (ORDER BY collection_time), 0) AS prior_ms_per_sec
    FROM with_rate
),
clean AS (
    SELECT collection_time, ms_per_sec AS v
    FROM with_lag
    WHERE NOT (ms_per_sec = 0 AND prior_ms_per_sec > 100 AND sample_interval_seconds IS NULL)
)," + RobustTierScaffold,

            // Blocked-process reports per minute (the chart shows report bars bucketed by minute)
            MetricNames.BlockingPerMinute => @"
WITH per_minute AS (
    SELECT DATE_TRUNC('minute', collection_time) AS minute_bucket,
           SUM(event_count)::DOUBLE PRECISION AS event_count
    FROM blocked_process_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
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
    /// The text each superseded arm reads its LEGACY supply with, run by <see cref="ChooseSupplyAsync"/> only while a legacy relation
    /// (<c>perfmon_baseline</c>, <c>wait_stats_baseline</c>) reaches further back into a server's window than its successor, roughly
    /// the first day after an upgrade. For WaitStats and WaitMsPerSec (#8106) the legacy supply is
    /// <c>wait_stats_interval_baseline</c>, so their text is #3653's interval-honest text over it. <c>null</c> for every other metric.
    ///
    /// <para>This text has no interval to read, so it derives one from <c>LAG(collection_time)</c> (BatchRequests, WaitMsPerSec),
    /// skips the window's first collection, and applies the <c>LAG &gt; N</c> heuristic to EVERY collection, because over a supply that
    /// summed the restart's zeros a magnitude test was the only restart guard. The QUALIFY row-selection arguments on
    /// <see cref="GetBaselineQuery"/> hold here.</para>
    ///
    /// <para>The WaitMsPerSec <c>ms_per_sec</c> CASE ends at <c>END</c> rather than <c>ELSE 0</c>, and its <c>with_rate</c> WHERE
    /// carries <c>interval_sec &gt; 0</c> beside <c>IS NOT NULL</c> (#3540 rule 1: unknowable is NULL, not 0). The interval is always
    /// the LAG derivation, so a same-second pair would otherwise enter as a 0 ms/sec sample.</para>
    /// </summary>
    internal static string? GetLegacyBaselineQuery(string metricName)
    {
        return metricName switch
        {
            MetricNames.BatchRequests => @"
WITH windowed AS (
    SELECT collection_time, delta_cntr_value,
           COALESCE(LAG(delta_cntr_value) OVER (ORDER BY collection_time), 0) AS prior_delta,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS interval_sec
    FROM perfmon_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
clean AS (
    SELECT collection_time, delta_cntr_value::DOUBLE PRECISION / interval_sec AS v
    FROM windowed
    WHERE NOT (delta_cntr_value = 0 AND prior_delta > 1000)
    AND   interval_sec > 0
)," + RobustTierScaffold,

            /* #8106: the wait pair's legacy supply is wait_stats_interval_baseline, #3653's interval-honest aggregate, so these
               two legacy texts are #3653's successor texts over it, NULL-interval gate included. The pre-#3653 texts over
               wait_stats_baseline are gone with the provider's read of that relation; the drop sweep still retires it. */
            MetricNames.WaitStats => @"
WITH per_collection AS (
    SELECT collection_time, total_wait_ms, sample_interval_seconds
    FROM wait_stats_interval_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
with_lag AS (
    SELECT collection_time, total_wait_ms, sample_interval_seconds,
           COALESCE(LAG(total_wait_ms) OVER (ORDER BY collection_time), 0) AS prior_total_wait_ms
    FROM per_collection
),
clean AS (
    SELECT collection_time, total_wait_ms AS v
    FROM with_lag
    WHERE NOT (total_wait_ms = 0 AND prior_total_wait_ms > 10000 AND sample_interval_seconds IS NULL)
)," + RobustTierScaffold,

            MetricNames.WaitMsPerSec => @"
WITH per_collection AS (
    SELECT collection_time,
           total_wait_ms::DOUBLE PRECISION AS total_wait_ms,
           sample_interval_seconds,
           CASE WHEN sample_interval_seconds IS NULL
                THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
                ELSE sample_interval_seconds
           END AS interval_sec
    FROM wait_stats_interval_baseline
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
),
with_rate AS (
    SELECT collection_time, sample_interval_seconds,
           CASE WHEN interval_sec > 0 THEN total_wait_ms / interval_sec END AS ms_per_sec
    FROM per_collection
    WHERE interval_sec IS NOT NULL AND interval_sec > 0
),
with_lag AS (
    SELECT collection_time, ms_per_sec, sample_interval_seconds,
           COALESCE(LAG(ms_per_sec) OVER (ORDER BY collection_time), 0) AS prior_ms_per_sec
    FROM with_rate
),
clean AS (
    SELECT collection_time, ms_per_sec AS v
    FROM with_lag
    WHERE NOT (ms_per_sec = 0 AND prior_ms_per_sec > 100 AND sample_interval_seconds IS NULL)
)," + RobustTierScaffold,

            _ => null
        };
    }

    /// <summary>
    /// The bucket key's time source (#3653): <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, the shared assembly's ONE
    /// spelling. Never spell the shift by hand in an arm.
    /// </summary>
    internal const string LocalCollectionTime = BaselineLocalClock.LocalCollectionTimeSql;

    /// <summary>Kind-Unspecified for reads/writes — Npgsql 6+ rejects Kind-Utc against <c>timestamp</c>.</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>One computed series. Internal, not private, since #3941: <see cref="BaselineCache"/> holds the same
    /// objects, and an entry is never mutated after it is built, so two tiers can share it.</summary>
    internal sealed class CachedBaseline
    {
        public DateTime ComputedAt { get; init; }
        public DateTime RealTime { get; init; }
        public Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>? Buckets { get; init; }

        /// <summary>#4248: for a successful compute of a daily-cache metric, <see cref="RealTime"/> plus 24 hours, else null. Read by
        /// <see cref="IsFresh"/> as a backstop: the <c>ComputedAt</c> key match already stops answering when the UTC day ends.</summary>
        public DateTime? FreshUntilUtc { get; init; }

        /// <summary>The clock the buckets were keyed with (#3653 Q6) — the lookup must use the SAME one.</summary>
        public LocalClockWindow Clock { get; init; } = LocalClockWindow.Utc(DateTime.MinValue);

        /// <summary>The raw offset <see cref="ReadServerClockAsync"/> read for this compute, beside the resolved <see cref="Clock"/>
        /// (#3653). <see cref="GetBucketMapAsync"/> re-resolves <see cref="BaselineLocalClock.Resolve"/> from this pair over the
        /// analysis window, so a DST step inside a short window is not missed. Null when the read found no offset (UTC keying).</summary>
        public int? UtcOffsetMinutes { get; init; }

        /// <summary>The raw time zone id <see cref="ReadServerClockAsync"/> read for this compute, beside
        /// <see cref="UtcOffsetMinutes"/> — see its remarks.</summary>
        public string? TimeZoneId { get; init; }

        /// <summary>#7644: the compute ended in a fault (a command timeout or a connection error), as distinct from a
        /// store that has no rows for the key or a metric with no arm. Both leave <see cref="Buckets"/> null; only this
        /// one is worth asking the store again, so the shared read (<see cref="GetOrComputeSharedAsync"/>) neither
        /// stores nor serves it.</summary>
        public bool Faulted { get; init; }

        /// <summary>The member key this series is scoped to (#3691 lane 33); null for the population-wide series.
        /// Read only by <see cref="KeyedEntryCount"/> — the entry's identity is the cache key string.</summary>
        public string? Key { get; init; }
    }
}
