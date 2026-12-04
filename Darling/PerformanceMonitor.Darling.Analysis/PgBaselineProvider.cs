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
/// Provides time-bucketed baselines (hour-of-day x day-of-week) computed from
/// 30-day rolling history in Darling's Postgres store — Lite's BaselineProvider
/// (Lite/Analysis/BaselineProvider.cs) ported for the analysis slice AN2b, reading
/// the V4 passthrough views so the metric SQL stays Lite-verbatim wherever the
/// dialects agree.
///
/// <para>
/// Each baseline bucket contains mean, stddev, and sample count for a metric
/// at a specific (hour, day-of-week) combination. When a bucket has insufficient
/// samples, the provider collapses to less-specific tiers:
///   Full (hour+dow) -> Hour-only -> Flat (global mean/stddev)
/// Baselines are cached in memory with a 1-hour TTL to avoid redundant
/// recomputation during rapid re-analysis. Collapse math, cache keys, and the
/// public surface are Lite's, line-for-line. Since #3941 the cache has a second,
/// process-wide tier (<see cref="BaselineCache"/>) that the worker's per-pass
/// services, the MCP host and the web host share, and the window ends on the
/// analysis HOUR the cache keys on, so a shared entry is the answer a fresh
/// compute would give.
/// </para>
///
/// <para>
/// Postgres discipline (see PgFindingStore): the window bounds are bound
/// naive-UTC Kind-Unspecified parameters ($1 server_id, $2 window start,
/// $3 window end, the analysis hour) — never a bare <c>now()</c>/<c>CURRENT_TIMESTAMP</c>, which
/// would be timestamptz and compare in the PG server's time zone. Lite's SQL
/// already parameterized every bound, so no "now" replacement was needed here.
/// </para>
///
/// <para>
/// <b>The bucket key is the TARGET's local hour-of-week, not UTC (#3653 item 12, Q6).</b> <c>collection_time</c>
/// is the service host's <c>DateTime.UtcNow</c>, and keying <c>EXTRACT(HOUR/DOW FROM collection_time)</c> on it
/// pooled two local hours into one bucket across a DST change — the "Tue 22:00" a finding named was 17:00 on the
/// server in winter and 18:00 in summer. Three more parameters follow the window bounds: <c>$4</c> the offset
/// transition inside the window (naive UTC; the window end when there is none), <c>$5</c>/<c>$6</c> the offset
/// minutes before/after it, resolved ONCE per compute by <see cref="BaselineLocalClock"/> from the newest
/// <c>server_properties</c> row's <c>time_zone_id</c> (preferred — it knows WHEN the offset changed) or
/// <c>utc_offset_minutes</c> (a fixed shift), and 0/0 — today's UTC keying — when the server has no row. A
/// PostgreSQL target has no <c>server_properties</c> row at all, so <see cref="PgTargetBaselineProvider"/> overrides
/// the clock READ (<see cref="ReadServerClockAsync"/>, #3691) to hand the same resolver the target's own
/// <c>TimeZone</c> setting. <see cref="RobustTierScaffold"/> and the two event-family arms extract from
/// <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, and
/// <see cref="GetBaselineAsync(int, string, DateTime, CancellationToken)"/> looks the analysis
/// time up through the SAME three numbers (<see cref="LocalClockWindow.LocalKey"/>), cached beside the buckets.
/// Nothing keyed is stored, so the re-bucketing the ruling asks for is the next compute after the cache
/// expires. Neither PostgreSQL nor Npgsql rejects a statement that ignores <c>$4..$6</c> (measured), so an arm
/// that bypassed the scaffold would key on UTC silently — <c>LocalClockBucketKeyTests</c>' local-clock census
/// is what forbids it.
/// </para>
///
/// <para>
/// <b>A series may be scoped to one MEMBER of a population (#3691 lane 33).</b> The five-argument
/// <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/> keys a bucket map on (server,
/// metric, key) — the key a <c>queryid</c> as text for the first consumer, a statement's own hour-of-week share of
/// the server's execution time — resolved through the THIRD seam, <see cref="ResolveKeyedBaselineQuery"/>, and bound
/// as <c>$7</c> after the clock parameters. The four-argument overload is the unkeyed series, byte-identical to what
/// it was, and the base declares no keyed metric: the SQL Server store's arms are all population-wide. Since #3901 a
/// keyed compute takes a SET of members — <see cref="GetBaselinesAsync"/>, with <c>$7</c> the members' keys as
/// <c>text[]</c> — so a detector's whole candidate set costs one read of the arm's table, not one per member.
/// </para>
///
/// <para>
/// The arc's only genuine dialect work lives in <see cref="GetBaselineQuery"/>:
/// DuckDB's QUALIFY clause (used at four sites for restart-poisoning / rate
/// exclusion when this port was made; three since #3653 retired Lite's
/// BatchRequests heuristic — the rewrite numbering below is historical) does
/// not exist in Postgres. Each site is rewritten as
/// window-function-in-a-CTE + the identical predicate in an OUTER where — the
/// same idiom the Dashboard twin (SqlServerBaselineProvider) uses for T-SQL —
/// with the original DuckDB form preserved in a comment block and the
/// row-selection equivalence argued site-by-site.
/// </para>
///
/// <para>
/// <b>Two supplies for the perfmon and wait-stats families (#3653, A6/A10).</b> Their baseline
/// aggregates were replaced by interval-honest successors (<c>perfmon_interval_baseline</c>,
/// <c>wait_stats_interval_baseline</c>: <c>sample_interval_seconds IS DISTINCT FROM 0</c> baked in and
/// the measured interval carried), but a successor created <c>WITH NO DATA</c> and backfilled from raw
/// starts with less history than the legacy aggregate holds. So <see cref="GetBaselineQuery"/> is
/// written against the SUCCESSOR, <see cref="GetLegacyBaselineQuery"/> keeps the pre-#3653 text against
/// the legacy relation, and <see cref="ChooseSupplyAsync"/> picks per compute: the successor whenever it
/// reaches as far back into this server's window as the legacy does (or the legacy is gone), the legacy
/// otherwise. The choice is a catalog read plus two indexed <c>min(bucket)</c> probes, bounded by the
/// 1-hour bucket cache above it; the retirement that ends the choice is
/// <c>TimescaleSupport.SupersededBaselineRelations</c>.
/// </para>
///
/// <para>
/// <b>The three-state rule the successor arms apply</b> (Lite's since #3540): a stored interval of 0 is
/// the collector saying "no delta knowable" (first sighting, counter reset — a restart — or a gap past
/// the policy) and the aggregate's WHERE has already dropped it; NULL is a pre-column collection whose
/// interval was never recorded, kept, and for it the <c>LAG &gt; N</c> magnitude heuristic remains the
/// only restart guard there is; n is a measured interval and is AUTHORITATIVE — the row stays whatever
/// its magnitude, because a 0 over a measured interval is a real idle sample, not a restart. The
/// heuristic is therefore gated on <c>sample_interval_seconds IS NULL</c> at every successor site rather
/// than deleted: the fleet's raw tables carried NULL-interval rows until the V127/V128 rows aged out, and
/// a bring-your-own store may still. <c>PlanCacheAnomalyDetector.IsRealDeltaRow</c> is the same predicate
/// stated over in-memory rows (a prior row for the same key after this row's <c>server_start_time</c>);
/// here the collector's stored verdict is the stronger witness, because it saw the counter go backwards
/// and the detector can only infer it, so the SQL tier reads the column and the in-memory tier keeps the
/// predicate.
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

    /// <summary>#7644: how long a FAULTED compute (a command timeout or a connection fault) is kept in the provider's own cache.
    /// The detectors read one key twice in a pass, back to back: the bucket map, then the <c>GetBaselineAsync</c> fallback when
    /// the map came back empty. Two minutes covers that pair on a pass that is busy with other gates, and is under the
    /// 5 minute floor of the analysis interval, so the next pass computes again and a timeout is never "no baseline" for the
    /// hour. The shared web read (<see cref="GetOrComputeSharedAsync"/>) ignores a faulted entry and always computes.</summary>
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
    /// <param name="sharedCache">#3941: the process's <see cref="BaselineCache"/>, consulted on a miss in this
    /// provider's own cache and handed every successful compute. Null (every caller before #3941) keeps a private
    /// cache and nothing else.</param>
    /// <param name="timeProvider">#6706: the clock the Blocking and Deadlock arms measure the raw tables' purge horizon
    /// from. Null is <see cref="TimeProvider.System"/>.</param>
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
    /// Gets the baseline for a specific metric, server, and time bucket.
    /// Returns the most specific bucket available, collapsing as needed.
    /// <para>The UNKEYED series — one per (server, metric), every caller and pin that existed before #3691 lane 33
    /// byte-identical: this overload delegates to the keyed one with <c>key: null</c>, which resolves through
    /// <see cref="ResolveBaselineQuery"/> exactly as before and binds exactly the six parameters it always bound.</para>
    /// </summary>
    public Task<BaselineBucket> GetBaselineAsync(
        int serverId, string metricName, DateTime analysisTime, CancellationToken cancellationToken = default)
        => GetBaselineAsync(serverId, metricName, key: null, analysisTime, cancellationToken);

    /// <summary>
    /// The KEYED series (#3691 lane 33): one hour×day-of-week bucket map per (server, metric, <paramref name="key"/>),
    /// for a baseline that is scoped to ONE member of a population — the first consumer is a statement's own
    /// hour-of-week share of the server's execution time, keyed by its <c>queryid</c> as text (lane 34), by Erik's
    /// 2026-09-20 ruling that the bad-actor share is graded as deviation from the statement's OWN baseline, which is
    /// impossible with one series per (server, metric).
    ///
    /// <para><b>Mechanism.</b> The key is a third segment of the cache key (<see cref="CacheKeyFor"/>), so two keys
    /// are two cache entries with their own TTL; the SQL is resolved through
    /// <see cref="ResolveKeyedBaselineQuery"/> — a SEPARATE seam from <see cref="ResolveBaselineQuery"/>, so a
    /// provider declares which of its metrics have a keyed shape and which do not (the base declares none: the SQL
    /// Server store has no keyed arm, and a keyed call for any metric there is "no baseline", never a server-wide
    /// bucket mistaken for a member's) — and the keys are bound as <c>$7</c>, a <c>text[]</c>, AFTER the six the
    /// unkeyed compute binds (<c>$1</c> server, <c>$2</c>/<c>$3</c> window, <c>$4..$6</c> the Q6 clock), so a keyed arm
    /// reads its table once for the set, hands each member's <c>clean(collection_time, v)</c> to
    /// <see cref="RobustTierScaffold"/> through <see cref="PerMemberScaffold"/> (#3901), casts the array's keys to its
    /// column's type (<c>($7::BIGINT[])[slot]</c> for a <c>queryid</c>, or whatever its dimension is) and inherits the
    /// local-clock key, the eight-column reader, the timeout classification and the degrade-to-empty posture unchanged. Neither PostgreSQL nor Npgsql
    /// complains about a bound parameter a statement does not reference (measured in #3749), which is why the
    /// census in <c>LocalClockBucketKeyTests</c> is TWO-ARMED: an unkeyed statement references exactly <c>$1..$6</c>,
    /// a keyed one exactly <c>$1..$7</c> — a keyed arm that forgot the clock would otherwise key on UTC silently, and
    /// an unkeyed arm that named <c>$7</c> would fail at execution on every pass.</para>
    ///
    /// <para><b>Cardinality, stated honestly.</b> A keyed series is one cache entry per (server, metric, key), and
    /// since #3901 one read of the arm's table per keyed COMPUTE, however many members it covers — this overload is
    /// a set of one (<see cref="GetBaselinesAsync"/>), so a consumer with several members asks for them together and
    /// pays one scan, not one per member. The provider refuses nothing — it cannot know which keys matter — so the
    /// CONSUMER bounds the population: a detector or scorer asks only for the TOP-N members of its window (lane 34
    /// asks for the top-share candidates the bad-actor read already returns, never every statement the server ran),
    /// and says so in its doc. What the provider does is make a runaway consumer visible: when the keyed entries in
    /// the cache exceed <see cref="KeyedBaselineCacheWarnCount"/> it logs the count once per cache period
    /// (<see cref="ShouldWarnKeyedCardinality"/>), which is the closest thing this class has to "once per pass" —
    /// within one TTL a pass's repeat lookups are cache hits that compute nothing.</para>
    ///
    /// <para><b>What it does not do.</b> No key travels into <c>BaselineBucket</c> or <c>BaselineMath</c> — the
    /// bucket a keyed call returns is the same shape an unkeyed one returns, and the caller that passed the key is the
    /// one that knows what it belongs to. The key is a string so the seam is engine- and dimension-neutral (a
    /// <c>queryid</c> today, a database name or a wait type tomorrow); an arm casts it to its own column's type.</para>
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
    /// #3653 A8 option B (lane L1b): the per-hour bucket map for a tiled window
    /// <c>[<paramref name="windowStart"/>, <paramref name="windowEnd"/>]</c>, plus a clock re-resolved over that
    /// window rather than the cached 30-day baseline window (design §1 — a DST step inside a short analysis
    /// window can fall outside, or at a different instant than, the transition the cached clock resolved).
    ///
    /// <para>It calls <see cref="GetOrComputeBaselinesAsync"/> with <paramref name="windowStart"/> as the analysis
    /// time — the SAME instant <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>
    /// is called with for the same pass, so this is the SAME cache key and costs no second compute. The raw
    /// <c>(UtcOffsetMinutes, TimeZoneId)</c> the compute read (<see cref="ReadServerClockAsync"/>) rides on the
    /// cached entry for exactly this: re-resolving in memory, never re-reading the store.</para>
    ///
    /// <para>A failed compute (<c>Buckets</c> null) returns <see cref="BaselineBucketMap.Empty"/>, never throws —
    /// the tile gate then skips every tile and the caller falls back to <c>EvaluateZScore</c> (design §1's
    /// never-blind rule).</para>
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
    /// The KEYED series of a whole member SET in one read (#3901): for every key in <paramref name="keys"/>, exactly
    /// the bucket the five-argument <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>
    /// returns for it, keyed by that string (ordinal). The keys still cached for this analysis hour are hits; every
    /// miss is computed in ONE statement — the keyed arm with <c>$7</c> bound to the misses as <c>text[]</c> — and
    /// cached as its own entry, so a later call for any one of them is a hit exactly as before.
    ///
    /// <para><b>Why a set.</b> The detectors ask for their candidates' series one after another (lane 34's top-share
    /// statements, lane 39's flipped ones), and a keyed arm cannot narrow its read to one member: the statement
    /// family's only index is (server_id, collection_time), so each member's compute read the server's whole 30-day
    /// slice of <c>pg_statement_stats</c>, and the share arm recomputed the identical per-collection total inside
    /// every one. On the production PostgreSQL store that was about 70 % of a cold <c>analyze_server</c> (#3901: one
    /// 30-day scan per statement per metric per pass). A set is one scan per metric; each member's buckets come from
    /// the same rows through the same scaffold (<see cref="PerMemberScaffold"/>), so the answer per key is the
    /// per-member answer.</para>
    ///
    /// <para>Duplicate keys are asked for once. An empty set reads nothing. More misses than
    /// <see cref="KeyedSetWidth"/> are computed <see cref="KeyedSetWidth"/> at a time, one read each. A failed compute is
    /// its set's failure: every miss in it caches "no baseline" for the pass, as one failed per-member compute did for
    /// its member.</para>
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
    /// The cache identity of a series (#3691 lane 33): <c>{server}:{metric}</c> for the unkeyed series — the exact
    /// string it has always been, so <see cref="InvalidateCache"/>'s <c>{server}:</c> prefix sweep keeps finding it —
    /// and <c>{server}:{metric}:{key}</c> for a keyed one, which the same prefix sweep also finds. Two keys are two
    /// entries; a keyed and an unkeyed series of the same metric are two entries. A key is never empty here: the
    /// overload treats <c>""</c> as a key like any other, because "no key" is spelled <c>null</c> and nothing else.
    /// </summary>
    internal static string CacheKeyFor(int serverId, string metricName, string? key)
        => key is null ? $"{serverId}:{metricName}" : $"{serverId}:{metricName}:{key}";

    /// <summary>
    /// The keyed-entry count above which the provider logs the cache's size (#3691 lane 33) — a runaway consumer
    /// asking for every statement's series instead of its top-N is visible in the log before it is visible as a
    /// store computing a month of buckets per statement per hour. Chosen, not measured: 500 is ten servers × a fifty-statement
    /// top-N at the widest consumer the campaign has ruled on (lane 34 asks for the top-1 share candidates), so a
    /// count above it means a consumer is NOT bounding — calibrate against the keyed entry counts a fleet pass
    /// actually reaches before the next release. A ceiling, not a cap: the provider refuses nothing (the lookup's
    /// doc says why).
    /// </summary>
    internal const int KeyedBaselineCacheWarnCount = 500;

    /// <summary>How many keyed series the cache holds right now — the number the cardinality note reports.</summary>
    internal int KeyedEntryCount => _cache.Count(pair => pair.Value.Key is not null);

    /// <summary>
    /// Pure: is it time to say the keyed cache is over <see cref="KeyedBaselineCacheWarnCount"/>? Yes when the count
    /// is over the bar AND the note was never logged, or was logged a full <see cref="CacheTtl"/> ago — once per cache
    /// period, the provider's grain for "once per pass" (a pass inside the TTL computes nothing new). At or under the
    /// bar, never — a consumer that stays bounded costs the log nothing.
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
    /// #9972: makes every baseline compute the current async flow starts run on the provider's own token
    /// (<see cref="GetOrComputeKeptAsync"/> for an unkeyed series, <see cref="GetKeyedChunkKeptAsync"/> for a keyed set), or
    /// on the caller's token again when false. The anomaly detectors set it for a
    /// pass that has a detector deadline, so the deadline stops a detector's wait and the compute is stored for the next
    /// pass. A pass with no deadline (the scheduled pass) leaves it false, so its token still cancels its computes.
    /// </summary>
    internal void KeepComputesForThisFlow(bool keep) => _keepsComputesForThisFlow.Value = keep;

    /// <summary>
    /// #9972: the cache half of an unkeyed read on a pass with a detector deadline, with the compute passed in. A fresh entry
    /// is returned as it is, a faulted one included, as <see cref="GetOrComputeUnsharedAsync"/> returns it. Otherwise the
    /// caller joins the compute already running for the key on this store, or starts it. The compute runs on a token the
    /// caller cannot cancel, for at most <paramref name="timeout"/>, and stores its entry before it completes unless it
    /// faulted. The caller's own cancellation (the detector deadline, or the pass's token) throws from the wait and leaves
    /// the compute running, so the next pass finds the entry.
    ///
    /// <para>A caller still waiting when the compute ends files the answer in its own cache as its own compute would have:
    /// a faulted one for <see cref="FaultedEntryTtl"/>, so the detector's second read of the key in the pass is a hit. A
    /// compute that timed out or threw is such a faulted answer.</para>
    ///
    /// <para>At most <see cref="KeptBaselineComputes.MaxInFlight"/> of these computes run at once over the process's
    /// store, because each holds one pooled connection after its pass has returned. A compute past that limit runs on the
    /// caller's token through <see cref="GetOrComputeUnsharedAsync"/>: the deadline stops it and it stores nothing.</para>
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

    /// <summary>The cache half of <see cref="GetOrComputeBaselinesAsync"/>, with the compute passed in. A faulted entry is kept
    /// in this provider's own cache for <see cref="FaultedEntryTtl"/> only (#7644): long enough that the detector's second read of
    /// the same key in the same pass (the bucket map, then the <c>GetBaselineAsync</c> fallback) is a hit and not a second 60 s
    /// timeout, short enough that the next pass computes again. Stored for the whole <see cref="CacheTtl"/> it would read as
    /// "no baseline" for the hour, and it never reaches the shared tier. A genuine "no data" entry is stored for the hour.</summary>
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
    /// #7644: the web Overview's read. The series is computed and cached at <paramref name="computeTime"/> (the web
    /// passes "now", so a daily-cache arm lands on today's key, the same one the worker's pass uses and the shared tier
    /// holds), and the bucket is picked at <paramref name="lookupTime"/> (the window start). The answer holds all 168
    /// hour-of-week buckets, so any lookup instant is served by the one entry; a read at now minus 24 hours used to key
    /// on yesterday and compute on the first load of each UTC day.
    ///
    /// <para>The compute does not belong to the caller. One compute runs at a time per key, on its own token with
    /// <see cref="SharedComputeTimeout"/>; a caller that gives up (the browser aborted, the user switched server) stops
    /// waiting and the compute finishes and stores its result for the next load. A compute that fails or times out
    /// answers <see cref="BaselineBucket.Empty"/>, as <see cref="GetBaselineAsync(int, string, DateTime, CancellationToken)"/>
    /// does for a failed one, but that answer is not stored: the next request starts a compute again (the callers
    /// that were waiting on the failed one share its answer). A store that really has no rows for the key is stored
    /// and served like any other result.</para>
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
    /// order the writer fills them (the I/O lane is the slow read). Both are daily arms (<see cref="IsDailyCacheMetric"/>): their window
    /// ends at the UTC midnight, so one entry answers every request of the day exactly. The wait and blocking lanes stay computed: they
    /// are keyed by the hour and are not slow reads.
    /// </summary>
    internal static readonly IReadOnlyList<string> StoredOverviewMetrics = [MetricNames.IoLatencyChart, MetricNames.Cpu];

    /// <summary>
    /// #10435: the band from the stored entry for the request's key when there is one this build can use
    /// (<see cref="ReadStoredEntryAsync"/>), otherwise from the compute, as <see cref="GetBaselineStepsSharedAsync"/> draws it.
    /// <paramref name="storeHasEntries"/> is the caller's schema gate: false on a store too old to have the table, so the table is never
    /// read there.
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
    /// #10435: the stored entry for <paramref name="metricName"/> at <paramref name="computeTime"/>'s key, as the compute would have
    /// built it: the same tier rows, the same clock resolved over the same window. Null, so the caller computes, when the metric is not a
    /// stored lane, when there is no row for the key, when the row's <c>compute_version</c> is not <see cref="OverviewBaselineEntries.ComputeVersion"/>,
    /// or when its window is not the one a compute at this key reads (the 30 days before the key day).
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
    /// #10435: the writer's compute for one stored entry, through the same single flight and shared tier the web Overview's read uses
    /// (<see cref="GetBaselineStepsSharedAsync"/>), so an open during the write joins it and the service's cache fills too. Null when the
    /// compute timed out or threw, and a faulted entry is returned as it is: neither is stored, so the next tick computes again.
    /// </summary>
    internal Task<CachedBaseline?> ComputeEntryToStoreAsync(int serverId, string metricName, DateTime computeTime, CancellationToken cancellationToken)
        => GetSharedEntryAsync(serverId, metricName, computeTime, cancellationToken);

    /// <summary>The tier a scaffold row is, from its key: (-1,-1) is the exact flat tier, (hour,-1) the exact hour-only tier. A real (hour, dow)
    /// bucket is Full even when sparse; SelectBucket's thresholds decide whether it is used, not what it is.</summary>
    internal static BaselineTier TierFor(int hour, int dow)
        => hour < 0 ? BaselineTier.Flat
         : dow < 0 ? BaselineTier.HourOnly
         : BaselineTier.Full;

    /// <summary>The local-hour walk of <see cref="GetBaselineStepsSharedAsync"/>. Hours are the zone's: the walk goes through
    /// <see cref="LocalClockWindow.ToLocal"/>, so a +5:30 zone steps at :30 UTC, and a step ends where the clock's offset changes.
    /// The clock is re-resolved over the window being drawn from the entry's own zone id and offset, as <see cref="GetBucketMapAsync"/>
    /// does (#7644), never the entry's <see cref="CachedBaseline.Clock"/>: that one covers the compute window, which ends at the
    /// rounded key time (today's UTC midnight on a daily arm) and starts 30 days before, so a window drawn past its end or before its
    /// start would walk on a fixed offset and cut every step after a daylight-saving change an hour off.</summary>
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
    /// The most members one keyed compute carries (#3901): every keyed arm has exactly this many member SLOTS — slot
    /// <c>i</c> aggregates the <c>i</c>-th key of <c>$7</c> in the arm's one read — so the provider packs a set's misses
    /// into computes of at most this many keys. Eight covers the detectors' candidate sets
    /// (<c>PgTargetFactCollector.TopStatementCount</c>, five, for both keyed consumers) in one read with room to spare;
    /// each slot costs every row the read scans one more predicate, and a wider set than this costs one more read per
    /// eight. Chosen, not measured.
    /// </summary>
    internal const int KeyedSetWidth = 8;

    /// <summary>
    /// The keyed half of the cache (#3901): the fresh entries for <paramref name="keys"/> as they are, and the misses in
    /// computes of up to <see cref="KeyedSetWidth"/> keys — ONE for any set the detectors ask for — whose rows the arm
    /// numbers by member, the key's 1-based position in that compute's <c>$7</c>. Each miss is cached as its own entry
    /// with its compute's clock and time, so the next call for any one key is a hit on its own entry exactly as a
    /// per-member compute's was.
    /// </summary>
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
    /// next call computes it again; a member of a chunk that answered with no rows is stored. With <paramref name="keep"/> (a
    /// pass with a detector deadline, #9972) each chunk of misses is a kept compute (<see cref="GetKeyedChunkKeptAsync"/>):
    /// <paramref name="cancellationToken"/> stops the caller's wait and the chunk is stored when it finishes. Without it the
    /// chunk computes on <paramref name="cancellationToken"/>.</summary>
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
    /// #9972: one chunk of keyed misses on a pass with a detector deadline, the keyed twin of
    /// <see cref="GetOrComputeKeptAsync"/>. The caller joins the compute already running on this store for the same keys in
    /// the same order (<see cref="KeyedFlightKeyFor"/>), or starts it. The compute runs on a token the caller cannot cancel,
    /// for at most <paramref name="timeout"/>, and stores every member's entry before it completes unless the chunk
    /// faulted. The caller's own cancellation (the detector deadline, or the pass's token) throws from the wait and leaves
    /// the compute running, so the next pass that asks for these keys finds their entries. A compute that threw or timed
    /// out answers a faulted entry for each member, which the caller files as its own compute's. Past
    /// <see cref="KeptBaselineComputes.MaxInFlight"/> the chunk computes on the caller's token: the deadline stops it and
    /// it stores nothing.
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

    /// <summary>#4248, widened by #4731: the five arms of THIS class that read a RAW hypertable at full grain over
    /// the 30-day window — the <c>clean</c> CTE of Cpu, IoLatency and IoWriteLatency (<c>cpu_utilization_stats</c>,
    /// <c>file_io_stats</c> twice — the #1743 follow-up pair, and #6696's write-latency twin of the I/O one, see <see cref="GetBaselineQuery"/>'s remarks) and the
    /// <c>logged</c> CTE of Blocking and Deadlock (<c>collection_log</c>, one collector's runs, see
    /// <see cref="EventBaselineSql"/>) — rather than a pre-aggregated <c>CREATE MATERIALIZED VIEW ...
    /// _baseline</c> supply. The two raw baseline tables carry their own 30-day service-side retention floor
    /// (<c>DarlingRetentionHorizons.BaselineServingRawCollectors</c>) and the log outlives the window, so the 30-day
    /// WINDOW does not change here — only the cache KEY's grain does, because a full-grain 30-day read is what made an
    /// hourly recompute expensive (measured: ~50 MB of temp per <see cref="MetricNames.IoLatency"/> call, and the write twin reads the same rows; the event
    /// arms' log pass is about 43,000 rows for <c>blocked_process_report</c>). The other seven
    /// <see cref="RobustTierScaffold"/> arms read an already-aggregated view — far fewer rows for the same 30 days —
    /// and keep the hourly key. The event arms' own event side reads such a view too (a baseline aggregate); their log
    /// side is what makes them daily arms. This is the BASE class's own answer; <see cref="IsDailyCacheArm"/> is the
    /// seam a derived provider reads instead, and need not agree with it.</summary>
    internal static bool IsDailyCacheMetric(string metricName)
        => metricName is MetricNames.Cpu or MetricNames.IoLatency or MetricNames.IoWriteLatency or MetricNames.IoLatencyChart or MetricNames.Blocking or MetricNames.BlockingSnapshot or MetricNames.Deadlock;

    /// <summary>The fourth seam a derived provider overrides (#4298, after <see cref="ResolveBaselineQuery"/>,
    /// <see cref="ReadServerClockAsync"/> and <see cref="ResolveKeyedBaselineQuery"/>): does <paramref
    /// name="metricName"/>'s arm belong in the daily cache tier — the day-grain key <see cref="RoundedKeyTime"/>
    /// hands both the compute and the entry's freshness clock (<see cref="CachedBaseline.FreshUntilUtc"/>)? The
    /// base answers from <see cref="IsDailyCacheMetric"/> — Cpu, IoLatency, IoWriteLatency, Blocking and Deadlock are its only five
    /// raw-hypertable arms.
    /// <see cref="PgTargetBaselineProvider"/> overrides this to return true unconditionally: EVERY one of its arms
    /// reads a raw PostgreSQL-target hypertable at full grain over the 30-day window, measured up to 2.45 s and
    /// 262 MB of temp per hourly recompute (<c>pg_statement_mean_ms</c> keyed, the worst of the 15), so there is no
    /// PostgreSQL-target arm this cache should ever recompute more than once a UTC day.</summary>
    protected virtual bool IsDailyCacheArm(string metricName) => IsDailyCacheMetric(metricName);

    /// <summary>The cache key's time AND the compute's window end (#3941's invariant, restated for #4248 and
    /// #4298): whichever grain <paramref name="metricName"/> uses for THIS provider (<see cref="IsDailyCacheArm"/>)
    /// — the day for a daily-cache arm, the hour for every other one. Both call sites (the key and the window)
    /// read this ONE seam so they can never diverge — a key that named a different instant than the window it was
    /// computed over would be sharing an answer that is not the answer a fresh compute at that key would give.
    /// Instance rather than static since #4298, so the decision dispatches through <see cref="IsDailyCacheArm"/>.</summary>
    internal DateTime RoundedKeyTime(string metricName, DateTime analysisTime)
        => IsDailyCacheArm(metricName) ? RoundedDay(analysisTime) : RoundedHour(analysisTime);

    /// <summary>This provider's engine in the shared tier's key (#3941): a SQL Server series and a PostgreSQL-target
    /// series of one server id are never each other's.</summary>
    private string SharedKind => GetType().FullName ?? GetType().Name;

    /// <summary>
    /// A fresh entry for the analysis hour, from this provider's own cache or, on a miss there, the process's shared
    /// tier (#3941). Precedence: a local SUCCESS; then a shared one (copied into the local cache, so the rest of this
    /// provider's life is a local hit); then a local FAILURE — "no baseline this pass". The local failure is a faulted
    /// entry kept for <see cref="FaultedEntryTtl"/> (#7644), so the detector's second read of a key in one pass is a hit.
    /// A shared success beats a local failure because it is the answer the failed compute was trying to get.
    /// </summary>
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

    /// <summary>#4248: is <paramref name="entry"/> still good to return? A successful compute of a daily-cache
    /// metric (<see cref="CachedBaseline.FreshUntilUtc"/> set, a rolling 24 hours from <see cref="CachedBaseline.RealTime"/>
    /// — never eroded by <see cref="CacheTtl"/>) stays live for a full day of real time no matter when in the UTC
    /// day it ran, so it is never the TTL that ends it: the CALLER'S key (<c>ComputedAt == roundedHour</c> in
    /// <see cref="TryGetFresh"/> and <see cref="BaselineCache.TryGet"/>) already stops matching the instant the
    /// requested day rolls over, which is what actually bounds an entry to "the rest of the UTC day it was computed
    /// in" — the whole point, two calls an hour or more apart on the same day share the one compute. Every
    /// hourly-cache metric keeps the original rolling <see cref="CachedBaseline.RealTime"/> plus
    /// <see cref="CacheTtl"/> bound. A FAULTED entry (<see cref="CachedBaseline.Faulted"/>, #7644; it never earns the day-long
    /// trust) is fresh for <see cref="FaultedEntryTtl"/> only: the provider's own cache keeps it that long so one pass's second
    /// read of the key is a hit, then the next pass computes again. Shared by <see cref="BaselineCache"/>'s
    /// live check and sweep, so the shared tier never evicts a still-fresh daily entry early.</summary>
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

    /// <summary>
    /// The shared tier's sweep, over this provider's own cache (#3941): at most once per quarter of <see cref="CacheTtl"/>,
    /// drops the entries no lookup can take any more. A per-pass provider dies before it matters; the long-lived ones —
    /// the MCP and web hosts' singletons, the viewer's — kept every keyed series they were ever asked for, because the
    /// keys follow each server's top statements, and <see cref="KeyedEntryCount"/> counted those dead series toward the
    /// cardinality note's bar, so a bounded consumer would have tripped it after enough days.
    /// </summary>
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

    /// <summary>
    /// One member's buckets out of a compute (#3901): null when the compute failed or the metric has no arm — "no
    /// baseline" — and an EMPTY map when the compute ran and found no rows for this member, which is exactly what a
    /// per-member compute returned for a member with no rows, so the lookup and the cache cannot tell the two apart.
    /// </summary>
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

    /// <summary>
    /// The newest <c>server_properties</c> row that carries an offset, for the clock the buckets key on (#3653 Q6).
    /// The same read <c>PgFindingStore.GetPriorOccurrencesSql</c> and Lite's <c>LocalDataService.ServerInfo</c> make,
    /// with <c>time_zone_id</c> (V134) riding along: skipping NULL offsets rather than taking the newest row blindly,
    /// because the column is nullable and a store migrated from before it holds snapshots that predate it. One row,
    /// on the compute's own connection, once per metric per cache period — an indexed <c>LIMIT 1</c> beside a
    /// 30-day aggregate scan. A PostgreSQL target has no <c>server_properties</c> row and would read (NULL, NULL) here,
    /// which <see cref="BaselineLocalClock.Resolve"/> turns into UTC keying — so <see cref="PgTargetBaselineProvider"/>
    /// overrides <see cref="ReadServerClockAsync"/> to read the target's own <c>TimeZone</c> setting instead (#3691).
    /// </summary>
    internal const string ServerClockSql = @"
SELECT utc_offset_minutes, time_zone_id
FROM server_properties
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// The second seam a derived provider overrides (#3691, after <see cref="ResolveBaselineQuery"/>): WHERE the
    /// target's clock comes from. The base reads <see cref="ServerClockSql"/> — the SQL Server collector's
    /// <c>server_properties</c> row — and its body is unchanged from #3749; <see cref="PgTargetBaselineProvider"/>
    /// answers from the PostgreSQL collector's <c>pg_server_config</c> <c>TimeZone</c> row instead, and everything
    /// downstream (<see cref="BaselineLocalClock.Resolve"/>, the <c>$4..$6</c> bind, the cached
    /// <see cref="LocalClockWindow"/> the lookup keys through) is inherited, so the two engines cannot disagree on
    /// how a clock becomes a bucket key — only on where the clock is read. The contract is the tuple
    /// <see cref="BaselineLocalClock.Resolve"/> takes: a zone id (preferred — it knows WHEN the offset changes), a
    /// fixed offset in minutes, or (null, null) for UTC keying. <paramref name="windowEndUtc"/> is the analysis
    /// time, naive UTC, so an override can anchor its read at or before the window an anchored pass (#2506) asked
    /// for; the base's newest-row read does not need it and ignores it — the SQL Server clock is a property of
    /// the host, not of the window.
    /// </summary>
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

    /// <summary>
    /// The first of the four seams a derived provider overrides (#3542; it was "the one seam" until #3691 added
    /// <see cref="ReadServerClockAsync"/> for the local clock and <see cref="ResolveKeyedBaselineQuery"/> for one
    /// member of a population, and #4298 added <see cref="IsDailyCacheArm"/> for the cache grain —
    /// <c>PgTargetClockTests</c> counts the four): which SQL computes
    /// <paramref name="metricName"/>'s buckets. The base answers from <see cref="GetBaselineQuery"/> — the SQL Server store tables and CAGGs.
    /// <see cref="PgTargetBaselineProvider"/> answers from its own <c>clean</c> CTEs over the PostgreSQL raw
    /// hypertables and inherits everything else here unchanged: the hour×dow cache, the parameter binding,
    /// the eight-column robust reader, the timeout classification (<see cref="IsCommandTimeout"/> — ONE
    /// definition, <c>BaselineTimeoutIsNamedTests</c>) and the degrade-to-empty posture. A second provider
    /// that copied that machinery to swap one <c>switch</c> would be the drift this seam exists to prevent.
    /// Null means "no baseline for this metric", exactly as it always has.
    /// </summary>
    protected virtual string? ResolveBaselineQuery(string metricName) => GetBaselineQuery(metricName);

    /// <summary>
    /// The third seam (#3691 lane 33, after <see cref="ResolveBaselineQuery"/> and <see cref="ReadServerClockAsync"/>):
    /// which SQL computes <paramref name="metricName"/>'s buckets for the MEMBERS of a population a caller passed keys
    /// for (<see cref="GetBaselinesAsync"/>, or one key through
    /// <see cref="GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>). The base
    /// declares no keyed metric — the SQL Server store's arms are all population-wide, and a keyed call against this
    /// class is "no baseline for this metric" exactly as an unknown name is; <c>PgBaselineProviderKeyedTests</c> pins
    /// that for every declared metric name. <see cref="PgTargetBaselineProvider"/> overrides it for the statement
    /// family. The text an override returns reads its table once for every key in <c>$7</c> (a <c>text[]</c> of up to
    /// <see cref="KeyedSetWidth"/> keys the arm casts to its own column's type — <c>($7::BIGINT[])[slot]</c>) and ends in
    /// <see cref="PerMemberScaffold"/> (#3901), and the two-armed census in <c>LocalClockBucketKeyTests</c> holds it to
    /// exactly <c>$1..$7</c>.
    /// </summary>
    protected virtual string? ResolveKeyedBaselineQuery(string metricName) => null;

    /// <summary>
    /// Did this failure mean "the statement ran out of time" rather than "the connection broke"?
    ///
    /// <para>Worth a named predicate because the two are indistinguishable in the message Npgsql produces.
    /// Npgsql enforces its command timeout by CANCELLING the statement, so the server logs
    /// <c>canceling statement due to user request</c> and the client is left holding a torn stream, which it
    /// reports as "Exception while reading from stream". Read literally that says the network failed; what
    /// actually happened is a query outgrowing its deadline on a store that grew. On the dogfood box the two
    /// log lines sat 267 ms apart in different files, and correlating them by hand is not a diagnosis the
    /// next person should have to repeat.</para>
    ///
    /// <para>Structural, not message matching: <c>57014</c> is <c>query_canceled</c>, the server saying it
    /// cancelled; a <see cref="TimeoutException"/> anywhere in the chain is Npgsql's own deadline. Everything
    /// else stays "failed", because labelling a genuine connection fault a timeout is the same defect aimed
    /// the other way.</para>
    ///
    /// <para><b>Three call sites cite that as "the house discipline", so its SCOPE belongs here: it is
    /// about what a failure MEANS, not about every question one can be asked.</b> This predicate's question
    /// is whether the statement ran out of time, and structure answers it — every producer of <c>57014</c>
    /// ran out of time, so the code is sufficient and the transport's prose is worse than useless. WHOSE
    /// clock ran out is a different question and structure cannot answer it at all: PostgreSQL raises
    /// <c>57014</c> for the target's <c>statement_timeout</c>, for <c>pg_cancel_backend()</c> and for the
    /// CancelRequest Npgsql sends on its own deadline, so the code is shared and the message is the only
    /// field that differs. <c>CollectorFaultCancelOrigin</c> in the service reads it for exactly that, and
    /// treats every wording it does not recognise as unproven. Reading text where structure suffices is the
    /// defect this discipline names; refusing to read it where structure is provably silent is the same
    /// defect wearing the rule as a costume (#3118).</para>
    /// </summary>
    internal static bool IsCommandTimeout(Exception ex) =>
        ex is PostgresException { SqlState: "57014" }
        || ex is TimeoutException
        || ex.InnerException is TimeoutException;

    /// <summary>
    /// The (legacy, successor) supply pair a metric reads, or <c>null</c> for the metrics whose supply was
    /// never superseded. Keyed on the METRIC, not the relation: three arms read the two superseded relations
    /// (BatchRequests → perfmon; WaitStats and WaitMsPerSec → wait_stats), and the choice has to be made
    /// per arm because each arm's legacy text differs from its successor text.
    /// </summary>
    internal static (string Legacy, string Successor)? SupersededSupplyFor(string metricName) => metricName switch
    {
        MetricNames.BatchRequests => (TimescaleSupport.LegacyPerfmonBaselineView, TimescaleSupport.PerfmonIntervalBaselineView),
        /* #8106: the wait pair's legacy is now #3653's interval-honest aggregate, superseded by the cadence supply. */
        MetricNames.WaitStats or MetricNames.WaitMsPerSec => (TimescaleSupport.WaitStatsIntervalBaselineView, TimescaleSupport.WaitStatsCadenceBaselineView),
        _ => null,
    };

    /// <summary>
    /// THE SUPPLY RULE (#3653) as this provider applies it — per metric, against THIS server's reach into the
    /// two baseline supplies: read the successor when the legacy relation is absent, or when the successor
    /// reaches at least as far back into the server's window as the legacy does. The rule itself lives ONCE, on
    /// <see cref="TimescaleSupport.PrefersSuccessor"/>, since Q12 gave it a second caller (the hourly rollup
    /// readers, through <c>RollupCoverage.HourlyRelationFor</c>, over a store's materialized floors rather than
    /// one server's); the argument for the comparison — against the legacy's OWN reach, never the window alone,
    /// so a server registered three days ago is not sent to the contaminated supply for twenty-seven days for
    /// no gain — is stated there. This alias keeps the provider's tests reading the rule under the name they
    /// pinned it by, and keeps the per-server inputs (<see cref="SupplyOldestBucketSql"/>) where the rollup
    /// readers have none.
    /// </summary>
    internal static bool PrefersSuccessor(bool legacyExists, DateTime? legacyOldest, DateTime? successorOldest, DateTime windowStart)
        => TimescaleSupport.PrefersSuccessor(legacyExists, legacyOldest, successorOldest, windowStart);

    /// <summary>
    /// One server's oldest bucket in a baseline relation. <c>WHERE server_id = $1</c> is what keeps this cheap on a
    /// real-time continuous aggregate: the materialized half answers off its <c>(server_id, bucket)</c> group
    /// index, and the un-materialized tail (raw past the watermark) is one server's last hour or two of rows
    /// rather than the whole fleet's.
    /// </summary>
    internal static string SupplyOldestBucketSql(string relation)
        => $"SELECT min(bucket) FROM {relation} WHERE server_id = $1";

    /// <summary>
    /// Picks the SQL to run for this compute: <paramref name="query"/> unchanged for every metric without a
    /// superseded supply, and for the three that have one, either the successor text it was handed or the
    /// legacy text, by <see cref="PrefersSuccessor"/>. Only swaps when <paramref name="query"/> IS this class's
    /// own successor text for the metric — a derived provider that resolved its own SQL for a metric of the same
    /// name (the <see cref="ResolveBaselineQuery"/> seam) keeps what it resolved.
    ///
    /// <para>Two probes, sequential on purpose: the legacy relation is absent on every store first installed at
    /// or after this build and on every store that has retired it, and a statement naming a relation that does
    /// not exist fails at parse time — so its existence is asked first and its <c>min(bucket)</c> only when it
    /// answered yes. The successor always exists once the ensure sweep has run (as a continuous aggregate or
    /// the plain fallback view), so a failure there is a real failure and is left to the caller's catch, which
    /// already degrades this metric to no baseline for the pass.</para>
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
    /// #6706: is this baseline relation an ordinary view over the raw table, rather than a continuous aggregate or absent?
    /// A continuous aggregate is itself a <c>relkind='v'</c> view, so the catalog check alone is not enough; the
    /// aggregate half is <see cref="TimescaleSupport.ResolveMaterializationAsync"/> (#3684: one definition, not a copy).
    /// </summary>
    internal static string IsPlainBaselineViewSql(string view)
        => $"SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relname = '{view}' AND c.relkind = 'v')";

    /// <summary>
    /// #6706: on a store where the Blocking or Deadlock arm's event relation is a plain view over the raw table (no
    /// TimescaleDB, or the fallback view of a partly built one), the events reach back only as far as the raw table's purge
    /// horizon, while the <c>logged</c> side reads <c>collection_log</c>, kept twice as long. With the collector's retention
    /// below the 30-day window, every day between the horizon and the window start has logged runs and no events, and each
    /// would count as a measured zero. The window starts no earlier than now minus the retention in force (the fleet override
    /// or the default, <see cref="DarlingRetentionHorizons.FleetRetentionDaysSql"/>, the rule the purge applies; the purge never
    /// removes a row newer than that). A continuous aggregate keeps 35 days whatever raw retention is, so it is left alone (the
    /// aggregate check is <see cref="TimescaleSupport.ResolveMaterializationAsync"/>: null for a plain view or a store without
    /// the extension), as is every other metric. At the default 30 days the floor sits within a day of the window start (the window ends at the UTC
    /// midnight), so a default store changes only in the hours of its oldest day that the purge may already have taken. The arm's
    /// text is unchanged: it still reads <c>$2</c>.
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
    /// Runs one bucket statement and files its rows by MEMBER: every row of an unkeyed statement under
    /// <see cref="UnkeyedMember"/>, every row of a keyed one under the <c>member</c> column the arm returns beside the
    /// eight robust ones — the 1-based position in <paramref name="keys"/> of the key the row belongs to (#3901, see
    /// <see cref="PerMemberScaffold"/>). Null on failure, through the one classified catch.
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
    /// #1743: the shared robust-tier scaffold appended to every raw-grain metric's cleaned rowset.
    /// The arm contributes a CTE chain ending in <c>clean(collection_time, v)</c> — its existing
    /// window-bound/restart-exclusion semantics untouched — and this scaffold computes mean, stddev,
    /// median, and MAD EXACTLY at all three tiers via GROUPING SETS: (hh,dw) = Full, (hh) = the
    /// hour-only sentinel row (day_of_week -1), () = the flat sentinel row (-1,-1). Medians cannot
    /// be pooled from per-bucket medians, which is why the tiers are computed in SQL rather than
    /// synthesized in BaselineMath — see SelectBucket's sentinel-key contract. MAD is a second
    /// percentile pass: every row joins each tier it belongs to (its full bucket, its hour, and the
    /// flat tier), then median of |v − tier median| per tier. Sentinel tiers also fix the flat
    /// tier's DistinctDays, which the pooled synthesis could only approximate with a MAX proxy.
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
    /// #8570: <see cref="RobustTierScaffold"/> for the two arms that read a raw hypertable at per-file-row grain over the
    /// 30-day window (<see cref="MetricNames.IoLatency"/> and <see cref="MetricNames.IoWriteLatency"/>), where a busy server
    /// puts about a million rows through it. It returns the same eight columns for the same rows. Three things differ, all in
    /// how much it sorts and spills:
    /// <list type="bullet">
    /// <item>The MAD pass joins each tier's median to the rows once per tier and aggregates the three joins separately, then
    /// stacks the three results. The scaffold's form expands every row three times, sorts the 3.4 million rows by tier key and
    /// merge joins them, which is the largest sort and temp file of the statement. Each row belongs to exactly three tiers, so
    /// both forms feed the same values to the same <c>percentile_cont</c> per tier.</item>
    /// <item>The local clock is written once and the hour, day of week and date are read from it. PostgreSQL may still
    /// evaluate it for each use. The saving is <c>date_part</c> in place of <c>EXTRACT</c>, which builds a <c>numeric</c>.</item>
    /// <item>hour and day of week are <c>SMALLINT</c>, so the rows the sorts and the materialized rows carry are narrower,
    /// and each tier joins on its own keys in the MAD pass.</item>
    /// </list>
    /// A row's hour and day of week are never NULL here (the clock expression of a non-NULL <c>collection_time</c>), so the
    /// <c>-1</c> tier keys come from GROUPING SETS exactly as in the scaffold. An arm using this ends in the same
    /// <c>clean(collection_time, v)</c> CTE, and the statement binds <c>$4</c> to <c>$6</c> like every other arm.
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
    /// The tail of every KEYED arm (#3901): <see cref="RobustTierScaffold"/>, verbatim, run once per MEMBER of the set
    /// the compute bound as <c>$7</c>. The arm's own CTE list ends with <c>members(member, …)</c> — the keys unnested
    /// <c>WITH ORDINALITY</c>, so <c>member</c> is a key's 1-based position in <c>$7</c> — and whatever it read ONCE for
    /// the whole set; <paramref name="clean"/> is one member's <c>clean(collection_time, v)</c> body over those rows,
    /// naming its member as <c>mem</c>. The statement returns the scaffold's eight columns plus <c>member</c>, which
    /// <see cref="ComputeBucketsAsync"/> files each row under.
    ///
    /// <para><b>Why a LATERAL join and not a member column through the scaffold.</b> The scaffold is text every arm
    /// shares, and the per-member buckets have to BE the per-member arm's buckets, so the member set runs the same
    /// text rather than a second copy of the math that would have to be kept in step with the first. Measured, the
    /// alternative buys nothing to pay for that: on DARLING01's PostgreSQL target (five top statements, 15 days, 444k
    /// rows) a member-column scaffold over the same read returned identical rows in about the same time, and, blind to
    /// CTE cardinality, the planner merge-joined its tiers on the member alone and spilled the MAD sort to disk. Each
    /// member's scaffold here plans exactly as the per-member arm's did; only the read of the arm's table is shared.</para>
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
    /// The blocking and deadlock baselines (#4731): events per COVERED hour, by the target's local hour and day of
    /// week. The collector name, the log and event sources and the event-count expression are the caller's, so the
    /// blocking and deadlock arms cannot drift apart. Lite's <c>BaselineProvider.EventBaselineSql</c> is the twin, and
    /// a source pin (<c>DarlingEventBaselineCoveredDaysTests</c>) holds the two bodies byte-identical: only the four
    /// arguments the caller passes differ.
    ///
    /// <para><b>Covered slots.</b> A slot is one local (date, hour). It is covered when the event's OWN collector
    /// (<paramref name="collector"/>) logged a run with <c>status = 'SUCCESS'</c> in it, or when it holds events: the
    /// collector plainly ran there, even if its log row is gone. A bucket's mean is its events over the days that
    /// covered the bucket's hour, and <c>sample_count</c> = <c>distinct_days</c> is that same number of days. Before
    /// this the mean divided by the days that HAD events, so an hour of a quiet month returned no row at all and a
    /// spike into it read as "first occurrence"; now the hour returns a row with mean 0, which the detector's
    /// <see cref="BaselineBucket.IsZeroHistory"/> reads as the measured zero it is. A slot the collector never logged,
    /// or logged only failures in, and that holds no events is NOT covered: silence from a collector that was not
    /// running is not a zero. A successful run proves the collector ran, not that its source could see events (a
    /// blocked process threshold of 0, or an event session that never captured), so covered quiet slots count only on
    /// a server whose source holds at least one event in the window; with none, the arm returns no rows, as it did
    /// before covered days. A server that truly never blocks therefore keeps no baseline, and a threshold set to 0
    /// partway through the window still counts the later quiet hours as measured zeros.</para>
    ///
    /// <para>A run the whole-cycle budget abandoned stored nothing, so it is not coverage either:
    /// <c>AND NOT</c> <see cref="EnumeratedCollectorDriver.AbandonedByNotePredicateSql"/> drops the rows a status of
    /// <c>SUCCESS</c> can still carry beside that note (the ones written before abandonment had its own status), the
    /// exclusion the collection-health rollup already makes. Lite's twin carries the same text, where it never matches:
    /// Lite logs those cycles with a status other than <c>SUCCESS</c>.</para>
    ///
    /// <para><b>Shape.</b> Each source has its own CTE, so the unqualified <c>collection_time</c> inside
    /// <see cref="LocalCollectionTime"/> is unambiguous, and each CTE extracts hour, dow AND the date from it by hand
    /// (the census in <c>LocalClockBucketKeyTests</c> forbids a bare <c>collection_time</c>). The log rows arrive
    /// with a zero count and the event rows with theirs, so one <c>GROUP BY</c> yields the mean and the day count.
    /// Six-column shape, no tiers: <c>stddev_val</c> stays 0 and the bucket's tier is picked in C#.</para>
    ///
    /// <para><b>Cost.</b> One extra pass over the server's 30-day window of ONE collector's runs in
    /// <c>collection_log</c>: about 43,000 rows for <c>blocked_process_report</c> at its default one-minute cadence,
    /// about 8,600 for <c>deadlocks</c> at five. The log predicate (server, collector, time range) is the prefix of
    /// <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>, so the pass has no need
    /// to touch another collector's rows, and the log outlives the window
    /// (<c>DarlingRetentionHorizons.CollectionLogRetentionDays</c> is twice the base, so it needs no floor of the kind
    /// the raw baseline sources have). That full-grain pass makes both families raw-table arms
    /// (<see cref="IsDailyCacheMetric"/>, #4731 after #4248): the compute is cached per (server, metric) at the UTC
    /// day, so each family reads it at most once per server per UTC day.</para>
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
    /// The twelve per-metric baseline queries — Lite's, verbatim, except the QUALIFY
    /// sites rewritten for Postgres (no QUALIFY support). Internal (not private like Lite's)
    /// so Darling.Tests can pin every query's dialect and the rewrites' structure ungated.
    /// <para>#1743: the ten non-event metrics route their cleaned rowsets through
    /// <see cref="RobustTierScaffold"/> and return EIGHT columns (…, median_val, mad_val) — CPU
    /// and I/O latency included, reading their RAW hypertables at Lite's grain (their retired
    /// sum/sumsq rollups could not produce a median; both tables carry their own 30-day
    /// service-side retention, so this does not reopen #1757 — see the arms' notes).
    /// Blocking/deadlock are event-family (events per COVERED day, stddev 0, #4731: <see cref="EventBaselineSql"/>)
    /// evaluated on the event-ratio path; the reader detects their six-column shape by count.</para>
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

            // Event-based (#4731) — mean = events per COVERED day for this bucket, sample_count = covered days: the days
            // on which the event's own collector logged a SUCCESS run in the hour, or that hold events in it. A covered
            // hour with no events is a row with mean 0 (a measured zero) on a server whose source holds at least one
            // event in the window, and an hour no day covered is no row; a server with no event at all gets no rows.
            // No restart exclusion needed (event counts, not cumulative). See EventBaselineSql.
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
    /// The text each superseded arm reads its LEGACY supply with. For WaitStats and WaitMsPerSec (#8106) that supply is
    /// <c>wait_stats_interval_baseline</c>, so their text here is #3653's interval-honest text over it, gate included; the paragraphs
    /// below describe the BatchRequests arm, the pre-#3653 text of the arm whose supply was superseded, VERBATIM but for one spelling, against
    /// the legacy relations (<c>perfmon_baseline</c>, <c>wait_stats_baseline</c>). Run by <see cref="ChooseSupplyAsync"/> only while a
    /// legacy relation still reaches further back into a server's window than its successor — on a store
    /// upgraded with the default 30-day raw horizon, roughly the first day after the upgrade — and never on a
    /// store that was first installed at or after this build. <c>null</c> for every other metric.
    ///
    /// <para>What this text does that the successor arms no longer do, which is why it is retained rather than
    /// generated: it has no interval to read, so it derives one from <c>LAG(collection_time)</c> (BatchRequests,
    /// WaitMsPerSec) and skips the window's first collection for lacking a prior; and it applies the
    /// <c>LAG &gt; N</c> heuristic to EVERY collection, because over a supply that summed the restart's zeros a
    /// magnitude test was the only restart guard there was. The row-selection arguments for the QUALIFY
    /// rewrites (window-before-filter, LAG over the unfiltered series) are the ones on <see cref="GetBaselineQuery"/>
    /// and hold here unchanged.</para>
    ///
    /// <para>The one spelling that is not the pre-#3653 text: the WaitMsPerSec arm's <c>ms_per_sec</c> CASE ends
    /// at <c>END</c> rather than <c>ELSE 0</c>, and its <c>with_rate</c> WHERE carries <c>interval_sec &gt; 0</c>
    /// beside <c>IS NOT NULL</c> — the same edit the successor arm took (#3540 rule 1, readers NULL-not-0 on
    /// unknowable; the reasoning is on that arm). Here the interval is ALWAYS the LAG derivation, so the
    /// same-second case the successor arm describes is the ordinary way this text meets an interval of 0, and
    /// under the old spelling it entered the legacy supply as a 0 ms/sec sample. Row selection is otherwise the
    /// legacy text's; on a store where this arm still runs (the first day after an upgrade) the change removes
    /// only rows the successor arm would also have refused to rate.</para>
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
    /// The bucket key's time source (#3653 Q6): <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, the shared
    /// assembly's ONE spelling, aliased here so the arms read as SQL and so a derived provider's own-EXTRACT arm has
    /// a name to reach for. Never spell the shift by hand in an arm.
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

        /// <summary>#4248: for a successful compute of a daily-cache metric, <see cref="RealTime"/> plus 24 hours —
        /// null for every hourly-cache metric and for a failed compute of any metric. See <see cref="IsFresh"/>,
        /// the only reader: this bound alone would outlive the metric's own UTC day, but <c>ComputedAt</c>'s key
        /// match already stops answering the moment that day ends, so in practice this is the "still trustworthy in
        /// real time" backstop, not the day boundary itself.</summary>
        public DateTime? FreshUntilUtc { get; init; }

        /// <summary>The clock the buckets were keyed with (#3653 Q6) — the lookup must use the SAME one.</summary>
        public LocalClockWindow Clock { get; init; } = LocalClockWindow.Utc(DateTime.MinValue);

        /// <summary>The raw offset <see cref="ReadServerClockAsync"/> read for this compute, beside the resolved
        /// <see cref="Clock"/> (#3653 A8 option B, lane L1b): <see cref="GetBucketMapAsync"/> re-resolves
        /// <see cref="BaselineLocalClock.Resolve"/> from this pair over the ANALYSIS window instead of the cached
        /// 30-day baseline window, so a DST step inside a short window is never missed. Null exactly when the read
        /// found no offset (UTC keying).</summary>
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
