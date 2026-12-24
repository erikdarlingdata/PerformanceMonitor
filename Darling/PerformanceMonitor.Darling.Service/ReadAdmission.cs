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
using System.Linq;
using System.Threading;
using System.Threading.RateLimiting;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Read admission (#5506): at most <c>reads.maxHeavyReads</c> long reads run at once across the MCP and web hosts of this process.
/// <para>A read is heavy when its 7-day p90 <c>total_ms</c> for (surface, route, window band) reaches the threshold, from ok and
/// fallback outcomes only. A pair with no history takes the band prior: <c>7d</c> and <c>7d+</c> are heavy. A failed table build keeps
/// the last one.</para>
/// <para>Heavy reads take a <see cref="ConcurrencyLimiter"/> slot oldest first. Up to <see cref="QueueLimit"/> wait, each at most
/// <see cref="DefaultWaitCap"/>. A read is refused when the queue is full or the expected wait passes the cap.</para>
/// <para>A flow holding a slot takes no second one, so a limit of 1 cannot deadlock. The marker is a mutable object in an
/// <see cref="AsyncLocal{T}"/> set synchronously, so every child sees the grant (<see cref="ReadScope"/>).</para>
/// <para>Elapsed time starts after admission, and queue time is only the <c>queue_wait</c> sample, never
/// <see cref="ReadScope.WaitMs"/>.</para>
/// </summary>
public sealed class ReadAdmission
{
    /// <summary>The default of <c>reads.maxHeavyReads</c>.</summary>
    public const int DefaultMaxHeavyReads = 4;

    /// <summary>How many heavy reads may wait for a slot.</summary>
    internal const int QueueLimit = 16;

    /// <summary>How long a heavy read may wait for a slot.</summary>
    internal static readonly TimeSpan DefaultWaitCap = TimeSpan.FromSeconds(45);

    /// <summary>The share of the hourly store sweep's budget the table rebuild may use (#5506 part 3). The 7-day scan
    /// is the one slow step on the flush's connection; its own slice keeps a long scan from taking the budget the
    /// read-latency flush needs.</summary>
    internal static readonly TimeSpan RebuildSliceBudget = TimeSpan.FromSeconds(60);

    /// <summary>The p90 above which a (surface, route, band) is heavy.</summary>
    internal const long HeavyThresholdMs = 2_000;

    /// <summary>The smallest retry-after a refusal names.</summary>
    internal const int MinRetryAfterSeconds = 5;

    /// <summary>The p90 window the table is built from.</summary>
    internal const int ClassificationDays = 7;

    /// <summary>The stored outcomes the table is built from: completed reads only. A timeout or an error is not a
    /// measure of the read's cost, and the admission outcomes are not reads at all.</summary>
    internal static readonly string[] ClassifiedOutcomes = ["ok", "fallback_raw", "gate_failed"];

    /// <summary>The status word of a refused MCP read.</summary>
    internal const string BusyStatus = "busy";

    /// <summary>
    /// D8: the reads that skip admission, each with its reason. They are the health reads an operator opens to find out why reads
    /// are slow or refused, so they must answer while the slots are full. The web mirror of each (<c>/api/read/&lt;name&gt;</c>)
    /// uses the same name. Everything else that opens a <see cref="ReadScope"/> is admitted, and the learned p90 decides whether
    /// it waits.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> SkippedRoutes = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_read_latency"] = "health read: the read-latency and admission counters themselves",
        ["get_slow_reads"] = "health read: the slow-read record, the next stop after get_read_latency",
        ["get_collection_health"] = "health read: whether collection is running",
        ["get_collection_log"] = "health read: the collection log behind collection health",
        ["get_collector_readiness"] = "health read: which due collectors have no good cycle since the service started",
        ["get_store_metrics"] = "health read: the store's own size and pressure",
        ["get_store_log"] = "health read: the store's own log",
        ["get_store_connections"] = "health read: the store's own connections and their pressure",
        ["get_store_job_runs"] = "health read: the store's own background job runs",
        ["get_store_pass_steps"] = "health read: the store's own pass steps",
        ["list_servers"] = "health read: the registry every other read names a server from",
    };

    /// <summary>
    /// The routes that are heavy from their first call (#6236): each costs nothing a time window predicts, so neither the
    /// histogram nor the band prior can classify it. The investigation export reads up to 2,000 cases through the store.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> AlwaysHeavyRoutes = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [DarlingWebEndpoints.InvestigationExportRoute] = "reads up to 2,000 cases with their reports, briefs and feedback into one file",
        /* #7643: the tool is keyed by name, so every call is heavy, not only the definition text search: that one reads every definition of a database with no index. */
        ["measure_store_table"] = "scans every row location of one store table, about a second per 250,000 pages",
        ["get_headroom_projection"] = "projects one server's CPU, storage and limits from up to 28 days of samples, with no time window to band",
        ["find_schema_objects"] = "searches the text of a database's view, computed column, default, check and index filter definitions with no index",
    };

    /// <summary>
    /// #6800: routes whose whole-fleet form (no server named) is cached for the TTL here when the window asked for is at least
    /// <see cref="FleetMinWindowHours"/> hours (<see cref="FleetTtlApplies"/>). The window, not the band, gates it, or short presets would
    /// be held too. The band's short wall-clock bucket could pass before a slow read stored anything, so the entry is held for its TTL
    /// from when it is stored (<c>ReadCacheKey</c> <c>heldFromStore</c>). A write (tag map, rule) moves the cache generation and drops it.
    /// <para><c>get_finops_inventory</c> (#8323) takes no window and no server, so it is always a fleet read
    /// (<see cref="WindowlessFleetRoutes"/>). <c>get_query_fleet_summary</c> (#8570) is one statement across every server, keyed by
    /// hash, window and limit.</para>
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, TimeSpan> FleetCachedRoutes = new Dictionary<string, TimeSpan>(StringComparer.Ordinal)
    {
        ["get_resource_use_by_tag"] = TimeSpan.FromMinutes(5),
        ["get_finops_inventory"] = TimeSpan.FromMinutes(5),
        ["get_query_fleet_summary"] = TimeSpan.FromMinutes(5),
    };

    /// <summary>#8323: the routes in <see cref="FleetCachedRoutes"/> whose window is fixed inside the read and so take no
    /// hours argument at all. There is nothing to measure against <see cref="FleetMinWindowHours"/>, and a call that names no
    /// server is the fleet form whatever else it sends.</summary>
    internal static readonly IReadOnlySet<string> WindowlessFleetRoutes = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_finops_inventory",
    };

    /// <summary>
    /// Routes whose one-server form is cached for the TTL, held from when the answer is stored (<c>ReadCacheKey</c> <c>heldFromStore</c>),
    /// whatever the window or weight. <c>get_finops</c> <c>view=optimization</c> reads fixed sections that outlive the band's bucket.
    /// The key is the route and the trimmed, lower-cased view, and a write drops the entry.
    /// </summary>
    internal static readonly IReadOnlyDictionary<(string Route, string View), TimeSpan> ServerHeldRoutes = new Dictionary<(string Route, string View), TimeSpan>
    {
        [("get_finops", "optimization")] = TimeSpan.FromMinutes(5),
    };

    /// <summary>Whether a read of <paramref name="route"/> is the one-server form of a view in <see cref="ServerHeldRoutes"/>: a server named
    /// (not null, empty or blank) and <paramref name="view"/>, trimmed and lower-cased as the tool reads it, in the table with the route.</summary>
    internal static bool IsServerHeldRead(string route, string? server, string? view) =>
        !string.IsNullOrWhiteSpace(server) && ServerHeldTtl(route, view) is not null;

    /// <summary>The TTL of <see cref="ServerHeldRoutes"/> for <paramref name="route"/> and <paramref name="view"/>, null when the pair is not held.</summary>
    internal static TimeSpan? ServerHeldTtl(string route, string? view) =>
        view is not null && ServerHeldRoutes.TryGetValue((route, view.Trim().ToLowerInvariant()), out var ttl) ? ttl : null;

    /// <summary>The shortest window, in hours, whose whole-fleet read takes the route's own TTL (#6800). A window under it keeps the
    /// band's TTL and the band's rule for whether it is cached at all. It is where the by-tag rollup's Query Store section starts for a recent window
    /// (<c>QueryStoreIntervalWide.TopMinWindow</c>, the field <c>DarlingQueryTagRollupReader.QueryStoreMinWindow</c> reads), so a retune of
    /// that threshold moves this floor with it.</summary>
    internal static readonly double FleetMinWindowHours = PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.TopMinWindow.TotalHours;

    /// <summary>Whether the route's own TTL in <see cref="FleetCachedRoutes"/> applies to a read: <paramref name="fleetRead"/> (from
    /// <see cref="IsFleetRead"/>, which already holds the 24-hour floor) on a route in the table.</summary>
    internal static bool FleetTtlApplies(string route, bool fleetRead) =>
        fleetRead && FleetCachedRoutes.ContainsKey(route);

    /// <summary>Whether a read of <paramref name="route"/> is the whole-fleet form of a route in <see cref="FleetCachedRoutes"/> over a
    /// window of at least <see cref="FleetMinWindowHours"/>: no server named (null, empty or blank), and <paramref name="hours"/>, the
    /// window the read asks for or its declared default (<see cref="ReadWindowBand.HoursOf"/>), at least <see cref="FleetMinWindowHours"/>. No window, or one that is
    /// not a number, is not long enough, except on a route in <see cref="WindowlessFleetRoutes"/>, which has no window to send.</summary>
    internal static bool IsFleetRead(string route, string? server, double? hours) =>
        FleetCachedRoutes.ContainsKey(route)
        && string.IsNullOrWhiteSpace(server)
        && (hours >= FleetMinWindowHours || WindowlessFleetRoutes.Contains(route));

    /// <summary>Whether a tool or web read goes through admission: not a health read (<see cref="SkippedRoutes"/>) and not
    /// an MCP write tool (writes never wait).</summary>
    internal static bool IsAdmitted(string name) =>
        !SkippedRoutes.ContainsKey(name) && !Mcp.DarlingMcpWritePolicy.IsWrite(name);

    /// <summary>The MCP envelope of a refusal: <c>busy</c>, the sentence, and the retry-after and counts as hints.</summary>
    internal static string McpBusyText(ReadAdmissionRefusal refusal) =>
        PerformanceMonitor.Common.McpHelpers.Status(BusyStatus, refusal.Sentence,
            new { retry_after_seconds = refusal.RetryAfterSeconds, running = refusal.Running, queued = refusal.Queued });

    private static readonly AsyncLocal<Marker?> s_marker = new();

    private readonly TimeProvider _time;
    private readonly TimeSpan _waitCap;
    private readonly ILogger? _logger;
    private readonly object _configureLock = new();
    private volatile LimiterState _state;
    private volatile IReadOnlyDictionary<(ReadSurface Surface, string Route, string Band), long> _p90 =
        new Dictionary<(ReadSurface, string, string), long>();
    private readonly ConcurrentDictionary<long, long> _expectedMs = new();
    private readonly ConcurrentDictionary<(ReadSurface Surface, string Route), RouteCounters> _routes = new();
    private long _nextId;
    private int _running;
    private int _queued;

    public ReadAdmission()
        : this(TimeProvider.System, DefaultWaitCap, null)
    {
    }

    public ReadAdmission(ILogger<ReadAdmission>? logger)
        : this(TimeProvider.System, DefaultWaitCap, logger)
    {
    }

    internal ReadAdmission(TimeProvider time, TimeSpan waitCap, ILogger? logger, int maxHeavyReads = DefaultMaxHeavyReads)
    {
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _waitCap = waitCap;
        _logger = logger;
        _state = LimiterState.Create(maxHeavyReads);
        Cache = new ReadResultCache(time);
    }

    /// <summary>#5506 part 3: the process's read cache. It caches the pairs this classifies as heavy
    /// and, since #6800, a whole-fleet read of a route in <see cref="FleetCachedRoutes"/> over a long window (<see cref="IsCached"/>),
    /// on the same clock.</summary>
    internal ReadResultCache Cache { get; }

    /// <summary>Whether an answer for (<paramref name="surface"/>, <paramref name="route"/>, <paramref name="band"/>) uses
    /// <see cref="Cache"/>:
    /// a cacheable heavy route, a fleet read over the <see cref="FleetCachedRoutes"/> window (<paramref name="fleetRead"/>), or a
    /// <see cref="ServerHeldRoutes"/> view (<paramref name="serverHeld"/>). Independent of the limit, so it caches with admission off.
    /// Caching takes no slot (<see cref="AdmitAsync"/>).</summary>
    internal bool IsCached(ReadSurface surface, string route, string? band, bool fleetRead = false, bool serverHeld = false) =>
        Cache.Enabled
        && !string.IsNullOrEmpty(route)
        && ReadResultCache.IsCacheableRoute(route)
        && (FleetTtlApplies(route, fleetRead)
            || serverHeld
            || IsHeavy(surface, route, string.IsNullOrEmpty(band) ? ReadWindowBand.None : band, out _));

    /// <summary>The limit in force (0 = off).</summary>
    internal int Limit => _state.Limit;

    /// <summary>Sets the limit from <c>reads.maxHeavyReads</c>. Each host calls it when it starts; both read the same
    /// file, so the second call is a no-op. A negative value is treated as 0 (off). A changed limit swaps in a new
    /// limiter; reads holding a slot of the old one release it there.</summary>
    internal void Configure(int maxHeavyReads)
    {
        var limit = Math.Max(0, maxHeavyReads);
        lock (_configureLock)
        {
            if (_state.Limit != limit)
            {
                _state = LimiterState.Create(limit);
            }
        }
    }

    /// <summary>Whether a read of (<paramref name="surface"/>, <paramref name="route"/>, <paramref name="band"/>) is
    /// heavy, and the p90 it is expected to take (the threshold for a pair known only by its band prior).</summary>
    internal bool IsHeavy(ReadSurface surface, string route, string band, out long expectedMs)
    {
        if (AlwaysHeavyRoutes.ContainsKey(route))
        {
            expectedMs = HeavyThresholdMs;
            return true;
        }

        if (_p90.TryGetValue((surface, route, band), out var p90))
        {
            expectedMs = p90;
            /* #5506 part 3: the table holds a bucket UPPER bound (capped at the largest max seen), so a real p90 anywhere
               in (1,500, 2,000] reads as 2,000. Strictly above the threshold is the only value a real p90 over it
               produces. */
            return p90 > HeavyThresholdMs;
        }

        expectedMs = HeavyThresholdMs;
        return IsHeavyByBand(band);
    }

    /// <summary>The prior for a pair with no history: a week or more of data is heavy, anything shorter light.</summary>
    internal static bool IsHeavyByBand(string? band) =>
        string.Equals(band, ReadWindowBand.SevenDays, StringComparison.Ordinal)
        || string.Equals(band, ReadWindowBand.Longer, StringComparison.Ordinal);

    /// <summary>
    /// Admits one read. Call after <see cref="ReadScope.Open"/> and the band, and dispose the ticket when the read ends. Light, nested and
    /// limit-0 reads pass at once. A heavy read takes a slot, waits, or is refused (<see cref="ReadAdmissionTicket.Refusal"/>). A caller
    /// that leaves gets <see cref="ReadAdmissionTicket.CallerLeft"/>. Never throws for a refusal or cancellation.
    /// <para><paramref name="background"/> (#11710) marks a read the service makes for itself, counted in <c>BackgroundAdmitted</c>.</para>
    /// </summary>
    internal Task<ReadAdmissionTicket> AdmitAsync(ReadSurface surface, string route, string? band, CancellationToken cancellationToken, bool background = false)
    {
        var state = _state;
        if (state.Limiter is null || string.IsNullOrEmpty(route))
        {
            return Task.FromResult(ReadAdmissionTicket.Passed);
        }

        var marker = s_marker.Value;
        if (marker is { Held: true })
        {
            return Task.FromResult(ReadAdmissionTicket.Passed);
        }

        if (!IsHeavy(surface, route, string.IsNullOrEmpty(band) ? ReadWindowBand.None : band, out var expectedMs))
        {
            return Task.FromResult(ReadAdmissionTicket.Passed);
        }

        /* Set here, synchronously, so the marker lives in the CALLER's flow: an assignment inside the async method below
           would be undone when it returns. */
        if (marker is null)
        {
            marker = new Marker();
            s_marker.Value = marker;
        }

        return AdmitHeavyAsync(state, surface, route, expectedMs, marker, background, cancellationToken);
    }

    private async Task<ReadAdmissionTicket> AdmitHeavyAsync(
        LimiterState state, ReadSurface surface, string route, long expectedMs, Marker marker, bool background, CancellationToken cancellationToken)
    {
        var counters = _routes.GetOrAdd((surface, route), static _ => new RouteCounters());
        var id = Interlocked.Increment(ref _nextId);

        var immediate = state.Limiter!.AttemptAcquire(1);
        if (immediate.IsAcquired)
        {
            return Grant(immediate, id, expectedMs, marker, counters, background, queueMs: null);
        }

        immediate.Dispose();

        var estimateMs = ExpectedWaitMs(state.Limit);
        if (Volatile.Read(ref _queued) >= QueueLimit || estimateMs > _waitCap.TotalMilliseconds)
        {
            Interlocked.Increment(ref counters.Rejected);
            return ReadAdmissionTicket.Refused(Refusal(state.Limit, estimateMs), queueMs: 0);
        }

        /* The cap's timer starts before the read counts as queued, so whoever sees it queued sees its timer running. */
        using var cap = new CancellationTokenSource(_waitCap, _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, cap.Token);
        var started = _time.GetTimestamp();
        _expectedMs[id] = expectedMs;
        Interlocked.Increment(ref _queued);
        RateLimitLease lease;
        try
        {
            lease = await state.Limiter.AcquireAsync(1, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            Interlocked.Decrement(ref _queued);
            _expectedMs.TryRemove(id, out _);
            var waitedMs = ElapsedMs(started);
            if (cancellationToken.IsCancellationRequested)
            {
                return ReadAdmissionTicket.Left(waitedMs);
            }

            /* The cap passed: refused with a fresh estimate of the wait. */
            Interlocked.Increment(ref counters.Rejected);
            return ReadAdmissionTicket.Refused(Refusal(state.Limit, ExpectedWaitMs(state.Limit)), waitedMs);
        }

        Interlocked.Decrement(ref _queued);
        var queueMs = ElapsedMs(started);
        if (!lease.IsAcquired)
        {
            /* The limiter's own queue was full: a race with another read past the check above. */
            lease.Dispose();
            _expectedMs.TryRemove(id, out _);
            Interlocked.Increment(ref counters.Rejected);
            return ReadAdmissionTicket.Refused(Refusal(state.Limit, ExpectedWaitMs(state.Limit)), queueMs);
        }

        Interlocked.Increment(ref counters.Queued);
        return Grant(lease, id, expectedMs, marker, counters, background, queueMs);
    }

    private ReadAdmissionTicket Grant(RateLimitLease lease, long id, long expectedMs, Marker marker, RouteCounters counters, bool background, long? queueMs)
    {
        _expectedMs[id] = expectedMs;
        Interlocked.Increment(ref _running);
        if (background)
        {
            Interlocked.Increment(ref counters.BackgroundAdmitted);
        }
        else
        {
            Interlocked.Increment(ref counters.Admitted);
        }

        marker.Held = true;
        return ReadAdmissionTicket.Granted(queueMs, () =>
        {
            marker.Held = false;
            _expectedMs.TryRemove(id, out _);
            Interlocked.Decrement(ref _running);
            lease.Dispose();
        });
    }

    /// <summary>D3: the reads running and queued, times the largest p90 among them, over the limit.</summary>
    private double ExpectedWaitMs(int limit)
    {
        var ahead = Volatile.Read(ref _running) + Volatile.Read(ref _queued);
        if (ahead <= 0 || limit <= 0)
        {
            return 0;
        }

        var largest = _expectedMs.Values.DefaultIfEmpty(HeavyThresholdMs).Max();
        return (double)ahead * largest / limit;
    }

    private ReadAdmissionRefusal Refusal(int limit, double estimateMs)
    {
        var retryAfter = Math.Max(MinRetryAfterSeconds, (int)Math.Ceiling(estimateMs / 1000.0));
        var running = Volatile.Read(ref _running);
        var queued = Volatile.Read(ref _queued);
        return new ReadAdmissionRefusal(
            $"The service is running as many long reads as it allows ({limit}), and {queued} more are waiting. Try again in about {retryAfter} seconds.",
            retryAfter, running, queued);
    }

    private long ElapsedMs(long started) => (long)_time.GetElapsedTime(started).TotalMilliseconds;

    /// <summary>Counts a cache hit for the route (lane 2 of #5506 part 3 calls it).</summary>
    internal void NoteCacheHit(ReadSurface surface, string route) =>
        Interlocked.Increment(ref _routes.GetOrAdd((surface, route), static _ => new RouteCounters()).CacheHits);

    /// <summary>Counts a cache miss for the route (lane 2 of #5506 part 3 calls it).</summary>
    internal void NoteCacheMiss(ReadSurface surface, string route) =>
        Interlocked.Increment(ref _routes.GetOrAdd((surface, route), static _ => new RouteCounters()).CacheMisses);

    /// <summary>This process's live admission counts since it started: the limit, the reads running and waiting now,
    /// and per route the heavy reads admitted (visitors' reads and the service's own background reads apart), queued and
    /// refused (and the cache hits and misses).</summary>
    public ReadAdmissionStats Stats()
    {
        var routes = _routes
            .Select(pair => new ReadAdmissionRouteStats(
                pair.Key.Surface.ToString().ToLowerInvariant(), pair.Key.Route,
                Interlocked.Read(ref pair.Value.Admitted), Interlocked.Read(ref pair.Value.BackgroundAdmitted),
                Interlocked.Read(ref pair.Value.Queued),
                Interlocked.Read(ref pair.Value.Rejected), Interlocked.Read(ref pair.Value.CacheHits),
                Interlocked.Read(ref pair.Value.CacheMisses)))
            .OrderBy(r => r.Surface, StringComparer.Ordinal)
            .ThenBy(r => r.Route, StringComparer.Ordinal)
            .ToList();
        return new ReadAdmissionStats(_state.Limit, Volatile.Read(ref _running), Volatile.Read(ref _queued), routes);
    }

    /// <summary>Replaces the classification table (a test, or <see cref="RefreshAsync"/>).</summary>
    internal void SetTable(IReadOnlyDictionary<(ReadSurface Surface, string Route, string Band), long> p90) => _p90 = p90;

    /// <summary>Builds the p90 table from per-row histograms: rows of one (surface, route, band) are summed bucket by
    /// bucket, and the p90 is <see cref="ReadLatencyPercentiles.FromBuckets"/> capped at the largest max seen. A row
    /// whose array does not match the fixed bounds is skipped.</summary>
    internal static Dictionary<(ReadSurface Surface, string Route, string Band), long> BuildTable(
        IEnumerable<(ReadSurface Surface, string Route, string Band, long[] Counts, long MaxMs)> rows)
    {
        var bounds = ReadLatencyAccumulator.BucketUpperBoundsMs;
        var sums = new Dictionary<(ReadSurface, string, string), (long[] Counts, long MaxMs)>();
        foreach (var row in rows)
        {
            if (row.Counts is null || row.Counts.Length != bounds.Length + 1 || string.IsNullOrEmpty(row.Route))
            {
                continue;
            }

            var key = (row.Surface, row.Route, string.IsNullOrEmpty(row.Band) ? ReadWindowBand.None : row.Band);
            if (!sums.TryGetValue(key, out var sum))
            {
                sum = (new long[bounds.Length + 1], 0);
            }

            for (var i = 0; i < row.Counts.Length; i++)
            {
                sum.Counts[i] += row.Counts[i];
            }

            sums[key] = (sum.Counts, Math.Max(sum.MaxMs, row.MaxMs));
        }

        var table = new Dictionary<(ReadSurface, string, string), long>();
        foreach (var (key, sum) in sums)
        {
            if (ReadLatencyPercentiles.FromBuckets(sum.Counts, bounds, 0.9, sum.MaxMs) is { } p90)
            {
                table[key] = p90.UpperBoundMs;
            }
        }

        return table;
    }

    /// <summary>
    /// Rebuilds the table from the last <see cref="ClassificationDays"/> of <c>collect.read_latency</c> plus
    /// <paramref name="live"/>'s unflushed samples. Call it before the flush drains them, or they are counted in neither.
    /// Never throws: a failed read keeps the last table and logs a warning.
    /// </summary>
    internal async Task<bool> RefreshAsync(NpgsqlConnection connection, ReadLatencyAccumulator? live, CancellationToken cancellationToken)
    {
        try
        {
            var rows = new List<(ReadSurface, string, string, long[], long)>();
            await using (var command = new NpgsqlCommand(ClassificationSql, connection))
            {
                command.CommandTimeout = ReadLatencyAccumulator.FlushTimeoutSeconds;
                command.Parameters.AddWithValue(_time.GetUtcNow().UtcDateTime.AddDays(-ClassificationDays));
                command.Parameters.AddWithValue(ClassifiedOutcomes);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    if (Enum.TryParse<ReadSurface>(reader.GetString(0), ignoreCase: true, out var surface))
                    {
                        rows.Add((surface, reader.GetString(1), reader.GetString(2), (long[])reader.GetValue(3), reader.GetInt64(4)));
                    }
                }
            }

            if (live is not null)
            {
                foreach (var row in live.Snapshot())
                {
                    if (row.Outcome is ReadOutcome.Ok or ReadOutcome.FallbackRaw or ReadOutcome.GateFailed)
                    {
                        rows.Add((row.Surface, row.Route, row.WindowBand, row.BucketCounts, row.MaxMs));
                    }
                }
            }

            _p90 = BuildTable(rows);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning("The long-read table was not rebuilt, so the last one stays in force: {Message}", ex.Message);
            return false;
        }
    }

    /// <summary>The hourly rebuild under a slice of <paramref name="budget"/> of its own (#5506 part 3). The slice ending,
    /// or a fault <paramref name="rebuild"/> lets through, keeps the last table and returns, so the flush that follows
    /// still runs; only <paramref name="budget"/> itself ending (the sweep's, or shutdown) propagates. Returns whether the
    /// rebuild finished. A canceled slice can leave the caller's connection broken: the caller reopens it before the flush.</summary>
    internal static async Task<bool> RunRebuildSliceAsync(
        Func<CancellationToken, Task<bool>> rebuild, TimeSpan slice, ILogger? logger, CancellationToken budget)
    {
        using var sliceBudget = CancellationTokenSource.CreateLinkedTokenSource(budget);
        sliceBudget.CancelAfter(slice);
        try
        {
            return await rebuild(sliceBudget.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException
            || (sliceBudget.IsCancellationRequested && !budget.IsCancellationRequested))
        {
            logger?.LogWarning("The long-read table rebuild did not finish, so the last table stays in force: {Message}", ex.Message);
            return false;
        }
    }

    /// <summary>Boot: <see cref="RefreshAsync(NpgsqlConnection, ReadLatencyAccumulator?, CancellationToken)"/> on a
    /// connection of its own. Never throws.</summary>
    internal async Task RefreshAsync(NpgsqlDataSource postgres, ReadLatencyAccumulator? live, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
            await RefreshAsync(connection, live, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning("The long-read table was not built at start, so the window-size rule applies: {Message}", ex.Message);
        }
    }

    internal const string ClassificationSql = @"
SELECT surface, route, window_band, bucket_counts, max_ms
FROM collect.read_latency
WHERE metric_time >= $1
AND   outcome = ANY($2)";

    private sealed class Marker
    {
        public volatile bool Held;
    }

    private sealed class RouteCounters
    {
        public long Admitted;
        public long BackgroundAdmitted;
        public long Queued;
        public long Rejected;
        public long CacheHits;
        public long CacheMisses;
    }

    private sealed class LimiterState
    {
        public int Limit { get; private init; }

        public ConcurrencyLimiter? Limiter { get; private init; }

        public static LimiterState Create(int limit) => new()
        {
            Limit = limit,
            Limiter = limit <= 0
                ? null
                : new ConcurrencyLimiter(new ConcurrencyLimiterOptions
                {
                    PermitLimit = limit,
                    QueueLimit = QueueLimit,
                    QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                }),
        };
    }
}

/// <summary>The answer of <see cref="ReadAdmission.AdmitAsync"/>. Dispose it when the read ends; that frees the slot.</summary>
internal sealed class ReadAdmissionTicket : IDisposable
{
    /// <summary>A read that took no slot: light, nested, or with the limit off.</summary>
    internal static readonly ReadAdmissionTicket Passed = new(null, null, false, null);

    private Action? _release;

    private ReadAdmissionTicket(long? queueMs, ReadAdmissionRefusal? refusal, bool callerLeft, Action? release)
    {
        QueueMs = queueMs;
        Refusal = refusal;
        CallerLeft = callerLeft;
        _release = release;
    }

    /// <summary>The time the read waited for its slot; null when it did not wait. A queued read records it as one
    /// <c>queue_wait</c> sample; a refused or departed read records it as the elapsed time of its <c>busy</c> or
    /// <c>cancelled</c> sample.</summary>
    internal long? QueueMs { get; }

    /// <summary>Set when the read was refused: answer busy (MCP) or 429 (web) and do not run it.</summary>
    internal ReadAdmissionRefusal? Refusal { get; }

    /// <summary>Set when the caller left while the read waited: record <c>cancelled</c> and end the request.</summary>
    internal bool CallerLeft { get; }

    /// <summary>Whether the read may run.</summary>
    internal bool MayRun => Refusal is null && !CallerLeft;

    internal static ReadAdmissionTicket Granted(long? queueMs, Action release) => new(queueMs, null, false, release);

    internal static ReadAdmissionTicket Refused(ReadAdmissionRefusal refusal, long queueMs) => new(queueMs, refusal, false, null);

    internal static ReadAdmissionTicket Left(long queueMs) => new(queueMs, null, true, null);

    public void Dispose() => Interlocked.Exchange(ref _release, null)?.Invoke();
}

/// <summary>The live admission counts of this process (#5506 part 3), for <c>get_read_latency</c>'s <c>admission</c>
/// object. Since the process started; never stored.</summary>
public sealed record ReadAdmissionStats(int Limit, int Running, int Queued, IReadOnlyList<ReadAdmissionRouteStats> Routes);

/// <summary>One route's live admission counts: heavy reads admitted (with or without a wait), queued, and refused, and
/// the cache's hits and misses (zero until the read cache exists). <c>Admitted</c> counts the reads visitors asked for;
/// <c>BackgroundAdmitted</c> counts the service's own reads that took a slot (#11710). <c>Queued</c> and <c>Rejected</c>
/// count every read that waited or was refused, background reads included.</summary>
public sealed record ReadAdmissionRouteStats(string Surface, string Route, long Admitted, long BackgroundAdmitted, long Queued, long Rejected, long CacheHits, long CacheMisses);
