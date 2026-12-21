using System;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The shared tier of baseline buckets over one DuckDB store (#3941), twin of Darling's <c>BaselineCache</c>. Each analysis
/// pass builds a fresh <see cref="AnalysisService"/> and provider, so a provider's own cache never outlives a pass.
/// Providers handed this tier (<see cref="For"/>) compute a series once per analysis hour between them.
///
/// <para>An entry answers only the analysis hour it was computed for (the compute window ends at that hour), and is dead
/// <see cref="BaselineProvider.CacheTtl"/> after its compute. Dead entries are swept. A daily-cache metric
/// (<see cref="BaselineProvider.IsDailyCacheMetric"/>) is exempt from the TTL (#4248): its key's analysis-day component
/// stops matching when the UTC day ends. See <see cref="BaselineProvider.IsFresh"/>. Only a successful compute is shared.
/// Thresholds and settings do not invalidate, since they apply after the lookup, and neither does a server's removal.</para>
///
/// <para>One instance per <see cref="DuckDbInitializer"/>, never a process static: two stores can reuse a server id.</para>
/// </summary>
public sealed class BaselineCache
{
    private static readonly ConditionalWeakTable<DuckDbInitializer, BaselineCache> s_byStore = new();

    private readonly ConcurrentDictionary<EntryKey, BaselineProvider.CachedBaseline> _entries = new();
    private long _lastSweepTicks = DateTime.UtcNow.Ticks;

    /// <summary>A shared entry's identity: the provider's own cache key (<c>{server}:{metric}</c>) and the analysis
    /// hour — the whole of what the compute's answer is a function of, besides the stored rows.</summary>
    private readonly record struct EntryKey(int ServerId, string CacheKey, DateTime AnalysisHour);

    /// <summary>The store's tier: the same instance for every caller holding the same <paramref name="duckDb"/>.</summary>
    public static BaselineCache For(DuckDbInitializer duckDb) => s_byStore.GetValue(duckDb, _ => new BaselineCache());

    /// <summary>How many entries the tier holds right now, live or not yet swept.</summary>
    internal int Count => _entries.Count;

    internal bool TryGet(
        int serverId, string cacheKey, DateTime analysisHour, [NotNullWhen(true)] out BaselineProvider.CachedBaseline? entry)
    {
        if (_entries.TryGetValue(new EntryKey(serverId, cacheKey, analysisHour), out entry)
            && IsLive(entry, DateTime.UtcNow))
        {
            return true;
        }

        entry = null;
        return false;
    }

    /// <summary>Shares a SUCCESSFUL compute — the caller never hands a failed one (null buckets) here.</summary>
    internal void Put(int serverId, string cacheKey, BaselineProvider.CachedBaseline entry)
    {
        _entries[new EntryKey(serverId, cacheKey, entry.ComputedAt)] = entry;
        SweepIfDue(DateTime.UtcNow);
    }

    /// <summary>Drops every entry for <paramref name="serverId"/>, of every hour.</summary>
    internal void Invalidate(int serverId)
    {
        foreach (var key in _entries.Keys.Where(k => k.ServerId == serverId).ToList())
        {
            _entries.TryRemove(key, out _);
        }
    }

    internal void Clear() => _entries.Clear();

    private static bool IsLive(BaselineProvider.CachedBaseline entry, DateTime nowUtc)
        => BaselineProvider.IsFresh(entry, nowUtc);

    /// <summary>At most once per quarter of <see cref="BaselineProvider.CacheTtl"/>, drops the entries no lookup can take
    /// any more, so the tier holds little beyond one TTL of computes.</summary>
    internal void SweepIfDue(DateTime nowUtc)
    {
        var last = Interlocked.Read(ref _lastSweepTicks);
        if (nowUtc.Ticks - last < BaselineProvider.CacheTtl.Ticks / 4
            || Interlocked.CompareExchange(ref _lastSweepTicks, nowUtc.Ticks, last) != last)
        {
            return;
        }

        foreach (var pair in _entries)
        {
            /* The pair, not the key: a compute that replaced this entry since the enumeration read it stays. */
            if (!IsLive(pair.Value, nowUtc))
            {
                _entries.TryRemove(pair);
            }
        }
    }
}
