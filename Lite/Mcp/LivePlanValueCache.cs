/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #11245: compiled parameter values of the Query Store plans <c>get_query_store_regressions</c> fetched live, keyed by (server storage name,
/// database, plan_id, query_plan_hash), so later calls ask the monitored instance only for unseen plans. The plan hash is in the key because
/// a database restored under the same name brings its own plan_id sequence. A row with no plan hash is neither read from nor kept in the cache.
/// Entries hold values only, never plan XML, and are bounded by estimated bytes: past <see cref="MaxBytes"/> the oldest are dropped
/// (Lite trims its DuckDB memory, #8535). An empty list is an entry too: a fetched plan with no parameter list.
/// </summary>
internal sealed class LivePlanValueCache
{
    /// <summary>The process-wide bound, in estimated bytes. Small by design: a plan's values are a few hundred bytes.</summary>
    internal const long MaxBytes = 2L * 1024 * 1024;

    private const int EntryOverheadBytes = 160;
    private const int PairOverheadBytes = 80;

    /// <summary>The cache every call of the tool shares when it fetches from its own server.</summary>
    internal static LivePlanValueCache Shared { get; } = new(MaxBytes);

    private readonly object _gate = new();
    private readonly long _maxBytes;
    private readonly Dictionary<(string Server, string Database, long PlanId, string PlanHash), (IReadOnlyList<KeyValuePair<string, string?>> Values, long Bytes)> _entries = new();
    private readonly Queue<(string Server, string Database, long PlanId, string PlanHash)> _order = new();
    private long _bytes;

    internal LivePlanValueCache(long maxBytes) => _maxBytes = maxBytes;

    /// <summary>Entries held.</summary>
    internal int Count { get { lock (_gate) return _entries.Count; } }

    /// <summary>The estimated bytes held.</summary>
    internal long Bytes { get { lock (_gate) return _bytes; } }

    internal bool TryGet(string server, string database, long planId, string planHash, out IReadOnlyList<KeyValuePair<string, string?>> values)
    {
        lock (_gate)
        {
            if (_entries.TryGetValue((server, database, planId, planHash), out var entry))
            {
                values = entry.Values;
                return true;
            }
        }

        values = Array.Empty<KeyValuePair<string, string?>>();
        return false;
    }

    /// <summary>Keeps the values of one fetched plan, then drops the oldest entries while the estimate is over the bound. An entry that
    /// alone is over the bound is not kept.</summary>
    internal void Add(string server, string database, long planId, string planHash, IReadOnlyList<KeyValuePair<string, string?>> values)
    {
        var bytes = EntryOverheadBytes + 2L * (server.Length + database.Length + planHash.Length);
        foreach (var (name, value) in values)
            bytes += PairOverheadBytes + 2L * (name.Length + (value?.Length ?? 0));
        if (bytes > _maxBytes)
            return;

        var key = (server, database, planId, planHash);
        lock (_gate)
        {
            if (_entries.ContainsKey(key))
                return;

            _entries[key] = (values, bytes);
            _order.Enqueue(key);
            _bytes += bytes;
            while (_bytes > _maxBytes && _order.Count > 0)
            {
                var oldest = _order.Dequeue();
                _bytes -= _entries[oldest].Bytes;
                _entries.Remove(oldest);
            }
        }
    }
}
