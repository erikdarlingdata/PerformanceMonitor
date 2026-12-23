/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #12908: the databases whose live Query Store plan read did not finish in time, per (server storage name, database). Each is left alone
/// for <see cref="Duration"/>. Memory is one small entry per slow database of the configured servers, and every hold drops the ended ones.
/// </summary>
internal sealed class LivePlanHoldOff(TimeProvider clock)
{
    internal static readonly TimeSpan Duration = TimeSpan.FromMinutes(10);

    /// <summary>The hold-off list every call of the tool shares when it fetches from its own server.</summary>
    internal static LivePlanHoldOff Shared { get; } = new(TimeProvider.System);

    private readonly object _gate = new();
    private readonly Dictionary<(string Server, string Database), (DateTimeOffset LastTry, DateTimeOffset NextTry)> _entries = new();

    internal bool TryGet(string server, string database, out (DateTimeOffset LastTry, DateTimeOffset NextTry) hold)
    {
        lock (_gate)
            return _entries.TryGetValue((server, database), out hold) && clock.GetUtcNow() < hold.NextTry;
    }

    /// <summary>Holds the database from now and returns when the next try is.</summary>
    internal DateTimeOffset Hold(string server, string database)
    {
        lock (_gate)
        {
            var now = clock.GetUtcNow();
            foreach (var ended in _entries.Where(e => now >= e.Value.NextTry).Select(e => e.Key).ToList())
                _entries.Remove(ended);
            _entries[(server, database)] = (now, now + Duration);
            return now + Duration;
        }
    }

    internal void Clear(string server, string database)
    {
        lock (_gate)
            _entries.Remove((server, database));
    }
}
