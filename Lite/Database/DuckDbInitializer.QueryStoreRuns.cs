/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;

namespace PerformanceMonitorLite.Database;

public partial class DuckDbInitializer
{
    /// <summary>The Query Store collector runs that are writing to this store (#12648).</summary>
    internal QueryStoreRunsInFlight QueryStoreRuns { get; } = new();
}

/// <summary>
/// The Query Store runs writing to one store, per server (#12648). A run stamps every row with one <c>collection_time</c> and commits
/// one batch per database, so a stamp that has landed in part is not final until its run ends. A reader that bounds two reads by the
/// newest stamp leaves out the stamps at and above <see cref="Oldest"/>.
/// </summary>
internal sealed class QueryStoreRunsInFlight
{
    private readonly object _gate = new();
    private readonly Dictionary<int, List<DateTime>> _stamps = [];

    /// <summary>Records a run of <paramref name="serverId"/> stamped <paramref name="stamp"/>. Disposing the result ends the run, on every exit path of it.</summary>
    internal IDisposable Enter(int serverId, DateTime stamp)
    {
        lock (_gate)
        {
            if (!_stamps.TryGetValue(serverId, out var stamps))
            {
                stamps = [];
                _stamps[serverId] = stamps;
            }

            stamps.Add(stamp);
        }

        return new Run(this, serverId, stamp);
    }

    /// <summary>The oldest stamp of a run of <paramref name="serverId"/> that has not ended, or null when none is running.</summary>
    internal DateTime? Oldest(int serverId)
    {
        lock (_gate)
        {
            if (!_stamps.TryGetValue(serverId, out var stamps) || stamps.Count == 0)
            {
                return null;
            }

            var oldest = stamps[0];
            foreach (var stamp in stamps)
            {
                if (stamp < oldest)
                {
                    oldest = stamp;
                }
            }

            return oldest;
        }
    }

    private void Leave(int serverId, DateTime stamp)
    {
        lock (_gate)
        {
            if (!_stamps.TryGetValue(serverId, out var stamps))
            {
                return;
            }

            stamps.Remove(stamp);
            if (stamps.Count == 0)
            {
                _stamps.Remove(serverId);
            }
        }
    }

    private sealed class Run(QueryStoreRunsInFlight owner, int serverId, DateTime stamp) : IDisposable
    {
        private int _ended;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
            {
                owner.Leave(serverId, stamp);
            }
        }
    }
}
