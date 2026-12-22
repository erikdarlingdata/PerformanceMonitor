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

/// <summary>The write counter of one server's Query Store rows (#12715): its <paramref name="Count"/> and whether a write was under way.</summary>
internal readonly record struct QueryStoreWriteMark(long Count, bool Writing);

/// <summary>
/// The Query Store runs writing to one store, per server (#12648). A run stamps every row with one <c>collection_time</c> and commits
/// one batch per database, so a stamp that has landed in part is not final until its run ends. A reader that bounds two reads by the
/// newest stamp leaves out the stamps at and above <see cref="Oldest"/>. The write counts (#12715) cover the writers whose rows land at or below a reader's bound.
/// </summary>
internal sealed class QueryStoreRunsInFlight
{
    private readonly object _gate = new();
    private readonly Dictionary<int, List<DateTime>> _stamps = [];
    private readonly Dictionary<int, long> _writes = [];
    private readonly Dictionary<int, int> _writing = [];
    private long _allServersWrites;
    private int _importCopies;

    /// <summary>
    /// Records a run of <paramref name="serverId"/> stamped <paramref name="stamp"/> and counts it as a write: a run stamped at or below a reader's bound
    /// that starts after the reader's first look lands rows the bound takes. Disposing the result ends the run, on every exit path of it.
    /// </summary>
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
            CountWrite(serverId);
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

    /// <summary>
    /// Marks a write to <paramref name="serverId"/>'s Query Store rows that runs under the shared read lock, so a reader's two reads can
    /// fall on either side of it. The count moves when it begins and when the result is disposed, and the server is writing between.
    /// </summary>
    internal IDisposable BeginWrite(int serverId)
    {
        lock (_gate)
        {
            CountWrite(serverId);
            _writing[serverId] = _writing.GetValueOrDefault(serverId) + 1;
        }

        return new Write(this, serverId);
    }

    /// <summary>Counts a write under the write lock to the Query Store rows of every server.</summary>
    internal void NoteWriteToAllServers() => Interlocked.Increment(ref _allServersWrites);

    /// <summary>
    /// Marks a data import's copy of a Query Store file into the archive folder (#12743). The archive views' globs reach every server's files, so a reader
    /// treats a copy under way as a changed plan. The import begins it before it moves the archive view generation and disposes the result after its second move.
    /// </summary>
    internal IDisposable BeginImportCopy()
    {
        lock (_gate)
        {
            _importCopies++;
        }

        return new ImportCopy(this);
    }

    /// <summary>True while a data import's copy of a Query Store file is under way (#12743).</summary>
    internal bool ImportCopying
    {
        get
        {
            lock (_gate)
            {
                return _importCopies > 0;
            }
        }
    }

    /// <summary>The count of writes to <paramref name="serverId"/>'s Query Store rows, and whether one is under way. Never reset in the process.</summary>
    internal QueryStoreWriteMark Mark(int serverId)
    {
        lock (_gate)
        {
            return new QueryStoreWriteMark(
                _writes.GetValueOrDefault(serverId) + Interlocked.Read(ref _allServersWrites),
                _writing.GetValueOrDefault(serverId) > 0);
        }
    }

    /// <summary>True when no write to <paramref name="serverId"/>'s Query Store rows was under way at <paramref name="before"/> or has begun or ended since.</summary>
    internal bool NoWriteSince(int serverId, QueryStoreWriteMark before) => !before.Writing && Mark(serverId).Count == before.Count;

    private void CountWrite(int serverId) => _writes[serverId] = _writes.GetValueOrDefault(serverId) + 1;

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

    private void EndWrite(int serverId)
    {
        lock (_gate)
        {
            CountWrite(serverId);
            _writing[serverId] = _writing.GetValueOrDefault(serverId) - 1;
        }
    }

    private void EndImportCopy()
    {
        lock (_gate)
        {
            _importCopies--;
        }
    }

    private sealed class ImportCopy(QueryStoreRunsInFlight owner) : IDisposable
    {
        private int _ended;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
            {
                owner.EndImportCopy();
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

    private sealed class Write(QueryStoreRunsInFlight owner, int serverId) : IDisposable
    {
        private int _ended;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
            {
                owner.EndWrite(serverId);
            }
        }
    }
}
