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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which databases of an Azure SQL Database server the last query_snapshots passes read (#13661). A pass that its time budget stopped, or
/// in which a database failed, is not the whole server, so an alert read takes each database's own last capture then. The collector writes
/// this and the alert read of the same process reads it. It is empty after a restart, until the first pass ends.
/// </summary>
public sealed class SnapshotPassReach
{
    /// <summary>The one instance of the process.</summary>
    public static SnapshotPassReach Shared { get; } = new();

    private readonly ConcurrentDictionary<int, State> _servers = new();

    /// <summary>The databases with a known last capture and, at the same index, the collection time of it (naive UTC).</summary>
    public sealed record LastCaptures(IReadOnlyList<string> Databases, IReadOnlyList<DateTime> Times);

    private sealed record State(IReadOnlyDictionary<string, DateTime> Reached, bool NewestIsPartial);

    /// <summary>
    /// Call before the rows of a pass that did not read every database are written, so a read between the write and
    /// <see cref="PassEnded"/> does not take them for the whole server.
    /// </summary>
    public void PartialPassWrites(int serverId) =>
        _servers.AddOrUpdate(
            serverId,
            static _ => new State(new Dictionary<string, DateTime>(StringComparer.Ordinal), true),
            static (_, state) => state with { NewestIsPartial = true });

    /// <summary>
    /// Call after the pass's rows are stored. <paramref name="reached"/> are the databases that answered, with or without rows. The others of
    /// <paramref name="listed"/> keep their last capture.
    /// </summary>
    public void PassEnded(
        int serverId, IReadOnlyCollection<string> listed, IReadOnlyCollection<string> reached, DateTime collectionTime, bool storedRows)
    {
        ArgumentNullException.ThrowIfNull(listed);
        ArgumentNullException.ThrowIfNull(reached);
        _servers.TryGetValue(serverId, out var before);

        /* The stores keep microseconds. */
        var stored = DateTime.SpecifyKind(new DateTime(collectionTime.Ticks - (collectionTime.Ticks % TimeSpan.TicksPerMicrosecond)), DateTimeKind.Unspecified);
        var times = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var database in listed)
        {
            if (before is not null && before.Reached.TryGetValue(database, out var last))
            {
                times[database] = last;
            }
        }

        foreach (var database in reached)
        {
            times[database] = stored;
        }

        /* A complete pass without a row leaves a partial pass's rows as the newest ones, so the reads stay per database until rows come. */
        _servers[serverId] = new State(times, reached.Count < listed.Count || (!storedRows && before is { NewestIsPartial: true }));
    }

    /// <summary>The last capture of each database when the newest stored one is not the whole server, else null.</summary>
    public LastCaptures? WhenNewestIsPartial(int serverId)
    {
        if (!_servers.TryGetValue(serverId, out var state) || !state.NewestIsPartial)
        {
            return null;
        }

        var databases = new List<string>(state.Reached.Count);
        var times = new List<DateTime>(state.Reached.Count);
        foreach (var (database, time) in state.Reached)
        {
            databases.Add(database);
            times.Add(time);
        }

        return new LastCaptures(databases, times);
    }
}
