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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which databases of an Azure SQL Database server the last query_snapshots passes read (#13661). A pass that its time budget stopped, or
/// in which a database failed, is not the whole server, so an alert read takes each database's own last capture then. The collector writes
/// this and the alert read of the same process reads it. It is empty after a restart, until the first pass ends.
/// </summary>
public sealed class SnapshotPassReach
{
    /// <summary>The one instance of the process for query_snapshots.</summary>
    public static SnapshotPassReach Shared { get; } = new();

    /* #13784: the collectors whose alert clears on "no event". Kept for days: such an alert waits two intervals for the next pass. */
    private static readonly Dictionary<string, SnapshotPassReach> EventCollectors = new(StringComparer.Ordinal)
    {
        ["blocked_process_report"] = new(TimeSpan.FromDays(2)),
        ["deadlocks"] = new(TimeSpan.FromDays(2)),
        ["attention"] = new(TimeSpan.FromDays(2)),
        ["dmv_blocking_snapshot"] = new(TimeSpan.FromDays(2)),
        ["query_store"] = new(TimeSpan.FromDays(2)), /* #13785 */
        ["query_store_forced_plans"] = new(TimeSpan.FromDays(2)), /* #14436 */
        ["pvs_stats"] = new(TimeSpan.FromDays(2)),
    };

    /// <summary>The record of one collector's passes (#13784), or null when no alert asks which databases it read.</summary>
    public static SnapshotPassReach? For(string collectorName) =>
        collectorName == "query_snapshots" ? Shared : EventCollectors.GetValueOrDefault(collectorName);

    private readonly TimeSpan _keptFor;

    /// <summary>A record with the reach of the query snapshot alerts.</summary>
    public SnapshotPassReach() : this(KeptFor)
    {
    }

    private SnapshotPassReach(TimeSpan keptFor) => _keptFor = keptFor;

    /// <summary>How old a database's last capture may be to stand for it, in minutes: the reach of the long-running query alert's read.</summary>
    public const int LastCaptureMinutes = 10;

    /// <summary>How long a partial pass is kept: the longest window of the alerts that judge several passes, and the older captures they may add.</summary>
    private static TimeSpan KeptFor => TimeSpan.FromMinutes(60 + (2 * LastCaptureMinutes));

    /// <summary>The most partial passes kept for one server, whatever its cadence.</summary>
    public const int MaxPartialPasses = 120;

    private readonly ConcurrentDictionary<int, State> _servers = new();

    /// <summary>The databases with a known last capture and, at the same index, the collection time of it (naive UTC).</summary>
    public sealed record LastCaptures(IReadOnlyList<string> Databases, IReadOnlyList<DateTime> Times)
    {
        /// <summary>The same as one map, for a check that judges rows in memory.</summary>
        public IReadOnlyDictionary<string, DateTime> ByDatabase()
        {
            var map = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            for (var i = 0; i < Databases.Count; i++)
            {
                map[Databases[i]] = Times[i];
            }

            return map;
        }

        /// <summary>Only the databases whose last capture is at or after <paramref name="floor"/> (naive UTC).</summary>
        public LastCaptures Since(DateTime floor)
        {
            var kept = Enumerable.Range(0, Databases.Count).Where(i => Times[i] >= floor).ToList();
            return new LastCaptures(kept.ConvertAll(i => Databases[i]), kept.ConvertAll(i => Times[i]));
        }
    }

    /// <summary>A pass that did not read every database: its collection time (naive UTC) and the databases it did not read.</summary>
    public sealed record PartialPass(DateTime CollectionTime, IReadOnlyList<string> Missed);

    /* LastPass is null until the server's first pass ends. PartialPasses is newest first and never changed in place: reads run beside the collector. */
    private sealed record State(
        IReadOnlyDictionary<string, DateTime> Reached, bool NewestIsPartial, IReadOnlyList<PartialPass> PartialPasses, DateTime? LastPass,
        IReadOnlyCollection<string> Listed, DateTime? LastRead, IReadOnlyDictionary<string, DateTime> ReachedBefore);

    /// <summary>
    /// Call before the rows of a pass that did not read every database are written, so a read between the write and
    /// <see cref="PassEnded"/> does not take them for the whole server.
    /// </summary>
    public void PartialPassWrites(int serverId) =>
        _servers.AddOrUpdate(
            serverId,
            static _ => new State(new Dictionary<string, DateTime>(StringComparer.Ordinal), true, [], null, [], null,
                new Dictionary<string, DateTime>(StringComparer.Ordinal)),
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
        var timesBefore = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var database in listed)
        {
            if (before is not null && before.Reached.TryGetValue(database, out var last))
            {
                times[database] = last;
                if (before.ReachedBefore.TryGetValue(database, out var older))
                {
                    timesBefore[database] = older;
                }
            }
        }

        foreach (var database in reached)
        {
            if (times.TryGetValue(database, out var last))
            {
                timesBefore[database] = last;
            }

            times[database] = stored;
        }

        IEnumerable<PartialPass> kept = (before?.PartialPasses ?? []).Where(p => p.CollectionTime >= stored - _keptFor);
        if (reached.Count < listed.Count)
        {
            var answered = new HashSet<string>(reached, StringComparer.OrdinalIgnoreCase);
            kept = kept.Prepend(new PartialPass(stored, listed.Where(d => !answered.Contains(d)).ToList()));
        }

        /* A complete pass without a row leaves a partial pass's rows as the newest ones, so the reads stay per database until rows come. */
        _servers[serverId] = new State(times, reached.Count < listed.Count || (!storedRows && before is { NewestIsPartial: true }),
            kept.Take(MaxPartialPasses).ToList(), stored, listed.ToList(), listed.Count == 0 || reached.Count > 0 ? stored : before?.LastRead,
            timesBefore);

        /* A server whose passes stopped (removed, disabled) leaves the record: nothing it holds is recent enough to be used. */
        foreach (var server in _servers)
        {
            if (server.Value.LastPass is { } last && last < stored - _keptFor)
            {
                _servers.TryRemove(server);
            }
        }
    }

    /// <summary>
    /// The kept passes of the server that did not read every database, newest first (#13698). A pass that is not here is taken for the whole server.
    /// Read it after the run log: a logged pass is always recorded.
    /// </summary>
    public IReadOnlyList<PartialPass> PartialPasses(int serverId) =>
        _servers.TryGetValue(serverId, out var state) ? state.PartialPasses : [];

    /// <summary>
    /// Every database the server's last pass listed and when a pass last read it, null for one not read yet (#13784). Null when the last pass
    /// read the server in one statement, or none ended.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime?>? DatabaseReads(int serverId) => LastTwoReads(serverId)?.Newest;

    /// <summary>
    /// <see cref="DatabaseReads"/> and, for the same databases at the same moment, the read before that one: null when none is known (#13667).
    /// </summary>
    public (IReadOnlyDictionary<string, DateTime?> Newest, IReadOnlyDictionary<string, DateTime?> Before)? LastTwoReads(int serverId)
    {
        if (!_servers.TryGetValue(serverId, out var state) || state.Listed.Count == 0)
        {
            return null;
        }

        var newest = new Dictionary<string, DateTime?>(StringComparer.OrdinalIgnoreCase);
        var earlier = new Dictionary<string, DateTime?>(StringComparer.OrdinalIgnoreCase);
        foreach (var database in state.Listed)
        {
            newest[database] = state.Reached.TryGetValue(database, out var time) ? time : null;
            earlier[database] = state.ReachedBefore.TryGetValue(database, out var older) ? older : null;
        }

        return (newest, earlier);
    }

    /// <summary>
    /// The start of the newest pass that read the server, or any database of it, and stored what it found (naive UTC), or null (#13784).
    /// The collection log cannot give it: a run's duration there leaves out the waits between its steps.
    /// </summary>
    public DateTime? NewestRead(int serverId) => _servers.TryGetValue(serverId, out var state) ? state.LastRead : null;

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
