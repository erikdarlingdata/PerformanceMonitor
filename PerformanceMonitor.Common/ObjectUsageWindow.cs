/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// One stored <c>index_object_stats</c> row, reduced to what the object usage window needs (#8784), store-neutral.
/// Counters are cumulative <c>sys.dm_db_index_usage_stats</c> values (no usage row is 0). <c>Last*</c> stamps are the
/// monitored server's local clock. A memory-optimized table's counters are always zero and not evidence
/// (<c>IsMemoryOptimized</c> is null on older rows).
/// </summary>
public readonly record struct ObjectUsageSample(
    DateTime CollectionTime,
    DateTime? SqlServerStartTime,
    string? AnsweringServerName,
    int ObjectId,
    int IndexId,
    string SchemaName,
    string ObjectName,
    bool IsIndexedView,
    long UserSeeks,
    long UserScans,
    long UserLookups,
    long UserUpdates,
    DateTime? LastUserSeek,
    DateTime? LastUserScan,
    DateTime? LastUserLookup,
    DateTime? LastUserUpdate,
    bool? IsMemoryOptimized = false);

/// <summary>Why the window treated a snapshot as a counter reset. More than one can be true at once.</summary>
[Flags]
public enum ObjectUsageResetReasons
{
    /// <summary>No reset.</summary>
    None = 0,

    /// <summary><c>sqlserver_start_time</c> changed: the instance restarted.</summary>
    Restart = 1,

    /// <summary>An instance answered for the first time in the window (a failover, or read-only routing to another node). Its counters were
    /// counted whole unless <see cref="NodeBaseline"/> is also set. A return to an instance already seen does not reset it: its counters
    /// are measured from that instance's own last snapshot.</summary>
    NodeChanged = 2,

    /// <summary>A counter went down. The DMV was cleared without a restart: the database went offline and online (or AUTO_CLOSE closed it),
    /// was restored, or was detached and attached.</summary>
    CounterDecreased = 4,

    /// <summary>A <c>last_user_*</c> stamp that had a value is now NULL, which only a clear of the DMV does.</summary>
    LastAccessCleared = 8,

    /// <summary>With <see cref="NodeChanged"/>: the new instance had been up since before the window, so its counters may hold use from before
    /// it. Nothing of this snapshot was counted; its counters are measured from here, and its last-seen stamps count.</summary>
    NodeBaseline = 16,

    /// <summary>An instance already seen answered again, and the one before it has not been read since (#13739). Its own counters are not
    /// reset. Worked out per window, never stored in the chain.</summary>
    NodeReturned = 32,
}

/// <summary>A snapshot the window treated as a counter reset.</summary>
/// <param name="CollectionTime">The snapshot's collection time.</param>
/// <param name="Reasons">What gave the reset away.</param>
/// <param name="FromServerName">The answering instance of the snapshot before it, when known.</param>
/// <param name="ToServerName">The answering instance of this snapshot, when known.</param>
/// <param name="BlindFrom">For a clear of the counters: the same instance's last snapshot before it. Use after that and
/// before the clear was wiped and cannot be shown. For a change of the answering instance: the last snapshot of the one that
/// answered before, whose later use was never read. Null where nothing was lost, or where that instance was read again.</param>
public sealed record ObjectUsageReset(
    DateTime CollectionTime, ObjectUsageResetReasons Reasons, string? FromServerName, string? ToServerName, DateTime? BlindFrom = null)
{
    /// <summary>The longest the lost use can span: from <see cref="BlindFrom"/> to this snapshot. Zero where nothing was lost.</summary>
    public TimeSpan BlindTime => BlindFrom is { } from && CollectionTime > from ? CollectionTime - from : TimeSpan.Zero;
}

/// <summary>One table or indexed view's usage over the window.</summary>
/// <param name="ObjectId">The object id.</param>
/// <param name="SchemaName">The schema, as of the newest snapshot that holds the object.</param>
/// <param name="ObjectName">The name, as of the newest snapshot that holds the object.</param>
/// <param name="IsIndexedView">An indexed view rather than a table.</param>
/// <param name="Reads">Seeks, scans and lookups across all the object's indexes, summed over the deltas.</param>
/// <param name="Writes">Updates on the base index (id 0 or 1) only, so a statement is not counted once per
/// nonclustered index.</param>
/// <param name="LastRead">Newest read stamp in any snapshot (server-local), carried across resets.</param>
/// <param name="LastWrite">Newest update stamp in any snapshot (server-local), carried across resets.</param>
/// <param name="FirstSnapshot">The first snapshot the object appears in.</param>
/// <param name="LastSnapshot">Newest snapshot holding it. Before <see cref="ObjectUsageWindowResult.CoveredTo"/> means
/// dropped.</param>
/// <param name="IndexCount">Distinct index ids across the window.</param>
/// <param name="IsMemoryOptimized">Memory-optimized as of the newest snapshot that says (counters are not evidence).
/// Null when none says.</param>
public sealed record ObjectUsageTotals(
    int ObjectId,
    string SchemaName,
    string ObjectName,
    bool IsIndexedView,
    long Reads,
    long Writes,
    DateTime? LastRead,
    DateTime? LastWrite,
    DateTime FirstSnapshot,
    DateTime LastSnapshot,
    int IndexCount,
    bool? IsMemoryOptimized = false);

/// <summary>What the window found.</summary>
/// <param name="CoveredFrom">The first snapshot read, the baseline for every count. Null when there were none.</param>
/// <param name="CoveredTo">The newest snapshot read.</param>
/// <param name="SnapshotCount">How many snapshots were read, baseline included.</param>
/// <param name="LargestGap">Longest time between consecutive snapshots. Null with fewer than two.</param>
/// <param name="Resets">Every whole-database counter reset, oldest first.</param>
/// <param name="AnsweringServerNames">Every answering instance, in order first seen.</param>
/// <param name="Objects">One row per table or indexed view seen.</param>
/// <param name="IndexResets">Times one index's counters were cleared on their own and only it was counted whole.</param>
/// <param name="BlindTime">Time the window could not see: each reset's blind time, with time that two of them cover counted
/// once. An upper bound.</param>
public sealed record ObjectUsageWindowResult(
    DateTime? CoveredFrom,
    DateTime? CoveredTo,
    int SnapshotCount,
    TimeSpan? LargestGap,
    IReadOnlyList<ObjectUsageReset> Resets,
    IReadOnlyList<string> AnsweringServerNames,
    IReadOnlyList<ObjectUsageTotals> Objects,
    int IndexResets = 0,
    TimeSpan BlindTime = default);

/// <summary>
/// Usage totals over a window of daily <c>index_object_stats</c> snapshots for ONE database of ONE registration, correct
/// across counter resets (#8784): the DMV is cumulative since last cleared, so this adds snapshot-to-snapshot deltas.
/// <para><b>Per answering instance</b> (read-only routing can change the node): each snapshot is compared with the last
/// one the SAME instance answered. A return to a seen node does not reset it. A snapshot with no instance name is taken as
/// the previous one.</para>
/// <para><b>Whole-database reset</b>: <c>sqlserver_start_time</c> moved past <see cref="StartTimeTolerance"/>, or at
/// least half of the used indexes show a counter down or a <c>last_user_*</c> stamp gone NULL
/// (<see cref="ObjectUsageResetReasons"/>). Then every index's own value is the delta.</para>
/// <para><b>One index cleared</b> (re-created, or a version that clears on rebuild) is not a database reset
/// (<see cref="ObjectUsageWindowResult.IndexResets"/>): treating it as one would re-add every table's cumulative value.</para>
/// <para><b>A new instance</b> whose start is over a day before the baseline becomes its own baseline and counts nothing
/// (<see cref="ObjectUsageResetReasons.NodeBaseline"/>), else its whole value counts. The margin covers server-local
/// start time against UTC collection time.</para>
/// <para><b>Errors lean toward "used"</b>: for a decommissioning decision only an under-count is dangerous. A clear sets
/// stamps to NULL, so any stamp read after it is in the window, and last seen is carried across every snapshot.</para>
/// <para><b>A clear takes use with it</b>, so each reset carries <see cref="ObjectUsageReset.BlindFrom"/> and the result
/// totals it (<see cref="ObjectUsageWindowResult.BlindTime"/>). So does an instance that stops answering, until it is read
/// again without a clear.</para>
/// <para><b>The baseline</b> is the first snapshot fed: nothing of it is counted
/// (<see cref="ObjectUsageWindowResult.CoveredFrom"/>), though its stamps count. To start at a time, feed the newest
/// snapshot at or before it first.</para>
/// <para>Feed in <c>CollectionTime</c> order. Duplicate rows for an index in a snapshot keep the larger of each
/// field.</para>
/// </summary>
public sealed class ObjectUsageWindow
{
    private readonly List<ObjectUsageSample> _snapshot = new();
    private readonly ObjectUsageStepper _stepper = new();
    private readonly Dictionary<int, ObjectState> _objects = new();
    private readonly ObjectUsageResetLedger _ledger = new();
    private readonly List<string> _servers = new();

    private DateTime? _snapshotTime;
    private int _indexResets;
    private TimeSpan? _largestGap;
    private int _snapshotCount;
    private bool _completed;

    /// <summary>Adds one row. Rows must arrive in non-decreasing <see cref="ObjectUsageSample.CollectionTime"/>.</summary>
    public void Add(ObjectUsageSample sample)
    {
        if (_completed)
        {
            throw new InvalidOperationException("The window is already complete.");
        }

        if (_snapshotTime is { } current)
        {
            if (sample.CollectionTime < current)
            {
                throw new ArgumentException(
                    $"Rows must arrive in collection time order: {sample.CollectionTime:o} came after {current:o}.", nameof(sample));
            }

            if (sample.CollectionTime != current)
            {
                Flush();
            }
        }

        _snapshotTime = sample.CollectionTime;
        _snapshot.Add(sample);
    }

    /// <summary>Closes the last snapshot and returns the totals. Objects are ordered by schema then name.</summary>
    public ObjectUsageWindowResult Complete()
    {
        if (!_completed)
        {
            Flush();
            _completed = true;
        }

        var objects = _objects.Values
            .Select(o => new ObjectUsageTotals(
                o.ObjectId, o.SchemaName, o.ObjectName, o.IsIndexedView, o.Reads, o.Writes, o.LastRead, o.LastWrite,
                o.FirstSnapshot, o.LastSnapshot, o.IndexIds.Count, o.IsMemoryOptimized))
            .OrderBy(o => o.SchemaName, StringComparer.Ordinal)
            .ThenBy(o => o.ObjectName, StringComparer.Ordinal)
            .ThenBy(o => o.ObjectId)
            .ToList();

        var resets = _ledger.Resets();
        return new ObjectUsageWindowResult(
            _stepper.Nodes.CoveredFrom, _stepper.Nodes.PreviousTime, _snapshotCount, _largestGap, resets, _servers.ToList(), objects, _indexResets,
            ObjectUsageResetLedger.BlindTime(resets));
    }

    /// <summary>
    /// Closes the fold like <see cref="Complete"/> and also hands back what a window replay needs to carry on from its last
    /// snapshot (#11909): the node tracker and each object's index ids. Used when the chain's facts start after the window's
    /// baseline, so only the stretch before the first fact is folded.
    /// </summary>
    internal ObjectUsageFoldPrefix CompletePrefix()
    {
        var result = Complete();
        return new ObjectUsageFoldPrefix(
            result, _stepper.Nodes, _ledger, _objects.ToDictionary(o => o.Key, o => (IReadOnlyCollection<int>)o.Value.IndexIds));
    }

    private void Flush()
    {
        if (_snapshot.Count == 0 || _snapshotTime is not { } time)
        {
            return;
        }

        /* The per-snapshot rules (node, restart, evidence, whole or difference) live in ObjectUsageStepper (#9349), shared with Darling's chain
           builder and window replay. This fold only adds up what each step says. */
        var step = _stepper.Step(time, _snapshot);
        var node = step.Node;
        _ledger.Record(node, step.Reasons, step.BlindFrom, step.IndexResets);

        if (!node.IsBaseline)
        {
            _indexResets += step.IndexResets;
            var gap = time - node.PreviousTime!.Value;
            if (_largestGap is not { } largest || gap > largest)
            {
                _largestGap = gap;
            }
        }

        foreach (var row in _snapshot)
        {
            if (!_objects.TryGetValue(row.ObjectId, out var state))
            {
                state = new ObjectState(row.ObjectId, time);
                _objects.Add(row.ObjectId, state);
            }

            state.SchemaName = row.SchemaName;
            state.ObjectName = row.ObjectName;
            state.IsIndexedView = row.IsIndexedView;
            state.IsMemoryOptimized = row.IsMemoryOptimized ?? state.IsMemoryOptimized;
            state.LastSnapshot = time;
            state.IndexIds.Add(row.IndexId);
            state.LastRead = Newest(state.LastRead, Newest(row.LastUserSeek, Newest(row.LastUserScan, row.LastUserLookup)));
            state.LastWrite = Newest(state.LastWrite, row.LastUserUpdate);
        }

        foreach (var index in step.Indexes)
        {
            var state = _objects[index.ObjectId];
            state.Reads += index.Reads;
            if (index.IndexId <= 1)
            {
                state.Writes += index.Updates;
            }
        }

        if (node.Server is { } server && !_servers.Contains(server, StringComparer.OrdinalIgnoreCase))
        {
            _servers.Add(server);
        }

        _snapshotCount++;
        _snapshot.Clear();
    }

    /// <summary>How far an instance's <c>sqlserver_start_time</c> may move between two snapshots and still be the same start. The value is
    /// computed by the server, and a reading that differs by a fraction of a second would otherwise count every index whole again and make a
    /// table last read years ago look read. A real restart moves it by the downtime and the uptime before it, far more than this; one that
    /// did not is still caught by the counters going down.</summary>
    public static readonly TimeSpan StartTimeTolerance = TimeSpan.FromMinutes(1);

    /// <summary>The later of two stamps, a null being no stamp.</summary>
    internal static DateTime? Newest(DateTime? a, DateTime? b) =>
        a is null ? b : b is null ? a : (a.Value >= b.Value ? a : b);

    private sealed class ObjectState(int objectId, DateTime firstSnapshot)
    {
        public int ObjectId { get; } = objectId;
        public DateTime FirstSnapshot { get; } = firstSnapshot;
        public DateTime LastSnapshot { get; set; } = firstSnapshot;
        public string SchemaName { get; set; } = "";
        public string ObjectName { get; set; } = "";
        public bool IsIndexedView { get; set; }
        public bool? IsMemoryOptimized { get; set; }
        public long Reads { get; set; }
        public long Writes { get; set; }
        public DateTime? LastRead { get; set; }
        public DateTime? LastWrite { get; set; }
        public HashSet<int> IndexIds { get; } = new();
    }
}

/// <summary>A fold over the first stretch of a window, kept so the replay of the rest can carry on from where it ended (#11909).</summary>
/// <param name="Result">The fold's answer over the stretch, the snapshot where the chain's facts begin included.</param>
/// <param name="Nodes">The node tracker as the fold left it: every instance seen so far, with its last snapshot and kept start.</param>
/// <param name="Ledger">The stretch's resets, and which instances it left with use still unread.</param>
/// <param name="IndexIds">The index ids each object had in the stretch, which a count of them cannot be added to the replay's.</param>
internal sealed record ObjectUsageFoldPrefix(
    ObjectUsageWindowResult Result, ObjectUsageNodeTracker Nodes, ObjectUsageResetLedger Ledger, IReadOnlyDictionary<int, IReadOnlyCollection<int>> IndexIds);
