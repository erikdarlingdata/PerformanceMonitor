using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// One holder of the process-wide store lock, as the registry saw it at a moment (#5650).
/// </summary>
/// <param name="Name">The caller, as <c>File.Method</c> (for example <c>ArchiveService.ExportAsync</c>).</param>
/// <param name="Write">True for the write lock, false for a read lock.</param>
/// <param name="Held">How long it had held the lock when the snapshot was taken.</param>
public sealed record StoreLockHolder(string Name, bool Write, TimeSpan Held);

/// <summary>
/// Who holds <c>DuckDbInitializer</c>'s process-wide lock right now (#5650). The lock is one
/// <see cref="ReaderWriterLockSlim"/> and carries no owner, so a timeout could say only "something holds it".
/// Every acquisition registers its caller here (the name comes from the compiler through
/// <c>[CallerMemberName]</c>, so no call site changed) and the release removes it, which lets a timeout name the
/// holders and how long each has held. Read-only bookkeeping: it never decides anything about the lock itself.
/// </summary>
internal static class StoreLockHolders
{
    private sealed record Entry(string Name, bool Write, long StartedTimestamp, string Label, bool BlocksReaders);

    private static readonly ConcurrentDictionary<long, Entry> s_holds = new();
    private static long s_nextId;

    /// <summary>The name shown for a holder: the file's name without its extension, then the member.</summary>
    internal static string Name(string? member, string? file)
    {
        var type = string.IsNullOrEmpty(file) ? null : Path.GetFileNameWithoutExtension(file);
        var method = string.IsNullOrEmpty(member) ? null : member;
        if (type is null) return method ?? "unknown caller";
        return method is null ? type : type + "." + method;
    }

    /// <summary>
    /// A hold older than this is almost certainly a leaked <c>LockReleaser</c> (a release that never ran), not a real
    /// hold: the longest real ones, an archive export or a compaction, run for minutes. The registry cannot tell the two
    /// apart, so it does not delete the entry; it marks it and lists it after every fresher holder, so a phantom cannot
    /// take the first place in a timeout's blame while a real holder exists.
    /// </summary>
    internal static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(10);

    /// <summary>The mark added to a stale holder's name.</summary>
    internal const string StaleMark = " (stale?)";

    /// <summary>
    /// The upgradeable read lock is registered as a write hold, since it excludes every writer, but it admits readers, so it is
    /// not what a waiting reader is behind (#11654). <paramref name="upgradeable"/> keeps it out of the read wait's attribution.
    /// </summary>
    internal static long Register(string? member, string? file, bool write, bool upgradeable = false)
        => Register(member, file, write, Stopwatch.GetTimestamp(), upgradeable);

    /// <summary>The start time is a parameter so a test can register an entry that is already old.</summary>
    internal static long Register(string? member, string? file, bool write, long startedTimestamp, bool upgradeable = false)
    {
        var id = Interlocked.Increment(ref s_nextId);
        var name = Name(member, file);
        s_holds[id] = new Entry(name, write, startedTimestamp, Label(member, file), write && !upgradeable);
        if (!write)
        {
            foreach (var watch in Volatile.Read(ref s_watches)) watch.Opened(id, name);
        }

        return id;
    }

    private static ReadHoldWatch[] s_watches = [];
    private static readonly object s_watchGate = new();

    /// <summary>
    /// A test seam: counts the read holds opened from now whose registered name <paramref name="match"/> accepts, how many of them
    /// are still open, and the most of them open at once. Dispose it to stop counting. A hold that opened before the watch started is
    /// never counted, so the open count and the peak are the watch's own. With <paramref name="thisFlowOnly"/>, it counts only the holds
    /// opened on the caller's execution context from the call on (its awaits, and the tasks and timers it starts), so a hold that code
    /// running on another context opens, such as another test class's, is not counted.
    /// </summary>
    internal static ReadHoldWatch WatchReadHoldsForTests(Func<string, bool> match, bool thisFlowOnly = false)
    {
        var watch = new ReadHoldWatch(match, Volatile.Read(ref s_nextId), thisFlowOnly);
        lock (s_watchGate) s_watches = [.. s_watches, watch];
        return watch;
    }

    /// <summary>What <see cref="WatchReadHoldsForTests"/> counts.</summary>
    internal sealed class ReadHoldWatch : IDisposable
    {
        private readonly Func<string, bool> _match;
        private readonly long _after;
        private readonly AsyncLocal<bool>? _flow;
        private readonly ConcurrentDictionary<long, byte> _counted = new();
        private int _open;
        private int _peak;

        internal ReadHoldWatch(Func<string, bool> match, long after, bool thisFlowOnly)
        {
            _match = match;
            _after = after;
            /* Set on the caller's execution context, which flows to what it awaits and starts and to nothing else. */
            if (thisFlowOnly) _flow = new AsyncLocal<bool> { Value = true };
        }

        /// <summary>The most holds the watch counted open at once.</summary>
        internal int Peak => Volatile.Read(ref _peak);

        /// <summary>The holds the watch counted that are still open.</summary>
        internal int Open => Volatile.Read(ref _open);

        internal void Opened(long id, string name)
        {
            if (id <= _after || !_match(name) || (_flow is not null && !_flow.Value)) return;
            _counted[id] = 0;
            var open = Interlocked.Increment(ref _open);
            int peak;
            while (open > (peak = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, open, peak) != peak) { }
        }

        /// <summary>A release counts only for a hold this watch counted when it opened, wherever the release runs.</summary>
        internal void Closed(long id)
        {
            if (!_counted.TryRemove(id, out _)) return;
            Interlocked.Decrement(ref _open);
        }

        public void Dispose()
        {
            lock (s_watchGate) s_watches = s_watches.Where(w => !ReferenceEquals(w, this)).ToArray();
        }
    }

    /// <summary>The registered name of hold <paramref name="id"/>, or "unknown caller" once it is gone (#5731 hold watchdog).</summary>
    internal static string HolderName(long id) => s_holds.TryGetValue(id, out var e) ? e.Name : "unknown caller";

    /// <summary>
    /// #11654: the name a read lock wait is attributed to, the calling member alone (<c>ArchiveOldData</c>), since the line it ends
    /// up on is short. The file-qualified <see cref="Name"/> stands in when the caller gave no member.
    /// </summary>
    internal static string Label(string? member, string? file) => string.IsNullOrEmpty(member) ? Name(member, file) : member;

    /// <summary>The holds now open that keep a new reader out: the write holds, not the upgradeable one (#11654).</summary>
    internal static List<(long Id, string Label, long Start)> OpenReaderBlockingHolds()
    {
        var open = new List<(long, string, long)>();
        foreach (var (id, e) in s_holds)
        {
            if (e.BlocksReaders) open.Add((id, e.Label, e.StartedTimestamp));
        }

        return open;
    }

    internal static void Unregister(long id)
    {
        /* #11654: a write hold leaves its span in the read wait history before the registry drops it, so a reader that asks in between finds it in one place or the other. */
        if (s_holds.TryGetValue(id, out var ended) && ended.BlocksReaders)
        {
            StoreLockWaitHistory.RecordHold(id, ended.Label, ended.StartedTimestamp, Stopwatch.GetTimestamp());
        }

        if (!s_holds.TryRemove(id, out var entry) || entry.Write) return;
        foreach (var watch in Volatile.Read(ref s_watches)) watch.Closed(id);
    }

    /// <summary>
    /// The current holders, longest-held first, except that a hold past <see cref="StaleAfter"/> is marked
    /// <see cref="StaleMark"/> and listed after the others.
    /// </summary>
    internal static IReadOnlyList<StoreLockHolder> Snapshot() => Snapshot(Stopwatch.GetTimestamp());

    /// <summary>The snapshot as of <paramref name="now"/> (a <see cref="Stopwatch"/> timestamp), so a test can age the registry.</summary>
    internal static IReadOnlyList<StoreLockHolder> Snapshot(long now)
        => s_holds.Values
            .Select(e => (Held: Stopwatch.GetElapsedTime(e.StartedTimestamp, now), Entry: e))
            .Select(x => (x.Held, Stale: x.Held > StaleAfter, x.Entry))
            .OrderBy(x => x.Stale)
            .ThenByDescending(x => x.Held)
            .Select(x => new StoreLockHolder(x.Stale ? x.Entry.Name + StaleMark : x.Entry.Name, x.Entry.Write, x.Held))
            .ToList();
}

/// <summary>
/// The write lock was not free within the caller's budget (#5650). Still a <see cref="TimeoutException"/>, so every
/// existing catch keeps working; it adds what the old text could not say: how long the caller waited, and who held
/// the lock then and for how long. The message says nothing the code does not know: with no registered holder it
/// states only that the lock was not free.
/// </summary>
public sealed class StoreLockTimeoutException : TimeoutException
{
    /// <summary>How many holders the text names before summarizing the rest.</summary>
    private const int MaxNamedHolders = 3;

    public StoreLockTimeoutException(TimeSpan waited, IReadOnlyList<StoreLockHolder> holders, string requester)
        : base(BuildMessage(waited, holders, requester))
    {
        Waited = waited;
        Holders = holders;
        Requester = requester;
    }

    /// <summary>How long the caller waited before giving up.</summary>
    public TimeSpan Waited { get; }

    /// <summary>Who held the lock when the wait ended, longest-held first. Empty when none was registered.</summary>
    public IReadOnlyList<StoreLockHolder> Holders { get; }

    /// <summary>The caller that gave up, as <c>File.Method</c>.</summary>
    public string Requester { get; }

    /// <summary>"Held by A (read lock, held 41 s), B (...)", or an empty string when nothing was registered.</summary>
    public static string FormatHolders(IReadOnlyList<StoreLockHolder> holders)
    {
        if (holders.Count == 0) return string.Empty;
        var named = holders.Take(MaxNamedHolders)
            .Select(h => string.Create(CultureInfo.InvariantCulture,
                $"{h.Name} ({(h.Write ? "write" : "read")} lock, held {h.Held.TotalSeconds:0.#} s)"));
        var more = holders.Count > MaxNamedHolders ? $" and {holders.Count - MaxNamedHolders} more" : string.Empty;
        return "Held by " + string.Join(", ", named) + more + ".";
    }

    private static string BuildMessage(TimeSpan waited, IReadOnlyList<StoreLockHolder> holders, string requester)
    {
        var text = string.Create(CultureInfo.InvariantCulture,
            $"Could not acquire the local database write lock for {requester} within {waited.TotalSeconds:0.#} s.");
        var who = FormatHolders(holders);
        return who.Length == 0 ? text : text + " " + who;
    }
}
