using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;

namespace PerformanceMonitorLite.Database;

/// <summary>One holder of the process-wide store lock, at a moment (#5650) or during a writer's wait (#13023).</summary>
/// <param name="Name">The caller, as <c>File.Method</c> (for example <c>ArchiveService.ExportAsync</c>).</param>
/// <param name="Write">True for the write lock, false for a read lock.</param>
/// <param name="Held">How long it had held the lock when the snapshot was taken or the wait ended, or its whole length when it had been released.</param>
/// <param name="StillHolds">False when it released the lock before the wait ended.</param>
public sealed record StoreLockHolder(string Name, bool Write, TimeSpan Held, bool StillHolds = true);

/// <summary>
/// Who holds <c>DuckDbInitializer</c>'s process-wide lock (#5650). The lock is one <see cref="ReaderWriterLockSlim"/> with no owner,
/// so every acquisition registers its caller here (named by <c>[CallerMemberName]</c>) and the release removes it,
/// which lets a timeout name the holders and how long each held. Read-only bookkeeping.
/// </summary>
internal static class StoreLockHolders
{
    internal sealed record Entry(string Name, bool Write, long StartedTimestamp, string Label);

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
    /// A hold older than this is almost certainly a leaked <c>LockReleaser</c>, since real holds (an archive export, a compaction) run for minutes.
    /// The registry cannot tell the two apart, so it marks the entry and lists it after every fresher holder, so a phantom is not blamed first.
    /// </summary>
    internal static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(10);

    /// <summary>The mark added to a stale holder's name.</summary>
    internal const string StaleMark = " (stale?)";

    internal static long Register(string? member, string? file, bool write)
        => Register(member, file, write, Stopwatch.GetTimestamp());

    /// <summary>The start time is a parameter so a test can register an entry that is already old.</summary>
    internal static long Register(string? member, string? file, bool write, long startedTimestamp)
    {
        var id = Interlocked.Increment(ref s_nextId);
        var name = Name(member, file);
        s_holds[id] = new Entry(name, write, startedTimestamp, Label(member, file));
        if (!write)
        {
            foreach (var watch in Volatile.Read(ref s_watches)) watch.Opened(id, name);
        }

        return id;
    }

    private static ReadHoldWatch[] s_watches = [];
    private static readonly object s_watchGate = new();

    /// <summary>
    /// Test seam: counts the read holds opened from now whose registered name <paramref name="match"/> accepts, how many are still open,
    /// and the most open at once. Dispose it to stop counting. With <paramref name="thisFlowOnly"/>, only holds opened on the caller's
    /// execution context count, so another test class's holds are not counted.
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

    /// <summary>The holds now open that keep a new reader out: the write holds (#11654).</summary>
    internal static List<(long Id, string Label, long Start)> OpenReaderBlockingHolds()
    {
        var open = new List<(long, string, long)>();
        foreach (var (id, e) in s_holds)
        {
            if (e.Write) open.Add((id, e.Label, e.StartedTimestamp));
        }

        return open;
    }

    internal static void Unregister(long id) => Unregister(id, Stopwatch.GetTimestamp());

    internal static void Unregister(long id, long endedTimestamp)
    {
        /* #11654: a write hold leaves its span in the read wait history before the registry drops it, so a reader that asks in between finds it in one place or the other. */
        if (s_holds.TryGetValue(id, out var ended))
        {
            if (ended.Write) StoreLockWaitHistory.RecordHold(id, ended.Label, ended.StartedTimestamp, endedTimestamp);
            /* #13023: also before the drop, for the same reason. With no budgeted writer waiting this is one read of an empty array. */
            foreach (var wait in Volatile.Read(ref s_writeWaits)) wait.Ended(id, ended, endedTimestamp);
        }

        if (!s_holds.TryRemove(id, out var entry) || entry.Write) return;
        foreach (var watch in Volatile.Read(ref s_watches)) watch.Closed(id);
    }

    private static WriteWait[] s_writeWaits = [];
    /* Taken by budgeted writers only, never by a release. */
    private static readonly object s_writeWaitGate = new();

    /// <summary>#13023: collects the holds that end while a budgeted writer waits. Dispose it when the wait is over.</summary>
    internal static WriteWait BeginWriteWait()
    {
        var wait = new WriteWait();
        lock (s_writeWaitGate) s_writeWaits = [.. s_writeWaits, wait];
        return wait;
    }

    /// <summary>
    /// One budgeted writer's wait (#13023). A release pushes its hold with one compare-and-swap, so it never waits for the writer's report.
    /// </summary>
    internal sealed class WriteWait : IDisposable
    {
        private sealed record EndedHold(long Id, Entry Entry, long EndedTimestamp, EndedHold? Next);

        private readonly long _started = Stopwatch.GetTimestamp();
        private long? _parked;
        private EndedHold? _ended;

        /// <summary>The writer stopped polling and queued for the lock, which keeps new readers out.</summary>
        internal void Parked(long timestamp) => _parked = timestamp;

        internal void Ended(long id, Entry entry, long endedTimestamp)
        {
            EndedHold? head;
            do
            {
                head = Volatile.Read(ref _ended);
            }
            while (!ReferenceEquals(Interlocked.CompareExchange(ref _ended, new EndedHold(id, entry, endedTimestamp, head), head), head));
        }

        /// <summary>
        /// Every hold that overlapped the wait up to now, the one that covered most of the wait first, so a long hold that ended as the wait
        /// began is not blamed ahead of the one that kept the writer out. Equal cover: the longer hold first. Stale holds are last.
        /// </summary>
        internal IReadOnlyList<StoreLockHolder> Holders()
        {
            var now = Stopwatch.GetTimestamp();
            /* The writer's timeout lets in the readers its park kept out, before this line runs. A read that began in the later half of the
               park is one of those, not a hold the writer waited for. */
            var lastReadStart = _parked is { } parked ? parked + (now - parked) / 2 : now;
            bool Overlaps(Entry e) => e.StartedTimestamp <= (e.Write ? now : lastReadStart);

            /* Open holds first: one that ends between the two reads is in both, and its ended entry replaces the open one. */
            var holds = s_holds.Where(h => Overlaps(h.Value)).ToDictionary(h => h.Key, h => (h.Value, Until: now, StillHolds: true));
            for (var e = Volatile.Read(ref _ended); e is not null; e = e.Next)
            {
                if (e.EndedTimestamp > _started && Overlaps(e.Entry)) holds[e.Id] = (e.Entry, e.EndedTimestamp, false);
            }

            return Ordered(holds.Values, _started);
        }

        public void Dispose()
        {
            lock (s_writeWaitGate) s_writeWaits = s_writeWaits.Where(w => !ReferenceEquals(w, this)).ToArray();
        }
    }

    /// <summary>
    /// The current holders, longest-held first, except that a hold past <see cref="StaleAfter"/> is marked
    /// <see cref="StaleMark"/> and listed after the others.
    /// </summary>
    internal static IReadOnlyList<StoreLockHolder> Snapshot() => Snapshot(Stopwatch.GetTimestamp());

    /// <summary>The snapshot as of <paramref name="now"/> (a <see cref="Stopwatch"/> timestamp), so a test can age the registry.</summary>
    internal static IReadOnlyList<StoreLockHolder> Snapshot(long now)
        => Ordered(s_holds.Values.Select(e => (e, now, true)), long.MinValue);

    /// <summary>
    /// The longest part held after <paramref name="from"/> first, then the longest hold, the stale ones last. A released hold is never
    /// stale: its releaser did not leak.
    /// </summary>
    private static List<StoreLockHolder> Ordered(IEnumerable<(Entry Entry, long Until, bool StillHolds)> holds, long from)
        => holds
            .Select(x => (Held: Stopwatch.GetElapsedTime(x.Entry.StartedTimestamp, x.Until), Covered: x.Until - Math.Max(x.Entry.StartedTimestamp, from), x.Entry, x.StillHolds))
            .Select(x => (x.Held, x.Covered, Stale: x.StillHolds && x.Held > StaleAfter, x.Entry, x.StillHolds))
            .OrderBy(x => x.Stale)
            .ThenByDescending(x => x.Covered)
            .ThenByDescending(x => x.Held)
            .Select(x => new StoreLockHolder(x.Stale ? x.Entry.Name + StaleMark : x.Entry.Name, x.Entry.Write, x.Held, x.StillHolds))
            .ToList();
}

/// <summary>
/// The write lock was not free within the caller's budget (#5650). Still a <see cref="TimeoutException"/>, so existing catches work.
/// The message says how long the caller waited and who held the lock during the wait and for how long, or only that the lock was not free when no holder is registered.
/// </summary>
public sealed class StoreLockTimeoutException : TimeoutException
{
    /// <summary>How many holders the text names before summarizing the rest, unless the caller asks for more.</summary>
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

    /// <summary>Who held the lock at any time during the wait (#13023), the one that covered most of the wait first. Empty when none was registered.</summary>
    public IReadOnlyList<StoreLockHolder> Holders { get; }

    /// <summary>The caller that gave up, as <c>File.Method</c>.</summary>
    public string Requester { get; }

    /// <summary>"Held by A (read lock, held 41 s), B (read lock, held 3 s, then released)", or an empty string when nothing was registered.</summary>
    public static string FormatHolders(IReadOnlyList<StoreLockHolder> holders, int maxNamed = MaxNamedHolders)
    {
        if (holders.Count == 0) return string.Empty;
        var named = holders.Take(maxNamed)
            .Select(h => string.Create(CultureInfo.InvariantCulture,
                $"{h.Name} ({(h.Write ? "write" : "read")} lock, held {h.Held.TotalSeconds:0.#} s{(h.StillHolds ? string.Empty : ", then released")})"));
        var more = holders.Count > maxNamed ? $" and {holders.Count - maxNamed} more" : string.Empty;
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
