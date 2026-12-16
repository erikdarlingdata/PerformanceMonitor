using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #9994: a compare's two windows read from per-window sums kept per time bucket of an interval's first_execution_time, so a compare
/// whose windows share closed buckets reads only the edge and open buckets again. A bucket is closed for a window when every row of
/// its intervals passes the window (no NULL last_execution_time, the earliest at or after the window's start, the latest collection
/// at or before its end); the window's own filter is then a no-op over the bucket and the bucket's sums are the window's. The sums are
/// the cost statement's plan_agg step, kept as partial numerators and counts that merge exactly, and the rest of the statement
/// (plan_dedup on) runs over the merged rows, so the rows are the statement's own. A day keeps one partial row per query and plan;
/// the day a window's start cuts is kept per hour, so the cut leaves the hours before the start to read. The final read counts the edge
/// exactly first and prices itself from the count: one hold when the price fits the ceiling, else the fewest holds the price allows.
/// The kept rows of a window are merged by the statement's plan_agg key before the final read. The buckets are built ahead of the call:
/// by the scheduled pass after its own reads, and by the build a compare with nothing kept starts after it has answered through the
/// keyed read. Each build hold reads one group of buckets sized to the measured cost of a row, and the store's read lock is let go
/// between holds. Kept in memory per process: no table, no schema. A bucket is dropped when a file the view reads from the archive
/// (the archive folder's own query_store_stats files, signed one by one) left or changed, when an added archive file's first_execution_time
/// range covers it, or when the hot table's rows of the bucket change. Archival moves rows between the hot table and a new archive file
/// and leaves the view's rows as they were, so it drops only the buckets of the hours it moved. A compare that finds more missing than
/// the larger of one build hold's rows and <see cref="BucketPreFitHoldBudgetRows"/> reads answers through the keyed read, and the build
/// that follows takes the rest in holds of its own; a compare under that bound builds its missing buckets itself, in as many holds as
/// the measured build budget packs them into, at most <see cref="BucketCompareMaxHolds"/> (a compare whose missing buckets pack into more
/// answers through the keyed read the same way). No hold of a
/// build reads more raw rows than the compare's hold target allows at the measured rate: a day of more rows is built as its hours, which
/// pack across holds by the same budget (an hour over the budget on its own is read alone), and the counts that price a build or the
/// final read stop once they pass their cap, and a compare whose edge count stopped at its cap (a floor, not an estimate) is answered through
/// the keyed read. A final read priced past one hold reads each window's edge as several items by time range, the hours of its
/// intervals packed to what one hold has room for, so no hold of it is priced past the limit and an edge past that room is read in
/// more holds and not through the keyed read (#11449). Every hold runs its statements in one read transaction on its own connection, and a hold after the first checks the store's
/// generation (a reset or the archive restore bumps it) and the hot stamps of the pieces it merges before it merges them. A build runs under a
/// token that the store's reset and close cancel, and each waits for it. A store keeps at most <see cref="BucketMaxRows"/> partial rows
/// (least recently used days go first, across its servers, and a day whose rows alone pass the cap is not kept), a lookahead day is kept
/// as its hours only, and a server none of whose buckets a compare or a build used for a day drops them all.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>The bucket width in hours. A day keeps one partial row per query, plan and day.</summary>
    private const int BucketHours = 24;

    /// <summary>A merged partial row costs this share of a scanned interval row in the price of the final read.</summary>
    private const double BucketMergeRowShare = 0.36;

    /// <summary>The merge sees about this share of the edge's intervals as partial rows besides the kept ones.</summary>
    private const double BucketEdgePartialShare = 0.1;

    /// <summary>
    /// The fewest raw rows an edge count reads before it stops. A count of this many rows costs about a hold's fixed price, so a small edge
    /// is counted exactly whatever the final read's limit; the cap is the larger of this and the limit's own interval count.
    /// </summary>
    private const long BucketEdgeCountFloorRows = 500;

    /// <summary>
    /// The most days one server keeps buckets for. A compare's scan runs from 14 days before its window's start to the window's end, so
    /// the scan of two windows a day apart covers about 16 days, and with the days the build keeps per hour 32 days hold the buckets of
    /// two such compares. A day past the cap goes by least recent use, with its hour buckets.
    /// </summary>
    internal const int BucketMaxDays = 32;

    /// <summary>
    /// The most partial rows one store keeps, over every server and every day and hour bucket. A <see cref="BucketPartial"/> is a struct
    /// of about 192 bytes (four string references of 8 bytes, three longs of 8, and eight nullable 8-byte values of 16 each, with
    /// padding), stored inline in its list's array, and a list that grew by doubling holds more slots than rows; a kept scan of
    /// 1.3 million rows measures about 200 bytes a row of managed memory (the strings are pooled and shared). A server's scan of 16 days
    /// keeps one row a query plan and day for each day built as a day, and one row a query plan and hour for each day kept per hour (the
    /// start days, the end days and the lookahead day). Keeping each window's end day per hour adds about a day's key-hours per window
    /// to a busy server's scan (#9994). The cap of 3,932,160 rows (3.75 Mi) holds two busy servers' scans of 16 days at about 720 to
    /// 760 MB at that row width, so each keeps its scan, and a third busy server evicts days by least recent use across the store's
    /// servers. A day whose rows alone pass the cap is not kept. Lite's process memory line prices the kept rows at
    /// <see cref="BucketBytesPerKeptRowEstimate"/> a row.
    /// </summary>
    internal const int BucketMaxRows = 3_932_160;

    /// <summary>
    /// The managed bytes one kept partial row costs, as measured at field scale (about 194 to 200, the strings pooled and shared). It prices
    /// the bucket cache in Lite's process memory line and decides nothing else.
    /// </summary>
    internal const int BucketBytesPerKeptRowEstimate = 200;

    /// <summary>A server none of whose buckets a compare or a build has used for this long drops them all.</summary>
    internal static readonly TimeSpan BucketIdleAfter = TimeSpan.FromHours(24);

    /// <summary>The most distinct strings a store's pool holds for its partial rows; a pool that reaches it starts again, which costs only the sharing.</summary>
    private const int BucketStringPoolMax = 200_000;

    /// <summary>Drops every kept bucket of the store (a test's reset).</summary>
    internal static void ClearBucketsForTests(DuckDbInitializer store) => BucketCache.Clear(store);

    /// <summary>
    /// False keeps a pass and an answered compare on this store from starting a build, for a test of the compare gate and its holds: a
    /// build takes the gate and the store's lock in holds of its own, which such a test counts. The switch belongs to the store, so a
    /// build on another store is not stopped by it.
    /// </summary>
    internal static void SetBucketBuildsStartForTests(DuckDbInitializer store, bool start)
    {
        var state = BucketCache.State(store);
        lock (state) state.BuildsStart = start;
    }

    /// <summary>The most partial rows the store keeps (a test's lower cap, read by every build hold).</summary>
    internal static void SetBucketMaxRowsForTests(DuckDbInitializer store, int maxRows) => BucketCache.State(store).MaxRows = maxRows;

    /// <summary>The store's clock for the idle check of its servers' buckets (a test moves time without waiting); null restores the system clock.</summary>
    internal static void SetBucketClockForTests(DuckDbInitializer store, Func<DateTime>? utcNow)
    {
        var state = BucketCache.State(store);
        lock (state) state.UtcNow = utcNow ?? (static () => DateTime.UtcNow);
    }

    /// <summary>The partial rows the store keeps now, over all its servers.</summary>
    internal static long KeptRowsForTests(DuckDbInitializer store) => BucketCache.KeptRows(BucketCache.State(store));

    /// <summary>
    /// The partial rows the store keeps now and its cap, for Lite's process memory line; null when a build or a read holds the store's
    /// lock or a server's, so the line leaves the figures off and the collection loop never waits on a build.
    /// </summary>
    internal static (long Rows, int MaxRows)? BucketCacheFigures(DuckDbInitializer store) => BucketCache.KeptRowsWithoutWaiting(store);

    /// <summary>Completes when the builds of the store's buckets that a pass or an answered compare started have ended: a test's wait on the builds' own end.</summary>
    internal static Task BucketBuildsEndedForTests(DuckDbInitializer store) => BucketCache.BuildsEnded(store);

    /// <summary>A test's gate at the start of every build hold, ahead of the hold's token check: it holds a build between two holds until the token fires.</summary>
    internal Func<CancellationToken, Task>? BucketBuildBetweenHoldsForTests { get; set; }

    /// <summary>Called once a build hold has the store's read lock: a test's count of the holds a build takes.</summary>
    internal Action? InBucketBuildHoldForTests { get; set; }

    /// <summary>Called as each hold of a bucket read or build ends its work, while it still has the compare gate (a build's) and the store's read lock: a test's look at what the hold has kept.</summary>
    internal Action? BucketHoldEndingForTests { get; set; }

    /// <summary>
    /// A test's gate ahead of each hold of a compare (a bucket read that is no build), with the hold's number in the compare (1 for hold 1),
    /// before the compare takes the gate and the store's read lock: the store can change between two holds.
    /// </summary>
    internal Func<int, CancellationToken, Task>? BucketCompareBetweenHoldsForTests { get; set; }

    /// <summary>Called in a build hold after the hot table's counts are read and before the bucket's rows are: a test's write between the two.</summary>
    internal Action? BucketHoldStampedForTests { get; set; }

    /// <summary>Called as each group of buckets is planned into a build hold, with the bucket width in hours, the buckets' indexes, the raw rows the hold takes and the rows its budget allows.</summary>
    internal Action<int, IReadOnlyList<long>, long, long>? BucketBuildHoldPlannedForTests { get; set; }

    /// <summary>A test's price of a build hold's raw row, in microseconds: it sets the budget of every hold of a build whatever the holds measure, so a test fixes the budget without timing.</summary>
    internal double? BucketBuildMicrosPerRowForTests { get; set; }

    /// <summary>A test's price of a count hold (#11442): the microseconds a row it read costs and the fixed microseconds of the hold. It stands in for the time the count hold measured, so the limit of a split day's grouped hour count, which is fitted over the count holds, does not depend on the timer.</summary>
    internal (double MicrosPerRow, double FixedMicros)? BucketCountPriceForTests { get; set; }

    /// <summary>Called with the rows a capped count read and the cap it stopped at (one more than the rows the count may pass).</summary>
    internal Action<long, long>? BucketCappedCountForTests { get; set; }

    /// <summary>Called with the priced microseconds of each hold the final read of a compare packs (the hold's fixed cost and the prices of its items) and the one-hold limit the read is packed under (#11449): a test's look at the holds the edge read was split into.</summary>
    internal Action<double, double>? BucketPackedHoldPricedForTests { get; set; }

    /// <summary>Called with the window each time a compare's bucket read runs a statement that reads that window's edge from the store: the bounded edge read of the hold that holds the kept buckets, and each ranged edge read of a packed final read.</summary>
    internal Action<int>? BucketEdgeStatementForTests { get; set; }

    /// <summary>The raw rows a hold reads (a build's, a split day's grouped hour count) before the holds of the read have measured the time per row (#11429). It is also the floor of a compare's go/no-go budget for the missing buckets.</summary>
    internal const long BucketPreFitHoldBudgetRows = 600_000;

    /// <summary>The most build holds a compare takes under its pair-read gate. A compare whose missing buckets pack into more answers through the keyed read, so a compare stays within about the gate's few seconds, and the build that follows takes the buckets in holds of its own. A build is not capped.</summary>
    internal const int BucketCompareMaxHolds = 4;

    /// <summary>A test's floor of a compare's go/no-go budget in raw rows, in place of <see cref="BucketPreFitHoldBudgetRows"/>: 0 leaves the compare's decision to the measured build budget alone.</summary>
    internal long? BucketCompareBudgetFloorRowsForTests { get; set; }

    /// <summary>A test's switch: true counts every split day hour by hour, with no grouped hour count.</summary>
    internal bool BucketGroupedHourCountOffForTests { get; set; }

    /// <summary>A test's limit of a split day's grouped hour count in raw rows, in place of the limit the count holds' fit gives: a small value makes the grouped count stop for every split day.</summary>
    internal long? BucketGroupedHourCountLimitRowsForTests { get; set; }

    /// <summary>Called with the log line a split day's grouped hour count writes when it stops at its limit and the day's hours are counted one at a time.</summary>
    internal Action<string>? BucketGroupedCountFellBackForTests { get; set; }

    private static readonly DateTime s_epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static long BucketOf(DateTime t, int hours) => (long)Math.Floor((t - s_epoch).TotalSeconds / (3600.0 * hours));

    private static DateTime BucketStart(long bucket, int hours) => s_epoch.AddSeconds(bucket * 3600.0 * hours);

    private static long HourOf(DateTime t) => BucketOf(t, 1);

    /// <summary>The values a statement binds beside its server ($1): each is added once and named by its position, so no value is written into the text.</summary>
    private sealed class SqlParams
    {
        internal readonly List<object> Values = [];

        internal string Add(object value)
        {
            Values.Add(value);
            return "$" + (Values.Count + 1).ToString(CultureInfo.InvariantCulture);
        }
    }

    /// <summary>One merged plan_agg contribution of one bucket: the numerators and counts of the statement's plan_agg step.</summary>
    internal readonly record struct BucketPartial(
        string Db, long QueryId, string? Role, string? QueryHash, long? PlanId, string? PlanHash,
        long? Execs, double? CpuNum, double? DurNum, DateTime? LastExec, bool? Forced, long? Fail, long? TextId, long RcCount, long N, double? RcNum);

    internal sealed class BucketEntry
    {
        internal long Intervals;
        internal DateTime? MinLet;
        internal bool HasNullLet;
        internal DateTime? MaxCt;
        internal long HotCount;
        internal long HotMaxId;
        internal List<BucketPartial> Rows = [];

        /// <summary>The store's use clock when the entry was built or last taken by a read: the order the day cap and the row cap evict in.</summary>
        internal long LastUsed;

        /// <summary>True when every row of the bucket passes the window: the bucket's partial is then the window's own contribution.</summary>
        internal bool ClosedFor(DateTime start, DateTime end) =>
            Intervals == 0 || (!HasNullLet && MinLet is { } min && min >= start && MaxCt is { } max && max <= end);
    }

    internal sealed class BucketServer
    {
        /// <summary>The files of the view's archive (the two name shapes of query_store_stats, the archive folder's own files) the kept buckets were last checked against, by name.</summary>
        internal Dictionary<string, ArchiveFileStamp> ArchiveFiles = new(StringComparer.OrdinalIgnoreCase);
        internal readonly Dictionary<long, BucketEntry> Buckets = new();
        internal readonly Dictionary<long, BucketEntry> HourBuckets = new();
        internal double FitFixedMicros;
        internal double FitMicrosPerInterval;

        /// <summary>The floor and the time per raw row of a build hold, as the last build's holds measured them; both 0 until a build has measured them.</summary>
        internal double BuildFixedMicros;
        internal double BuildMicrosPerRow;

        /// <summary>1 while a build of this server's buckets is running, so a second pass or compare starts none beside it.</summary>
        internal int Building;

        /// <summary>The build in flight, or a completed task when none runs.</summary>
        internal volatile Task BuildTask = Task.CompletedTask;

        /// <summary>
        /// The exact edge counts (one for each window) the last read through the buckets priced its final read from; both -1 until a read
        /// has counted. A test's account of what the kept buckets left the edge to read.
        /// </summary>
        internal long[] LastExactEdgeForTests = [-1, -1];

        /// <summary>The most days this server keeps buckets for.</summary>
        internal int MaxDays = BucketMaxDays;

        /// <summary>The store this server's entries are kept in: its use clock orders every entry of every server of the store.</summary>
        private readonly BucketStoreState _store;

        internal BucketServer(BucketStoreState store) => _store = store;

        /// <summary>
        /// When a compare or a build of this server last began, by the store's clock. A server none of whose buckets has been used for
        /// <see cref="BucketIdleAfter"/> drops them all. Guarded by the store state's lock.
        /// </summary>
        internal DateTime LastUsedUtc;

        /// <summary>
        /// The days whose rows alone passed the store's row cap when they were built: they are kept no more, so a compare whose scan
        /// holds one answers through the keyed read and a build skips it. A day leaves the set when it falls before a read's scan, and the
        /// set goes with the server's buckets. Guarded by the server's lock.
        /// </summary>
        internal readonly HashSet<long> OversizeDays = [];

        /// <summary>Marks an entry as used now, on the store's clock. Lock-free, so it is safe under the server's lock.</summary>
        internal void Touch(BucketEntry entry) => entry.LastUsed = Interlocked.Increment(ref _store.UseClock);

        internal static long DayOfHour(long hour) => (long)Math.Floor(hour / (double)BucketHours);

        /// <summary>The use clock of each kept day: the latest use of its day bucket and of its hour buckets. Called under the server's lock.</summary>
        private Dictionary<long, long> DayUses()
        {
            var uses = new Dictionary<long, long>();
            foreach (var (day, entry) in Buckets) uses[day] = entry.LastUsed;
            foreach (var (hour, entry) in HourBuckets)
            {
                var day = DayOfHour(hour);
                uses[day] = uses.TryGetValue(day, out var known) ? Math.Max(known, entry.LastUsed) : entry.LastUsed;
            }

            return uses;
        }

        /// <summary>The partial rows kept for a day, in its day bucket and its hour buckets. Called under the server's lock.</summary>
        internal long RowsOfDay(long day)
        {
            long rows = Buckets.TryGetValue(day, out var dayEntry) ? dayEntry.Rows.Count : 0;
            for (var h = day * BucketHours; h < (day + 1) * BucketHours; h++) if (HourBuckets.TryGetValue(h, out var hourEntry)) rows += hourEntry.Rows.Count;
            return rows;
        }

        /// <summary>Each kept day with its use clock and its partial rows. Called under the server's lock.</summary>
        internal List<(long Day, long Use, long Rows)> DayStats() => [.. DayUses().Select(x => (x.Key, x.Value, RowsOfDay(x.Key)))];

        /// <summary>Drops a day's bucket and its hour buckets, and returns the partial rows dropped. Called under the server's lock.</summary>
        internal long RemoveDay(long day)
        {
            var rows = RowsOfDay(day);
            Buckets.Remove(day);
            for (var h = day * BucketHours; h < (day + 1) * BucketHours; h++) HourBuckets.Remove(h);
            return rows;
        }

        /// <summary>Drops every bucket and what was learned about them. Called under the server's lock.</summary>
        internal void ClearBuckets()
        {
            Buckets.Clear();
            HourBuckets.Clear();
            OversizeDays.Clear();
        }

        /// <summary>The days that have a day bucket or an hour bucket. Called under the server's lock.</summary>
        internal int DayCount() => DayUses().Count;

        /// <summary>Drops the least recently used days, each with its hour buckets, until no more than <see cref="MaxDays"/> remain. Called under the server's lock.</summary>
        internal void EvictDaysOverCap()
        {
            var uses = DayUses();
            while (uses.Count > MaxDays)
            {
                var victim = uses.MinBy(x => x.Value).Key;
                uses.Remove(victim);
                RemoveDay(victim);
            }
        }
    }

    /// <summary>What one store keeps for its buckets: its servers' entries, and the source that stops its builds when the store is reset or closed.</summary>
    internal sealed class BucketStoreState
    {
        internal readonly Dictionary<(int, string), BucketServer> Servers = new();

        /// <summary>Cancelled while the store is being reset and for good once it is closed; every build runs under a token linked to it.</summary>
        internal CancellationTokenSource Stop = new();

        /// <summary>False keeps a pass and an answered compare on this store from starting a build (a test's switch, read under the state's lock).</summary>
        internal bool BuildsStart = true;

        /// <summary>The use clock of the store: every entry of every server takes its next value, so the days of all servers order by one recency.</summary>
        internal long UseClock;

        /// <summary>The most partial rows the store keeps.</summary>
        internal int MaxRows = BucketMaxRows;

        /// <summary>The clock the idle check reads. Guarded by the state's lock.</summary>
        internal Func<DateTime> UtcNow = static () => DateTime.UtcNow;

        /// <summary>
        /// The store's generation: bumped when a stop begins (a reset or the archive restore, ahead of its write lock) and when the builds
        /// resume (after the store's files were replaced). A compare reads it with its server and checks it at the top of every hold.
        /// Guarded by the state's lock.
        /// </summary>
        internal long Generation;

        /// <summary>The strings of the store's partial rows (database name, role, query hash, plan hash), one instance for each distinct value. Guarded by its own lock.</summary>
        internal readonly Dictionary<string, string> Strings = new(StringComparer.Ordinal);

        /// <summary>Removed servers whose build was still running when they were dropped, so a stop still waits for it. Guarded by the state's lock.</summary>
        internal readonly List<BucketServer> Dropped = [];
    }

    internal static class BucketCache
    {
        private static readonly ConditionalWeakTable<DuckDbInitializer, BucketStoreState> s_byStore = new();

        internal static BucketStoreState State(DuckDbInitializer store) => s_byStore.GetValue(store, static _ => new());

        internal static BucketServer Server(DuckDbInitializer store, int serverId, string secondaries)
        {
            var state = State(store);
            lock (state)
            {
                if (!state.Servers.TryGetValue((serverId, secondaries), out var server))
                {
                    state.Servers[(serverId, secondaries)] = server = new BucketServer(state) { LastUsedUtc = state.UtcNow() };
                }

                return server;
            }
        }

        /// <summary>
        /// The server and the store's generation, read together under the state's lock: a reset either came before both or after. This is
        /// the start of a compare or a build: it drops the buckets of every server of the store that none has used for
        /// <see cref="BucketIdleAfter"/> (never one whose build is in flight), then marks this server used.
        /// </summary>
        internal static (BucketServer Server, long Generation) ServerAtGeneration(DuckDbInitializer store, int serverId, string secondaries)
        {
            var state = State(store);
            lock (state)
            {
                var now = state.UtcNow();
                foreach (var idle in state.Servers.Values)
                {
                    if (Volatile.Read(ref idle.Building) != 0 || now - idle.LastUsedUtc < BucketIdleAfter) continue;
                    lock (idle) idle.ClearBuckets();
                }

                var server = Server(store, serverId, secondaries);
                server.LastUsedUtc = now;
                return (server, state.Generation);
            }
        }

        /// <summary>The partial rows the store keeps now, over all its servers.</summary>
        internal static long KeptRows(BucketStoreState state)
        {
            long rows = 0;
            lock (state)
            {
                foreach (var server in state.Servers.Values)
                {
                    lock (server) foreach (var stat in server.DayStats()) rows += stat.Rows;
                }
            }

            return rows;
        }

        /// <summary>
        /// The partial rows the store keeps now, over all its servers, and its cap, read with a zero-timeout try on the state's lock and on
        /// each server's. Null when any is held by another thread: a build or a read takes them in short in-memory spans, and the caller
        /// leaves its figures off instead of waiting. A store that has built nothing keeps 0 rows under the default cap.
        /// </summary>
        internal static (long Rows, int MaxRows)? KeptRowsWithoutWaiting(DuckDbInitializer store)
        {
            if (!s_byStore.TryGetValue(store, out var state)) return (0, BucketMaxRows);
            if (!Monitor.TryEnter(state)) return null;
            try
            {
                long rows = 0;
                foreach (var server in state.Servers.Values)
                {
                    if (!Monitor.TryEnter(server)) return null;
                    try
                    {
                        foreach (var entry in server.Buckets.Values) rows += entry.Rows.Count;
                        foreach (var entry in server.HourBuckets.Values) rows += entry.Rows.Count;
                    }
                    finally
                    {
                        Monitor.Exit(server);
                    }
                }

                return (rows, state.MaxRows);
            }
            finally
            {
                Monitor.Exit(state);
            }
        }

        /// <summary>
        /// Drops the least recently used days of the store, whichever server holds them, until the kept partial rows are no more than
        /// <see cref="BucketStoreState.MaxRows"/>. Takes the state's lock and then each server's, the one order every caller uses, so
        /// call it with no server's lock held.
        /// </summary>
        internal static void EvictOverRows(BucketStoreState state)
        {
            lock (state)
            {
                var days = new List<(BucketServer Server, long Day, long Use, long Rows)>();
                long total = 0;
                foreach (var server in state.Servers.Values)
                {
                    lock (server)
                    {
                        foreach (var (day, use, rows) in server.DayStats())
                        {
                            days.Add((server, day, use, rows));
                            total += rows;
                        }
                    }
                }

                foreach (var victim in days.OrderBy(d => d.Use))
                {
                    if (total <= state.MaxRows) break;
                    long dropped;
                    lock (victim.Server) dropped = victim.Server.RemoveDay(victim.Day);
                    total -= dropped;
                    AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                        $"Plan regression buckets: evicted day {victim.Day} ({dropped} partial rows) over the store's cap of {state.MaxRows}, {total} kept"));
                }
            }
        }

        /// <summary>The store's generation now.</summary>
        internal static long GenerationOf(BucketStoreState state)
        {
            lock (state) return state.Generation;
        }

        /// <summary>True when the server has any bucket kept.</summary>
        internal static bool Has(DuckDbInitializer store, int serverId, string secondaries)
        {
            if (!s_byStore.TryGetValue(store, out var state)) return false;
            BucketServer? server;
            lock (state)
            {
                if (!state.Servers.TryGetValue((serverId, secondaries), out server)) return false;
            }

            lock (server) return server.Buckets.Count + server.HourBuckets.Count > 0;
        }

        /// <summary>Drops every kept bucket of the store.</summary>
        internal static void Clear(DuckDbInitializer store)
        {
            if (!s_byStore.TryGetValue(store, out var state)) return;
            lock (state) state.Servers.Clear();
            lock (state.Strings) state.Strings.Clear();
        }

        /// <summary>
        /// Drops the buckets of a server the app removed (every replica scope of it). A build still running for it ends on its own and
        /// writes into an entry nobody reads; a stop of the store still waits for it.
        /// </summary>
        internal static void DropServer(DuckDbInitializer store, int serverId)
        {
            if (!s_byStore.TryGetValue(store, out var state)) return;
            lock (state)
            {
                state.Dropped.RemoveAll(s => s.BuildTask.IsCompleted);
                foreach (var key in state.Servers.Keys.Where(k => k.Item1 == serverId).ToList())
                {
                    var server = state.Servers[key];
                    state.Servers.Remove(key);
                    if (!server.BuildTask.IsCompleted) state.Dropped.Add(server);
                }
            }
        }

        /// <summary>The store's one instance of <paramref name="value"/>: two partial rows with equal strings share it, whichever buckets they are in.</summary>
        internal static string? Intern(BucketStoreState state, string? value)
        {
            if (value is null) return null;
            lock (state.Strings)
            {
                if (state.Strings.TryGetValue(value, out var known)) return known;
                if (state.Strings.Count >= BucketStringPoolMax) state.Strings.Clear();
                state.Strings[value] = value;
                return value;
            }
        }

        /// <summary>Completes when every build of the store's servers that is in flight has ended, however it ended (at once when none runs).</summary>
        internal static Task BuildsEnded(DuckDbInitializer store)
        {
            if (!s_byStore.TryGetValue(store, out var state)) return Task.CompletedTask;
            lock (state) return EndedOf(state);
        }

        /* WhenAny over the combined task: a build that ended abandoned or faulted ends this wait without throwing it. */
        private static Task<Task> EndedOf(BucketStoreState state) => Task.WhenAny(Task.WhenAll(state.Servers.Values.Concat(state.Dropped).Select(s => s.BuildTask)));

        /// <summary>
        /// Cancels the store's builds and completes once each has ended. No build starts until <see cref="Resume"/>, so a reset sees none
        /// begin beside it; a closed store is never resumed.
        /// </summary>
        internal static async Task StopAsync(DuckDbInitializer store)
        {
            var ended = CancelAndEndedOf(store);
            await ended.ConfigureAwait(false);
        }

        /// <summary>The close's stop: the same cancel, and a wait of at most <paramref name="wait"/> since a close must not hang.</summary>
        internal static void StopForClose(DuckDbInitializer store, TimeSpan wait)
        {
            var ended = CancelAndEndedOf(store);
            ended.Wait(wait);
        }

        /* The cancel first: a build starts under the state's lock and sets its task there, so the wait that follows sees every build that started. */
        private static Task<Task> CancelAndEndedOf(DuckDbInitializer store)
        {
            var state = State(store);
            CancellationTokenSource stop;
            lock (state)
            {
                stop = state.Stop;
                state.Generation++;
            }

            stop.Cancel();
            lock (state) return EndedOf(state);
        }

        /// <summary>After a reset: the kept buckets are the old store's and go, and builds may start again. A store that was not stopped is left as it is.</summary>
        internal static void Resume(DuckDbInitializer store)
        {
            var state = State(store);
            lock (state)
            {
                if (!state.Stop.IsCancellationRequested) return;
                state.Generation++;
                state.Servers.Clear();
                state.Dropped.RemoveAll(s => s.BuildTask.IsCompleted);
                state.Stop = new CancellationTokenSource();
            }

            lock (state.Strings) state.Strings.Clear();
        }
    }

    /// <summary>The files the view <c>v_query_store_stats</c> reads from the archive, by name: the only files whose change can change a bucket.</summary>
    private static Dictionary<string, ArchiveFileStamp> ArchiveFilesOf(DuckDbInitializer store)
    {
        var files = new Dictionary<string, ArchiveFileStamp>(StringComparer.OrdinalIgnoreCase);
        foreach (var file in store.ArchiveParquetFiles("query_store_stats")) files[file.Name] = file;
        return files;
    }

    /// <summary>
    /// How the archive's files now differ from the ones the kept buckets were checked against: <c>Replaced</c> when a file left or
    /// changed (a retention purge, a compaction, a reset that rewrites files, so any bucket may differ), else the files that were only
    /// added, whose rows can touch only the buckets their first_execution_time range covers.
    /// </summary>
    private static (bool Replaced, List<ArchiveFileStamp> Added) ArchiveDiff(Dictionary<string, ArchiveFileStamp> kept, Dictionary<string, ArchiveFileStamp> now)
    {
        foreach (var (name, stamp) in kept)
        {
            if (!now.TryGetValue(name, out var current) || current != stamp) return (true, []);
        }

        return (false, now.Where(f => !kept.ContainsKey(f.Key)).Select(f => f.Value).ToList());
    }

    /// <summary>
    /// The first_execution_time range of the rows of the added files, one <c>read_parquet</c> over them (DuckDB answers MIN and MAX from the
    /// row-group statistics), or null when they hold no row with a first_execution_time. A row with none is in no bucket.
    /// </summary>
    private static async Task<(DateTime Min, DateTime Max)?> AddedFilesSpanAsync(DuckDBConnection connection, List<ArchiveFileStamp> added, CancellationToken token)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT min(first_execution_time), max(first_execution_time) FROM read_parquet({DuckDbInitializer.ParquetSourceSql(added.Select(f => f.Path).ToList())}, union_by_name=true)";
        using var reader = await cmd.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token) || reader.IsDBNull(0) || reader.IsDBNull(1)) return null;
        return (Convert.ToDateTime(reader.GetValue(0), CultureInfo.InvariantCulture), Convert.ToDateTime(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    private static string RangePredicate(List<(DateTime From, DateTime To)> ranges, SqlParams values) =>
        ranges.Count == 0
            ? "false"
            : string.Join(" OR ", ranges.Select(r => $"(first_execution_time >= {values.Add(r.From)} AND first_execution_time < {values.Add(r.To)})"));

    /// <summary>Time ranges of buckets (each an index and a width in hours), the adjacent ones joined.</summary>
    private static List<(DateTime From, DateTime To)> RangesOf(IEnumerable<(long Index, int Width)> buckets)
    {
        var ranges = new List<(DateTime From, DateTime To)>();
        foreach (var (index, width) in buckets.OrderBy(x => BucketStart(x.Index, x.Width)))
        {
            var from = BucketStart(index, width);
            var to = BucketStart(index + 1, width);
            if (ranges.Count > 0 && ranges[^1].To == from) ranges[^1] = (ranges[^1].From, to);
            else ranges.Add((from, to));
        }

        return ranges;
    }

    /* The interval rows of a read into e2iv. With rawRowLimit the statement groups at most that many of the raw rows its filter selects:
       when the filter selects fewer, the limit takes them all and e2iv is the table the statement with no limit builds. */
    private static string IvSql(string rangePredicate, int hours, string windowFilter, long? rawRowLimit = null)
    {
        var rows = $@"v_query_store_stats
WHERE server_id = $1
AND   execution_type_desc = 'Regular'
AND   database_name IS NOT NULL
AND   query_id IS NOT NULL
AND   ({rangePredicate})
{windowFilter}
/*SEC*/";
        var source = rawRowLimit is { } limit ? $"(SELECT * FROM {rows}\nLIMIT {limit})" : rows;
        return $@"
CREATE OR REPLACE TEMP TABLE e2iv AS
SELECT database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
       CAST(floor(epoch(first_execution_time) / {3600 * hours}.0) AS BIGINT) AS b,
       max({QueryStoreIntervalNewestSql.NewestIntervalRowSql}) AS w,
       min(last_execution_time) AS min_let,
       count(last_execution_time) < count(*) AS has_null_let,
       count(*) AS raw_rows
FROM {source}
GROUP BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time";
    }

    private const string PartialSelectSql = @"
SELECT b, database_name, query_id, replica_role, w.query_hash, plan_id, w.query_plan_hash,
       SUM(w.execution_count)::BIGINT, SUM(w.avg_cpu_time_us * w.execution_count)::DOUBLE, SUM(w.avg_duration_us * w.execution_count)::DOUBLE,
       MAX(w.last_execution_time), bool_or(w.is_forced_plan), MAX(w.force_failure_count)::BIGINT, MAX(w.collection_id)::BIGINT,
       COUNT(w.avg_rowcount)::BIGINT, COUNT(*)::BIGINT, SUM(w.avg_rowcount * w.execution_count)::DOUBLE
FROM e2iv
GROUP BY b, database_name, query_id, replica_role, w.query_hash, plan_id, w.query_plan_hash";

    private const string BoundsSelectSql = @"
SELECT b, count(*)::BIGINT, sum(raw_rows)::BIGINT, min(min_let), bool_or(has_null_let), max(w.collection_time)
FROM e2iv
GROUP BY b";

    private static readonly string s_mergedSql = BuildMergedSql();

    private static string BuildMergedSql()
    {
        var text = BuildPlanRegressionCostSql(pair: true, overlapPass: false);
        var start = text.IndexOf("WITH multi_plan AS", StringComparison.Ordinal);
        var end = Regex.Match(text, @"(?m)^moving AS\s*\(").Index;
        /* #11408: the partials keep the statement hash in their grain, and the pick is taken here, over all of a key's rows after the merge. */
        const string merge = @"WITH plan_agg AS
(
    SELECT database_name, query_id, plan_id, replica_role, win, query_plan_hash,
           CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
           SUM(execs) AS execs,
           SUM(cpu_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0) AS cpu_per_exec,
           SUM(dur_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0) AS dur_per_exec,
           MAX(last_exec) AS last_exec,
           bool_or(forced) AS is_forced_plan,
           MAX(fail) AS force_failure_count,
           MAX(text_id) AS text_collection_id,
           CASE WHEN SUM(rc_count) < SUM(n) THEN NULL
                ELSE SUM(rc_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0)
           END AS rows_per_exec
    FROM e2p
    GROUP BY win, database_name, query_id, plan_id, replica_role, query_plan_hash
),
";
        return text[..start] + merge + text[end..];
    }

    private static string SecondariesOf(AnalysisContext context) =>
        context.SecondaryReplicaDatabases is { Count: > 0 } set ? string.Join('\u001f', set.OrderBy(d => d, StringComparer.Ordinal)) : "";

    /// <summary>One partial row of a reader. With a <paramref name="pool"/> the row's strings are the store's shared instances, as a kept row's are.</summary>
    private static BucketPartial ReadPartial(System.Data.Common.DbDataReader r, BucketStoreState? pool = null)
    {
        static long? L(System.Data.Common.DbDataReader x, int i) => x.IsDBNull(i) ? null : Convert.ToInt64(x.GetValue(i), CultureInfo.InvariantCulture);
        static double? D(System.Data.Common.DbDataReader x, int i) => x.IsDBNull(i) ? null : Convert.ToDouble(x.GetValue(i), CultureInfo.InvariantCulture);
        string? S(System.Data.Common.DbDataReader x, int i)
        {
            if (x.IsDBNull(i)) return null;
            var text = x.GetString(i);
            return pool is null ? text : BucketCache.Intern(pool, text);
        }

        return new BucketPartial(
            S(r, 1)!, Convert.ToInt64(r.GetValue(2), CultureInfo.InvariantCulture), S(r, 3), S(r, 4), L(r, 5), S(r, 6),
            L(r, 7), D(r, 8), D(r, 9), r.IsDBNull(10) ? null : Convert.ToDateTime(r.GetValue(10), CultureInfo.InvariantCulture), r.IsDBNull(11) ? null : Convert.ToBoolean(r.GetValue(11)),
            L(r, 12), L(r, 13), L(r, 14) ?? 0, L(r, 15) ?? 0, D(r, 16));
    }

    private static void AppendS(IDuckDBAppenderRow row, string? v) { if (v is null) row.AppendNullValue(); else row.AppendValue(v); }
    private static void AppendL(IDuckDBAppenderRow row, long? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }
    private static void AppendD(IDuckDBAppenderRow row, double? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }
    private static void AppendT(IDuckDBAppenderRow row, DateTime? v) { if (v is { } x) row.AppendValue(DateTime.SpecifyKind(x, DateTimeKind.Unspecified)); else row.AppendNullValue(); }
    private static void AppendB(IDuckDBAppenderRow row, bool? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }

    private static void AppendPartial(IDuckDBAppenderRow row, int win, BucketPartial p)
    {
        row.AppendValue(win);
        row.AppendValue(p.Db);
        row.AppendValue(p.QueryId);
        AppendS(row, p.Role);
        AppendS(row, p.QueryHash);
        AppendL(row, p.PlanId);
        AppendS(row, p.PlanHash);
        AppendL(row, p.Execs);
        AppendD(row, p.CpuNum);
        AppendD(row, p.DurNum);
        AppendT(row, p.LastExec);
        AppendB(row, p.Forced);
        AppendL(row, p.Fail);
        AppendL(row, p.TextId);
        row.AppendValue(p.RcCount);
        row.AppendValue(p.N);
        AppendD(row, p.RcNum);
        row.EndRow();
    }

    /// <summary>
    /// The days of the scan whose buckets are kept per hour: the day each window's start cuts and the day each window's end falls in,
    /// so each cut leaves at most one hour to read. A day bucket of the end day is never closed for a window that ends inside it (its
    /// latest collection runs past the window's end), so kept as a day the whole day up to the end is edge: about a full day's raw rows
    /// for a compare late in the UTC day, past the edge count's cap (#9994). A window that ends exactly at the start of a day has no end
    /// day to keep: the day holds only rows collected at the end instant itself, so the cut leaves nothing to read per hour. A kept day
    /// is never also a day bucket.
    /// </summary>
    private static HashSet<long> HourKeptDays(PlanRegressionCostWindow[] windows)
    {
        var set = new HashSet<long>();
        foreach (var w in windows)
        {
            set.Add(BucketOf(w.ScanStart, BucketHours));
            var endDay = BucketOf(w.ScanEnd, BucketHours);
            if (BucketStart(endDay, BucketHours) < w.ScanEnd) set.Add(endDay);
        }
        return set;
    }

    /// <summary>
    /// The day after each window's start day, which a build also keeps per hour: the compare of a day on cuts its windows there, so the
    /// cut leaves hours to read and not a day. The day is kept as its hours only, never also as a day bucket.
    /// </summary>
    private static HashSet<long> LookaheadStartDays(PlanRegressionCostWindow[] windows)
    {
        var set = new HashSet<long>();
        foreach (var w in windows) set.Add(BucketOf(w.ScanStart, BucketHours) + 1);
        return set;
    }

    /// <summary>
    /// The kept partial rows of one window merged by the statement's plan_agg key, so the final read's merge sees one row a key and not
    /// one a key a bucket. Every aggregate is associative (sums, maxima, any-true), so the statement's plan_agg step over the merged
    /// rows gives the rows it gives over the kept ones.
    /// </summary>
    private static List<BucketPartial> MergePartials(List<BucketPartial> rows)
    {
        var map = new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(Math.Max(16, rows.Count / 8));
        MergeInto(map, rows);
        return map.Values.ToList();
    }

    /// <summary>Folds partial rows into <paramref name="map"/> by the plan_agg key; the aggregates are associative, so any grouping of the rows folds to the same row.</summary>
    private static void MergeInto(Dictionary<(string, long, string?, long?, string?, string?), BucketPartial> map, List<BucketPartial> rows)
    {
        static long? SumL(long? a, long? b) => a is null ? b : b is null ? a : a + b;
        static double? SumD(double? a, double? b) => a is null ? b : b is null ? a : a + b;
        static long? MaxL(long? a, long? b) => a is null ? b : b is null ? a : Math.Max(a.Value, b.Value);
        static DateTime? MaxT(DateTime? a, DateTime? b) => a is null ? b : b is null ? a : (a.Value >= b.Value ? a : b);
        static bool? Or(bool? a, bool? b) => a is null ? b : b is null ? a : (a.Value || b.Value);

        foreach (var p in rows)
        {
            var key = (p.Db, p.QueryId, p.QueryHash, p.PlanId, p.Role, p.PlanHash);
            if (!map.TryGetValue(key, out var a))
            {
                map[key] = p;
                continue;
            }

            map[key] = new BucketPartial(
                p.Db, p.QueryId, p.Role, p.QueryHash, p.PlanId, p.PlanHash,
                SumL(a.Execs, p.Execs), SumD(a.CpuNum, p.CpuNum), SumD(a.DurNum, p.DurNum), MaxT(a.LastExec, p.LastExec), Or(a.Forced, p.Forced),
                MaxL(a.Fail, p.Fail), MaxL(a.TextId, p.TextId), a.RcCount + p.RcCount, a.N + p.N, SumD(a.RcNum, p.RcNum));
        }
    }

    /// <summary>
    /// The hours of a day that the hold budget split, folded into one partial row per key as each hold lands, so only the day's own keys
    /// are held until its 24th hour is in and the day is kept as one day bucket (#9994).
    /// </summary>
    private sealed class PendingDay
    {
        internal readonly Dictionary<(string, long, string?, long?, string?, string?), BucketPartial> Rows = new();
        internal readonly HashSet<long> Hours = [];
        internal long Intervals;
        internal DateTime? MinLet;
        internal bool HasNullLet;
        internal DateTime? MaxCt;
        internal long HotCount;
        internal long HotMaxId;

        internal void Fold(long hour, BucketEntry e)
        {
            if (!Hours.Add(hour)) return;
            Intervals += e.Intervals;
            if (e.MinLet is { } m && (MinLet is null || m < MinLet)) MinLet = m;
            HasNullLet |= e.HasNullLet;
            if (e.MaxCt is { } c && (MaxCt is null || c > MaxCt)) MaxCt = c;
            HotCount += e.HotCount;
            if (e.HotMaxId > HotMaxId) HotMaxId = e.HotMaxId;
            MergeInto(Rows, e.Rows);
        }
    }

    /// <summary>
    /// A copy of a context for a build that outlives the call that asked for it: the same server, replica scope and window, shifted back
    /// by <paramref name="shift"/>, and the build's own token in place of the call's.
    /// </summary>
    private static AnalysisContext BuildContextOf(AnalysisContext source, TimeSpan shift, CancellationToken token) => new()
    {
        ServerId = source.ServerId,
        ServerName = source.ServerName,
        TimeRangeStart = source.TimeRangeStart - shift,
        TimeRangeEnd = source.TimeRangeEnd - shift,
        SeparatelyMonitoredDatabases = source.SeparatelyMonitoredDatabases,
        SecondaryReplicaDatabases = source.SecondaryReplicaDatabases,
        WindowEndsAtClock = source.WindowEndsAtClock && shift == TimeSpan.Zero,
        ServerUtcOffset = source.ServerUtcOffset,
        CancellationToken = token,
    };

    /// <summary>
    /// The scheduled pass keeps the server's buckets current for the compare, after its own reads have ended without a fault or a cancel:
    /// the buckets of the compare of this window against the same window a day before. Only a context the scheduler marked
    /// <see cref="AnalysisContext.ScheduledPass"/> starts one, so the windows of a compare or an on-demand read start none. A failure is
    /// logged and never reaches the pass.
    /// </summary>
    internal void StartPlanRegressionBucketBuildAfterPass(AnalysisContext context)
    {
        if (!context.ScheduledPass || context.AsOfUtc is not null || context.InteractiveRead || context.CancellationToken.IsCancellationRequested) return;
        if (StartBucketBuild(context, TimeSpan.FromHours(24), context, TimeSpan.Zero))
        {
            AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                $"Plan regression bucket build started after the scheduled pass for server {context.ServerId}"));
        }
    }

    /// <summary>
    /// A compare that found nothing kept answered through the keyed read; the buckets of its two windows are built after the answer
    /// has returned, so the next compare finds them. The build takes the compare gate for one hold at a time.
    /// </summary>
    internal void StartPlanRegressionBucketBuildAfterAnswer(AnalysisContext first, AnalysisContext second) =>
        _ = StartBucketBuild(first, TimeSpan.Zero, second, TimeSpan.Zero);

    /// <summary>
    /// Runs one build on a thread of its own, one at a time for a server: a request that arrives while a build runs is dropped, and the
    /// build in flight is the one that keeps the buckets current. The run never reaches its caller: a failure is logged. The build runs
    /// under a token that the host's stopping token and the store's stop (a reset or a close) both cancel, and none starts once the store
    /// is stopping. The build's task is set under the state's lock, so a stop that follows its cancel finds every build that started.
    /// </summary>
    private bool StartBucketBuild(AnalysisContext firstSource, TimeSpan firstShift, AnalysisContext secondSource, TimeSpan secondShift)
    {
        var state = BucketCache.State(_duckDb);
        lock (state)
        {
            if (!state.BuildsStart || state.Stop.IsCancellationRequested) return false;
            /* The server is resolved (or created) under the same lock that checks the stop and sets the build's task, so a reset or a
               removal either comes before it, and no build starts, or after it, and the stop finds the task. */
            var server = BucketCache.Server(_duckDb, firstSource.ServerId, SecondariesOf(firstSource));
            if (Interlocked.CompareExchange(ref server.Building, 1, 0) != 0) return false;
            var link = CancellationTokenSource.CreateLinkedTokenSource(state.Stop.Token, firstSource.ShutdownToken);
            var first = BuildContextOf(firstSource, firstShift, link.Token);
            var second = BuildContextOf(secondSource, secondShift, link.Token);
            server.BuildTask = Task.Run(async () =>
            {
                try
                {
                    await BuildPlanRegressionBucketsAsync(first, second);
                }
                catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, first.CancellationToken))
                {
                    /* A build has no answer to put a caveat on: record: false logs the failure with its exception, and the buckets built so
                       far stay kept. A failure that follows a stop is the stop's, and an abandonment (the stop's own cancel) is no failure. */
                    if (!first.CancellationToken.IsCancellationRequested) ReportCollectionFailure(ex, first, "PlanRegressionBucketBuild", record: false);
                }
                finally
                {
                    Volatile.Write(ref server.Building, 0);
                    link.Dispose();
                }
            });
            return true;
        }
    }

    /// <summary>True when the store keeps a bucket for the context's server (the compare then reads through the buckets).</summary>
    internal bool PlanRegressionBucketsKept(AnalysisContext context) => BucketCache.Has(_duckDb, context.ServerId, SecondariesOf(context));

    /// <summary>
    /// Builds (and refreshes) the buckets of the two windows, one bucket group per hold, and the day after the scan's last day when it
    /// holds rows, so the compare of a day on finds its end day kept. Nothing is read for an answer.
    /// </summary>
    internal async Task BuildPlanRegressionBucketsAsync(AnalysisContext first, AnalysisContext second)
    {
        var firstScan = await ResolvePlanRegressionCostWindowAsync(first);
        var secondScan = await ResolvePlanRegressionCostWindowAsync(second);
        var both = new PlanRegressionCostWindow(
            firstScan.ScanStart < secondScan.ScanStart ? firstScan.ScanStart : secondScan.ScanStart,
            firstScan.ScanEnd > secondScan.ScanEnd ? firstScan.ScanEnd : secondScan.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync(first.CancellationToken, new ArchiveWindow("query_store_stats", "last_execution_time", both.ScanStart, PruneFiles: true));
        await ReadPlanRegressionPairByBucketsAsync(first, plan, both, firstScan, secondScan, buildOnly: true);
    }

    /// <summary>
    /// The cost statement's rows for two windows of one server, from the per-bucket partial sums kept in memory and a filtered read of
    /// what no closed bucket holds. Returns the rows as <see cref="ReadRankedPlanRegressionPairAsync"/> does. With
    /// <paramref name="buildOnly"/> it builds the missing buckets and reads nothing for an answer.
    /// </summary>
    internal async Task<(List<WindowedPlanRegression> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionPairByBucketsAsync(
        AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, PlanRegressionCostWindow firstScan, PlanRegressionCostWindow secondScan,
        bool buildOnly = false)
    {
        var duckDb = _duckDb;
        const int hours = BucketHours;
        var token = context.CancellationToken;
        var time = default(PlanRegressionStatementTime);
        /* The server and the store's generation are read together: a reset that comes after replaces the files under the kept buckets, and
           every hold checks the generation at its top. */
        var (server, generation) = BucketCache.ServerAtGeneration(duckDb, context.ServerId, SecondariesOf(context));
        var strings = BucketCache.State(duckDb);
        var abandoned = false;
        var compareHolds = 0;
        var windows = new[] { firstScan, secondScan };
        var bLo = BucketOf(both.ScanStart, hours) + 1;
        var bHi = BucketOf(both.ScanEnd, hours);
        var hourKept = HourKeptDays(windows);
        var lookahead = buildOnly ? LookaheadStartDays(windows) : [];
        var bBuildHi = buildOnly ? bHi + 1 : bHi;
        long holdStartedAt = 0;
        var holdRows = new List<(long Rows, TimeSpan Held)>();
        var fitRows = new List<(long Rows, TimeSpan Held)>();
        var wait = TimeSpan.Zero;
        var statement = TimeSpan.Zero;
        var longest = TimeSpan.Zero;
        var buildGate = buildOnly ? s_pairReadGates.GetValue(duckDb, static _ => new SemaphoreSlim(1, 1)) : null;
        /* Why a compare left the bucket path: logged once when the read ends, so a fallback to the keyed read is never silent. */
        var leftReason = "";

        /* One hold of the store's read lock and one connection. The body returns the rows it read, for the sizing. A build takes the
           compare gate for the hold only, so a compare that arrives waits for one hold at most. The hold owns its connection, and all
           its statements run in one read transaction on it: the Query Store backfill writes the hot table under the read lock, so
           without it a write could commit between two statements of the hold and leave them describing two states of the table. A hold
           that finds the store's generation changed since the read began (a reset or a restore replaced the files) runs no body and
           sets abandoned: the caller answers through the keyed read. */
        async Task<TimeSpan> HoldAsync(Func<DuckDBConnection, Task<long>> body)
        {
            if (buildOnly && BucketBuildBetweenHoldsForTests is { } between) await between(token);
            if (!buildOnly && BucketCompareBetweenHoldsForTests is { } compareBetween) await compareBetween(++compareHolds, token);
            /* A cancelled token (a stop of the store, the host's) starts no hold, and ends the wait for the gate and the lock. */
            token.ThrowIfCancellationRequested();
            if (buildGate is not null) await buildGate.WaitAsync(token);
            try
            {
                var waitFrom = Stopwatch.GetTimestamp();
                using var readLock = duckDb.AcquireReadLock(token);
                var heldFrom = Stopwatch.GetTimestamp();
                holdStartedAt = heldFrom;
                wait += Stopwatch.GetElapsedTime(waitFrom, heldFrom);
                if (BucketCache.GenerationOf(strings) != generation)
                {
                    if (leftReason.Length == 0) leftReason = "abandoned: the store's generation changed (a reset or a restore)";
                    abandoned = true;
                    return TimeSpan.Zero;
                }

                if (!buildOnly) InPlanRegressionComparePairHoldForTests?.Invoke();
                else InBucketBuildHoldForTests?.Invoke();
                using var connection = duckDb.CreateConnection();
                await connection.OpenAsync(token);
                var began = false;
                var committed = false;
                long rows;
                try
                {
                    using (var begin = connection.CreateCommand())
                    {
                        begin.CommandText = "BEGIN TRANSACTION";
                        await begin.ExecuteNonQueryAsync(token);
                    }

                    began = true;
                    rows = await body(connection);
                    using (var commit = connection.CreateCommand())
                    {
                        commit.CommandText = "COMMIT";
                        await commit.ExecuteNonQueryAsync(token);
                    }

                    committed = true;
                }
                finally
                {
                    /* A fault or a cancel ends the transaction by rolling it back, which no token interrupts. */
                    if (began && !committed)
                    {
                        using var rollback = connection.CreateCommand();
                        rollback.CommandText = "ROLLBACK";
                        rollback.ExecuteNonQuery();
                    }
                }

                BucketHoldEndingForTests?.Invoke();
                var held = Stopwatch.GetElapsedTime(heldFrom);
                statement += held;
                if (held > longest) longest = held;
                if (rows > 0) holdRows.Add((rows, held));
                return held;
            }
            finally
            {
                buildGate?.Release();
            }
        }

        async Task Exec(DuckDBConnection connection, string sql)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(token);
        }

        /* The command with the server as $1, the statement's own bound values after it ($2 on) and the secondary-replica scope's after those.
           readsFrom is the earliest last_execution_time any row of the statement has: only the edge read filters on it, so only it reads
           the archive files that can hold its window (#11617). The count and bucket reads select by first_execution_time, and a row's
           last_execution_time can be NULL, so they read the view. */
        (DuckDBCommand Cmd, string Sql) Prepare(DuckDBConnection connection, string sql, SqlParams values, DateTime? readsFrom = null)
        {
            var cmd = connection.CreateCommand();
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            foreach (var value in values.Values) cmd.Parameters.Add(new DuckDBParameter { Value = value });
            sql = SecondaryReplicaScope.Apply(sql, cmd, context, "PLAN_REGRESSION", "database_name", 2 + values.Values.Count);
            sql = plan.Apply(sql, readsFrom);
            cmd.CommandText = sql;
            return (cmd, sql);
        }

        var result = new List<WindowedPlanRegression>();
        var done = false;

        /* The kept entries the compare's closed pieces were taken from, with the dictionary and key each is kept under. Every hold after
           the one that took them checks them again before it reads or merges anything. */
        var takenPieces = new List<(Dictionary<long, BucketEntry> Target, long Key, int Width, BucketEntry Entry)>();

        /* What window wi takes from the kept buckets: the time ranges of its closed buckets and their partial rows, merged by the
           statement's plan_agg key. */
        (List<(DateTime From, DateTime To)> Ranges, List<BucketPartial> Rows) ClosedPiecesOf(int wi)
        {
            var w = windows[wi];
            var pieces = new List<(long Index, int Width)>();
            var rows = new List<BucketPartial>();
            lock (server)
            {
                for (var b = BucketOf(both.ScanStart, hours); b <= bHi; b++)
                {
                    if (server.Buckets.TryGetValue(b, out var dayEntry) && dayEntry.ClosedFor(w.ScanStart, w.ScanEnd))
                    {
                        pieces.Add((b, hours));
                        takenPieces.Add((server.Buckets, b, hours, dayEntry));
                        rows.AddRange(dayEntry.Rows);
                        server.Touch(dayEntry);
                        continue;
                    }

                    for (var h = b * hours; h < (b + 1) * hours; h++)
                    {
                        if (!server.HourBuckets.TryGetValue(h, out var hourEntry) || !hourEntry.ClosedFor(w.ScanStart, w.ScanEnd)) continue;
                        pieces.Add((h, 1));
                        takenPieces.Add((server.HourBuckets, h, 1, hourEntry));
                        rows.AddRange(hourEntry.Rows);
                        server.Touch(hourEntry);
                    }
                }
            }

            return (RangesOf(pieces), MergePartials(rows));
        }

        /* A kept server's measured cost of a hold and of an interval row; the statement's own price before any hold is measured. */
        double MicrosPerInterval() => server.FitMicrosPerInterval > 0 ? server.FitMicrosPerInterval : PlanRegressionStatementRowMicroseconds;
        double FixedMicros() => server.FitFixedMicros > 0 ? server.FitFixedMicros : PlanRegressionStatementFixedCost.TotalMicroseconds;

        var merged = new List<(int Win, BucketPartial Row)>();
        var closedRows = new List<BucketPartial>[2];
        var closedRanges = new List<(DateTime From, DateTime To)>[2];

        /* Each window's exact edge intervals and the raw rows they hold, from its bounded edge read. */
        var exactEdge = new long[2];
        var edgeRawRows = new long[2];

        /* True once a bounded edge read took more raw rows than its cap: that count is a floor, not an estimate, so its price says nothing
           of the rows the edge holds and the compare is answered through the keyed read. */
        var edgeCapped = false;

        /* Each window's edge intervals by the hour of their first_execution_time (null for the intervals with none), in hour order. */
        var edgeHours = new List<(long? Hour, long Intervals)>[2] { [], [] };

        /* The edge read of one window: everything its closed buckets do not hold, under the window's own filter. With a time range it
           reads only the intervals whose first_execution_time lies in the range (#11449): from is inclusive and to exclusive, a null
           from has no lower bound and takes the intervals with no first_execution_time, a null to has no upper bound. An interval is one
           group of the edge read (first_execution_time is in its key), so ranges that follow one another read every interval once and
           their partial rows merge by the plan_agg key to the one read's rows. With a cap it is the bounded read of the window's whole
           edge: it groups at most cap + 1 raw rows, and the intervals it grouped, by the hour of their first_execution_time, are the
           window's exact count in edgeHours and exactEdge. A read that took more raw rows than the cap sets edgeCapped and keeps none of
           its partial rows. */
        async Task<long> EdgeAsync(DuckDBConnection connection, int win, DateTime? from = null, DateTime? to = null, long? cap = null)
        {
            var edgeValues = new SqlParams();
            var closedPredicate = RangePredicate(closedRanges[win], edgeValues);
            var edgePredicate = closedRanges[win].Count == 0 ? "true" : $"(first_execution_time IS NULL OR NOT ({closedPredicate}))";
            if (from is not null || to is not null)
            {
                var low = from is { } f ? $"first_execution_time >= {edgeValues.Add(f)}" : "first_execution_time IS NULL";
                var high = to is { } t ? $"first_execution_time < {edgeValues.Add(t)}" : "";
                var range = from is null ? $"({low} OR {high})" : high.Length == 0 ? low : $"{low} AND {high}";
                edgePredicate = $"({edgePredicate}) AND ({range})";
            }

            var filter = $"AND last_execution_time >= {edgeValues.Add(windows[win].ScanStart)} AND collection_time <= {edgeValues.Add(windows[win].ScanEnd)}";
            BucketEdgeStatementForTests?.Invoke(win);
            var (edgeCmd, edgeSql) = Prepare(connection, IvSql(edgePredicate, hours, filter, cap + 1), edgeValues, windows[win].ScanStart);
            using (edgeCmd) { edgeCmd.CommandText = edgeSql; await edgeCmd.ExecuteNonQueryAsync(token); }
            long edgeIntervals;
            if (cap is { } rawCap)
            {
                /* The intervals of the read and the raw rows it grouped, by the hour of first_execution_time (null for the intervals with
                   none), in hour order: e2iv holds one row an interval, so these are the groups an edge count by interval and hour gives. */
                var perHour = new List<(long? Hour, long Intervals)>();
                long rowsRead = 0;
                using (var hourly = connection.CreateCommand())
                {
                    hourly.CommandText = @"SELECT CAST(floor(epoch(first_execution_time) / 3600.0) AS BIGINT) AS h, count(*)::BIGINT, sum(raw_rows)::BIGINT
FROM e2iv
GROUP BY h
ORDER BY h NULLS FIRST";
                    using var reader = await hourly.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token))
                    {
                        long? hour = reader.IsDBNull(0) ? null : Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                        perHour.Add((hour, Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture)));
                        rowsRead += Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
                    }
                }

                BucketCappedCountForTests?.Invoke(rowsRead, rawCap + 1);
                if (rowsRead > rawCap)
                {
                    edgeCapped = true;
                    await Exec(connection, "DROP TABLE IF EXISTS e2iv");
                    return 0L;
                }

                edgeHours[win] = perHour;
                exactEdge[win] = perHour.Sum(x => x.Intervals);
                edgeRawRows[win] = rowsRead;
                edgeIntervals = exactEdge[win];
            }
            else
            {
                using var count = connection.CreateCommand();
                count.CommandText = "SELECT count(*)::BIGINT FROM e2iv";
                edgeIntervals = Convert.ToInt64(await count.ExecuteScalarAsync(token), CultureInfo.InvariantCulture);
            }

            using (var part = connection.CreateCommand())
            {
                part.CommandText = PartialSelectSql;
                using var partReader = await part.ExecuteReaderAsync(token);
                while (await partReader.ReadAsync(token)) merged.Add((win, ReadPartial(partReader)));
            }

            await Exec(connection, "DROP TABLE IF EXISTS e2iv");
            return edgeIntervals;
        }

        /* The merge of the closed buckets' partials with the edge partials, through the statement's own later steps. */
        async Task<long> FinalAsync(DuckDBConnection connection, long edgeIntervalsSoFar)
        {
            for (var wi = 0; wi < 2; wi++)
            {
                foreach (var piece in closedRows[wi]) merged.Add((wi, piece));
            }

            await Exec(connection, @"CREATE OR REPLACE TEMP TABLE e2p (win INTEGER, database_name VARCHAR, query_id BIGINT, replica_role VARCHAR, query_hash VARCHAR, plan_id BIGINT,
    query_plan_hash VARCHAR, execs BIGINT, cpu_num DOUBLE, dur_num DOUBLE, last_exec TIMESTAMP, forced BOOLEAN, fail BIGINT, text_id BIGINT, rc_count BIGINT, n BIGINT, rc_num DOUBLE)");
            using (var appender = connection.CreateAppender("temp", "main", "e2p"))
            {
                foreach (var (winIndex, piece) in merged) AppendPartial(appender.CreateRow(), winIndex, piece);
            }

            using var finalCmd = connection.CreateCommand();
            finalCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            finalCmd.CommandText = plan.Apply(s_mergedSql);
            using var finalReader = await finalCmd.ExecuteReaderAsync(token);
            var windowColumn = finalReader.FieldCount - 1;
            while (await finalReader.ReadAsync(token)) result.Add(new WindowedPlanRegression(Convert.ToInt32(finalReader.GetValue(windowColumn), CultureInfo.InvariantCulture), ReadRankedRow(finalReader)));
            await Exec(connection, "DROP TABLE IF EXISTS e2p");
            done = true;
            return edgeIntervalsSoFar + merged.Count;
        }

        var exactCounted = false;
        double MergeRowsPriced() => closedRows[0].Count + closedRows[1].Count + BucketEdgePartialShare * (exactEdge[0] + exactEdge[1]);

        /* The longest hold the build and the final read aim for is the compare's own: the target the keyed read sizes its holds to. A final
           read priced past the limit that target allows (the keyed read's one-sample limit) takes more than one hold. */
        var holdTarget = PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget;
        double LimitMicros() => PlanRegressionOneSampleHoldCeiling(holdTarget).TotalMicroseconds;

        /* The raw rows the two bounded edge reads take between them before they stop (#11449): the compare's budget for the rows it reads,
           never fewer than the floor and never fewer than the final read's own limit in intervals. The cap of an edge does not depend on
           the measured time per interval alone, so an edge near the final read's limit is counted on every run and the final read splits
           it across holds by time range. The two windows share the one limit, so the hold that reads the edge reads at most this many raw
           rows, and it is the number of rows a count hold already reads before a read has measured one (BucketPreFitHoldBudgetRows). */
        long EdgeCountLimitRows() => Math.Max(BucketEdgeCountFloorRows,
            Math.Max((long)Math.Min(int.MaxValue, LimitMicros() / MicrosPerInterval()), BucketCompareBudgetFloorRowsForTests ?? BucketPreFitHoldBudgetRows));

        /* Both windows' bounded edge reads, in the hold that holds the kept buckets: each window's whole edge from at most the raw rows
           left of EdgeCountLimitRows() and one more, so the two read at most the limit between them. The count of a window is in exactEdge
           and edgeHours and its partial rows are in merged. A read past the rows left sets edgeCapped, and merged then keeps no partial row
           of either window. Returns the edge intervals read. */
        async Task<long> ReadEdgesAsync(DuckDBConnection connection)
        {
            var limit = EdgeCountLimitRows();
            long rowsSoFar = 0;
            long intervals = 0;
            for (var win = 0; win < 2; win++)
            {
                var cap = limit - rowsSoFar;
                intervals += await EdgeAsync(connection, win, cap: cap);
                if (edgeCapped)
                {
                    merged.Clear();
                    return 0L;
                }

                rowsSoFar += edgeRawRows[win];
            }

            return intervals;
        }

        /* The time ranges one window's edge read is split into, each priced at or under what one hold has room for beside the hold's fixed
           cost (#11449): the hours of the edge's intervals in order, the next hour joining the range while the range's intervals stay
           within that room. A range starts at the hour its first interval is in; the first has no lower bound (it takes the intervals
           with no first_execution_time) and the last no upper bound, so the ranges cover every interval once. An hour is one range at
           the least, as a bucket is a group at the least in a build: an hour priced past the room is read in a hold of its own. */
        List<(DateTime? From, DateTime? To, long Intervals)> EdgeRangesOf(int win)
        {
            var room = Math.Max(0, LimitMicros() - FixedMicros());
            var ranges = new List<(DateTime? From, DateTime? To, long Intervals)>();
            DateTime? from = null;
            long intervals = 0;
            foreach (var (hour, n) in edgeHours[win])
            {
                if (intervals > 0 && hour is { } h && (intervals + n) * MicrosPerInterval() > room)
                {
                    var start = BucketStart(h, 1);
                    ranges.Add((from, start, intervals));
                    from = start;
                    intervals = 0;
                }

                intervals += n;
            }

            ranges.Add((from, null, intervals));
            return ranges;
        }

        /* The raw rows one build hold reads, the budget a group of buckets is packed to: what the compare's hold target allows at the
           measured rate. The holds of this read measure it first (a fit over them, else the last hold), then the fit the server's last
           build measured, and before any is measured a fixed number of rows. */
        long BuildHoldBudgetRows()
        {
            long RowsOf(PlanRegressionHoldFit f) => Math.Max(1, (long)((holdTarget.TotalMicroseconds - f.FixedMicros) / f.MicrosPerRow));
            if (BucketBuildMicrosPerRowForTests is { } injected) return RowsOf(new PlanRegressionHoldFit(1.0, injected));
            if (PlanRegressionHoldFit.From(holdRows.Where(h => h.Rows > 0).ToList()) is { } measured && measured.MicrosPerRow > 0) return RowsOf(measured);
            if (holdRows.Count > 0)
            {
                var last = holdRows[^1];
                return Math.Max(1, (long)(last.Rows * (holdTarget.TotalSeconds / Math.Max(0.001, last.Held.TotalSeconds))));
            }

            lock (server)
            {
                if (server.BuildMicrosPerRow > 0) return RowsOf(new PlanRegressionHoldFit(server.BuildFixedMicros, server.BuildMicrosPerRow));
            }

            return BucketPreFitHoldBudgetRows;
        }

        /* The raw rows of one missing bucket from the counts of hold 1, when they are exact. */
        static long CountedRows(Dictionary<long, long> counts, long index, int width)
        {
            long sum = 0;
            for (var h = index * width; h < (index + 1) * width; h++) if (counts.TryGetValue(h, out var c)) sum += c;
            return sum;
        }

        /* Adds the hours of a day the server keeps no hour bucket for, and that the list lacks, to the list, in order. */
        void AddMissingHoursOfDay(long day, List<long> into)
        {
            lock (server)
            {
                for (var h = day * hours; h < (day + 1) * hours; h++)
                {
                    if (!server.HourBuckets.ContainsKey(h) && !into.Contains(h)) into.Add(h);
                }
            }

            into.Sort();
        }

        /* The packing rule of a build hold, the one a build and a compare's plan share: from nextIndex, the buckets of one width go into one
           group while the group's raw rows stay within the budget. A bucket is admitted to an empty group whatever it holds, so the build
           always moves: a day over the budget is handed to splitDay (it is built as its hours) and an hour over the budget on its own is
           read in a hold of its own. A day the cap does not keep is skipped. Returns the group, its rows and the index it stopped at. */
        async Task<(List<long> Take, long Taken, int Next)> PackHoldAsync(IReadOnlyList<long> missing, int width, int nextIndex, long budget,
            Func<long, int, Task<long>> rawOf, Action<long> splitDay, Func<bool> stopped)
        {
            var take = new List<long>();
            long taken = 0;
            while (nextIndex < missing.Count && !stopped())
            {
                var b = missing[nextIndex];
                bool oversize;
                lock (server) oversize = server.OversizeDays.Contains(width == hours ? b : BucketServer.DayOfHour(b));
                if (oversize)
                {
                    nextIndex++;
                    continue;
                }

                var rows = await rawOf(b, width);
                if (stopped()) break;
                if (width == hours && rows > budget)
                {
                    splitDay(b);
                    nextIndex++;
                    continue;
                }

                if (take.Count > 0 && taken + rows > budget) break;
                take.Add(b);
                taken += rows;
                nextIndex++;
            }

            return (take, taken, nextIndex);
        }

        /* The number of build holds the missing buckets pack into at a budget, by the packing rule a build uses and the exact counts of
           hold 1, with the days over the budget split into hours as the build splits them. It reads and changes nothing of the build's. */
        async Task<int> PlannedBuildHoldsAsync(List<long> days, List<long> hoursMissing, Dictionary<long, long> counts, long budget)
        {
            var plannedHours = new List<long>(hoursMissing);
            var holds = 0;
            foreach (var (missing, width) in new[] { (days, hours), (plannedHours, 1) })
            {
                var next = 0;
                while (next < missing.Count)
                {
                    var (take, _, after) = await PackHoldAsync(missing, width, next, budget, (i, w) => Task.FromResult(CountedRows(counts, i, w)),
                        day => AddMissingHoursOfDay(day, plannedHours), static () => false);
                    next = after;
                    if (take.Count > 0) holds++;
                }
            }

            return holds;
        }

        /* The raw rows each count hold of this read has read and the time it held (the per-bucket counts and the grouped counts): the fit
           of a count's own time per row, which is not a build's. */
        var countHolds = new List<(long Rows, TimeSpan Held)>();

        /* Notes one count hold's rows and time in the fit of the count holds; a test's price (#11442) replaces the time the hold measured. */
        void NoteCountHold(long rows, TimeSpan held) =>
            countHolds.Add((rows, BucketCountPriceForTests is { } price ? TimeSpan.FromMicroseconds(price.FixedMicros + rows * price.MicrosPerRow) : held));

        /* The raw rows a split day's grouped hour count reads before it stops (#11429): what the one-sample ceiling, the limit the edge
           count sizes to, allows at the time per row the count holds of this read have measured. A day's hours hold more than one build
           hold budget by definition, and a count's rows cost less than a build's, so the build's budget does not price the count. Before
           two count holds that read different row counts are known, the pre-fit budget. */
        long GroupedCountLimitRows()
        {
            if (BucketGroupedHourCountLimitRowsForTests is { } injected) return injected;
            if (PlanRegressionHoldFit.From(countHolds.Where(h => h.Rows > 0).ToList()) is { } fit && fit.MicrosPerRow > 0)
                return Math.Max(1, (long)Math.Min(int.MaxValue, (LimitMicros() - fit.FixedMicros) / fit.MicrosPerRow));
            return BucketPreFitHoldBudgetRows;
        }

        /* In the hold that holds the kept buckets: the closed pieces are taken, the edge is read once, bounded at its cap, which counts it
           exactly, and the final read is priced from the count and the time the hold has used. A read priced under the limit merges the
           edge it read in this hold; else the hold ends with the count, the edge it read is dropped, and the final read takes the fewest
           holds its price allows, each reading its own time range of the edge. */
        async Task<long> ExactDecideAsync(DuckDBConnection connection, bool recheck)
        {
            takenPieces.Clear();
            for (var wi = 0; wi < 2; wi++)
            {
                var closed = ClosedPiecesOf(wi);
                closedRanges[wi] = closed.Ranges;
                closedRows[wi] = closed.Rows;
            }

            /* A hold after hold 1 checks what it takes against its own snapshot; hold 1's own check ran in the same snapshot. */
            if (recheck && await TakenPiecesChangedAsync(connection))
            {
                if (leftReason.Length == 0) leftReason = "abandoned: a kept piece changed since hold 1";
                abandoned = true;
                return 0L;
            }

            var readFromMicros = Stopwatch.GetElapsedTime(holdStartedAt).TotalMicroseconds;
            var edgeIntervals = await ReadEdgesAsync(connection);
            if (edgeCapped)
            {
                if (leftReason.Length == 0) leftReason = "edge cap: an edge count stopped at its cap";
                abandoned = true;
                AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                    $"Plan regression bucket read for server {context.ServerId}: an edge count stopped at its cap, a floor and not an estimate, so the compare is answered through the keyed read"));
                return 0L;
            }

            exactCounted = true;
            lock (server) server.LastExactEdgeForTests = [exactEdge[0], exactEdge[1]];
            var exactTotal = exactEdge[0] + exactEdge[1];
            /* The time the hold has used is what it measured, or the time before the edge read and the edge priced at the measured time per
               interval when that is more: an edge priced past one hold's room is split across holds by time range (#11449) whatever the
               read itself took. */
            var usedMicros = Math.Max(Stopwatch.GetElapsedTime(holdStartedAt).TotalMicroseconds, readFromMicros + exactTotal * MicrosPerInterval());
            var priceMicros = usedMicros + MergeRowsPriced() * MicrosPerInterval() * BucketMergeRowShare;
            if (priceMicros > LimitMicros())
            {
                /* The packed final read reads the edge again by time range, so no partial row of this read is merged. */
                merged.Clear();
                AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                    $"Plan regression bucket read for server {context.ServerId}: the final read is priced at {priceMicros / 1000.0:0} ms from an exact edge count of {exactTotal} intervals, past {LimitMicros() / 1000.0:0} ms of the one-hold ceiling, so it takes more than one hold"));
                return 0L;
            }

            return await FinalAsync(connection, edgeIntervals);
        }

        /* The check hold 1 makes of the kept buckets, made again in the hold that merges them, inside its snapshot: the archive's files,
           and the hot stamps of every hour the taken pieces cover. A piece whose stamp differs, or that the archive check dropped, is
           removed from the kept buckets and the compare gives up its bucket answer (the keyed read answers it), so no piece that failed
           the check is merged. */
        async Task<bool> TakenPiecesChangedAsync(DuckDBConnection connection)
        {
            if (takenPieces.Count == 0) return false;
            await ValidateArchiveAsync(connection, ArchiveFilesOf(duckDb));
            var firstHour = takenPieces.Min(p => p.Key * p.Width);
            var lastHour = takenPieces.Max(p => (p.Key + 1) * p.Width - 1);
            var hot = await QueryStoreHotHours.ReadRangeAsync(connection, context.ServerId, firstHour, lastHour, token);
            var changed = false;
            lock (server)
            {
                foreach (var (target, key, width, entry) in takenPieces)
                {
                    long count = 0, max = 0;
                    for (var h = key * width; h < (key + 1) * width; h++)
                    {
                        if (!hot.TryGetValue(h, out var x)) continue;
                        count += x.Count;
                        if (x.MaxId > max) max = x.MaxId;
                    }

                    var kept = target.TryGetValue(key, out var current) && ReferenceEquals(current, entry);
                    if (kept && count == entry.HotCount && max == entry.HotMaxId) continue;
                    if (kept) target.Remove(key);
                    changed = true;
                }
            }

            return changed;
        }

        /* The final read of a split: each window's edge read as one item for each time range of EdgeRangesOf (one range when the whole
           edge is priced within one hold's room), and the merge, packed into holds by their priced time under the limit, so no edge past
           one hold's room is one hold (#11449). Each hold checks the pieces it merges against its own snapshot first. A read that packs
           into more holds than a compare takes (BucketCompareMaxHolds) is answered through the keyed read, as a build of that many holds is. */
        async Task RunPackedAsync()
        {
            var items = new List<(double Micros, Func<DuckDBConnection, Task<long>> Run)>();
            for (var wi = 0; wi < 2; wi++)
            {
                var win = wi;
                foreach (var (from, to, intervals) in EdgeRangesOf(win))
                {
                    var rangeFrom = from;
                    var rangeTo = to;
                    items.Add((intervals * MicrosPerInterval(), connection => EdgeAsync(connection, win, rangeFrom, rangeTo)));
                }
            }

            items.Add((MergeRowsPriced() * MicrosPerInterval() * BucketMergeRowShare, connection => FinalAsync(connection, 0)));
            var groups = new List<List<Func<DuckDBConnection, Task<long>>>>();
            var groupPrices = new List<double>();
            var current = new List<Func<DuckDBConnection, Task<long>>>();
            var sum = FixedMicros();
            foreach (var (micros, run) in items)
            {
                if (current.Count > 0 && sum + micros > LimitMicros())
                {
                    groups.Add(current);
                    groupPrices.Add(sum);
                    current = [];
                    sum = FixedMicros();
                }

                current.Add(run);
                sum += micros;
            }

            groups.Add(current);
            groupPrices.Add(sum);
            if (groups.Count > BucketCompareMaxHolds)
            {
                if (leftReason.Length == 0)
                    leftReason = string.Create(CultureInfo.InvariantCulture, $"hold count: the final read packs into {groups.Count} holds at {LimitMicros() / 1000.0:0} ms of the one-hold ceiling, past a compare's {BucketCompareMaxHolds}");
                abandoned = true;
                return;
            }

            foreach (var price in groupPrices) BucketPackedHoldPricedForTests?.Invoke(price, LimitMicros());
            foreach (var group in groups)
            {
                if (abandoned) return;
                await HoldAsync(async connection =>
                {
                    if (await TakenPiecesChangedAsync(connection))
                    {
                        if (leftReason.Length == 0) leftReason = "abandoned: a kept piece changed since hold 1";
                        abandoned = true;
                        return 0L;
                    }

                    long rows = 0;
                    foreach (var run in group) rows += await run(connection);
                    return rows;
                });
            }
        }

        /* The archive's files against the ones the kept buckets were checked against, in the hold that listed them. A file that left or
           changed drops every bucket. Files that were only added drop the day and hour buckets their first_execution_time range covers,
           and nothing is read for them when no bucket is kept. The kept files are then these. */
        async Task ValidateArchiveAsync(DuckDBConnection connection, Dictionary<string, ArchiveFileStamp> archiveFiles)
        {
            (bool Replaced, List<ArchiveFileStamp> Added) archiveDiff;
            bool anyKept;
            lock (server)
            {
                archiveDiff = ArchiveDiff(server.ArchiveFiles, archiveFiles);
                anyKept = server.Buckets.Count + server.HourBuckets.Count > 0;
            }

            (DateTime Min, DateTime Max)? addedSpan = null;
            if (!archiveDiff.Replaced && archiveDiff.Added.Count > 0 && anyKept) addedSpan = await AddedFilesSpanAsync(connection, archiveDiff.Added, token);

            lock (server)
            {
                if (archiveDiff.Replaced)
                {
                    server.ClearBuckets();
                }
                else if (addedSpan is { } span)
                {
                    var firstDay = BucketOf(span.Min, hours);
                    var lastDay = BucketOf(span.Max, hours);
                    foreach (var day in server.Buckets.Keys.Where(k => k >= firstDay && k <= lastDay).ToList()) server.Buckets.Remove(day);
                    var spanFirstHour = HourOf(span.Min);
                    var spanLastHour = HourOf(span.Max);
                    foreach (var hour in server.HourBuckets.Keys.Where(k => k >= spanFirstHour && k <= spanLastHour).ToList()) server.HourBuckets.Remove(hour);
                }

                server.ArchiveFiles = archiveFiles;
            }
        }

        /* Hold 1: the archive and hot signatures, the buckets they invalidate, and the narrow count of the buckets to build. Both
           signatures are read inside the hold, under the store's read lock, so they describe the store as the hold's reads see it. */
        var rawCounts = new Dictionary<long, long>();
        List<long> missingDays = [];
        List<long> missingHours = [];
        var buildTooLarge = false;
        var oversizeInScan = false;
        List<long> oversizeScanDays = [];
        var countsComplete = true;
        /* The days and hours this read can take or build: the scan's days, and the days a build keeps per hour. Hold 1 checks the hot
           stamps of the kept buckets in this range only, so it never scans every hot hour of the server. */
        var scanFirstDay = BucketOf(both.ScanStart, hours);
        var scanLastDay = Math.Max(bBuildHi, hourKept.Union(lookahead).DefaultIfEmpty(bBuildHi).Max());
        var scanFirstHour = scanFirstDay * hours;
        var scanLastHour = (scanLastDay + 1) * hours - 1;
        await HoldAsync(async connection =>
        {
            var archiveFiles = ArchiveFilesOf(duckDb);
            var hotHours = await QueryStoreHotHours.ReadRangeAsync(connection, context.ServerId, scanFirstHour, scanLastHour, token);

            (long Count, long MaxId) HotOfDay(long b)
            {
                long count = 0, max = 0;
                for (var h = b * hours; h < (b + 1) * hours; h++)
                {
                    if (!hotHours.TryGetValue(h, out var x)) continue;
                    count += x.Count;
                    if (x.MaxId > max) max = x.MaxId;
                }

                return (count, max);
            }

            await ValidateArchiveAsync(connection, archiveFiles);

            lock (server)
            {
                foreach (var (b, entry) in server.Buckets.ToList())
                {
                    if (b < scanFirstDay || b > scanLastDay) continue;
                    var now = HotOfDay(b);
                    if (now.Count != entry.HotCount || now.MaxId != entry.HotMaxId) server.Buckets.Remove(b);
                }

                foreach (var (h, entry) in server.HourBuckets.ToList())
                {
                    if (h < scanFirstHour || h > scanLastHour) continue;
                    var now = hotHours.TryGetValue(h, out var x) ? x : (0, 0);
                    if (now.Item1 != entry.HotCount || now.Item2 != entry.HotMaxId) server.HourBuckets.Remove(h);
                }

                /* A day that passed the row cap on its own is not kept, so it is neither missing nor built; one that fell before the scan is forgotten. */
                server.OversizeDays.RemoveWhere(d => d < scanFirstDay);
                oversizeInScan = server.OversizeDays.Any(d => d <= bHi);
                oversizeScanDays = server.OversizeDays.Where(d => d <= bHi).OrderBy(d => d).ToList();

                bool DayCovered(long b)
                {
                    if (server.Buckets.ContainsKey(b)) return true;
                    for (var h = b * hours; h < (b + 1) * hours; h++) if (!server.HourBuckets.ContainsKey(h)) return false;
                    return true;
                }

                /* A lookahead day is built as its hours and never also as a day: the read takes a whole day from its hours when it has no
                   day bucket. A lookahead day a compare kept as a day bucket keeps no hours beside it. */
                for (var b = bLo; b <= bBuildHi; b++)
                {
                    if (!hourKept.Contains(b) && !lookahead.Contains(b) && !server.OversizeDays.Contains(b) && !DayCovered(b)) missingDays.Add(b);
                }

                var firstHour = HourOf(both.ScanStart) + 1;
                foreach (var d in hourKept.Union(lookahead).OrderBy(x => x))
                {
                    if (server.OversizeDays.Contains(d) || (!hourKept.Contains(d) && server.Buckets.ContainsKey(d))) continue;
                    for (var h = d * hours; h < (d + 1) * hours; h++)
                    {
                        if (h >= firstHour && BucketStart(h + 1, 1) <= both.ScanEnd && !server.HourBuckets.ContainsKey(h)) missingHours.Add(h);
                    }
                }
            }

            /* A compare whose scan holds a day the cap does not keep answers through the keyed read, and the build that follows skips the day. */
            if (!buildOnly && oversizeInScan)
            {
                if (leftReason.Length == 0) leftReason = $"oversizeInScan: a day of the scan ({string.Join(",", oversizeScanDays)}) passed the store's row cap of {strings.MaxRows} on its own and is not kept";
                buildTooLarge = true;
                return 0L;
            }

            if (missingDays.Count == 0 && missingHours.Count == 0)
            {
                if (buildOnly) return 0L;
                /* Everything is kept: the exact count of the edge prices the final read, one hold or several. */
                return await ExactDecideAsync(connection, recheck: false);
            }

            /* The count of the missing buckets' raw rows stops once it has read more than the budget the read decides on: the rows it reads
               are grouped by hour, and a count past that budget is not exact (the buckets are then counted one at a time by the build).
               A build decides on the measured build budget, the rows one build hold reads. A compare decides on the larger of that budget
               and the pre-fit hold budget, so a budget measured low (one slow hold) does not send a compare of a few rows to the keyed read;
               the buckets of a compare that passes the measured budget but not that floor are packed to the measured budget, so each hold
               it builds keeps its target, and a compare builds in at most BucketCompareMaxHolds holds. */
            var countValues = new SqlParams();
            var missingRanges = RangesOf(missingDays.Select(d => (d, hours)).Concat(missingHours.Select(h => (h, 1))));
            var budget = BuildHoldBudgetRows();
            var decideBudget = buildOnly ? budget : Math.Max(budget, BucketCompareBudgetFloorRowsForTests ?? BucketPreFitHoldBudgetRows);
            var (cmd2, sql2) = Prepare(connection, $@"SELECT b, count(*)::BIGINT FROM (
SELECT CAST(floor(epoch(first_execution_time) / 3600.0) AS BIGINT) AS b
FROM v_query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND database_name IS NOT NULL AND query_id IS NOT NULL AND ({RangePredicate(missingRanges, countValues)})
/*SEC*/
LIMIT {decideBudget + 1})
GROUP BY b", countValues);
            using (cmd2)
            using (var reader = await cmd2.ExecuteReaderAsync(token))
            {
                while (await reader.ReadAsync(token)) rawCounts[Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture)] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            }

            var rowsRead = rawCounts.Values.Sum();
            BucketCappedCountForTests?.Invoke(rowsRead, decideBudget + 1);

            /* A compare builds under its gate only the missing buckets that fit the decide budget (the larger of one build hold's rows and
               the pre-fit hold budget), in as many holds as the measured build budget packs them into and at most BucketCompareMaxHolds:
               missing buckets that take more rows or more holds answer this compare through the keyed read, and the build that follows it
               takes the rest in holds of their own. The count stops at its limit, so a count past the budget is a floor and the reason
               says "more than". */
            var overBudget = rowsRead > decideBudget;
            if (!buildOnly && overBudget && leftReason.Length == 0)
                leftReason = string.Create(CultureInfo.InvariantCulture, $"hold budget: the missing buckets hold more than {decideBudget} raw rows (the count stops at its limit), past one build hold's budget of {budget} (floor {BucketCompareBudgetFloorRowsForTests ?? BucketPreFitHoldBudgetRows})");
            buildTooLarge = !buildOnly && overBudget;
            countsComplete = !overBudget;

            /* The count is complete, so the holds the build will take are known: the same packing the build runs, over the same counts. */
            if (!buildOnly && countsComplete)
            {
                var plannedHolds = await PlannedBuildHoldsAsync(missingDays, missingHours, rawCounts, budget);
                if (plannedHolds > BucketCompareMaxHolds)
                {
                    if (leftReason.Length == 0)
                        leftReason = string.Create(CultureInfo.InvariantCulture, $"hold count: the missing buckets pack into {plannedHolds} build holds at one build hold's budget of {budget} raw rows, past a compare's {BucketCompareMaxHolds}");
                    buildTooLarge = true;
                }
            }

            return 0L;
        });

        /* The answer is the keyed read's when the missing buckets are more than a compare decides to build (the larger of one build hold's
           rows and the pre-fit hold budget), when they pack into more than BucketCompareMaxHolds build holds, when an edge count stopped at its
           cap, when a hold found a kept piece changed, and when the store's files were replaced between holds. The caller then starts the
           build that keeps the buckets for the next compare. */
        (List<WindowedPlanRegression> Rows, PlanRegressionStatementTime Time) KeyedReadInstead()
        {
            result.Clear();
            time.Wait = wait;
            time.Statement = statement;
            time.Held = longest;
            time.BuildTooLarge = true;
            time.BucketLeftReason = leftReason.Length > 0 ? leftReason : "a hold ended the read";
            AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                $"Plan regression bucket read for server {context.ServerId}: answered through the keyed read, not the buckets: {time.BucketLeftReason}"));
            return (result, time);
        }

        if (buildTooLarge || (abandoned && !buildOnly)) return KeyedReadInstead();
        if (abandoned) return (result, time);

        var lazyCounts = new Dictionary<(int Width, long Index), long>();

        /* The days a build split into hours for the hold budget (not the hour-kept and lookahead days, which stay per hour), and the hours of
           those days that are in so far. A split day is merged into one day bucket when its last hour lands. */
        var splitDays = new HashSet<long>();
        var pendingDays = new Dictionary<long, PendingDay>();

        /* The split days whose 24 hour counts came from one grouped count, and the split days that count was tried for. */
        var groupedDays = new HashSet<long>();
        var groupedTried = new HashSet<long>();

        /* The most raw rows a grouped hour count of this read read before it stopped at its limit. When counts are dear the count holds'
           fit sizes the limit under the rows of a split day, and a limit at or under a read that already stopped would stop again, so
           without this every split day spends one hold on a count it cannot use (#11429): such a day is counted hour by hour. */
        long groupedStoppedRead = 0;

        /* The hour counts of a split day in one hold: one statement over the day's range, grouped by hour, stopping once it has read
           more than GroupedCountLimitRows() raw rows, so no count reads without a limit. An hour with no row counts 0. A count that stops
           at its limit is not used: it returns false and the day's hours are counted one at a time. */
        async Task<bool> CountSplitDayHoursAsync(long day)
        {
            var limit = GroupedCountLimitRows() + 1;
            var perHour = new Dictionary<long, long>();
            var held = await HoldAsync(async connection =>
            {
                var values = new SqlParams();
                var (cmd, sql) = Prepare(connection, $@"SELECT b, count(*)::BIGINT FROM (
SELECT CAST(floor(epoch(first_execution_time) / 3600.0) AS BIGINT) AS b
FROM v_query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND database_name IS NOT NULL AND query_id IS NOT NULL AND ({RangePredicate(RangesOf([(day, hours)]), values)})
/*SEC*/
LIMIT {limit})
GROUP BY b", values);
                using (cmd)
                {
                    cmd.CommandText = sql;
                    using var reader = await cmd.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token)) perHour[Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture)] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                }

                /* A count's rows are no build's rows: none goes into the fit of the build's time per row. */
                return 0L;
            });
            if (abandoned) return false;
            var read = perHour.Values.Sum();
            NoteCountHold(read, held);
            BucketCappedCountForTests?.Invoke(read, limit);
            if (read >= limit)
            {
                groupedStoppedRead = Math.Max(groupedStoppedRead, read);
                var message = string.Create(CultureInfo.InvariantCulture,
                    $"Plan regression bucket {(buildOnly ? "build" : "read")} for server {context.ServerId}: the grouped hour count of day {day} stopped after {read} raw rows, its limit of {limit} (what the one-sample ceiling allows at the count holds' measured time per row), so the day's hours are counted one at a time");
                AppLogger.Info("DuckDbFactCollector", message);
                BucketGroupedCountFellBackForTests?.Invoke(message);
                return false;
            }

            for (var h = day * hours; h < (day + 1) * hours; h++) lazyCounts[(1, h)] = perHour.TryGetValue(h, out var n) ? n : 0;
            groupedDays.Add(day);
            return true;
        }

        /* The raw rows of one missing bucket. Hold 1's counts are exact when they stopped under the budget; past it the bucket is counted
           in a hold of its own, the count stopping once it has read more than one build hold's budget, so no count reads past a hold. An
           hour of a split day is counted with the day's other hours in one grouped hold; a count from it is clamped to one budget and one
           row, the most a count of the hour alone returns. */
        async Task<long> RawOfAsync(long index, int width)
        {
            if (countsComplete) return CountedRows(rawCounts, index, width);

            if (width == 1 && !BucketGroupedHourCountOffForTests && splitDays.Contains(BucketServer.DayOfHour(index))
                && !lazyCounts.ContainsKey((1, index)) && groupedTried.Add(BucketServer.DayOfHour(index)) && GroupedCountLimitRows() > groupedStoppedRead)
            {
                await CountSplitDayHoursAsync(BucketServer.DayOfHour(index));
                if (abandoned) return 0;
            }

            if (lazyCounts.TryGetValue((width, index), out var known))
                return width == 1 && groupedDays.Contains(BucketServer.DayOfHour(index)) ? Math.Min(known, BuildHoldBudgetRows() + 1) : known;
            var budget = BuildHoldBudgetRows();
            long read = 0;
            var held = await HoldAsync(async connection =>
            {
                var values = new SqlParams();
                var (cmd, sql) = Prepare(connection, $@"SELECT count(*)::BIGINT FROM (
SELECT 1 FROM v_query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND database_name IS NOT NULL AND query_id IS NOT NULL AND ({RangePredicate(RangesOf([(index, width)]), values)})
/*SEC*/
LIMIT {budget + 1})", values);
                using (cmd)
                {
                    cmd.CommandText = sql;
                    read = Convert.ToInt64(await cmd.ExecuteScalarAsync(token), CultureInfo.InvariantCulture);
                }

                /* A count's rows are no build's rows: none goes into the fit of the build's time per row. */
                return 0L;
            });
            if (!abandoned) NoteCountHold(read, held);
            BucketCappedCountForTests?.Invoke(read, budget + 1);
            lazyCounts[(width, index)] = read;
            return read;
        }

        /* A day that holds more raw rows than one build hold's budget is built as its 24 hour buckets, which pack across holds by the same
           budget, and is kept as one day bucket when its last hour is built; a day kept per hour already has them. */
        void SplitDayIntoHours(long day)
        {
            splitDays.Add(day);
            AddMissingHoursOfDay(day, missingHours);
        }

        /* Holds 2..: the missing buckets of one width, packed by raw rows to a budget the measured holds set. */
        async Task BuildAsync(List<long> missing, int width)
        {
            var nextIndex = 0;
            var target = width == hours ? server.Buckets : server.HourBuckets;
            while (nextIndex < missing.Count && !abandoned)
            {
                var budget = BuildHoldBudgetRows();
                var (take, taken, next) = await PackHoldAsync(missing, width, nextIndex, budget, RawOfAsync, SplitDayIntoHours, () => abandoned);
                nextIndex = next;
                if (take.Count == 0 || abandoned) continue;
                BucketBuildHoldPlannedForTests?.Invoke(width, take, taken, budget);
                var ranges = RangesOf(take.Select(t => (t, width)));
                var computed = new List<(long Bucket, long Intervals, DateTime? MinLet, bool NullLet, DateTime? MaxCt)>();
                var partials = new List<(long Bucket, BucketPartial Row)>();
                long intervalsRead = 0;
                await HoldAsync(async connection =>
                {
                    /* The hot table's counts of the hours this hold reads, and the archive's files, are read before the rows are: a write
                       that lands after them (the hold's transaction keeps the rows from showing it) is a stamp mismatch at the next
                       compare, never rows stamped as seen. The counts cover only the hours of this hold's buckets. */
                    var holdHot = await QueryStoreHotHours.ReadRangeAsync(connection, context.ServerId, take.Min() * width, (take.Max() + 1) * width - 1, token);
                    await ValidateArchiveAsync(connection, ArchiveFilesOf(duckDb));
                    BucketHoldStampedForTests?.Invoke();
                    var computeValues = new SqlParams();
                    var (cmd, sql) = Prepare(connection, IvSql(RangePredicate(ranges, computeValues), width, ""), computeValues);
                    using (cmd) { cmd.CommandText = sql; await cmd.ExecuteNonQueryAsync(token); }
                    using (var bounds = connection.CreateCommand())
                    {
                        bounds.CommandText = BoundsSelectSql;
                        using var reader = await bounds.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token))
                        {
                            var n = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                            intervalsRead += n;
                            computed.Add((Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture), n,
                                reader.IsDBNull(3) ? null : Convert.ToDateTime(reader.GetValue(3), CultureInfo.InvariantCulture), !reader.IsDBNull(4) && Convert.ToBoolean(reader.GetValue(4)),
                                reader.IsDBNull(5) ? null : Convert.ToDateTime(reader.GetValue(5), CultureInfo.InvariantCulture)));
                        }
                    }

                    using (var part = connection.CreateCommand())
                    {
                        part.CommandText = PartialSelectSql;
                        using var reader = await part.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) partials.Add((Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture), ReadPartial(reader, strings)));
                    }

                    await Exec(connection, "DROP TABLE IF EXISTS e2iv");

                    /* The entries are written in the hold that read their content, stamped with the hot table's counts read at the top of
                       that same hold, and the hold gives up the gate only after they are kept. */
                    var byBucket = partials.GroupBy(p => p.Bucket).ToDictionary(g => g.Key, g => g.Select(x => x.Row).ToList());
                    lock (server)
                    {
                        foreach (var b in take)
                        {
                            var bounds = computed.FirstOrDefault(c => c.Bucket == b);
                            long hotCount = 0, hotMax = 0;
                            for (var h = b * width; h < (b + 1) * width; h++)
                            {
                                if (!holdHot.TryGetValue(h, out var x)) continue;
                                hotCount += x.Count;
                                if (x.MaxId > hotMax) hotMax = x.MaxId;
                            }

                            var entry = new BucketEntry
                            {
                                Intervals = bounds.Intervals,
                                MinLet = bounds.MinLet,
                                HasNullLet = bounds.NullLet,
                                MaxCt = bounds.MaxCt,
                                HotCount = hotCount,
                                HotMaxId = hotMax,
                                Rows = byBucket.TryGetValue(b, out var rows) ? rows : [],
                            };
                            server.Touch(entry);
                            if (width == 1 && splitDays.Contains(BucketServer.DayOfHour(b)))
                            {
                                var splitDay = BucketServer.DayOfHour(b);
                                if (!pendingDays.TryGetValue(splitDay, out var pending)) pendingDays[splitDay] = pending = new PendingDay();
                                pending.Fold(b, entry);
                                continue;
                            }

                            target[b] = entry;
                        }

                        /* A day split only by the hold budget is kept as one day bucket once all 24 of its hours are in (built now or kept
                           before), so it costs its day keys and not its key-hours. */
                        foreach (var (splitDay, pending) in pendingDays.ToList())
                        {
                            var complete = true;
                            for (var h = splitDay * hours; h < (splitDay + 1) * hours && complete; h++) complete = pending.Hours.Contains(h) || server.HourBuckets.ContainsKey(h);
                            if (!complete) continue;
                            for (var h = splitDay * hours; h < (splitDay + 1) * hours; h++)
                            {
                                if (server.HourBuckets.TryGetValue(h, out var kept)) pending.Fold(h, kept);
                                server.HourBuckets.Remove(h);
                            }

                            var dayEntry = new BucketEntry
                            {
                                Intervals = pending.Intervals, MinLet = pending.MinLet, HasNullLet = pending.HasNullLet, MaxCt = pending.MaxCt,
                                HotCount = pending.HotCount, HotMaxId = pending.HotMaxId, Rows = pending.Rows.Values.ToList(),
                            };
                            server.Touch(dayEntry);
                            server.Buckets[splitDay] = dayEntry;
                            pendingDays.Remove(splitDay);
                            AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                                $"Plan regression bucket build for server {context.ServerId}: day {splitDay} was built as hours for the hold budget and is kept as one day bucket of {dayEntry.Rows.Count} partial rows"));
                        }

                        server.EvictDaysOverCap();

                        /* A day whose rows alone pass the store's row cap is not kept, whatever else the store drops for it. The compare that
                           built it answers through the keyed read; a build goes on to the next bucket, and later builds skip the day. */
                        foreach (var day in take.Select(b => width == hours ? b : BucketServer.DayOfHour(b)).Distinct().ToList())
                        {
                            if (server.RowsOfDay(day) <= strings.MaxRows) continue;
                            var dayRows = server.RowsOfDay(day);
                            server.RemoveDay(day);
                            server.OversizeDays.Add(day);
                            AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                                $"Plan regression bucket {(buildOnly ? "build" : "read")} for server {context.ServerId}: day {day} holds {dayRows} partial rows alone, past the store's cap of {strings.MaxRows}, so it is not kept and later builds skip it"));
                            if (!buildOnly)
                            {
                                if (leftReason.Length == 0) leftReason = $"oversize day built: day {day} holds {dayRows} partial rows, past the cap {strings.MaxRows}";
                                abandoned = true;
                            }
                        }
                    }

                    BucketCache.EvictOverRows(strings);

                    return taken;
                });

                if (abandoned) return;
                if (intervalsRead > 0 && taken > 0) fitRows.Add((intervalsRead, holdRows[^1].Held));
                var fitNow = PlanRegressionHoldFit.From(fitRows);
                var rowFit = PlanRegressionHoldFit.From(holdRows.Where(h => h.Rows > 0).ToList());
                lock (server)
                {
                    if (rowFit is { } rf && rf.MicrosPerRow > 0)
                    {
                        server.BuildFixedMicros = rf.FixedMicros;
                        server.BuildMicrosPerRow = rf.MicrosPerRow;
                    }

                    if (fitNow is { } fn && fn.MicrosPerRow > 0)
                    {
                        server.FitFixedMicros = fn.FixedMicros;
                        server.FitMicrosPerInterval = fn.MicrosPerRow;
                    }
                }
            }
        }

        await BuildAsync(missingDays, hours);
        if (!abandoned) await BuildAsync(missingHours, 1);

        if (!done && !buildOnly && !abandoned)
        {
            /* The buckets were built in holds after hold 1: the bounded edge read, its exact count and the price of the final read come in a hold of their own. */
            if (!exactCounted) await HoldAsync(connection => ExactDecideAsync(connection, recheck: true));
            if (!done && !abandoned) await RunPackedAsync();
        }

        if (abandoned && !buildOnly) return KeyedReadInstead();

        time.Wait = wait;
        time.Statement = statement;
        time.Held = longest;
        return (result, time);
    }
}
