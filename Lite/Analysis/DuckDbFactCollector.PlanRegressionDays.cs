using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #11484: a compare's two-window read of Query Store by day of <c>first_execution_time</c> where the keyed read goes by database and key. The
/// key of an interval holds its <c>first_execution_time</c>, so an interval is in exactly one day and a hold of whole days holds every row of
/// each interval it reads. A hold opens only the derived files that hold its days (<see cref="QueryStoreDayMap"/>), reads the hot rows of
/// those days, dedupes each interval and folds it to plan sums for each window, with the statements of the cost read
/// (<c>DayIvSql</c> and <c>DayPartialSelectSql</c>, one statement for both windows) over the reduced source in place of the raw view. The holds are
/// made of whole days, planned one at a time: each is sized from the map's row counts against the compare's hold target at the larger of the fixed
/// row price and the row price the last hold measured, and a day priced past the ceiling is split by hour. After the last hold the
/// sums are merged with no store lock held, and the statement's own tail ranks them (<c>BuildMergedSql</c>) in one short hold that also reads
/// the candidates' texts by id. The rows are the rows the keyed read returns, in its order.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>One hold of the read by day: the first_execution_time range it reads ([From, To), a null bound open) when it is <see cref="Timed"/>, and the rows with no first_execution_time when <see cref="NoHour"/>.</summary>
    internal readonly record struct PlanRegressionDayHold(DateTime? From, DateTime? To, bool Timed, bool NoHour, long Rows);

    /// <summary>Thrown inside the read when it cannot go on by day: the keyed read answers. The text is the reason the log line gives.</summary>
    private sealed class DayReadDeclined(string reason) : Exception(reason);

    /// <summary>
    /// The next hold of a read by day (#11484), from the hours not yet read: <paramref name="hours"/> are the rows each hour holds (the derived files'
    /// and the hot table's) in order, <paramref name="start"/> is the first one not read, and <paramref name="from"/> is the previous hold's end (null
    /// for the first hold, which is open below). A day is one unit when its remaining rows are priced inside the ceiling at <paramref name="rowMicros"/>,
    /// else its hours are, and units that follow one another share the hold while its rows are priced inside <paramref name="target"/>. A day that
    /// the hold began to split stays split to the hold's end. The first unit always goes in: an hour priced past the ceiling cannot be split, and runs as
    /// a hold of its own, because the keyed read costs far more than one long hold. The hold ends where the next unit begins, which is the next hold's
    /// start, so the holds' ranges tile the whole axis (the last is open above) and a row the counts missed is still read, only unpriced.
    /// <paramref name="next"/> is the index of the first hour the hold leaves.
    /// </summary>
    internal static PlanRegressionDayHold NextDayHold(
        IReadOnlyList<KeyValuePair<DateTime, long>> hours, int start, DateTime? from, double fixedMicros, double rowMicros, TimeSpan target, out int next)
    {
        long RowsFor(TimeSpan limit) => (long)Math.Max(1, Math.Floor((limit.TotalMicroseconds - fixedMicros) / rowMicros));
        var targetRows = RowsFor(target);
        var ceilingRows = RowsFor(PlanRegressionOneSampleHoldCeiling(target));

        var rows = 0L;
        var index = start;
        DateTime? to = null;
        while (index < hours.Count)
        {
            var day = hours[index].Key.Date;
            var dayEnd = index;
            var dayRows = 0L;
            while (dayEnd < hours.Count && hours[dayEnd].Key.Date == day) dayRows += hours[dayEnd++].Value;

            /* A day the hold already took hours of is split to the end: its rest as a day would end before the hours already read. */
            var whole = dayRows <= ceilingRows && !(index > start && hours[index - 1].Key.Date == day);
            var unitRows = whole ? dayRows : hours[index].Value;
            if (index > start && rows + unitRows > targetRows)
            {
                to = whole ? day : hours[index].Key;
                break;
            }

            rows += unitRows;
            index = whole ? dayEnd : index + 1;
        }

        next = index;
        return new PlanRegressionDayHold(from, to, true, false, rows);
    }

    /// <summary>
    /// The row price the next hold is sized from (#11484): the larger of <paramref name="floorMicros"/> and the price a row of the hold that ran last
    /// measured, its time less the fixed cost over its priced rows. A hold with no priced rows measures nothing, and the price stays.
    /// </summary>
    internal static double MeasuredRowMicros(double floorMicros, double previousMicros, TimeSpan held, long rows, double fixedMicros) =>
        rows > 0 ? Math.Max(floorMicros, (held.TotalMicroseconds - fixedMicros) / rows) : previousMicros;

    /// <summary>A test seam: true sends every compare to the keyed read, for the tests that read the keyed read's holds.</summary>
    internal bool PlanRegressionByDaysOffForTests { get; set; }

    /// <summary>A test seam: the holds the last read by day took when it answered.</summary>
    internal int PlanRegressionDayHoldsForTests { get; private set; }

    /// <summary>A test seam (#11246): the interval days the last read by day left out because no row of them passes either window.</summary>
    internal int PlanRegressionOldDaysLeftOutForTests { get; private set; }

    /// <summary>A test seam: the days the last read by day took from day files, and the days it read as intervals.</summary>
    internal (int FromFiles, int AsIntervals) PlanRegressionDaysForTests { get; private set; }

    /// <summary>A test seam (#11246): true reads each day file by itself (its bounds and its rows), as the read did before one read took them all.</summary>
    internal bool PlanRegressionDayFilesOneReadOffForTests { get; set; }

    /// <summary>A test seam (#9994): the logger the read's hot day file build writes its line to, in place of the app log.</summary>
    internal Microsoft.Extensions.Logging.ILogger? PlanRegressionHotDayLoggerForTests { get; set; }

    /// <summary>A test seam (#9994): true leaves a closed day the hot table holds rows of without a built file, so the read lists only the files already built for it.</summary>
    internal bool PlanRegressionHotDayFilesOffForTests { get; set; }

    /// <summary>A test seam: runs after the read listed the day files and before it reads one, so a test can delete a file between the two.</summary>
    internal Action<IReadOnlyList<(DateOnly Day, string Path)>>? AfterDayFilesListedForTests { get; set; }

    private const string DayPartialTableSql = @"CREATE OR REPLACE TEMP TABLE e2p (win INTEGER, database_name VARCHAR, query_id BIGINT, replica_role VARCHAR, query_hash VARCHAR, plan_id BIGINT,
    query_plan_hash VARCHAR, execs BIGINT, cpu_num DOUBLE, dur_num DOUBLE, last_exec TIMESTAMP, forced BOOLEAN, fail BIGINT, text_id BIGINT, rc_count BIGINT, n BIGINT, rc_num DOUBLE)";

    /// <summary>
    /// The by-day read's log text for its interval days (#9994): the days, and for each closed day the hot table holds rows of that was read as
    /// intervals, the reason no day file served it: none on disk, a file under another derived hash or fingerprint, a file unreadable, or a file that
    /// did not pass a window (the window numbers), and "built inside this read" when this read built the day's file. Text only: it changes no row.
    /// </summary>
    private static string IntervalDaysNote(
        List<DateOnly> intervalDays, Dictionary<DateOnly, string> hotFingerprints, IReadOnlyList<(DateOnly Day, string Path)> listed,
        HashSet<DateOnly> listedBeforeBuild, Dictionary<DateOnly, bool[]> servedOfDay, string archivePath)
    {
        if (intervalDays.Count == 0) return "";
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var reasons = new List<string>();
        foreach (var day in intervalDays.Where(d => hotFingerprints.ContainsKey(d) && QueryStoreDayFiles.IsHotFileDay(d, today)))
        {
            var reason = new List<string>();
            var isListed = listed.Any(l => l.Day == day);
            if (isListed && !listedBeforeBuild.Contains(day)) reason.Add("built inside this read");
            if (!isListed)
            {
                var folder = QueryStoreDayFiles.FolderFor(archivePath);
                var other = Directory.Exists(folder)
                    && Directory.EnumerateFiles(folder, string.Create(CultureInfo.InvariantCulture, $"{day:yyyyMMdd}.*")).Any(f => Path.GetFileName(f).Split('.').Length == 5);
                reason.Add(other ? "hash or fingerprint mismatch" : "none on disk");
            }
            else if (!servedOfDay.TryGetValue(day, out var served)) reason.Add("file could not be read");
            else if (served.All(x => x)) reason.Add("file rows could not be read");
            else reason.Add("not closed for window " + string.Join(" and ", Enumerable.Range(0, served.Length).Where(w => !served[w]).Select(w => w + 1)));
            reasons.Add(string.Create(CultureInfo.InvariantCulture, $"{day:yyyy-MM-dd} ({string.Join(", ", reason)})"));
        }

        var days = string.Join(", ", intervalDays.Select(d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)));
        return $" [{days}]" + (reasons.Count > 0 ? $", closed days with hot rows read as intervals: {string.Join("; ", reasons)}" : "");
    }

    /// <summary>
    /// Reads the cost statement's rows for a compare's two windows by day (#11484): the rows the
    /// keyed read returns. Returns null, and logs why, when it cannot answer and the keyed read must: the plan reads the hot table alone, a source has no
    /// derived file, a reset replaced the store's files between two holds, or a fault. A cancellation is not a fault. One line names the path that
    /// answered, its holds, its rows, its longest hold and the rows that hold was priced for.
    /// </summary>
    internal async Task<(List<WindowedPlanRegression> Rows, PlanRegressionStatementTime Time)?> ReadPlanRegressionPairByDaysAsync(
        AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, PlanRegressionCostWindow firstScan, PlanRegressionCostWindow secondScan,
        PlanRegressionTextLookup textLookup)
    {
        var duckDb = _duckDb;
        var token = context.CancellationToken;
        var time = default(PlanRegressionStatementTime);
        var holds = 0;
        long rowsRead = 0;
        var longest = TimeSpan.Zero;
        long longestRows = 0;
        var longestKind = "none";
        var started = Stopwatch.GetTimestamp();
        var daysFromFiles = 0;
        var daysAsIntervals = 0;
        var windowCount = firstScan == secondScan ? 1 : 2;
        /* #9994: the days read as intervals, and why a closed day with hot rows was one of them (empty until the read has them). */
        var intervalNote = "";

        /* The hold the read is in (#11484): its kind from the moment it asks for the store's lock, and the instant it got the lock (0 while it waits). The
           line a cancelled read writes names them, so a hold that kept the lock past the caller's timeout is in the log. */
        string? inKind = null;
        long inHeldFrom = 0;
        var outcomeKnown = false;
        string Line(string path) => string.Create(CultureInfo.InvariantCulture,
            $"Plan regression by-day read for server {context.ServerId}: {path}, {windowCount} window(s), {daysFromFiles} days from files, {daysAsIntervals} days as intervals{intervalNote}, {holds} holds, {rowsRead} rows, longest hold {(long)longest.TotalMilliseconds} ms ({longestKind}) over {longestRows} priced rows, {(long)Stopwatch.GetElapsedTime(started).TotalMilliseconds} ms in all");

        try
        {
            if (PlanRegressionByDaysOffForTests) throw new DayReadDeclined("the test seam turned the read by day off");
            if (plan.IsHot("query_store_stats") || string.IsNullOrEmpty(duckDb.ArchivePath)) throw new DayReadDeclined("the plan reads the hot table alone");

            /* The files this read opens are the files of the day map. A source with no derived file is read whole by every hold, which the map cannot price. */
            var folder = QueryStoreDerivedFiles.FolderFor(duckDb.ArchivePath);
            var derivedPaths = new List<string>();
            var unmatched = new List<string>();
            foreach (var source in QueryStoreDerivedFiles.SourceFiles(duckDb.ArchivePath))
            {
                var name = QueryStoreDerivedFiles.DerivedNameFor(source);
                var path = name is null ? null : Path.Combine(folder, name);
                if (path is not null && File.Exists(path)) derivedPaths.Add(path);
                else unmatched.Add(source);
            }

            if (unmatched.Count > 0 && plan.CutFilesFor("query_store_stats", both.ScanStart) is { } cut)
            {
                var kept = new HashSet<string>(cut.Select(f => Path.GetFullPath(f.Path)), StringComparer.OrdinalIgnoreCase);
                unmatched.RemoveAll(file => !kept.Contains(Path.GetFullPath(file)));
            }

            if (unmatched.Count > 0) throw new DayReadDeclined("a source has no derived file");
            await QueryStoreDayMap.EnsureAsync(derivedPaths, token);
            if (derivedPaths.Any(p => !QueryStoreDayMap.IsKept(p))) throw new DayReadDeclined("a derived file has no day map");

            var scans = new[] { firstScan, secondScan };
            var sourceWindows = scans.Select(w => new QueryStoreReducedSource.Window(w.ScanStart, w.ScanEnd)).ToList();
            var hourRows = new Dictionary<DateTime, long>();
            long noHourRows = 0;
            /* The newest last_execution_time of each day's rows over the derived files, and the days a file holds rows of whose newest is unknown (#11246). */
            var newestOfDay = new Dictionary<DateOnly, DateTime>();
            var newestUnknown = new HashSet<DateOnly>();
            foreach (var path in derivedPaths)
            {
                /* A file wholly outside both windows holds no row either passes: the source drops it, so its days are not priced. */
                if (QueryStoreReducedSource.KeptBoundsOf(path, QueryStoreReducedSource.Kind.PlanRegressionCost) is { } bounds && sourceWindows.All(bounds.AllOut)) continue;
                var days = QueryStoreDayMap.TryGet(path) ?? throw new DayReadDeclined("a derived file's day map was replaced");
                foreach (var entry in days.Entries.Where(e => e.ServerId == context.ServerId))
                {
                    if (entry.Hour is { } hour)
                    {
                        hourRows[hour] = hourRows.GetValueOrDefault(hour) + entry.Rows;
                        var entryDay = DateOnly.FromDateTime(hour);
                        if (entry.MaxLet is { } latest) newestOfDay[entryDay] = newestOfDay.TryGetValue(entryDay, out var known) && known > latest ? known : latest;
                        else newestUnknown.Add(entryDay);
                    }
                    else noHourRows += entry.Rows;
                }
            }

            var strings = PlanRegressionStore.State(duckDb);
            var generation = PlanRegressionStore.GenerationOf(strings);
            var holdNumber = 0;

            /* One hold of the store's read lock and one connection, of the kind the log names (hot count, day hold, ranking, ranking and texts). A hold
               that finds the store's generation changed since the read began (a reset or a restore replaced the files) ends the read: the keyed read
               answers. The body may rename its hold once it knows which statement it runs. */
            async Task<TimeSpan> HoldAsync(string kind, long pricedRows, Func<DuckDBConnection, Task<long>> body)
            {
                if (BucketCompareBetweenHoldsForTests is { } between) await between(++holdNumber, token);
                token.ThrowIfCancellationRequested();
                var waitFrom = Stopwatch.GetTimestamp();
                inKind = kind;
                inHeldFrom = 0;
                using var readLock = duckDb.AcquireReadLock(token);
                var heldFrom = Stopwatch.GetTimestamp();
                inHeldFrom = heldFrom;
                time.Wait += Stopwatch.GetElapsedTime(waitFrom, heldFrom);
                if (PlanRegressionStore.GenerationOf(strings) != generation) throw new DayReadDeclined("the store's generation changed (a reset or a restore)");
                using var connection = duckDb.CreateConnection();
                await connection.OpenAsync(token);
                var rows = await body(connection);
                var held = Stopwatch.GetElapsedTime(heldFrom);
                time.Statement += held;
                if (held > longest)
                {
                    longest = held;
                    longestRows = pricedRows;
                    longestKind = inKind ?? kind;
                }

                inKind = null;
                inHeldFrom = 0;
                holds++;
                rowsRead += rows;
                return held;
            }

            /* The hot table's rows by hour, the one hold that lists them (the files' hours are known from the map): a day only the hot table holds has no
               other count. The days with any Regular hot row of the server that pass a window are listed: a row a window excludes (collected after
               its end) can still belong to the other window, and a row it passes changes the day's newest rows, so such a day is never left out as old.
               The same hold fingerprints every day's hot rows over every server (#9994), the name a day file with hot rows is listed under. */
            var hotPassingDays = new HashSet<DateOnly>();
            var hotFingerprints = new Dictionary<DateOnly, string>();
            /* #11246: the time to here is the day map, none of it under a lock. */
            time.DayFilesPrepare = Stopwatch.GetElapsedTime(started);
            await HoldAsync("hot count", 0, async connection =>
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"SELECT date_trunc('hour', first_execution_time), count(*)::BIGINT,
       count(*) FILTER (WHERE last_execution_time >= $2 AND collection_time <= $3)::BIGINT
FROM query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular'
GROUP BY 1";
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
                using var reader = await cmd.ExecuteReaderAsync(token);
                long read = 0;
                while (await reader.ReadAsync(token))
                {
                    var count = Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
                    read += count;
                    if (reader.IsDBNull(0))
                    {
                        noHourRows += count;
                        continue;
                    }

                    var hour = Convert.ToDateTime(reader.GetValue(0), CultureInfo.InvariantCulture);
                    if (count > 0)
                    {
                        hourRows[hour] = hourRows.GetValueOrDefault(hour) + count;
                        hotPassingDays.Add(DateOnly.FromDateTime(hour));
                    }
                }

                foreach (var (day, fingerprint) in QueryStoreHotDayFiles.ReadFingerprints(connection)) hotFingerprints[day] = fingerprint;
                return read;
            });

            /* No lock: the days that have a current day file, with this server's bounds of each (the file is read here and once more below for the days
               taken). A day with hot rows is listed under the name of the fingerprint the hold above read, so a file built before one of its hot rows
               came or left is not listed, and nor is the file of a pass that moved the day's rows into a source with no derived file yet (#9994). The
               newest closed day with none is built here, one day, when no pass holds the folder (a pass builds the rest). A file that is gone or fails to
               read leaves its day to the interval read. */
            var listStarted = Stopwatch.GetTimestamp();
            var listed = QueryStoreDayFiles.CurrentDays(duckDb.ArchivePath, hotFingerprints);
            var listedBeforeBuild = listed.Select(l => l.Day).ToHashSet();
            if (!PlanRegressionHotDayFilesOffForTests
                && hotFingerprints.Keys.Any(d => QueryStoreDayFiles.IsHotFileDay(d, DateOnly.FromDateTime(DateTime.UtcNow)) && listed.All(l => l.Day != d))
                && await QueryStoreHotDayFiles.BuildAsync(duckDb, duckDb.ArchivePath, PlanRegressionHotDayLoggerForTests ?? new AppLoggerAdapter<DuckDbFactCollector>(), maxDays: 1, waitForGate: false, today: null, token) > 0)
            {
                listed = QueryStoreDayFiles.CurrentDays(duckDb.ArchivePath, hotFingerprints);
            }

            AfterDayFilesListedForTests?.Invoke(listed);
            var fileBounds = new List<(DateOnly Day, string Path, QueryStoreDayFiles.DayBounds Bounds)>();
            if (listed.Count > 0)
            {
                using var privateConnection = new DuckDBConnection("DataSource=:memory:");
                await privateConnection.OpenAsync(token);
                /* One read for every file's bounds (#11246), or one read for each file when a file fails it. */
                var allBounds = await QueryStoreDayFiles.ReadBoundsAsync(privateConnection, listed.Select(l => l.Path).ToList(), context.ServerId, token, !PlanRegressionDayFilesOneReadOffForTests);
                for (var i = 0; i < listed.Count; i++)
                {
                    if (allBounds[i] is { } bounds) fileBounds.Add((listed[i].Day, listed[i].Path, bounds));
                }
            }

            time.DayFilesPrepare += Stopwatch.GetElapsedTime(listStarted);

            /* A day is taken from its file for a window only when every row of it passes the window (<c>DayBounds.ClosedFor</c>) and its file holds
               its hot rows (a day with hot rows has a listed file only under its fingerprint, #9994). A day with no row that passes a window is not read for it. A file day serves one window and not the
               other: each window's days left out of the interval read are in leftOut. */
            var sums = new[]
            {
                new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
                new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
            };
            var leftOut = new[] { new List<DateOnly>(), new List<DateOnly>() };
            var leftOutOfBoth = new HashSet<DateOnly>();
            var servedOfDay = new Dictionary<DateOnly, bool[]>();
            if (fileBounds.Count > 0)
            {
                using var rowsConnection = new DuckDBConnection("DataSource=:memory:");
                await rowsConnection.OpenAsync(token);

                /* Which days the files serve, and for which window: the first pass of the days, in order. */
                var dayPlans = new List<(DateOnly Day, string Path, QueryStoreDayFiles.DayBounds Bounds, bool[] Served, bool[] Skipped)>();
                foreach (var (day, path, bounds) in fileBounds.OrderBy(f => f.Day))
                {
                    var served = new bool[2];
                    var skipped = new bool[2];
                    for (var win = 0; win < 2; win++)
                    {
                        served[win] = bounds.ClosedFor(scans[win].ScanStart, scans[win].ScanEnd);
                        skipped[win] = !served[win] && bounds.OutsideOf(scans[win].ScanStart);
                    }

                    servedOfDay[day] = served;
                    if (!served.Any(x => x) && !skipped.All(x => x)) continue;
                    dayPlans.Add((day, path, bounds, served, skipped));
                }

                /* One read for the rows of every day a window serves (#11246), summed across days in the engine: it answers for the files that exist now
                   (a file a pass swept after the listing is read as intervals, as a read of that file by itself does). A read that fails reads each file
                   by itself below, so a bad file costs its own day only. */
                var oneRead = new HashSet<string>(StringComparer.Ordinal);
                var oneReadSums = default(Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>[]);
                var sumsStarted = Stopwatch.GetTimestamp();
                if (!PlanRegressionDayFilesOneReadOffForTests)
                {
                    var wanted = dayPlans.Where(d => d.Served.Any(x => x) && d.Bounds.Rows > 0 && File.Exists(d.Path)).Select(d => (d.Path, d.Served)).ToList();
                    if (wanted.Count > 0)
                    {
                        try
                        {
                            oneReadSums = await ReadDayFileSumsAsync(rowsConnection, wanted, context, strings, token);
                            oneRead.UnionWith(wanted.Select(w => w.Path));
                        }
                        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, token))
                        {
                            /* The fault is reported so the fallback is not silent. record: false leaves the family read, as the read's own catch does. */
                            ReportCollectionFailure(ex, context, record: false);
                        }
                    }
                }

                foreach (var (day, path, bounds, served, skipped) in dayPlans)
                {
                    List<BucketPartial>? rows = null;
                    if (served.Any(x => x) && bounds.Rows > 0)
                    {
                        if (oneReadSums is null)
                        {
                            rows = await ReadDayFileRowsAsync(rowsConnection, path, context, strings, token);
                            if (rows is null) continue;
                        }
                        else if (!oneRead.Contains(path)) continue;
                    }

                    for (var win = 0; win < 2; win++)
                    {
                        if (!served[win] && !skipped[win]) continue;
                        leftOut[win].Add(day);
                        if (served[win] && rows is not null) MergeInto(sums[win], rows);
                    }

                    if ((served[0] || skipped[0]) && (served[1] || skipped[1])) leftOutOfBoth.Add(day);
                    if (served.Any(x => x)) daysFromFiles++;
                }

                if (oneReadSums is not null)
                {
                    sums[0] = oneReadSums[0];
                    sums[1] = oneReadSums[1];
                }

                time.DayFileSums = Stopwatch.GetElapsedTime(sumsStarted);

                /* A day the windows leave wholly out has no hour to price. */
                foreach (var hour in hourRows.Keys.Where(h => leftOutOfBoth.Contains(DateOnly.FromDateTime(h))).ToList()) hourRows.Remove(hour);
            }

            /* A day no row of which passes either window is not read (#11246): every row of it ends before the earlier scan start (the newest
               last_execution_time of its rows in every derived file is known and earlier), and the hot table holds no passing row of it. Its rows pass
               nothing, so the read's rows are the same, and its files are not opened for it nor its rows priced. An unknown newest reads the day. */
            var earliestStart = scans[0].ScanStart < scans[1].ScanStart ? scans[0].ScanStart : scans[1].ScanStart;
            var oldDays = hourRows.Keys.Select(h => DateOnly.FromDateTime(h)).Distinct()
                .Where(d => !hotPassingDays.Contains(d) && !newestUnknown.Contains(d) && newestOfDay.TryGetValue(d, out var newest) && newest < earliestStart).ToList();
            foreach (var oldDay in oldDays) leftOutOfBoth.Add(oldDay);
            foreach (var hour in hourRows.Keys.Where(h => oldDays.Contains(DateOnly.FromDateTime(h))).ToList()) hourRows.Remove(hour);
            PlanRegressionOldDaysLeftOutForTests = oldDays.Count;

            var intervalDays = hourRows.Keys.Select(h => DateOnly.FromDateTime(h)).Distinct().OrderBy(d => d).ToList();
            daysAsIntervals = intervalDays.Count;
            /* The note lists the day folder, which is text only: a fault there must not drop this read to the keyed path (#12219), so it says unknown. */
            try
            {
                intervalNote = IntervalDaysNote(intervalDays, hotFingerprints, listed, listedBeforeBuild, servedOfDay, duckDb.ArchivePath);
            }
            catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, token))
            {
                AppLogger.Debug("DuckDbFactCollector", $"Plan regression interval-day note failed for {context.ServerName} (server {context.ServerId}), reads [unknown]: {ex}");
                intervalNote = " [unknown]";
            }
            PlanRegressionDaysForTests = (daysFromFiles, daysAsIntervals);

            /* The holds are planned one at a time: each is sized from the larger of the fixed row price and the row price the hold before it measured
               (its time less the fixed cost, over its priced rows), so a host whose rows cost more than the fixed price gets smaller holds from the
               second hold on and a hold that ran past its price is not repeated. */
            var target = PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget;
            var fixedMicros = PlanRegressionStatementFixedCost.TotalMicroseconds;
            var rowMicros = PlanRegressionStatementRowMicroseconds;

            async Task RunDayHoldAsync(PlanRegressionDayHold dayHold)
            {
                var partials = new List<(int Win, BucketPartial Row)>();
                var held = await HoldAsync("day hold", dayHold.Rows, connection => ReadDayHoldAsync(connection, context, plan, both, scans, sourceWindows, dayHold, partials, leftOut, leftOutOfBoth));
                rowMicros = MeasuredRowMicros(PlanRegressionStatementRowMicroseconds, rowMicros, held, dayHold.Rows, fixedMicros);

                /* A sum of win 2 is the sum of an interval both windows read as one row: it belongs to both. */
                foreach (var win in new[] { 0, 1 }) MergeInto(sums[win], partials.Where(p => p.Win == win || p.Win == 2).Select(p => p.Row).ToList());
            }

            if (noHourRows > 0) await RunDayHoldAsync(new PlanRegressionDayHold(null, null, false, true, noHourRows));
            var sortedHours = hourRows.OrderBy(h => h.Key).ToList();
            var nextHour = 0;
            DateTime? holdFrom = null;
            /* Every day left to the files: the interval read has no hour to read. */
            while (sortedHours.Count > 0)
            {
                var dayHold = NextDayHold(sortedHours, nextHour, holdFrom, fixedMicros, rowMicros, target, out nextHour);
                await RunDayHoldAsync(dayHold);
                if (dayHold.To is not { } holdTo) break;
                holdFrom = holdTo;
            }

            /* No lock is held here: the sums of every hold are one row for each plan key and window. The statement's own tail ranks them in one hold. */
            var result = new List<WindowedPlanRegression>();
            await HoldAsync("ranking", 0, async connection =>
            {
                /* The files the plan lists for the statement, read with the lock held (#11484): a plan with a list ranks from e2p, which reads no archive
                   file, and reads the texts of the candidates by id from the files whose footer range can hold an id, as the keyed read does. */
                var textFiles = plan.CutFilesFor(TextsTable, both.ScanStart);
                using (var begin = connection.CreateCommand())
                {
                    begin.CommandText = "BEGIN TRANSACTION";
                    await begin.ExecuteNonQueryAsync(token);
                }

                using (var create = connection.CreateCommand())
                {
                    create.CommandText = DayPartialTableSql;
                    await create.ExecuteNonQueryAsync(token);
                }

                long merged = 0;
                using (var appender = connection.CreateAppender("temp", "main", "e2p"))
                {
                    for (var win = 0; win < 2; win++)
                    {
                        foreach (var piece in sums[win].Values)
                        {
                            AppendPartial(appender.CreateRow(), win, piece);
                            merged++;
                        }
                    }
                }

                if (textFiles is { Count: > 0 })
                {
                    /* The statement's own two steps, the keyed read's (ReadCandidatesThenTextsAsync): the candidates from e2p, then the texts by id. The
                       statement the plan rewrites with no start reads the whole archive view for the texts of at most a few hundred ids. */
                    inKind = "ranking and texts";
                    var (head, tail) = SplitAtTexts(s_mergedSql);
                    using var headCmd = connection.CreateCommand();
                    result.AddRange(await ReadCandidatesThenTextsAsync(connection, context, headCmd, head, tail, textFiles, textLookup));
                }
                else
                {
                    using var finalCmd = connection.CreateCommand();
                    finalCmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                    finalCmd.CommandText = plan.Apply(s_mergedSql);
                    using var finalReader = await finalCmd.ExecuteReaderAsync(token);
                    var windowColumn = finalReader.FieldCount - 1;
                    while (await finalReader.ReadAsync(token))
                    {
                        result.Add(new WindowedPlanRegression(Convert.ToInt32(finalReader.GetValue(windowColumn), CultureInfo.InvariantCulture), ReadRankedRow(finalReader)));
                    }
                }

                using (var drop = connection.CreateCommand())
                {
                    drop.CommandText = "DROP TABLE IF EXISTS e2p";
                    await drop.ExecuteNonQueryAsync(token);
                }

                using (var commit = connection.CreateCommand())
                {
                    commit.CommandText = "COMMIT";
                    await commit.ExecuteNonQueryAsync(token);
                }

                return merged;
            });

            time.Held = longest;
            time.Rows = result.Count;
            /* #11246: what the read spent outside its holds: its time in all less the holds' lock waits and statements. */
            var outside = Stopwatch.GetElapsedTime(started) - time.Wait - time.Statement;
            time.OutsideHolds = outside > TimeSpan.Zero ? outside : TimeSpan.Zero;
            PlanRegressionDayHoldsForTests = holds;
            outcomeKnown = true;
            AppLogger.Info("DuckDbFactCollector", Line("answered by days"));
            return (result, time);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, token))
        {
            outcomeKnown = true;
            if (ex is DayReadDeclined declined)
            {
                /* A decline is planned (#11484): it is logged and reports no failure, the keyed read answers. */
                AppLogger.Info("DuckDbFactCollector", Line($"not used ({declined.Message}), the keyed read answers"));
                return null;
            }

            /* record: false reports the fault without marking the family unread, as the compare's two-window cost read does: the keyed read
               still answers. The reporter logs the exception, so no line is written here (#11484). */
            ReportCollectionFailure(ex, context, record: false);
            return null;
        }
        finally
        {
            /* A read that ends with neither an answer nor a decline nor a fault ended with the caller's abandonment, which the catch above lets through
               and this block does not stop. It writes the one line a cancelled read never wrote: the hold it was in, its kind and how long it had
               held the store's lock (#11484). */
            if (!outcomeKnown)
            {
                var inProgress = inKind is null
                    ? "between holds"
                    : inHeldFrom == 0
                        ? $"waiting for the store's read lock for the {inKind} hold"
                        : string.Create(CultureInfo.InvariantCulture, $"in the {inKind} hold, held {(long)Stopwatch.GetElapsedTime(inHeldFrom).TotalMilliseconds} ms so far");
                AppLogger.Info("DuckDbFactCollector", Line($"abandoned {inProgress}"));
            }
        }
    }

    /// <summary>
    /// The plan sums of the day files in <paramref name="files"/> for each window, in one read (#11246): a file's <c>Served</c> says which windows take
    /// its rows. Each plan key's rows are folded in the engine to what <see cref="MergeInto"/> folds them to: the sums for execs, cpu_num, dur_num,
    /// rc_count, n and rc_num, the largest for last_exec, fail and text_id, and bool_or for forced, each skipping NULLs and NULL when every row is. The
    /// key is <see cref="MergeInto"/>'s (a NULL is a key value, as in the dictionary). The engine runs on one thread and adds the files' rows in the order
    /// of <paramref name="files"/> (the day order the merge in .NET follows), so a DOUBLE sum adds in the order it added before. The files are on <paramref name="connection"/> with the replica scope
    /// filter the interval read applies. A fault is thrown: the caller reads each file by itself.
    /// </summary>
    internal static async Task<Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>[]> ReadDayFileSumsAsync(
        DuckDBConnection connection, IReadOnlyList<(string Path, bool[] Served)> files, AnalysisContext context, PlanRegressionStoreState strings,
        System.Threading.CancellationToken token)
    {
        var sums = new[]
        {
            new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
            new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
        };
        var windows = Enumerable.Range(0, 2).Where(w => files.Any(f => f.Served[w])).ToList();
        if (windows.Count == 0) return sums;
        string Name(string path) => DuckDbInitializer.EscapeSqlPath(path.Replace("\\", "/"));
        string Filter(int win) => files.All(f => f.Served[win])
            ? "true"
            : $"filename IN ({string.Join(", ", files.Where(f => f.Served[win]).Select(f => $"'{Name(f.Path)}'"))})";

        /* A window that takes some of the files filters on the file name DuckDB returns, and a name that came back in another form than the one passed in
           would match nothing and leave the window with no rows. Every row of the read is counted beside the rows whose name is one of the names passed
           in, in the same statement, so a mismatch ends the read and the per-file read takes over (as the day files' bounds read does). */
        var checkNames = windows.Any(w => !files.All(f => f.Served[w]));
        var blocks = new List<string>();
        foreach (var win in windows)
        {
            var f = $"FILTER (WHERE {Filter(win)})";
            blocks.Add($@"count(*) {f}, (sum(execs) {f})::BIGINT, sum(cpu_num) {f}, sum(dur_num) {f}, max(last_exec) {f}, bool_or(forced) {f},
       max(fail) {f}, max(text_id) {f}, (sum(rc_count) {f})::BIGINT, (sum(n) {f})::BIGINT, sum(rc_num) {f}");
        }

        /* One thread adds the rows in the order the files are listed, which is the day order the merge in .NET follows: a sum of DOUBLE values is
           the sum the merge gives, to the last bit. Several threads add partial sums and combine them, which changes the last bits (#11246). */
        using (var single = connection.CreateCommand())
        {
            single.CommandText = "SET threads = 1";
            await single.ExecuteNonQueryAsync(token);
        }

        if (checkNames)
        {
            blocks.Add($"count(*), count(*) FILTER (WHERE filename IN ({string.Join(", ", files.Select(f => $"'{Name(f.Path)}'"))}))");
        }

        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        var text = $@"SELECT database_name, query_id, replica_role, query_hash, plan_id, query_plan_hash,
       {string.Join(",\n       ", blocks)}
FROM read_parquet([{string.Join(", ", files.Select(f => $"'{Name(f.Path)}'"))}], filename = true)
WHERE server_id = $1
/*SEC*/
GROUP BY database_name, query_id, replica_role, query_hash, plan_id, query_plan_hash";
        cmd.CommandText = SecondaryReplicaScope.Apply(text, cmd, context, "PLAN_REGRESSION", "database_name", 2);
        using var reader = await cmd.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            if (checkNames)
            {
                var counts = 6 + windows.Count * 11;
                if (Convert.ToInt64(reader.GetValue(counts), CultureInfo.InvariantCulture) != Convert.ToInt64(reader.GetValue(counts + 1), CultureInfo.InvariantCulture))
                    throw new InvalidOperationException("The day file read named a file that was not asked for.");
            }

            for (var k = 0; k < windows.Count; k++)
            {
                var block = 6 + k * 11;
                if (Convert.ToInt64(reader.GetValue(block), CultureInfo.InvariantCulture) == 0) continue;
                var partial = ReadPartial(reader, strings, 0, block + 1);
                sums[windows[k]][(partial.Db, partial.QueryId, partial.QueryHash, partial.PlanId, partial.Role, partial.PlanHash)] = partial;
            }
        }

        return sums;
    }

    /// <summary>
    /// One day file's rows for the read's server on <paramref name="connection"/>, with the replica scope filter the interval read applies, as the
    /// partial sums the interval read gives (#11484). Null when the file is gone (quiet) or cannot be read (reported): the day is then read as intervals.
    /// </summary>
    internal static async Task<List<BucketPartial>?> ReadDayFileRowsAsync(
        DuckDBConnection connection, string path, AnalysisContext context, PlanRegressionStoreState strings, System.Threading.CancellationToken token)
    {
        /* The sweep deleted the file after the listing: planned and quiet, the day is read as intervals. */
        if (!File.Exists(path)) return null;
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            var text = $@"SELECT 0, database_name, query_id, replica_role, query_hash, plan_id, query_plan_hash, execs, cpu_num, dur_num, last_exec, forced, fail,
       text_id, rc_count, n, rc_num
FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path.Replace("\\", "/"))}')
WHERE server_id = $1
/*SEC*/";
            cmd.CommandText = SecondaryReplicaScope.Apply(text, cmd, context, "PLAN_REGRESSION", "database_name", 2);
            using var reader = await cmd.ExecuteReaderAsync(token);
            var rows = new List<BucketPartial>();
            while (await reader.ReadAsync(token)) rows.Add(ReadPartial(reader, strings));
            return rows;
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, token))
        {
            /* The file is there and cannot be read: the caller reads the day as intervals, and the fault is reported here so the fallback is not silent.
               record: false leaves the family read, as the read's own catch does (#11484). */
            ReportCollectionFailure(ex, context, record: false);
            return null;
        }
    }

    /// <summary>
    /// The intervals of one hold into e2iv, for both windows in one pass over the source (#11484): each interval's newest row inside the first window
    /// (<c>w0</c>) and inside the second (<c>w1</c>), by the order <see cref="QueryStoreIntervalNewestSql.NewestIntervalRowSql"/> gives the keyed read. A
    /// row is read when either window passes it, and the cost statement's own filters apply. The two windows overlap almost whole, so one
    /// pass reads each row once where one statement for each window read it twice. The bounds are the windows' union, for the scan's zone maps.
    /// </summary>
    private static string DayIvSql(string rangePredicate, string start0, string end0, string start1, string end1, string low, string high, string skip0, string skip1) => $@"
CREATE OR REPLACE TEMP TABLE e2iv AS
SELECT database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
       max({QueryStoreIntervalNewestSql.NewestIntervalRowSql}) FILTER (WHERE last_execution_time >= {start0} AND collection_time <= {end0} AND {skip0}) AS w0,
       max({QueryStoreIntervalNewestSql.NewestIntervalRowSql}) FILTER (WHERE last_execution_time >= {start1} AND collection_time <= {end1} AND {skip1}) AS w1
FROM v_query_store_stats
WHERE server_id = $1
AND   execution_type_desc = 'Regular'
AND   database_name IS NOT NULL
AND   query_id IS NOT NULL
AND   ({rangePredicate})
AND   last_execution_time >= {low}
AND   collection_time <= {high}
AND   ((last_execution_time >= {start0} AND collection_time <= {end0} AND {skip0}) OR (last_execution_time >= {start1} AND collection_time <= {end1} AND {skip1}))
/*SEC*/
GROUP BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time";

    /// <summary>
    /// The plan sums of e2iv by window and plan key (#11484), the columns <c>ReadPartial</c> reads with the window in the first column. An interval
    /// whose newest rows of the two windows are the same row is one row of window 2, which belongs to both windows: it halves the rows that cross into
    /// .NET. An interval one window has no row for is a row of the other window alone. The sums are the sums <c>PartialSelectSql</c> gives.
    /// </summary>
    private const string DayPartialSelectSql = @"
SELECT win, database_name, query_id, replica_role, w.query_hash, plan_id, w.query_plan_hash,
       SUM(w.execution_count)::BIGINT, SUM(w.avg_cpu_time_us * w.execution_count)::DOUBLE, SUM(w.avg_duration_us * w.execution_count)::DOUBLE,
       MAX(w.last_execution_time), bool_or(w.is_forced_plan), MAX(w.force_failure_count)::BIGINT, MAX(w.collection_id)::BIGINT,
       COUNT(w.avg_rowcount)::BIGINT, COUNT(*)::BIGINT, SUM(w.avg_rowcount * w.execution_count)::DOUBLE
FROM
(
    SELECT 2 AS win, database_name, query_id, plan_id, replica_role, w0 AS w FROM e2iv WHERE w0 IS NOT NULL AND w1 IS NOT DISTINCT FROM w0
    UNION ALL
    SELECT 0, database_name, query_id, plan_id, replica_role, w0 FROM e2iv WHERE w0 IS NOT NULL AND w1 IS DISTINCT FROM w0
    UNION ALL
    SELECT 1, database_name, query_id, plan_id, replica_role, w1 FROM e2iv WHERE w1 IS NOT NULL AND w0 IS DISTINCT FROM w1
)
GROUP BY win, database_name, query_id, replica_role, w.query_hash, plan_id, w.query_plan_hash";

    /// <summary>
    /// One hold of the read by day, on the hold's connection: builds the reduced source for both windows over the derived files that hold the
    /// hold's days, then folds the intervals of the hold's range to plan sums for each window in one pass (<see cref="DayIvSql"/>,
    /// <see cref="DayPartialSelectSql"/>). Returns the intervals read.
    /// </summary>
    private async Task<long> ReadDayHoldAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, PlanRegressionCostWindow[] scans,
        List<QueryStoreReducedSource.Window> sourceWindows, PlanRegressionDayHold hold, List<(int Win, BucketPartial Row)> sink,
        List<DateOnly>[] leftOut, HashSet<DateOnly> leftOutOfBoth)
    {
        var token = context.CancellationToken;

        /* The hold opens the files that hold its days and no other: a file the map does not know (one built since the read began) is opened. */
        bool HoldsDays(string derivedPath) =>
            QueryStoreDayMap.TryGet(derivedPath) is not { } days
            || days.HoldsAny(context.ServerId, hold.Timed, hold.From, hold.To, hold.NoHour, h => leftOutOfBoth.Contains(DateOnly.FromDateTime(h)));

        return await QueryStoreReducedSource.RunAsync(
            connection, _duckDb, plan, context.ServerId, sourceWindows,
            async source =>
            {
                var values = new SqlParams();
                var ranges = new List<string>();
                if (hold.Timed)
                {
                    var bounds = new List<string>();
                    if (hold.From is { } from) bounds.Add($"first_execution_time >= {values.Add(from)}");
                    if (hold.To is { } to) bounds.Add($"first_execution_time < {values.Add(to)}");
                    /* A range open at both ends must not take the rows with no first_execution_time: the hold of those rows reads them, and a row read
                       by both holds is summed twice. A bound excludes them on its own, as NULL passes no comparison. */
                    ranges.Add(bounds.Count == 0 ? "first_execution_time IS NOT NULL" : string.Join(" AND ", bounds));
                }

                if (hold.NoHour) ranges.Add("first_execution_time IS NULL");
                var start0 = values.Add(scans[0].ScanStart);
                var end0 = values.Add(scans[0].ScanEnd);
                var start1 = values.Add(scans[1].ScanStart);
                var end1 = values.Add(scans[1].ScanEnd);
                var low = values.Add(scans[0].ScanStart < scans[1].ScanStart ? scans[0].ScanStart : scans[1].ScanStart);
                var high = values.Add(scans[0].ScanEnd > scans[1].ScanEnd ? scans[0].ScanEnd : scans[1].ScanEnd);
                /* The days a window takes from its files are not read for it: its filter leaves them out, and a row with no first_execution_time stays in. */
                string LeftOutOf(List<DateOnly> days)
                {
                    if (days.Count == 0) return "true";
                    var parts = new List<string>();
                    var sorted = days.OrderBy(d => d).ToList();
                    for (var i = 0; i < sorted.Count;)
                    {
                        var j = i;
                        while (j + 1 < sorted.Count && sorted[j + 1] == sorted[j].AddDays(1)) j++;
                        parts.Add($"(first_execution_time < {values.Add(sorted[i].ToDateTime(TimeOnly.MinValue))} OR first_execution_time >= {values.Add(sorted[j].AddDays(1).ToDateTime(TimeOnly.MinValue))})");
                        i = j + 1;
                    }

                    return $"(first_execution_time IS NULL OR ({string.Join(" AND ", parts)}))";
                }

                var skip0 = LeftOutOf(leftOut[0]);
                var skip1 = LeftOutOf(leftOut[1]);
                var text = DayIvSql(string.Join(" OR ", ranges.Select(r => $"({r})")), start0, end0, start1, end1, low, high, skip0, skip1)
                    .Replace("v_query_store_stats", QueryStoreReducedSource.Marker, StringComparison.Ordinal);
                using (var cmd = connection.CreateCommand())
                {
                    cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                    foreach (var value in values.Values) cmd.Parameters.Add(new DuckDBParameter { Value = value });
                    text = SecondaryReplicaScope.Apply(text, cmd, context, "PLAN_REGRESSION", "database_name", 2 + values.Values.Count);
                    text = source.Apply(cmd, text);
                    cmd.CommandText = plan.Apply(text, both.ScanStart);
                    await cmd.ExecuteNonQueryAsync(token);
                }

                long intervals;
                using (var count = connection.CreateCommand())
                {
                    count.CommandText = "SELECT count(*)::BIGINT FROM e2iv";
                    intervals = Convert.ToInt64(await count.ExecuteScalarAsync(token), CultureInfo.InvariantCulture);
                }

                using var part = connection.CreateCommand();
                part.CommandText = DayPartialSelectSql;
                using var reader = await part.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token)) sink.Add((Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), ReadPartial(reader)));
                return intervals;
            },
            token, QueryStoreReducedSource.Kind.PlanRegressionCost, HoldsDays);
    }
}
