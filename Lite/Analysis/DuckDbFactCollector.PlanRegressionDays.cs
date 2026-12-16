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
/// those days, dedupes each interval and folds it to plan sums for each window, with the statements the bucket path folds with
/// (<c>IvSql</c> and <c>PartialSelectSql</c>) over the reduced source in place of the raw view. The holds are made of whole days sized
/// from the map's row counts against the compare's hold target, and a day priced past the ceiling is split by hour. After the last hold the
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
    /// The holds of a read by day, from the rows each hour holds (<paramref name="hourRows"/>, the derived files' and the hot table's) and the
    /// rows with no first_execution_time. A day is one unit when its rows are priced inside the ceiling, else its hours are, and units that follow one another
    /// share a hold while the hold's rows are priced inside <paramref name="target"/>. The holds' ranges tile the whole axis (the first is open below
    /// and the last open above), so a row the counts missed is still read, only unpriced. Null with a reason when a unit alone is priced past the ceiling:
    /// an hour or the rows with no first_execution_time cannot be split, so the keyed read answers.
    /// </summary>
    internal static List<PlanRegressionDayHold>? PlanDayHolds(
        IReadOnlyDictionary<DateTime, long> hourRows, long noHourRows, double fixedMicros, double rowMicros, TimeSpan target, out string reason)
    {
        reason = "";
        var ceiling = PlanRegressionOneSampleHoldCeiling(target);
        long RowsFor(TimeSpan limit) => (long)Math.Max(1, Math.Floor((limit.TotalMicroseconds - fixedMicros) / rowMicros));
        var targetRows = RowsFor(target);
        var ceilingRows = RowsFor(ceiling);

        var units = new List<(DateTime From, long Rows)>();
        foreach (var day in hourRows.GroupBy(h => h.Key.Date).OrderBy(g => g.Key))
        {
            var rows = day.Sum(h => h.Value);
            if (rows <= ceilingRows) units.Add((day.Key, rows));
            else units.AddRange(day.OrderBy(h => h.Key).Select(h => (h.Key, h.Value)));
        }

        if (units.Any(u => u.Rows > ceilingRows) || noHourRows > ceilingRows)
        {
            reason = "an hour, or the rows with no first_execution_time, is priced past the ceiling";
            return null;
        }

        var packs = new List<List<(DateTime From, long Rows)>>();
        List<(DateTime From, long Rows)>? current = null;
        var currentRows = 0L;
        foreach (var unit in units)
        {
            if (current is null || currentRows + unit.Rows > targetRows)
            {
                current = [];
                currentRows = 0;
                packs.Add(current);
            }

            current.Add(unit);
            currentRows += unit.Rows;
        }

        var holds = new List<PlanRegressionDayHold>();
        if (noHourRows > 0) holds.Add(new PlanRegressionDayHold(null, null, false, true, noHourRows));
        if (packs.Count == 0)
        {
            holds.Add(new PlanRegressionDayHold(null, null, true, false, 0));
            return holds;
        }

        for (var i = 0; i < packs.Count; i++)
        {
            holds.Add(new PlanRegressionDayHold(
                i == 0 ? null : packs[i][0].From, i == packs.Count - 1 ? null : packs[i + 1][0].From, true, false, packs[i].Sum(u => u.Rows)));
        }

        return holds;
    }

    /// <summary>A test seam: true sends every compare to the keyed read, for the tests that read the keyed read's holds.</summary>
    internal bool PlanRegressionByDaysOffForTests { get; set; }

    /// <summary>A test seam: the holds the last read by day took when it answered.</summary>
    internal int PlanRegressionDayHoldsForTests { get; private set; }

    private const string DayPartialTableSql = @"CREATE OR REPLACE TEMP TABLE e2p (win INTEGER, database_name VARCHAR, query_id BIGINT, replica_role VARCHAR, query_hash VARCHAR, plan_id BIGINT,
    query_plan_hash VARCHAR, execs BIGINT, cpu_num DOUBLE, dur_num DOUBLE, last_exec TIMESTAMP, forced BOOLEAN, fail BIGINT, text_id BIGINT, rc_count BIGINT, n BIGINT, rc_num DOUBLE)";

    /// <summary>
    /// Reads the cost statement's rows for a compare's two windows by day (#11484): the rows <see cref="ReadPlanRegressionPairByBucketsAsync"/> and the
    /// keyed read return. Returns null, and logs why, when it cannot answer and the keyed read must: the plan reads the hot table alone, a source has no
    /// derived file, a hold cannot be priced, a reset replaced the store's files between two holds, or a fault. A cancellation is not a fault. One line
    /// names the path that answered, its holds, its rows and its longest hold.
    /// </summary>
    internal async Task<(List<WindowedPlanRegression> Rows, PlanRegressionStatementTime Time)?> ReadPlanRegressionPairByDaysAsync(
        AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, PlanRegressionCostWindow firstScan, PlanRegressionCostWindow secondScan)
    {
        var duckDb = _duckDb;
        var token = context.CancellationToken;
        var time = default(PlanRegressionStatementTime);
        var holds = 0;
        long rowsRead = 0;
        var longest = TimeSpan.Zero;
        var started = Stopwatch.GetTimestamp();
        string Line(string path) => string.Create(CultureInfo.InvariantCulture,
            $"Plan regression by-day read for server {context.ServerId}: {path}, {holds} holds, {rowsRead} rows, longest hold {(long)longest.TotalMilliseconds} ms, {(long)Stopwatch.GetElapsedTime(started).TotalMilliseconds} ms in all");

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
            foreach (var path in derivedPaths)
            {
                /* A file wholly outside both windows holds no row either passes: the source drops it, so its days are not priced. */
                if (QueryStoreReducedSource.KeptBoundsOf(path, QueryStoreReducedSource.Kind.PlanRegressionCost) is { } bounds && sourceWindows.All(bounds.AllOut)) continue;
                var days = QueryStoreDayMap.TryGet(path) ?? throw new DayReadDeclined("a derived file's day map was replaced");
                foreach (var entry in days.Entries.Where(e => e.ServerId == context.ServerId))
                {
                    if (entry.Hour is { } hour) hourRows[hour] = hourRows.GetValueOrDefault(hour) + entry.Rows;
                    else noHourRows += entry.Rows;
                }
            }

            var strings = BucketCache.State(duckDb);
            var generation = BucketCache.GenerationOf(strings);
            var holdNumber = 0;

            /* One hold of the store's read lock and one connection. A hold that finds the store's generation changed since the read began (a reset
               or a restore replaced the files) ends the read: the keyed read answers. */
            async Task HoldAsync(Func<DuckDBConnection, Task<long>> body)
            {
                if (BucketCompareBetweenHoldsForTests is { } between) await between(++holdNumber, token);
                token.ThrowIfCancellationRequested();
                var waitFrom = Stopwatch.GetTimestamp();
                using var readLock = duckDb.AcquireReadLock(token);
                var heldFrom = Stopwatch.GetTimestamp();
                time.Wait += Stopwatch.GetElapsedTime(waitFrom, heldFrom);
                if (BucketCache.GenerationOf(strings) != generation) throw new DayReadDeclined("the store's generation changed (a reset or a restore)");
                using var connection = duckDb.CreateConnection();
                await connection.OpenAsync(token);
                var rows = await body(connection);
                var held = Stopwatch.GetElapsedTime(heldFrom);
                time.Statement += held;
                if (held > longest) longest = held;
                holds++;
                rowsRead += rows;
            }

            /* The hot table's rows by hour, the one hold that lists them (the files' hours are known from the map): a day only the hot table holds has no
               other count. */
            await HoldAsync(async connection =>
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"SELECT date_trunc('hour', first_execution_time), count(*)::BIGINT FROM query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND last_execution_time >= $2 AND collection_time <= $3
GROUP BY 1";
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
                using var reader = await cmd.ExecuteReaderAsync(token);
                long read = 0;
                while (await reader.ReadAsync(token))
                {
                    var count = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                    read += count;
                    if (reader.IsDBNull(0)) noHourRows += count;
                    else
                    {
                        var hour = Convert.ToDateTime(reader.GetValue(0), CultureInfo.InvariantCulture);
                        hourRows[hour] = hourRows.GetValueOrDefault(hour) + count;
                    }
                }

                return read;
            });

            var target = PlanRegressionHoldTargetForTests ?? PlanRegressionComparePairHoldTarget;
            var dayHolds = PlanDayHolds(
                hourRows, noHourRows, PlanRegressionStatementFixedCost.TotalMicroseconds, PlanRegressionStatementRowMicroseconds, target, out var priceReason)
                ?? throw new DayReadDeclined(priceReason);

            var sums = new[]
            {
                new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
                new Dictionary<(string, long, string?, long?, string?, string?), BucketPartial>(),
            };
            foreach (var dayHold in dayHolds)
            {
                var partials = new List<(int Win, BucketPartial Row)>();
                await HoldAsync(connection => ReadDayHoldAsync(connection, context, plan, both, scans, sourceWindows, dayHold, partials));
                foreach (var win in new[] { 0, 1 }) MergeInto(sums[win], partials.Where(p => p.Win == win).Select(p => p.Row).ToList());
            }

            /* No lock is held here: the sums of every hold are one row for each plan key and window. The statement's own tail ranks them in one hold. */
            var result = new List<WindowedPlanRegression>();
            await HoldAsync(async connection =>
            {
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

                using (var finalCmd = connection.CreateCommand())
                {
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
            PlanRegressionDayHoldsForTests = holds;
            AppLogger.Info("DuckDbFactCollector", Line("answered by days"));
            return (result, time);
        }
        catch (DayReadDeclined declined)
        {
            AppLogger.Info("DuckDbFactCollector", Line($"not used ({declined.Message}), the keyed read answers"));
            return null;
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, token))
        {
            AppLogger.Warn("DuckDbFactCollector", Line($"faulted ({ex.GetType().Name}: {ex.Message}), the keyed read answers"));
            return null;
        }
    }

    /// <summary>
    /// One hold of the read by day, on the hold's connection: builds the reduced source for both windows over the derived files that hold the
    /// hold's days, then for each window folds the intervals of the hold's range to plan sums (<c>IvSql</c>, <c>PartialSelectSql</c>). Returns the
    /// intervals read.
    /// </summary>
    private async Task<long> ReadDayHoldAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, PlanRegressionCostWindow both, PlanRegressionCostWindow[] scans,
        List<QueryStoreReducedSource.Window> sourceWindows, PlanRegressionDayHold hold, List<(int Win, BucketPartial Row)> sink)
    {
        var token = context.CancellationToken;

        /* The hold opens the files that hold its days and no other: a file the map does not know (one built since the read began) is opened. */
        bool HoldsDays(string derivedPath) =>
            QueryStoreDayMap.TryGet(derivedPath) is not { } days || days.HoldsAny(context.ServerId, hold.Timed, hold.From, hold.To, hold.NoHour);

        return await QueryStoreReducedSource.RunAsync(
            connection, _duckDb, plan, context.ServerId, sourceWindows,
            async source =>
            {
                long intervals = 0;
                for (var win = 0; win < scans.Length; win++)
                {
                    var values = new SqlParams();
                    var ranges = new List<string>();
                    if (hold.Timed)
                    {
                        var bounds = new List<string>();
                        if (hold.From is { } from) bounds.Add($"first_execution_time >= {values.Add(from)}");
                        if (hold.To is { } to) bounds.Add($"first_execution_time < {values.Add(to)}");
                        ranges.Add(bounds.Count == 0 ? "true" : string.Join(" AND ", bounds));
                    }

                    if (hold.NoHour) ranges.Add("first_execution_time IS NULL");
                    var filter = $"AND last_execution_time >= {values.Add(scans[win].ScanStart)} AND collection_time <= {values.Add(scans[win].ScanEnd)}";
                    var text = IvSql(string.Join(" OR ", ranges.Select(r => $"({r})")), BucketHours, filter)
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

                    using (var count = connection.CreateCommand())
                    {
                        count.CommandText = "SELECT count(*)::BIGINT FROM e2iv";
                        intervals += Convert.ToInt64(await count.ExecuteScalarAsync(token), CultureInfo.InvariantCulture);
                    }

                    using (var part = connection.CreateCommand())
                    {
                        part.CommandText = PartialSelectSql;
                        using var reader = await part.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) sink.Add((win, ReadPartial(reader)));
                    }

                    using var drop = connection.CreateCommand();
                    drop.CommandText = "DROP TABLE IF EXISTS e2iv";
                    await drop.ExecuteNonQueryAsync(token);
                }

                return intervals;
            },
            token, QueryStoreReducedSource.Kind.PlanRegressionCost, HoldsDays);
    }
}
