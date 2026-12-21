using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The failures read in slices of collection time, a compare's of both windows (#9994) and a window's own (#11656). A database predicate
/// cannot skip Parquet archive data, so slices of databases decode the whole window once per slice. A collection time predicate skips row
/// groups outside the slice, so the slices add up to one scan. A read whose plan reads archive files takes its rows from the reduced source
/// (#11734, <see cref="QueryStoreReducedSource.Kind.Failures"/>), normally in one hold.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>The days the first slice of a compare's failures read spans, before a hold has said how long a day of rows takes.</summary>
    private const double FailureSliceStartDays = 2.0;

    /// <summary>The fewest days a slice spans: a slow hold shrinks the slices to this width and no further, so the statement count is bounded by the windows' days.</summary>
    private const double FailureSliceMinDays = 1.0;

    /// <summary>The most days a slice spans.</summary>
    private const double FailureSliceMaxDays = 8.0;

    /// <summary>
    /// The most days the first slice spans on the reduced source (#11734) when no source reads raw whole, so the usual union is one hold. A longer
    /// union is cut here and later slices follow the width rule. When any source reads raw whole, the first slice is
    /// <see cref="FailureSliceStartDays"/> wide.
    /// </summary>
    private const double FailureSliceReducedFirstMaxDays = 35.0;

    /// <summary>The lower bound of the first slice: no row is collected before it, so the first slice has no lower edge.</summary>
    private static readonly DateTime FailureSliceOpenBelow = new(1970, 1, 1);

    /// <summary>The upper bound of the last slice: no row is collected after it, so the last slice has no upper edge.</summary>
    private static readonly DateTime FailureSliceOpenAbove = new(9000, 1, 1);

    /// <summary>
    /// One slice of the compare's failure read: each window's interval-dedup winner among the non-Regular rows of the slice. $1 server, $2 the earlier
    /// window start, $3 the later window end, $4 the slice start (inclusive), $5 its end (exclusive), then each window's start and end
    /// (first from $6, second from $8), then the secondary-database names. The first column <c>win</c> is 0 or 1. The winners are the rows
    /// <see cref="FailureChain"/>'s dedup keeps over the slice, so a client keeping the best winner per interval over all slices
    /// gets the dedup's rows and runs the rest of the statement over them (<see cref="FailuresThatRose"/>).
    /// </summary>
    internal static readonly string PlanRegressionFailureSliceSql = BuildPlanRegressionFailureSliceSql(2);

    /// <summary>
    /// The slice statement of a window read on its own (#11656): <see cref="PlanRegressionFailureSliceSql"/> with its first window
    /// alone, so $1 to $5 are the same, the window's start and end are $6 and $7, and the secondary-database names follow from $8.
    /// </summary>
    internal static readonly string PlanRegressionFailureOneWindowSliceSql = BuildPlanRegressionFailureSliceSql(1);

    private static string BuildPlanRegressionFailureSliceSql(int windows)
    {
        static string Winners(int win, int firstParameter) => $@"winners_{win} AS
(
    SELECT {IntervalWinnerColumns},
           ROW_NUMBER() OVER
           (
               PARTITION BY {IntervalKeyColumns}
               ORDER BY {IntervalDedupOrder}
           ) AS rn
    FROM nr
    WHERE last_execution_time >= ${firstParameter} AND collection_time <= ${firstParameter + 1}
)";

        return $@"
WITH nr AS MATERIALIZED
(
    SELECT {IntervalWinnerColumns}
    FROM {QueryStoreReducedSource.Marker}
    WHERE server_id = $1
    AND   execution_type_desc <> 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    AND   collection_time >= $4
    AND   collection_time < $5
    /*SEC*/
),
{Winners(0, 6)}{(windows == 2 ? ",\n" + Winners(1, 8) : "")}
SELECT 0 AS win, {IntervalWinnerColumns} FROM winners_0 WHERE rn = 1{(windows == 2 ? "\nUNION ALL\nSELECT 1 AS win, " + IntervalWinnerColumns + " FROM winners_1 WHERE rn = 1" : "")}";
    }

    /// <summary>The columns of one interval's key: a snapshot of an interval is a row with these values (<see cref="FailureInterval"/>).</summary>
    private readonly record struct FailureInterval(
        string DatabaseName, long QueryId, long? PlanId, string? ReplicaRole, long? RuntimeStatsIntervalId, DateTime? FirstExecutionTime,
        string ExecutionType);

    /// <summary>The snapshot of an interval that the dedup keeps, whole: the columns the rule reads and the three it ranks snapshots by.</summary>
    private readonly record struct FailureWinner(
        FailureInterval Interval, long? ExecutionCount, DateTime LastExecutionTime, DateTime CollectionTime, long? CollectionId);

    /// <summary>
    /// True when <paramref name="candidate"/> ranks above <paramref name="kept"/> in the dedup's order: later collection time, then larger
    /// execution count, then larger collection id, NULL below every number as the descending order puts it.
    /// </summary>
    private static bool OutranksInDedup(in FailureWinner candidate, in FailureWinner kept)
    {
        var byTime = candidate.CollectionTime.CompareTo(kept.CollectionTime);
        if (byTime != 0) return byTime > 0;
        var byCount = CompareNullLowest(candidate.ExecutionCount, kept.ExecutionCount);
        if (byCount != 0) return byCount > 0;
        return CompareNullLowest(candidate.CollectionId, kept.CollectionId) > 0;
    }

    private static int CompareNullLowest(long? x, long? y) =>
        x is null ? (y is null ? 0 : -1) : (y is null ? 1 : x.Value.CompareTo(y.Value));

    private sealed class FailureCounts
    {
        internal long RecentTimeouts;
        internal long BaselineTimeouts;
        internal long RecentErrors;
        internal long BaselineErrors;
    }

    /// <summary>
    /// The queries whose timeouts or errors rose in one window, from the dedup winners of its intervals, through the statement's aggregate, rise
    /// and high steps (<see cref="FailureChain"/>, <see cref="FailureResultSelect"/>). A NULL execution count counts nothing. The rows are in no order.
    /// </summary>
    private static List<PlanRegressionFailureRule.Failure> FailuresThatRose(IEnumerable<FailureWinner> winners, FailureWindowBounds window)
    {
        var byQuery = new Dictionary<(string DatabaseName, long QueryId), FailureCounts>();
        foreach (var winner in winners)
        {
            var key = (winner.Interval.DatabaseName, winner.Interval.QueryId);
            if (!byQuery.TryGetValue(key, out var counts)) byQuery[key] = counts = new FailureCounts();
            var runs = winner.ExecutionCount ?? 0;
            var recent = winner.LastExecutionTime >= window.RecentStart;
            switch (winner.Interval.ExecutionType)
            {
                case "Aborted":
                    if (recent) counts.RecentTimeouts += runs; else counts.BaselineTimeouts += runs;
                    break;
                case "Exception":
                    if (recent) counts.RecentErrors += runs; else counts.BaselineErrors += runs;
                    break;
            }
        }

        var rows = new List<PlanRegressionFailureRule.Failure>();
        foreach (var ((databaseName, queryId), counts) in byQuery)
        {
            var timeoutsRise = Rises(counts.RecentTimeouts, counts.BaselineTimeouts, PlanRegressionFailureRule.RateMultiple, window);
            var errorsRise = Rises(counts.RecentErrors, counts.BaselineErrors, PlanRegressionFailureRule.RateMultiple, window);
            if (!timeoutsRise && !errorsRise) continue;
            var timeoutsHigh = timeoutsRise && RatesAtLeast(counts.RecentTimeouts, counts.BaselineTimeouts, PlanRegressionFailureRule.HighMultiple, window);
            var errorsHigh = errorsRise && RatesAtLeast(counts.RecentErrors, counts.BaselineErrors, PlanRegressionFailureRule.HighMultiple, window);
            rows.Add(new PlanRegressionFailureRule.Failure(
                databaseName, queryId, counts.RecentTimeouts, counts.BaselineTimeouts, counts.RecentErrors, counts.BaselineErrors,
                timeoutsRise, errorsRise, timeoutsHigh, errorsHigh));
        }

        return rows;
    }

    /// <summary>A rise: at least <see cref="PlanRegressionFailureRule.MinRecentRuns"/> recent runs, and a recent rate at least <paramref name="multiple"/> times the baseline's, or no baseline run.</summary>
    private static bool Rises(long recent, long baseline, int multiple, FailureWindowBounds window) =>
        recent >= PlanRegressionFailureRule.MinRecentRuns && RatesAtLeast(recent, baseline, multiple, window);

    /// <summary>No baseline run, or a recent per-hour rate at least <paramref name="multiple"/> times the baseline's.</summary>
    private static bool RatesAtLeast(long recent, long baseline, int multiple, FailureWindowBounds window) =>
        baseline == 0 || (double)recent / window.RecentHours >= multiple * (double)baseline / window.BaselineHours;

    /// <summary>
    /// Reads the failures of two windows of one server for a compare (#9994, #11484) in day-aligned slices of collection time over the windows'
    /// union, the first open below and the last open above. Each slice runs under its own hold of the store's read lock, so a waiting writer gets
    /// in between slices. Each window's rows equal <see cref="ReadPlanRegressionFailuresForBothAsync"/>'s, column for column and in its order.
    /// <para>
    /// The first slice spans <see cref="FailureSliceStartDays"/> days, or on the reduced source (#11734) the whole union up to
    /// <see cref="FailureSliceReducedFirstMaxDays"/> when no source reads raw whole (<see cref="QueryStoreReducedSource.ReadsRawArchiveFiles"/>).
    /// A hold builds its own source in its read transaction, so a derived file it names cannot be replaced before its statement reads it.
    /// Each next slice spans the days the last hold's time says <paramref name="holdTarget"/> can read, between
    /// <see cref="FailureSliceMinDays"/> and <see cref="FailureSliceMaxDays"/>. The hold's time is the test seams' when one is set
    /// (<see cref="SetHoldTimeForTests"/>, <see cref="SetHoldActualForTests"/>), else the time it ran.
    /// </para>
    /// <paramref name="inFirstHold"/> runs inside the first hold before its statement, <paramref name="inSlice"/> inside each slice's hold
    /// before its statement, and <paramref name="betweenSlices"/> before each later hold, holding no lock. The time returned is the read's
    /// lock waits, statements, longest hold, and rows.
    /// </summary>
    internal static async Task<(List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second, PlanRegressionStatementTime Time)>
        ReadPlanRegressionFailuresForBothInSlicesAsync(
            DuckDbInitializer duckDb, AnalysisContext first, AnalysisContext second, ArchiveReadPlan plan, TimeSpan? holdTarget,
            Action? betweenSlices, Action? inFirstHold, Action? inSlice = null)
    {
        var (rows, time) = await ReadPlanRegressionFailuresInTimeSlicesAsync(
            duckDb, first, plan, [FailureWindowBounds.For(first), FailureWindowBounds.For(second)], holdTarget, betweenSlices, inFirstHold, inSlice);
        return (rows[0], rows[1], time);
    }

    /// <summary>
    /// Reads one window's failures (#6267, #11656) in the slices of <see cref="ReadPlanRegressionFailuresForBothInSlicesAsync"/> with the
    /// one-window slice statement (<see cref="PlanRegressionFailureOneWindowSliceSql"/>). <paramref name="holdTarget"/> defaults to
    /// <see cref="PlanRegressionComparePairHoldTarget"/>. The rows equal <see cref="ReadPlanRegressionFailuresByDatabaseAsync"/>'s, in its order.
    /// <paramref name="inFirstHold"/> runs inside the first slice's hold before its statement, <paramref name="inSlice"/> inside each slice's
    /// hold, and <paramref name="betweenSlices"/> before each later hold, holding no lock.
    /// </summary>
    internal static async Task<(List<PlanRegressionFailureRule.Failure> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionFailuresInSlicesAsync(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan, TimeSpan? holdTarget, Action? betweenSlices, Action? inFirstHold,
        Action? inSlice = null, CancellationToken? token = null)
    {
        var (rows, time) = await ReadPlanRegressionFailuresInTimeSlicesAsync(
            duckDb, context, plan, [FailureWindowBounds.For(context)], holdTarget, betweenSlices, inFirstHold, inSlice, token);
        return (rows[0], time);
    }

    /// <summary>
    /// The slices of collection time over <paramref name="windows"/> (one or two, the first window's rows first), for
    /// <see cref="ReadPlanRegressionFailuresForBothInSlicesAsync"/> and <see cref="ReadPlanRegressionFailuresInSlicesAsync"/>.
    /// <paramref name="context"/> gives the server, the secondary-replica scope and the call's token.
    /// </summary>
    private static async Task<(List<PlanRegressionFailureRule.Failure>[] Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionFailuresInTimeSlicesAsync(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan, FailureWindowBounds[] windows, TimeSpan? holdTarget,
        Action? betweenSlices, Action? inFirstHold, Action? inSlice, CancellationToken? ownToken = null)
    {
        var unionStart = windows[0].Start;
        var unionEnd = windows[0].End;
        foreach (var window in windows)
        {
            if (window.Start < unionStart) unionStart = window.Start;
            if (window.End > unionEnd) unionEnd = window.End;
        }

        var target = holdTarget ?? PlanRegressionComparePairHoldTarget;
        /* #11246: a window's own read that runs beside the cost read ends with the pass's token or with the pass's own cancel of it. */
        var token = ownToken ?? context.CancellationToken;

        var time = default(PlanRegressionStatementTime);
        var winners = new Dictionary<FailureInterval, FailureWinner>[windows.Length];
        for (var i = 0; i < winners.Length; i++) winners[i] = new Dictionary<FailureInterval, FailureWinner>();
        var day = unionStart.Date;

        /* #11734: a read with archive files in its plan takes each slice's rows from the reduced source (the derived files, the raw rows of the
           sources with none and of the keys a window cuts), where a raw slice opens every kept archive file whatever its width. The source is
           built inside each hold, in the hold's read transaction, so the files it names are the files the statement reads. The first hold
           decides its slice's end from the source it is given: when the source reads no source raw whole (the raw reads of the keys a window cuts
           are bounded by collection times and do not count), the first slice spans the union (up to FailureSliceReducedFirstMaxDays), so a read
           normally builds it once. When it reads any source raw whole, the first slice is FailureSliceStartDays wide, so that hold reads two days
           of those rows and the width rule shrinks or widens every slice after it. Every slice after the first follows the rule below. A plan
           that reads the hot table alone has no archive file to open and slices as it always has. */
        var reduced = !plan.IsHot("query_store_stats");
        var reducedWindows = windows.Select(w => new QueryStoreReducedSource.Window(w.Start, w.End)).ToList();
        var width = FailureSliceStartDays;
        var firstSlice = true;

        while (day <= unionEnd)
        {
            var sliceFrom = firstSlice ? FailureSliceOpenBelow : day;
            var next = day;
            var sliceTo = FailureSliceOpenAbove;

            /* The slice's width, its end and the day the next slice starts from: set before the statement runs, from the first hold's source. */
            void SetSliceEnd(QueryStoreReducedSource? source)
            {
                if (firstSlice && source is not null && !source.ReadsRawArchiveFiles)
                    width = Math.Min(FailureSliceReducedFirstMaxDays, Math.Max(FailureSliceStartDays, (unionEnd.Date - day).TotalDays + 1));
                next = day.AddDays(Math.Max(1, (int)Math.Round(width)));
                sliceTo = next > unionEnd ? FailureSliceOpenAbove : next;
            }

            if (!firstSlice) betweenSlices?.Invoke();
            var waitStarted = Stopwatch.GetTimestamp();
            /* #10673: a writer that polls for the lock gets the gap between two holds before the read asks for the next. */
            if (!firstSlice) await duckDb.YieldToPollingWriterAsync(token);

            List<(int Win, FailureWinner Winner)> sliceRows;
            TimeSpan held;
            {
                using var readLock = duckDb.AcquireReadLock(token);
                var heldFrom = Stopwatch.GetTimestamp();
                time.Wait += Stopwatch.GetElapsedTime(waitStarted, heldFrom);
                using var connection = duckDb.CreateConnection();
                await connection.OpenAsync(token);

                var statementFrom = Stopwatch.GetTimestamp();
                if (firstSlice) inFirstHold?.Invoke();
                inSlice?.Invoke();
                if (reduced)
                {
                    sliceRows = await QueryStoreReducedSource.RunAsync(
                        connection, duckDb, plan, context.ServerId, reducedWindows,
                        source =>
                        {
                            SetSliceEnd(source);
                            return ReadFailureSliceAsync(connection, context, plan, unionStart, unionEnd, sliceFrom, sliceTo, windows, source, token);
                        },
                        token, QueryStoreReducedSource.Kind.Failures);
                }
                else
                {
                    SetSliceEnd(null);
                    sliceRows = await ReadFailureSliceAsync(connection, context, plan, unionStart, unionEnd, sliceFrom, sliceTo, windows, null, token);
                }
                time.Statement += Stopwatch.GetElapsedTime(statementFrom);
                held = Stopwatch.GetElapsedTime(heldFrom);
            }

            if (held > time.Held) time.Held = held;
            time.Rows += sliceRows.Count;
            foreach (var (win, winner) in sliceRows)
            {
                var kept = winners[win];
                if (!kept.TryGetValue(winner.Interval, out var best) || OutranksInDedup(winner, best)) kept[winner.Interval] = winner;
            }

            var keptRows = 0L;
            foreach (var kept in winners) keptRows += kept.Count;
            var counted = s_holdTime.Value?.Invoke(sliceRows.Count, keptRows) ?? s_holdActual.Value ?? held;
            width = counted > TimeSpan.Zero
                ? Math.Clamp(width * target.TotalMicroseconds / counted.TotalMicroseconds, FailureSliceMinDays, FailureSliceMaxDays)
                : FailureSliceMaxDays;
            firstSlice = false;
            day = next;
        }

        var rows = new List<PlanRegressionFailureRule.Failure>[windows.Length];
        for (var i = 0; i < rows.Length; i++) rows[i] = InFailureOrder(FailuresThatRose(winners[i].Values, windows[i]));
        return (rows, time);
    }

    /// <summary>
    /// Runs the slice statement of <paramref name="windows"/> (<see cref="PlanRegressionFailureSliceSql"/> for two,
    /// <see cref="PlanRegressionFailureOneWindowSliceSql"/> for one) for [<paramref name="sliceFrom"/>, <paramref name="sliceTo"/>)
    /// on the caller's open connection. With a <paramref name="source"/> (#11734) it reads that in place of the archive's raw files.
    /// </summary>
    private static async Task<List<(int Win, FailureWinner Winner)>> ReadFailureSliceAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, DateTime unionStart, DateTime unionEnd,
        DateTime sliceFrom, DateTime sliceTo, FailureWindowBounds[] windows, QueryStoreReducedSource? source, CancellationToken token)
    {
        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = unionStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = unionEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = sliceFrom });
        cmd.Parameters.Add(new DuckDBParameter { Value = sliceTo });
        foreach (var window in windows)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = window.Start });
            cmd.Parameters.Add(new DuckDBParameter { Value = window.End });
        }

        var sql = windows.Length == 1 ? PlanRegressionFailureOneWindowSliceSql : PlanRegressionFailureSliceSql;
        /* #7256: the plan is the cost read's (query_store_stats from the window start less 14 days, the same lower bound). */
        var text = SecondaryReplicaScope.Apply(sql, cmd, context, "PLAN_REGRESSION", "database_name", 6 + 2 * windows.Length);
        /* #11734: the source's parameters follow the statement's own, and it replaces the marker before the plan rewrites the views. */
        if (source is not null) text = source.Apply(cmd, text);
        cmd.CommandText = plan.Apply(text, unionStart);

        var rows = new List<(int Win, FailureWinner Winner)>();
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-failures", token);
        while (await reader.ReadAsync(token))
        {
            var interval = new FailureInterval(
                reader.GetString(1), ToInt64(reader.GetValue(2)), NullableInt64(reader, 3),
                reader.IsDBNull(4) ? null : reader.GetString(4), NullableInt64(reader, 5),
                reader.IsDBNull(6) ? null : reader.GetDateTime(6), reader.GetString(7));
            rows.Add((Convert.ToInt32(reader.GetValue(0)),
                new FailureWinner(interval, NullableInt64(reader, 8), reader.GetDateTime(9), reader.GetDateTime(10), NullableInt64(reader, 11))));
        }

        return rows;
    }

    private static long? NullableInt64(System.Data.Common.DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : ToInt64(reader.GetValue(ordinal));
}
