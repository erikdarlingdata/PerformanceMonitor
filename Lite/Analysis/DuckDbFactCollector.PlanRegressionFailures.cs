using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The failure half of the PLAN_REGRESSION fact (#6267), Lite's twin of Darling's <c>PgFactCollector.PlanRegressionFailures</c>:
/// a query whose Aborted (timeout) or Exception (error) runs rose. The cost read counts Regular runs only, so a plan that
/// regresses into timeouts or errors was invisible to it. The rule and its constants are the shared
/// <see cref="PlanRegressionFailureRule"/>, the same ones Darling reads.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>
    /// The failure read: $1 server, $2 window start, $3 recent start, $4 recent hours, $5 baseline hours, $6 window end, then
    /// the secondary-database names. The interval dedup is the cost read's (the latest snapshot of each interval, per outcome),
    /// over the non-Regular rows only, and like it reads the rows collected by the window's end.
    /// </summary>
    internal static readonly string PlanRegressionFailureSql = $@"
WITH {FailureChain("", "v_query_store_stats", OneWindowFilters, "$3", "$4", "$5")}
{FailureResultSelect("", "$4", "$5")}
ORDER BY (recent_timeouts + recent_errors) DESC, database_name, query_id
LIMIT {PlanRegressionFailureRule.ReadLimit}";

    private const string OneWindowFilters = @"WHERE server_id = $1
    AND   execution_type_desc <> 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $6
    /*SEC*/
    /*DB*/";

    /// <summary>
    /// The failure read for two windows in one scan (#9994): the non-Regular rows of both windows are read once, and each window's
    /// dedup, aggregate and rule are the one-window statement's steps over them, so each window's rows are the rows its own statement
    /// returns, column for column. $1 server, $2 the earlier window start, $3 the later window end, then for each window (the first
    /// from $4, the second from $9) its start, its recent start, the recent hours, the baseline hours and its end, then the
    /// secondary-database names. The last column is <c>win</c> (0 the first window, 1 the second).
    /// </summary>
    internal static readonly string PlanRegressionFailurePairSql = BuildPlanRegressionFailurePairSql();

    private static string BuildPlanRegressionFailurePairSql()
    {
        string Window(int win, int firstParameter) => FailureChain(
            "_" + win, "nr",
            "WHERE last_execution_time >= $" + firstParameter + " AND collection_time <= $" + (firstParameter + 4),
            "$" + (firstParameter + 1), "$" + (firstParameter + 2), "$" + (firstParameter + 3));

        string Result(int win, int firstParameter)
        {
            var select = FailureResultSelect("_" + win, "$" + (firstParameter + 2), "$" + (firstParameter + 3));
            return $@"res_{win} AS
(
    {select}
    ORDER BY (recent_timeouts + recent_errors) DESC, database_name, query_id
    LIMIT {PlanRegressionFailureRule.ReadLimit}
)";
        }

        return $@"
WITH nr AS MATERIALIZED
(
    SELECT database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time, execution_type_desc,
           execution_count, last_execution_time, collection_time, collection_id
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   execution_type_desc <> 'Regular'
    AND   last_execution_time >= $2
    AND   collection_time <= $3
    /*SEC*/
    /*DB*/
),
{Window(0, 4)},
{Window(1, 9)},
{Result(0, 4)},
{Result(1, 9)}
SELECT *
FROM
(
    SELECT 0 AS win, * FROM res_0
    UNION ALL
    SELECT 1 AS win, * FROM res_1
)
ORDER BY win, (recent_timeouts + recent_errors) DESC, database_name, query_id";
    }

    /// <summary>
    /// The steps of one window's failure read, from the interval dedup to the rule: the CTEs <c>deduped</c>, <c>agg</c> and
    /// <c>flagged</c> (each named with <paramref name="tag"/>), reading <paramref name="source"/> under <paramref name="filters"/>. The
    /// one-window statement and each window of the two-window statement are built from this text, so they cannot drift apart.
    /// </summary>
    private static string FailureChain(string tag, string source, string filters, string recentStart, string recentHours, string baselineHours) => $@"deduped{tag} AS
(
    SELECT
        database_name,
        query_id,
        execution_type_desc,
        execution_count,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time, execution_type_desc
            ORDER BY collection_time DESC, execution_count DESC, collection_id DESC
        ) AS rn
    FROM {source}
    {filters}
),
agg{tag} AS
(
    SELECT database_name, query_id,
           COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted' AND last_execution_time >= {recentStart}), 0) AS recent_timeouts,
           COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted' AND last_execution_time < {recentStart}), 0) AS baseline_timeouts,
           COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception' AND last_execution_time >= {recentStart}), 0) AS recent_errors,
           COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception' AND last_execution_time < {recentStart}), 0) AS baseline_errors
    FROM deduped{tag}
    WHERE rn = 1
    GROUP BY database_name, query_id
),
flagged{tag} AS
(
    SELECT *,
           (recent_timeouts >= {PlanRegressionFailureRule.MinRecentRuns}
            AND (baseline_timeouts = 0 OR recent_timeouts::DOUBLE / {recentHours} >= {PlanRegressionFailureRule.RateMultiple} * baseline_timeouts::DOUBLE / {baselineHours})) AS timeouts_rise,
           (recent_errors >= {PlanRegressionFailureRule.MinRecentRuns}
            AND (baseline_errors = 0 OR recent_errors::DOUBLE / {recentHours} >= {PlanRegressionFailureRule.RateMultiple} * baseline_errors::DOUBLE / {baselineHours})) AS errors_rise
    FROM agg{tag}
)";

    /// <summary>The select over the steps <see cref="FailureChain"/> builds, up to the rows the rule flags, before their order.</summary>
    private static string FailureResultSelect(string tag, string recentHours, string baselineHours) => $@"SELECT database_name, query_id, recent_timeouts, baseline_timeouts, recent_errors, baseline_errors,
       timeouts_rise, errors_rise,
       (timeouts_rise AND (baseline_timeouts = 0 OR recent_timeouts::DOUBLE / {recentHours} >= {PlanRegressionFailureRule.HighMultiple} * baseline_timeouts::DOUBLE / {baselineHours})) AS timeouts_high,
       (errors_rise AND (baseline_errors = 0 OR recent_errors::DOUBLE / {recentHours} >= {PlanRegressionFailureRule.HighMultiple} * baseline_errors::DOUBLE / {baselineHours})) AS errors_high
FROM flagged{tag}
WHERE timeouts_rise OR errors_rise";

    /// <summary>The five values a window's failure read binds: its start, its recent start, the recent and baseline hours, and its end.</summary>
    private readonly record struct FailureWindowBounds(DateTime Start, DateTime RecentStart, double RecentHours, double BaselineHours, DateTime End)
    {
        internal static FailureWindowBounds For(AnalysisContext context)
        {
            var windowStart = context.TimeRangeStart.AddDays(-14);
            var recentStart = context.TimeRangeEnd.AddHours(-PlanRegressionFailureRule.RecentHours);
            return new FailureWindowBounds(
                windowStart, recentStart, PlanRegressionFailureRule.RecentHours, Math.Max(1.0, (recentStart - windowStart).TotalHours), context.TimeRangeEnd);
        }

        internal void AddTo(DuckDBCommand cmd)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = Start });
            cmd.Parameters.Add(new DuckDBParameter { Value = RecentStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = RecentHours });
            cmd.Parameters.Add(new DuckDBParameter { Value = BaselineHours });
            cmd.Parameters.Add(new DuckDBParameter { Value = End });
        }
    }

    /// <summary>
    /// Reads the queries whose timeouts or errors rose (#6267) on the caller's open connection. With <paramref name="databases"/> (#11484)
    /// the statement reads those databases' rows alone: every step of it stays inside one database (a query's rows and their dedup are
    /// its database's), so a database's rows are the same whichever databases are read beside it. Null reads every database.
    /// </summary>
    internal static async Task<List<PlanRegressionFailureRule.Failure>> ReadPlanRegressionFailuresAsync(
        DuckDBConnection connection, AnalysisContext context, ArchiveReadPlan plan, IReadOnlyList<string>? databases = null)
    {
        var window = FailureWindowBounds.For(context);

        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = window.Start });
        cmd.Parameters.Add(new DuckDBParameter { Value = window.RecentStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = window.RecentHours });
        cmd.Parameters.Add(new DuckDBParameter { Value = window.BaselineHours });
        cmd.Parameters.Add(new DuckDBParameter { Value = window.End });
        /* #7256: the plan is the cost read's (query_store_stats from the window start less 14 days, the same lower bound). */
        /* The names are collected text, so the predicate is written after every other rewrite (DatabaseFilter). */
        cmd.CommandText = plan.Apply(SecondaryReplicaScope.Apply(PlanRegressionFailureSql, cmd, context, "PLAN_REGRESSION", "database_name", 7))
            .Replace("/*DB*/", DatabaseFilter(databases), StringComparison.Ordinal);

        var rows = new List<PlanRegressionFailureRule.Failure>();
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-failures", context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(ReadFailureRow(reader, 0));
        }

        return rows;
    }

    private static PlanRegressionFailureRule.Failure ReadFailureRow(System.Data.Common.DbDataReader reader, int first) =>
        new(reader.GetString(first), ToInt64(reader.GetValue(first + 1)),
            ToInt64(reader.GetValue(first + 2)), ToInt64(reader.GetValue(first + 3)),
            ToInt64(reader.GetValue(first + 4)), ToInt64(reader.GetValue(first + 5)),
            reader.GetBoolean(first + 6), reader.GetBoolean(first + 7), reader.GetBoolean(first + 8), reader.GetBoolean(first + 9));

    /// <summary>
    /// Reads the failures of two windows of one server in one scan (#9994) on the caller's open connection: each window's rows are the
    /// rows <see cref="ReadPlanRegressionFailuresAsync"/> returns for it. The two windows share <paramref name="first"/>'s server and
    /// secondary-replica scope, and <paramref name="plan"/> is planned for the earlier of their starts.
    /// </summary>
    internal static async Task<(List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second)> ReadPlanRegressionFailuresForBothAsync(
        DuckDBConnection connection, AnalysisContext first, AnalysisContext second, ArchiveReadPlan plan, IReadOnlyList<string>? databases = null)
    {
        var a = FailureWindowBounds.For(first);
        var b = FailureWindowBounds.For(second);

        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = first.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = a.Start < b.Start ? a.Start : b.Start });
        cmd.Parameters.Add(new DuckDBParameter { Value = a.End > b.End ? a.End : b.End });
        a.AddTo(cmd);
        b.AddTo(cmd);
        cmd.CommandText = plan.Apply(SecondaryReplicaScope.Apply(PlanRegressionFailurePairSql, cmd, first, "PLAN_REGRESSION", "database_name", 14))
            .Replace("/*DB*/", DatabaseFilter(databases), StringComparison.Ordinal);

        var firstRows = new List<PlanRegressionFailureRule.Failure>();
        var secondRows = new List<PlanRegressionFailureRule.Failure>();
        using var reader = await cmd.ExecuteProfiledReaderAsync("plan-regression-failures", first.CancellationToken);
        while (await reader.ReadAsync(first.CancellationToken))
        {
            (Convert.ToInt32(reader.GetValue(0)) == 0 ? firstRows : secondRows).Add(ReadFailureRow(reader, 1));
        }

        return (firstRows, secondRows);
    }

    /// <summary>
    /// The failures the statement returns, in its order and up to its limit (#11484): the queries with the most recent failed runs
    /// first, the database's name (ordinal) and the query's id after. A database and a query id name one row, so the order is total.
    /// The rows of several slices of databases put through it are the rows one statement over all of them returns, because each
    /// slice keeps its own best <see cref="PlanRegressionFailureRule.ReadLimit"/> and a row of the best of the whole is among the best
    /// of the slice it is in.
    /// </summary>
    internal static List<PlanRegressionFailureRule.Failure> InFailureOrder(IEnumerable<PlanRegressionFailureRule.Failure> rows) =>
        rows.OrderByDescending(f => f.RecentTimeouts + f.RecentErrors)
            .ThenBy(f => f.DatabaseName, StringComparer.Ordinal)
            .ThenBy(f => f.QueryId)
            .Take(PlanRegressionFailureRule.ReadLimit)
            .ToList();

    /// <summary>
    /// Reads one window's failures (#6267) as <see cref="ReadPlanRegressionByDatabaseAsync{T}"/> reads the cost: the databases that hold
    /// a row that is not Regular are listed first, each with its rows, and the statement then runs over slices of them, each under a
    /// hold of the store's read lock of its own sized from the hold before it (<paramref name="holdTarget"/>, the one-window cost
    /// read's target when null), so a writer waiting for the lock gets in between two slices and no hold runs as long as the whole
    /// scan (#11484). The rows are the one statement's: every step of it stays inside one database. <paramref name="inFirstHold"/>
    /// runs inside the first hold (the one that lists the databases) before its first statement, <paramref name="inSlice"/> inside each
    /// slice's hold before its statement, and <paramref name="betweenSlices"/> before each hold after the first slice, holding no lock.
    /// A window with no such row runs its one statement over every database, which returns no row.
    /// </summary>
    internal static async Task<(List<PlanRegressionFailureRule.Failure> Rows, PlanRegressionStatementTime Time)> ReadPlanRegressionFailuresInSlicesAsync(
        DuckDbInitializer duckDb, AnalysisContext context, ArchiveReadPlan plan, TimeSpan? holdTarget, Action? betweenSlices, Action? inFirstHold,
        Action? inSlice = null)
    {
        var window = FailureWindowBounds.For(context);
        var (rows, time) = await ReadPlanRegressionByDatabaseAsync(
            duckDb, context, plan,
            (connection, databases, _) =>
            {
                inSlice?.Invoke();
                return ReadPlanRegressionFailuresAsync(connection, context, plan, databases);
            },
            betweenSlices, onlyDatabases: null, holdTarget, new PlanRegressionCostWindow(window.Start, window.End), reducedWindows: null,
            listFailures: true, inFirstHold: inFirstHold);
        return (InFailureOrder(rows), time);
    }

    /// <summary>
    /// The same read for both windows of a compare in one scan (#9994, #11484): the databases are listed over the two windows' union,
    /// and each slice's statement reads both windows' failures of its databases. Each window's rows are the rows its own statement
    /// returns (<see cref="InFailureOrder"/>).
    /// </summary>
    internal static async Task<(List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second, PlanRegressionStatementTime Time)>
        ReadPlanRegressionFailuresForBothInSlicesAsync(
            DuckDbInitializer duckDb, AnalysisContext first, AnalysisContext second, ArchiveReadPlan plan, TimeSpan? holdTarget,
            Action? betweenSlices, Action? inFirstHold, Action? inSlice = null)
    {
        var a = FailureWindowBounds.For(first);
        var b = FailureWindowBounds.For(second);
        var union = new PlanRegressionCostWindow(a.Start < b.Start ? a.Start : b.Start, a.End > b.End ? a.End : b.End);
        var (rows, time) = await ReadPlanRegressionByDatabaseAsync<(int Win, PlanRegressionFailureRule.Failure Row)>(
            duckDb, first, plan,
            async (connection, databases, _) =>
            {
                inSlice?.Invoke();
                var (firstRows, secondRows) = await ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan, databases);
                return firstRows.Select(r => (0, r)).Concat(secondRows.Select(r => (1, r))).ToList();
            },
            betweenSlices, onlyDatabases: null, holdTarget, union, reducedWindows: null, listFailures: true, inFirstHold: inFirstHold);
        return (InFailureOrder(rows.Where(r => r.Win == 0).Select(r => r.Row)), InFailureOrder(rows.Where(r => r.Win == 1).Select(r => r.Row)), time);
    }
}
