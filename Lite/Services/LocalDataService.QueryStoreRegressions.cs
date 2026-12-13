/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>One Query Store regression row - the DuckDB twin of Darling's
/// <c>DarlingQueryStoreRegressionReader.RegressionRow</c>. Durations and CPU are ms (converted from the
/// stored microseconds); the percents are plain deltas. Logical reads are not reported (#5506, #6268): they are not a
/// useful metric.
/// <para>Both percents are NULLABLE (#3541 A12, contract rule 5). Each divides through
/// <c>NULLIF(baseline, 0)</c>, so a query whose baseline side is 0 has no ratio: the SQL returns NULL, and the reader used
/// to coerce it to 0, which published the most dramatic possible regression as "no change". NULL stays NULL here and the
/// tool says why. A row flagged only for timeouts or errors can have no Regular runs on a side, so it has no cost comparison
/// and both percents are NULL.</para>
/// <para>#6268: <see cref="Aborted"/> and <see cref="Exception"/> are the other two groups of runs, beside the Regular figures
/// above; <see cref="RegressionReason"/> says which of cost, timeouts and errors flagged the row.</para></summary>
public sealed class QueryStoreRegressionRow
{
    public string DatabaseName { get; set; } = "";
    public long QueryId { get; set; }
    public double BaselineDurationMs { get; set; }
    public double RecentDurationMs { get; set; }
    public double? DurationRegressionPercent { get; set; }
    public double BaselineCpuMs { get; set; }
    public double RecentCpuMs { get; set; }
    public double? CpuRegressionPercent { get; set; }
    public double AdditionalDurationMs { get; set; }
    public long BaselineExecCount { get; set; }
    public long RecentExecCount { get; set; }
    public int BaselinePlanCount { get; set; }
    public int RecentPlanCount { get; set; }
    public string Severity { get; set; } = "";
    public string QueryTextSample { get; set; } = "";
    public DateTime? LastExecutionTime { get; set; }
    /// <summary>#6128: every regression that passed the gate, before the row cap. The same value on every row of one read.</summary>
    public long TotalCount { get; set; }
    /// <summary>#6268: why the row is listed: cost, timeouts, errors, or a comma-separated combination in that order.</summary>
    public string RegressionReason { get; set; } = "";
    public double? BaselineRegularPerHour { get; set; }
    public double? RecentRegularPerHour { get; set; }
    public QueryStoreRunGroup Aborted { get; set; } = new();
    public QueryStoreRunGroup Exception { get; set; } = new();
}

/// <summary>One group of runs (Aborted or Exception, #6268) of one query: the execution count and the per-execution CPU and
/// duration (ms, weighted by execution count, null when the count is 0), and the count per hour, for the baseline and for the
/// recent window. Darling twin: <c>DarlingQueryStoreRegressionReader.RunGroup</c>.</summary>
public sealed class QueryStoreRunGroup
{
    public long BaselineCount { get; set; }
    public long RecentCount { get; set; }
    public double? BaselineCpuMs { get; set; }
    public double? RecentCpuMs { get; set; }
    public double? BaselineDurationMs { get; set; }
    public double? RecentDurationMs { get; set; }
    public double? BaselinePerHour { get; set; }
    public double? RecentPerHour { get; set; }
}

/*
 * The Query Store regressions read (#2484) - Lite's port of Darling's, which is itself the viewer's port
 * of the Dashboard's report.query_store_regressions inline TVF. Two windowed passes over the SAME
 * v_query_store_stats view: BASELINE is a fixed lookback before the window start, RECENT is the window.
 *
 * Both arms are DEDUPED first, and that is correctness rather than performance. Query Store rows are
 * CUMULATIVE per-interval snapshots and the collector re-fetches an open interval every cycle, so the same
 * interval is stored repeatedly with a growing execution_count. This read is the most exposed of any to
 * that: the baseline arm and the recent arm can have systematically different re-collection density per
 * interval - which alone moves the averages the regression percent is computed from and the 25% CPU gate,
 * manufacturing and hiding regressions for reasons that have nothing to do with the query.
 *
 * #6268 (Darling's #5506): THREE groups of runs are read per query, side by side: Regular (the cost the gate compares), Aborted
 * (timeouts, cancels) and Exception (errors). Counting only Regular runs hides what a timeout or an error does (one 30 s timeout
 * among 1,000 fast runs barely moves an average), and blending them into one average would hide it the same way. Cost is the
 * Regular runs' CPU and duration per execution, WEIGHTED by execution count (the summed cost over the summed executions, not an
 * average of interval averages), for both sides. A query is flagged for COST (Regular CPU up more than CostGatePercent,
 * with at least CostMinAddedCpuMs of added CPU over the window, #6781), for TIMEOUTS or ERRORS (that group's per-hour rate in the recent window at least FailureRateMultiple times the baseline's, or any at
 * all where the baseline had none, with at least FailureMinRecentRuns such runs in the recent window), or for several. The
 * thresholds are QueryStoreRegressionRules', shared with Darling. Logical reads are not read at all.
 *
 * Differences from Darling's, none of them in which rows the read returns: the query-text sample comes only from the fact rows
 * (Darling resolves it from collect.query_store_text, #2150, a Darling-store table Lite has no equivalent of); Lite keeps no
 * per-day totals table, so the baseline always comes from the fact rows. An interval belongs to the baseline or the recent
 * window by the last_execution_time of its latest snapshot (#7875, the line Darling's read splits on), so one that has a snapshot
 * on each side of the window start is counted on one side only.
 */
public partial class LocalDataService
{
    /// <summary>
    /// The baseline's own lookback (Lite's twin of Darling's #4195 fix): a fixed 7 days ending at the recent
    /// window's start, so the comparison period stops moving with retention. Before this the baseline was
    /// every retained row before the window with NO lower bound, so its cost tracked how much history the
    /// store still held rather than the window asked for. A regression against a baseline OLDER than 7 days
    /// is no longer caught; a server retaining less than 7 days of Query Store history is unaffected - the
    /// bound never reaches further back than the unbounded read already stopped.
    /// </summary>
    public const int BaselineLookbackDays = 7;

    /// <summary>Test seam (#9362): how many separate coverage probes this service has run. The empty answer of
    /// get_query_store_regressions reads the facts from the regressions statement, so it makes none with no database filter and
    /// one (the server-wide question) with one.</summary>
    internal int QueryStoreRegressionCoverageProbes { get; private set; }

    /// <summary>
    /// The queries whose Query Store performance got WORSE over [now - <paramref name="hoursBack"/>, now]
    /// compared with a fixed <see cref="BaselineLookbackDays"/>-day baseline ending at the window's start: Regular cost
    /// per execution up, or Aborted (timeouts) or Exception (errors) runs up (#6268). Cost rows come first, ranked by
    /// execution-count-weighted extra duration; rows listed only for timeouts or errors follow, by their recent failed runs,
    /// and take at most <c>maxRows / FailureShareDivisor</c> slots (more only when the cost rows leave room).
    /// </summary>
    public async Task<List<QueryStoreRegressionRow>> GetQueryStoreRegressionsAsync(
        int serverId, int hoursBack = 24, int maxRows = 50, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null,
        IReadOnlyList<string>? excludedDatabases = null, DateTime? dataStartUtc = null) =>
        (await GetQueryStoreRegressionsWithCoverageAsync(serverId, hoursBack, maxRows, databaseNames, asOfUtc, excludedDatabases, dataStartUtc)).Rows;

    /// <summary>
    /// #9362: <see cref="GetQueryStoreRegressionsAsync"/> plus the two coverage facts of
    /// <see cref="GetQueryStoreRegressionCoverageAsync"/>, answered by the same statement from the same deduped rows (narrowed to
    /// <paramref name="databaseNames"/> when given, as the probe is, and not by <paramref name="excludedDatabases"/>, which the
    /// probe does not take). The empty answer reads them here instead of making a second pass over the archive.
    /// </summary>
    public async Task<(List<QueryStoreRegressionRow> Rows, bool HasBaseline, bool HasRecent)> GetQueryStoreRegressionsWithCoverageAsync(
        int serverId, int hoursBack = 24, int maxRows = 50, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null,
        IReadOnlyList<string>? excludedDatabases = null, DateTime? dataStartUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var baselineStartTime = startTime.AddDays(-BaselineLookbackDays);

        /* #6750: where the server's Query Store data starts, the instant the tool's window notice reports as effective_start
           (McpQueryTools.EffectiveWindowStart over GetQueryWindowFloorAsync). The tool already probes it for that notice, so it
           passes the answer in (dataStartUtc) and the read makes no second probe. A caller that passes none gets the same probe
           here: one MIN over the rows from the baseline's start, and one more only when that row sits after the start. It is
           read before this read's own connection opens, as the probe opens one of its own. It only DIVIDES: the row filters
           below keep the baseline's start. */
        var dataStart = dataStartUtc
            ?? Mcp.McpQueryTools.EffectiveWindowStart(
                await GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStartTime, endTime), baselineStartTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone (the plan). #11245: otherwise the read takes
           the archive's derived newest-row files in place of every snapshot row of the baseline and the window (QueryStoreReducedSource). */
        var archivePlan = await PlanArchiveReadAsync(CancellationToken.None, new ArchiveWindow("query_store_stats", "collection_time", baselineStartTime));
        return await ReadAsync(archivePlan);

        async Task<(List<QueryStoreRegressionRow> Rows, bool HasBaseline, bool HasRecent)> ReadAsync(ArchiveReadPlan plan)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var baselineParamIndex = 4 + dbValues.Count;
        var limitIndex = baselineParamIndex + 1;
        /* #6654: the databases the server dropped, left out of the candidates before the rank and the cap (the exclusion binds after the limit). */
        var excludeClause = BuildDbExcludeClause(excludedDatabases, "f.database_name", limitIndex + 1, out var excludeValues);

        /* The per-hour rates divide by the hours each side HOLDS (#6750), not the hours its window names: the baseline is
           [baseline start, window start) and the store holds it from the data start, the recent window [window start, window end]
           and the store holds it from the later of the two. Both are numbers computed here, written as invariant literals. A side
           that holds no hour divides by NULL, so its per-hour rate is NULL as Darling's NULLIF gives (a zero literal would depend
           on the engine's division by zero). When the store holds the whole baseline the two equal the old whole windows.
           #7875: a baseline that holds no hours counts as empty, as Darling's gates count it (base_hours = 0). The baseline rows are
           filtered on the interval's last_execution_time now, so the baseline can have rows while it holds no hours: the data start
           is at or after the window start and the first collection picked up an interval that ran before it. Its timeout and error
           counts are then not compared (baseEmpty below), a query with enough recent runs is listed as against an empty baseline, and
           its per-hour rates stay NULL. */
        static string Hours(TimeSpan held) => held > TimeSpan.Zero ? held.TotalHours.ToString("R", CultureInfo.InvariantCulture) : "CAST(NULL AS DOUBLE)";
        var baseHours = Hours(startTime - (dataStart > baselineStartTime ? dataStart : baselineStartTime));
        var recentHours = Hours(endTime - (dataStart > startTime ? dataStart : startTime));
        var baseEmpty = (startTime - (dataStart > baselineStartTime ? dataStart : baselineStartTime)) > TimeSpan.Zero ? "FALSE" : "TRUE";
        var limit = "CAST($" + limitIndex + " AS INTEGER)";

        command.CommandText = RegressionsSql(dbClause, baselineParamIndex, excludeClause, baseHours, recentHours, baseEmpty, limit);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStartTime });
        command.Parameters.Add(new DuckDBParameter { Value = maxRows });
        foreach (var excluded in excludeValues)
            command.Parameters.Add(new DuckDBParameter { Value = excluded });

        var rows = new List<QueryStoreRegressionRow>();
        var textKeys = new List<(long? Id, DateTime? Time)>();
        var hasBaseline = false;
        var hasRecent = false;

        /* #11245: the source is built and the statement read in one read transaction, so the pre-queries and the statement see one
           snapshot. The source adds its parameters after the statement's own. */
        await QueryStoreReducedSource.RunAsync(
            connection.Connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStartTime, endTime)],
            async source =>
            {
                command.CommandText = source.Apply(command, command.CommandText);
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    /* #9362: the coverage facts ride on every row, whatever the page holds. A NULL page_ord is the one row an empty page leaves. */
                    hasBaseline = reader.GetBoolean(40);
                    hasRecent = reader.GetBoolean(41);
                    if (reader.IsDBNull(39))
                        continue;

                    textKeys.Add((reader.IsDBNull(14) ? null : reader.GetInt64(14), reader.IsDBNull(16) ? null : reader.GetDateTime(16)));
                    rows.Add(ReadRegressionRow(reader));
                }

                return 0;
            },
            CancellationToken.None, QueryStoreReducedSource.Kind.Regressions);

        var relation = plan.SourceFor("query_store_stats");

        /* #5381: the text sample, read by key for the returned rows only. */
        var texts = await ReadQueryStoreTextByRowAsync(
            connection, serverId,
            textKeys.Where(k => k.Id.HasValue && k.Time.HasValue).Select(k => (k.Id!.Value, k.Time!.Value)), relation, _duckDb);
        for (var i = 0; i < rows.Count; i++)
        {
            string? text = null;
            if (textKeys[i].Id.HasValue && textKeys[i].Time.HasValue)
            {
                texts.TryGetValue((textKeys[i].Id!.Value, textKeys[i].Time!.Value), out text);
                /* The latest row carried no text: the old MAX skipped NULLs, so take any text the query has in the window. */
                text ??= await ReadQueryStoreWindowTextAsync(connection, serverId, rows[i].DatabaseName, rows[i].QueryId, startTime, endTime);
            }

            rows[i].QueryTextSample = text ?? "";
        }

        return (rows, hasBaseline, hasRecent);
        }
    }

    /// <summary>
    /// #9362: the regressions statement. The page is a CTE, so the one statement also answers the coverage facts the empty
    /// answer needs (<c>has_baseline</c>, <c>has_recent</c>, folded from the same deduped set), and each page row carries
    /// <c>page_ord</c> so the reader can tell it from the one all-NULL row an empty page leaves behind. <c>internal</c>: the
    /// tests run it beside the statement it replaced.
    /// </summary>
    internal static string RegressionsSql(
        string dbClause, int baselineParamIndex, string excludeClause, string baseHours, string recentHours, string baseEmpty, string limit)
    {
        return @"
WITH source_rows AS MATERIALIZED (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        runtime_stats_interval_id,
        first_execution_time,
        replica_role
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $" + baselineParamIndex + @"
    AND   collection_time <= $3" + dbClause + @"
),
/* #11245: the keys that more than one source row holds. Over the derived source almost every key has one row, and the window below
   sorts every row of its input, so only the rows of these keys go through it. */
repeated_keys AS (
    SELECT database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
    FROM source_rows
    GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
    HAVING COUNT(*) > 1
),
latest AS (
    /* LOAD-BEARING (correctness, not just perf) - #1841. Keep the LATEST cumulative snapshot per
       interval before aggregating; see the file header for why this read is the most exposed to it. Every outcome is
       kept (#6268): the Regular cost below and the Aborted and Exception counts are separate FILTERs over this set.
       #7875: ONE dedupe over the whole span, baseline start to window end. Two arms, each deduping inside its own
       collection_time range, kept an interval that has a snapshot on each side of the window start as the latest of the
       baseline AND the latest of the recent window, counting its executions in both. The interval's latest snapshot is
       now assigned to one side by its last_execution_time, the line Darling's read splits on (#6750).
       #11245: a key held once is its own latest row (rn 1). A key held more than once is ranked by the window, with the
       original order. The join to the repeated keys treats NULL as equal (a key column can be NULL), as the PARTITION BY does. */
    SELECT
        s.collection_id,
        s.collection_time,
        s.database_name,
        s.query_id,
        s.plan_id,
        s.execution_type_desc,
        s.execution_count,
        s.avg_duration_us,
        s.avg_cpu_time_us,
        s.last_execution_time,
        CAST(1 AS BIGINT) AS rn
    FROM source_rows AS s
    ANTI JOIN repeated_keys AS r
        ON  s.database_name IS NOT DISTINCT FROM r.database_name
        AND s.query_id IS NOT DISTINCT FROM r.query_id
        AND s.plan_id IS NOT DISTINCT FROM r.plan_id
        AND s.runtime_stats_interval_id IS NOT DISTINCT FROM r.runtime_stats_interval_id
        AND s.first_execution_time IS NOT DISTINCT FROM r.first_execution_time
        AND s.execution_type_desc IS NOT DISTINCT FROM r.execution_type_desc
        AND s.replica_role IS NOT DISTINCT FROM r.replica_role
    UNION ALL
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM
    (
        SELECT s.*
        FROM source_rows AS s
        SEMI JOIN repeated_keys AS r
            ON  s.database_name IS NOT DISTINCT FROM r.database_name
            AND s.query_id IS NOT DISTINCT FROM r.query_id
            AND s.plan_id IS NOT DISTINCT FROM r.plan_id
            AND s.runtime_stats_interval_id IS NOT DISTINCT FROM r.runtime_stats_interval_id
            AND s.first_execution_time IS NOT DISTINCT FROM r.first_execution_time
            AND s.execution_type_desc IS NOT DISTINCT FROM r.execution_type_desc
            AND s.replica_role IS NOT DISTINCT FROM r.replica_role
    ) AS repeated_rows
),
deduped_baseline AS (
    SELECT
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        rn
    FROM latest
    WHERE rn = 1
    AND   last_execution_time >= $" + baselineParamIndex + @"
    AND   last_execution_time < $2
),
deduped_recent AS (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        rn
    FROM latest
    WHERE rn = 1
    AND   last_execution_time >= $2
),
baseline_performance AS (
    SELECT
        database_name,
        query_id,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_duration_ms,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_cpu_time_ms,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) AS BIGINT) AS exec_count,
        CAST(COUNT(DISTINCT plan_id) FILTER (WHERE execution_type_desc = 'Regular') AS INTEGER) AS plan_count,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) AS BIGINT) AS aborted_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_dur_us,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception'), 0) AS BIGINT) AS exception_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_dur_us
    FROM deduped_baseline
    WHERE rn = 1
    GROUP BY database_name, query_id
),
recent_performance AS (
    SELECT
        database_name,
        query_id,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_duration_ms,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Regular')
            / NULLIF(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) / 1000.0 AS avg_cpu_time_ms,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Regular'), 0) AS BIGINT) AS exec_count,
        CAST(COUNT(DISTINCT plan_id) FILTER (WHERE execution_type_desc = 'Regular') AS INTEGER) AS plan_count,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted'), 0) AS BIGINT) AS aborted_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Aborted') AS aborted_dur_us,
        CAST(COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception'), 0) AS BIGINT) AS exception_execs,
        SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_cpu_us,
        SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count) FILTER (WHERE execution_type_desc = 'Exception') AS exception_dur_us,
        COALESCE(MAX(last_execution_time) FILTER (WHERE execution_type_desc = 'Regular'), MAX(last_execution_time)) AS last_execution_time
    FROM deduped_recent
    WHERE rn = 1
    GROUP BY database_name, query_id
),
/* #5381: query_text is not carried through the windows above. The sample used to be MAX(query_text) over the
   query's kept recent rows; it is read afterwards, by key, for the rows this statement returns, from the latest kept
   row of each query: a query_id has one text for life in Query Store, so that is the same text. */
recent_winner AS (
    /* #9362: the newest kept row of each query in one aggregate instead of a ROW_NUMBER window. The struct key orders by
       collection_time then collection_id, the order the window had (both descending), and both columns are NOT NULL. */
    SELECT
        database_name,
        query_id,
        newest.collection_id AS collection_id,
        newest.collection_time AS collection_time
    FROM
    (
        SELECT
            database_name,
            query_id,
            arg_max({'collection_id': collection_id, 'collection_time': collection_time}, (collection_time, collection_id)) AS newest
        FROM deduped_recent
        WHERE rn = 1
        GROUP BY database_name, query_id
    ) x
),
/* #6268: a query is a candidate when it has recent Regular runs, or recent Aborted or Exception runs reaching the minimum. */
candidates AS (
    SELECT database_name, query_id
    FROM recent_performance
    WHERE exec_count > 0
    OR    aborted_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
    OR    exception_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
),
joined AS (
    SELECT
        k.database_name,
        k.query_id,
        b.avg_duration_ms AS base_dur_ms,
        r.avg_duration_ms AS recent_dur_ms,
        b.avg_cpu_time_ms AS base_cpu_ms,
        r.avg_cpu_time_ms AS recent_cpu_ms,
        COALESCE(b.exec_count, 0) AS base_execs,
        r.exec_count AS recent_execs,
        COALESCE(b.plan_count, 0) AS base_plans,
        r.plan_count AS recent_plans,
        r.last_execution_time,
        COALESCE(b.aborted_execs, 0) AS base_aborted_execs,
        r.aborted_execs AS recent_aborted_execs,
        b.aborted_cpu_us AS base_aborted_cpu_us,
        r.aborted_cpu_us AS recent_aborted_cpu_us,
        b.aborted_dur_us AS base_aborted_dur_us,
        r.aborted_dur_us AS recent_aborted_dur_us,
        COALESCE(b.exception_execs, 0) AS base_exception_execs,
        r.exception_execs AS recent_exception_execs,
        b.exception_cpu_us AS base_exception_cpu_us,
        r.exception_cpu_us AS recent_exception_cpu_us,
        b.exception_dur_us AS base_exception_dur_us,
        r.exception_dur_us AS recent_exception_dur_us
    FROM candidates AS k
    JOIN recent_performance AS r ON r.database_name = k.database_name AND r.query_id = k.query_id
    LEFT JOIN baseline_performance AS b ON b.database_name = k.database_name AND b.query_id = k.query_id
),
flagged AS (
    SELECT
        j.*,
        (j.recent_dur_ms - j.base_dur_ms) * 100.0 / NULLIF(j.base_dur_ms, 0) AS duration_regression_percent,
        (j.recent_cpu_ms - j.base_cpu_ms) * 100.0 / NULLIF(j.base_cpu_ms, 0) AS cpu_regression_percent,
        " + QueryStoreRegressionRules.CostTestSql("j") + @" AS is_cost,
        COALESCE(j.recent_aborted_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
            AND (j.base_aborted_execs = 0 OR " + baseEmpty + @"
                 OR (j.recent_aborted_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureRateMultiple + @" * (j.base_aborted_execs / " + baseHours + @")), false) AS is_timeouts,
        COALESCE(j.recent_exception_execs >= " + QueryStoreRegressionRules.FailureMinRecentRuns + @"
            AND (j.base_exception_execs = 0 OR " + baseEmpty + @"
                 OR (j.recent_exception_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureRateMultiple + @" * (j.base_exception_execs / " + baseHours + @")), false) AS is_errors
    FROM joined AS j
),
qualified AS (
    SELECT
        f.*,
        /* A cost row keeps the duration bands (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW),
           except that a cost row which added under a minute of duration over the window and under a second per run is LOW
           whatever its percent (#7592). A failure row is
           HIGH when its rate is at least FailureHighMultiple times the baseline's or the baseline had none, else MEDIUM; a row with
           both takes the higher band. A failure never reads CRITICAL. */
        CASE
            WHEN NOT f.is_cost THEN 0
            WHEN " + QueryStoreRegressionRules.GradeFloorSql("f") + @" THEN 1
            WHEN f.duration_regression_percent > 100 THEN 4
            WHEN f.duration_regression_percent > 50 THEN 3
            WHEN f.duration_regression_percent > 25 THEN 2
            ELSE 1
        END AS cost_rank,
        GREATEST(
            CASE WHEN NOT f.is_timeouts THEN 0
                 WHEN f.base_aborted_execs = 0 OR " + baseEmpty + @"
                      OR (f.recent_aborted_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureHighMultiple + @" * (f.base_aborted_execs / " + baseHours + @") THEN 3
                 ELSE 2 END,
            CASE WHEN NOT f.is_errors THEN 0
                 WHEN f.base_exception_execs = 0 OR " + baseEmpty + @"
                      OR (f.recent_exception_execs / " + recentHours + @") >= " + QueryStoreRegressionRules.FailureHighMultiple + @" * (f.base_exception_execs / " + baseHours + @") THEN 3
                 ELSE 2 END) AS failure_rank,
        (f.recent_dur_ms - f.base_dur_ms) * f.recent_execs AS additional_duration_ms
    FROM flagged AS f
    WHERE (f.is_cost OR f.is_timeouts OR f.is_errors)" + excludeClause + @"
),
ranked AS (
    SELECT
        q.*,
        ROW_NUMBER() OVER
        (
            PARTITION BY q.is_cost
            ORDER BY CASE WHEN q.is_cost THEN COALESCE(q.additional_duration_ms, 0) ELSE CAST(q.recent_aborted_execs + q.recent_exception_execs AS DOUBLE PRECISION) END DESC,
                     q.database_name, q.query_id
        ) AS class_rn,
        COUNT(*) FILTER (WHERE q.is_cost) OVER () AS cost_total,
        COUNT(*) FILTER (WHERE NOT q.is_cost) OVER () AS failure_total,
        COUNT(*) OVER () AS total_count
    FROM qualified AS q
),
slots AS (
    /* Failure-only rows: their share of the cap, or more when the cost rows leave slots free. Cost rows take the rest. */
    SELECT
        GREATEST(LEAST(MAX(failure_total), " + limit + @" // " + QueryStoreRegressionRules.FailureShareDivisor + @"),
                 LEAST(MAX(failure_total), " + limit + @" - MAX(cost_total))) AS failure_slots
    FROM ranked
),
page AS (
SELECT
    r.database_name,
    r.query_id,
    r.base_dur_ms AS baseline_duration_ms,
    r.recent_dur_ms AS recent_duration_ms,
    r.duration_regression_percent,
    r.base_cpu_ms AS baseline_cpu_ms,
    r.recent_cpu_ms AS recent_cpu_ms,
    r.cpu_regression_percent,
    COALESCE(r.additional_duration_ms, 0) AS additional_duration_ms,
    r.base_execs AS baseline_exec_count,
    r.recent_execs AS recent_exec_count,
    r.base_plans AS baseline_plan_count,
    r.recent_plans AS recent_plan_count,
    CASE GREATEST(r.cost_rank, r.failure_rank)
        WHEN 4 THEN 'CRITICAL'
        WHEN 3 THEN 'HIGH'
        WHEN 2 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS severity,
    w.collection_id AS text_collection_id,
    r.last_execution_time,
    w.collection_time AS text_collection_time,
    r.is_cost,
    r.is_timeouts,
    r.is_errors,
    r.base_aborted_execs AS base_aborted_count,
    r.recent_aborted_execs AS recent_aborted_count,
    r.base_aborted_cpu_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_cpu_ms,
    r.recent_aborted_cpu_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_cpu_ms,
    r.base_aborted_dur_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_dur_ms,
    r.recent_aborted_dur_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_dur_ms,
    r.base_exception_execs AS base_exception_count,
    r.recent_exception_execs AS recent_exception_count,
    r.base_exception_cpu_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_cpu_ms,
    r.recent_exception_cpu_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_cpu_ms,
    r.base_exception_dur_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_dur_ms,
    r.recent_exception_dur_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_dur_ms,
    /* Executions per hour, so the baseline (7 days) and the recent window (hours_back) compare in one unit. */
    r.base_execs / " + baseHours + @" AS baseline_regular_per_hour,
    r.recent_execs / " + recentHours + @" AS recent_regular_per_hour,
    r.base_aborted_execs / " + baseHours + @" AS baseline_aborted_per_hour,
    r.recent_aborted_execs / " + recentHours + @" AS recent_aborted_per_hour,
    r.base_exception_execs / " + baseHours + @" AS baseline_exception_per_hour,
    r.recent_exception_execs / " + recentHours + @" AS recent_exception_per_hour,
    /* #6128: the rows that passed the flags, before the cap, in the same statement. */
    r.total_count,
    ROW_NUMBER() OVER
    (
        ORDER BY r.is_cost DESC,
                 CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
                 r.recent_aborted_execs + r.recent_exception_execs DESC,
                 r.database_name,
                 r.query_id
    ) AS page_ord
FROM ranked AS r
CROSS JOIN slots AS s
LEFT JOIN recent_winner AS w
  ON  w.database_name = r.database_name
  AND w.query_id = r.query_id
WHERE (r.is_cost AND r.class_rn <= " + limit + @" - s.failure_slots)
OR    (NOT r.is_cost AND r.class_rn <= s.failure_slots)
ORDER BY r.is_cost DESC,
         CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
         r.recent_aborted_execs + r.recent_exception_execs DESC,
         r.database_name,
         r.query_id
LIMIT " + limit + @"
),
/* #9362: the coverage facts the empty answer needs, folded from the same `latest` (same span, partition, order, server and
   database clause as GetQueryStoreRegressionCoverageAsync, bound before the dropped-database exclusion as the probe is), so
   an empty read costs no second pass over the archive. */
coverage AS (
    SELECT
        COALESCE(BOOL_OR(last_execution_time >= $" + baselineParamIndex + @" AND last_execution_time < $2), FALSE) AS has_baseline,
        COALESCE(BOOL_OR(last_execution_time >= $2), FALSE) AS has_recent
    FROM latest
    WHERE rn = 1
)
SELECT p.*, c.has_baseline, c.has_recent
FROM coverage AS c
LEFT JOIN page AS p ON TRUE
ORDER BY p.page_ord";
    }

    /// <summary>One row of <see cref="RegressionsSql"/>'s page as the read returns it, without the query text sample. <c>internal</c>: the tests map the rows of the statement beside the read.</summary>
    internal static QueryStoreRegressionRow ReadRegressionRow(System.Data.Common.DbDataReader reader)
    {
        var reasons = new List<string>(3);
        if (reader.GetBoolean(17)) reasons.Add("cost");
        if (reader.GetBoolean(18)) reasons.Add("timeouts");
        if (reader.GetBoolean(19)) reasons.Add("errors");
        return new QueryStoreRegressionRow
        {
            DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
            QueryId = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
            BaselineDurationMs = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
            RecentDurationMs = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
            DurationRegressionPercent = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
            BaselineCpuMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
            RecentCpuMs = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
            CpuRegressionPercent = reader.IsDBNull(7) ? null : ToDouble(reader.GetValue(7)),
            AdditionalDurationMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
            BaselineExecCount = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
            RecentExecCount = reader.IsDBNull(10) ? 0 : Convert.ToInt64(reader.GetValue(10)),
            BaselinePlanCount = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11)),
            RecentPlanCount = reader.IsDBNull(12) ? 0 : Convert.ToInt32(reader.GetValue(12)),
            Severity = reader.IsDBNull(13) ? "" : reader.GetString(13),
            QueryTextSample = "",
            LastExecutionTime = reader.IsDBNull(15) ? null : reader.GetDateTime(15),
            RegressionReason = string.Join(",", reasons),
            Aborted = ReadRunGroup(reader, 20, 32 + 2, 32 + 3),
            Exception = ReadRunGroup(reader, 26, 32 + 4, 32 + 5),
            BaselineRegularPerHour = reader.IsDBNull(32) ? null : ToDouble(reader.GetValue(32)),
            RecentRegularPerHour = reader.IsDBNull(33) ? null : ToDouble(reader.GetValue(33)),
            TotalCount = reader.IsDBNull(38) ? 0 : Convert.ToInt64(reader.GetValue(38)),
        };
    }

    private static QueryStoreRunGroup ReadRunGroup(System.Data.Common.DbDataReader reader, int first, int baselinePerHour, int recentPerHour) => new()
    {
        BaselineCount = reader.IsDBNull(first) ? 0 : Convert.ToInt64(reader.GetValue(first)),
        RecentCount = reader.IsDBNull(first + 1) ? 0 : Convert.ToInt64(reader.GetValue(first + 1)),
        BaselineCpuMs = reader.IsDBNull(first + 2) ? null : ToDouble(reader.GetValue(first + 2)),
        RecentCpuMs = reader.IsDBNull(first + 3) ? null : ToDouble(reader.GetValue(first + 3)),
        BaselineDurationMs = reader.IsDBNull(first + 4) ? null : ToDouble(reader.GetValue(first + 4)),
        RecentDurationMs = reader.IsDBNull(first + 5) ? null : ToDouble(reader.GetValue(first + 5)),
        BaselinePerHour = reader.IsDBNull(baselinePerHour) ? null : ToDouble(reader.GetValue(baselinePerHour)),
        RecentPerHour = reader.IsDBNull(recentPerHour) ? null : ToDouble(reader.GetValue(recentPerHour)),
    };

    /// <summary>
    /// Whether this server has Query Store rows in the baseline lookback before the window, and whether it
    /// has any INSIDE it.
    /// <para>One round trip for the two facts that decide what an empty regression result means, run only
    /// on the empty path. Zero regressions is four states here, not two, and only one of them is good news.
    /// The dangerous one is a server whose entire collected history sits INSIDE the requested window: it
    /// has no BEFORE, so it can never show a regression however badly it regressed. Reads
    /// <c>v_query_store_stats</c>, the same view the read itself uses. Darling twin:
    /// <c>DarlingQueryStoreRegressionReader.RegressionCoverageSql</c>.</para>
    /// <para>#5015: <paramref name="databaseNames"/> narrows both questions to the same databases the read was
    /// asked for (null: every database), so a caller that filtered can tell "nothing regressed in that database"
    /// from "no capture of that database was ever read", which an unfiltered probe cannot.</para>
    /// </summary>
    public async Task<(bool HasBaseline, bool HasRecent)> GetQueryStoreRegressionCoverageAsync(
        int serverId, int hoursBack = 24, DateTime? asOfUtc = null, IReadOnlyList<string>? databaseNames = null)
    {
        QueryStoreRegressionCoverageProbes++;
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var baselineStartTime = startTime.AddDays(-BaselineLookbackDays);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_store_stats", "collection_time", baselineStartTime, ReadAsync, CancellationToken.None);

        async Task<(bool HasBaseline, bool HasRecent)> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);

        /* #7875: the sides are the read's own (GetQueryStoreRegressionsAsync): an interval's latest snapshot in [baseline start, window
           end] is on the baseline side when its last_execution_time is before the window start, on the recent side when it is at or
           after it. Probing collection_time instead said a side had rows when the read, which splits on the interval's last run,
           put them on the other side. */
        command.CommandText = @"
WITH latest AS (
    SELECT
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3" + dbClause + @"
)
SELECT
    COALESCE(BOOL_OR(last_execution_time >= $4 AND last_execution_time < $2), FALSE) AS has_baseline,
    COALESCE(BOOL_OR(last_execution_time >= $2), FALSE) AS has_recent
FROM latest
WHERE rn = 1";

        command.CommandText = SwapArchiveView(command.CommandText, "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStartTime });
        foreach (var value in dbValues)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
            return (false, false);
        return (reader.GetBoolean(0), reader.GetBoolean(1));
    }
        }

    /// <summary>#10842: the plan a (database, query_id) group ran under last in a window: its plan_id and its stored, statement-filtered text
    /// (null when none is stored).</summary>
    public sealed record RecentQueryStorePlan(long PlanId, string? PlanXml);

    /// <summary>
    /// #10842: the recent plan of each (database, query_id) group, in ONE statement for the whole page (get_query_store_regressions reads it
    /// for every row it returns, so a read per row would grow with the page). The recent plan of a group is the plan_id of its newest
    /// <c>last_execution_time</c> at or after the window start, among snapshots collected in [window start, window end]; a tie goes to the higher
    /// plan_id, as Darling's twin does. Its text is the newest stored <c>query_plan_text</c> of that plan in the window, passed through the
    /// statement filter. Lite's collector captures no plan text, so on a store that holds none the text is null. A group with no snapshot in
    /// the window is absent from the answer.
    /// </summary>
    public async Task<Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>> GetQueryStoreRecentPlansAsync(
        int serverId, IReadOnlyCollection<(string DatabaseName, long QueryId)> groups, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        var found = new Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>();
        if (groups.Count == 0)
            return found;

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var databases = groups.Select(g => g.DatabaseName).Distinct(StringComparer.Ordinal).ToList();
        var queryIds = groups.Select(g => g.QueryId).Distinct().ToList();

        /* #11245: the pick reads the archive's derived newest-row files in place of every snapshot row of the window, as the regressions
           read does (QueryStoreReducedSource, Kind.RecentPlans). A window that starts after the newest archived row reads the hot table alone. */
        var archivePlan = await PlanArchiveReadAsync(CancellationToken.None, new ArchiveWindow("query_store_stats", "collection_time", startTime));

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        var dbList = new List<string>();
        foreach (var name in databases)
        {
            command.Parameters.Add(new DuckDBParameter { Value = name });
            dbList.Add("$" + (command.Parameters.Count));
        }

        var idList = new List<string>();
        foreach (var id in queryIds)
        {
            command.Parameters.Add(new DuckDBParameter { Value = id });
            idList.Add("$" + (command.Parameters.Count));
        }

        /* The db and id lists are a superset of the page's pairs: a pair outside the page only adds a row the C# side drops. */
        command.CommandText = @"
WITH picked AS
(
    SELECT database_name, query_id, plan_id
    FROM
    (
        SELECT
            database_name, query_id, plan_id,
            ROW_NUMBER() OVER
            (
                PARTITION BY database_name, query_id
                ORDER BY last_execution_time DESC, plan_id DESC
            ) AS rn
        FROM " + QueryStoreReducedSource.Marker + @"
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   last_execution_time >= $2
        AND   plan_id IS NOT NULL
        AND   database_name IN (" + string.Join(", ", dbList) + @")
        AND   query_id IN (" + string.Join(", ", idList) + @")
    )
    WHERE rn = 1
)
SELECT
    p.database_name,
    p.query_id,
    p.plan_id,
    (
        SELECT t.query_plan_text
        FROM " + archivePlan.SourceFor("query_store_stats") + @" AS t
        WHERE t.server_id = $1
        AND   t.database_name = p.database_name
        AND   t.query_id = p.query_id
        AND   t.plan_id = p.plan_id
        AND   t.collection_time >= $2
        AND   t.collection_time <= $3
        AND   t.query_plan_text IS NOT NULL
        ORDER BY t.collection_time DESC
        LIMIT 1
    ) AS query_plan_text
FROM picked AS p";

        var wanted = groups.ToHashSet();
        await QueryStoreReducedSource.RunAsync(
            connection.Connection, _duckDb, archivePlan, serverId, [new QueryStoreReducedSource.Window(startTime, endTime)],
            async source =>
            {
                command.CommandText = source.Apply(command, command.CommandText);
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    var key = (reader.GetString(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
                    if (!wanted.Contains(key))
                        continue;
                    var plan = reader.IsDBNull(3) ? null : reader.GetString(3);
                    found[key] = new RecentQueryStorePlan(
                        Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture), SensitiveStatements.Xml(plan) ?? plan);
                }

                return 0;
            },
            CancellationToken.None, QueryStoreReducedSource.Kind.RecentPlans);

        return found;
    }

    /// <summary>#6877: where the server's stored Query Store rows start, for a window that ends before them (the window-floor probe
    /// answers null when a window holds no row). Null when the server has none.</summary>
    public async Task<DateTime?> GetOldestQueryStoreRowAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT min(collection_time) FROM v_query_store_stats WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }

    /// <summary>
    /// #6877: whether the collection log holds a productive run (SUCCESS, rows collected) of one collector at or before
    /// <paramref name="cutoffUtc"/>: the collector was storing rows then, so a window whose rows are gone lost them to retention rather
    /// than never having had any. Twin of Darling's <c>RetentionCause</c> check, without its servers-table fallback (Lite has one
    /// horizon for the log and the data, so a window the data has lost is a window the log has lost).
    /// </summary>
    public async Task<bool> CollectorStoredRowsAtOrBeforeAsync(int serverId, string collectorName, DateTime cutoffUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   rows_collected > 0
AND   collection_time <= $3
LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        command.Parameters.Add(new DuckDBParameter { Value = cutoffUtc });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// #7005: the oldest row one window-floor relation holds for a server, on the time column its probe windows on
    /// (<see cref="GetQueryWindowFloorAsync"/> answers null for a window that ends before the data starts, so the first row
    /// is read here). The generic form of <see cref="GetOldestQueryStoreRowAsync"/>. The view and column come from the closed
    /// <see cref="QueryWindowRelation"/> set, so nothing a caller typed reaches the SQL. A relation whose time column is the
    /// server's wall clock answers null: its rows are not comparable to a UTC window end without the clock.
    /// </summary>
    public async Task<DateTime?> GetOldestWindowRowAsync(QueryWindowRelation relation, int serverId)
    {
        if (QueryWindowRelationTimeIsServerLocal(relation))
        {
            return null;
        }

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT min({QueryWindowRelationTimeColumn(relation)}) FROM {QueryWindowRelationView(relation)} WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }
}
