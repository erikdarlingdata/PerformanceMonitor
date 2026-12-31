/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The reads behind Lite's <c>get_object_usage</c> (#8784): one database's index and object stats snapshots over the window
/// (<see cref="ObjectUsageWindowRead"/>, fed to <see cref="ObjectUsageWindow"/>), and its module executions summed from the stored
/// Query Store rows. Both go through the <c>v_</c> views, which union the hot tables with the parquet archive. The window read
/// answers from the persisted per-snapshot chain where it can (#9596, <see cref="GetObjectUsageWindowAsync"/>), else folds every snapshot.
/// </summary>
public partial class LocalDataService
{
    /// <summary>
    /// The window's module executions for one database. Query Store rows are cumulative per interval and re-read each cycle,
    /// so only the newest snapshot per interval is summed (#1841, #1907 execution_count tie-break). The window is on the
    /// interval start, with the collection_time floor as the archive-pruning bound.
    /// $1 server_id, $2 database_name, $3 the window start (naive UTC).
    /// <para>The pick is a hash aggregate (#11909), as in <see cref="ObjectUsageStatementsSql"/>: NULLs share a group (as
    /// PARTITION BY does) and one <c>arg_max</c> of a struct keeps count, last execution time and module name from one row.
    /// Order is collection_time, then execution_count with NULL lowest (COALESCE in the key only). Module filters stay on
    /// the outer query, after the pick: a NULL or Adhoc newest row drops its interval.</para>
    /// </summary>
    internal const string ObjectUsageExecutionsSql = @"
WITH deduped AS
(
    SELECT
        arg_max
        (
            struct_pack(module_name := module_name, execution_count := execution_count, last_execution_time := last_execution_time),
            (collection_time, COALESCE(execution_count, -1))
        ) AS newest
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   database_name = $2
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'/*RESIDUAL*/
    GROUP BY
        database_name,
        query_id,
        plan_id,
        runtime_stats_interval_id,
        first_execution_time,
        execution_type_desc,
        replica_role
)
SELECT
    struct_extract(newest, 'module_name') AS module_name,
    CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT) AS executions,
    MAX(struct_extract(newest, 'last_execution_time')) AS last_execution_time
FROM /*SUMS_FROM*/deduped
WHERE struct_extract(newest, 'module_name') IS NOT NULL
AND   struct_extract(newest, 'module_name') NOT IN ('Adhoc', 'Unknown')
GROUP BY
    struct_extract(newest, 'module_name')";

    /// <summary>
    /// The span of the database's stored Query Store data in the window, whether or not any module ran, so the reply can say which
    /// days were looked at. The third column counts days of the window holding any Query Store row, which shows a hole. $1 server_id,
    /// $2 database_name, $3 the window start.
    /// </summary>
    internal const string ObjectUsageExecutionSpanSql = @"
SELECT
    MIN(COALESCE(interval_start_time_utc, collection_time)),
    MAX(collection_time),
    COUNT(DISTINCT CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE))
FROM v_query_store_stats
WHERE server_id = $1
AND   database_name = $2
AND   COALESCE(interval_start_time_utc, collection_time) >= $3
AND   collection_time >= $3 - INTERVAL '1 day'/*RESIDUAL*/";

    /// <summary>
    /// The database's Query Store capture mode in the window, from the stored health snapshots (v64's <c>query_capture_mode</c>): the
    /// newest one that is not <c>ALL</c> if any, else the newest, as Darling's read does. $1 server_id, $2 database_name, $3 the
    /// window start.
    /// </summary>
    internal const string ObjectUsageCaptureModeSql = @"
SELECT query_capture_mode
FROM v_query_store_health
WHERE server_id = $1
AND   database_name = $2
AND   capture_time >= $3 - INTERVAL '1 day'
AND   query_capture_mode IS NOT NULL
ORDER BY
    upper(trim(query_capture_mode)) = 'ALL',
    capture_time DESC
LIMIT 1";

    /// <summary>
    /// The view usage read's statements (#8784 part 2) over one slice of the raw rows (#12739): each query id's executions by the text they
    /// were stored with (same dedup as <see cref="ObjectUsageExecutionsSql"/>), and each distinct text once. <see cref="ObjectUsageStatementMerge"/>
    /// adds up the slices. $1 server_id, $2 database_name, $3 the window start (naive UTC).
    /// <para>The text comes back only for the database's own statements and for those of another database that mention its name, since a view
    /// can be read by a three-part name. The mention test is a literal case-insensitive match, which avoids lowering a copy of every text
    /// (#11909). A row of any other text carries no text: the merge needs the number of texts an id has over all slices.</para>
    /// <para><c>base</c> is materialized, so the rows are read once for both aggregates. The newest snapshot per interval is a hash aggregate,
    /// not a window function (window sorts cost more CPU in a long-lived process, #11909).</para>
    /// </summary>
    internal const string ObjectUsageStatementsSql = @"
WITH base AS MATERIALIZED
(
    SELECT
        database_name,
        query_id,
        plan_id,
        runtime_stats_interval_id,
        first_execution_time,
        execution_type_desc,
        replica_role,
        collection_time,
        execution_count,
        last_execution_time,
        hash(query_text) AS text_hash,
        query_text IS NULL AS no_text,
        query_text
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    AND   database_name IS NOT NULL/*RESIDUAL*/
),
texts AS
(
    SELECT
        database_name,
        query_id,
        text_hash,
        any_value(query_text) AS query_text
    FROM base
    WHERE NOT no_text
    GROUP BY
        database_name,
        query_id,
        text_hash
),
newest AS
(
    SELECT
        database_name,
        query_id,
        /* arg_max skips a NULL hash: an interval counts for the newest text it was stored with, and one with no text at all for none by
           name, because placing it by time needs a sort of every snapshot. */
        arg_max
        (
            CASE WHEN NOT no_text THEN text_hash END,
            (collection_time, COALESCE(execution_count, -1))
        ) AS text_hash,
        arg_max
        (
            struct_pack(execution_count := execution_count, last_execution_time := last_execution_time),
            (collection_time, COALESCE(execution_count, -1))
        ) AS snapshot
    FROM base
    GROUP BY
        database_name,
        query_id,
        plan_id,
        runtime_stats_interval_id,
        first_execution_time,
        execution_type_desc,
        replica_role
),
sums AS
(
    SELECT
        database_name,
        query_id,
        text_hash,
        CAST(SUM(struct_extract(snapshot, 'execution_count')) AS BIGINT) AS executions,
        MAX(struct_extract(snapshot, 'last_execution_time')) AS last_execution_time
    FROM newest
    GROUP BY
        database_name,
        query_id,
        text_hash
)
SELECT
    COALESCE(t.database_name, s.database_name) AS database_name,
    COALESCE(t.query_id, s.query_id) AS query_id,
    COALESCE(t.text_hash, s.text_hash) AS text_hash,
    s.executions,
    s.last_execution_time,
    CASE WHEN t.database_name = $2 OR regexp_matches(t.query_text, $2, 'il') THEN t.query_text END AS query_text,
    t.database_name IS NOT NULL AS has_text
FROM texts AS t
FULL JOIN sums AS s
  ON  s.database_name = t.database_name
  AND s.query_id IS NOT DISTINCT FROM t.query_id
  AND s.text_hash IS NOT DISTINCT FROM t.text_hash";

    /// <summary>
    /// The plan's summed days (#14293) with the columns of <see cref="ObjectUsageStatementsSql"/>, and whether a row's text is in no text file.
    /// A text whose every interval has a newer text has a row with no executions. $1 database_name.
    /// </summary>
    private static string ObjectUsageSummedStatementsSqlFor(ObjectUsageDayPlan plan) => $@"
WITH sums AS MATERIALIZED
(
    SELECT
        database_name,
        query_id,
        text_hash,
        CAST(SUM(executions) AS BIGINT) AS executions,
        MAX(last_execution_time) AS last_execution_time,
        bool_or(has_text) AS has_text
    FROM {ObjectUsageDayFiles.RowsOf(plan.DayPaths)}
    WHERE module_name IS NULL
    GROUP BY
        database_name,
        query_id,
        text_hash
),
texts AS
(
    SELECT
        text_hash,
        any_value(mentions) AS mentions,
        any_value(query_text) AS query_text
    FROM
    (
        SELECT
            f.text_hash,
            f.mentions,
            CASE WHEN f.mentions OR o.text_hash IS NOT NULL THEN f.query_text END AS query_text
        FROM
        (
            SELECT
                text_hash,
                query_text,
                regexp_matches(query_text, $1, 'il') AS mentions
            FROM {ObjectUsageDayFiles.TextsOf(plan.TextPaths)}
        ) AS f
        LEFT JOIN
        (
            SELECT DISTINCT
                text_hash
            FROM sums
            WHERE database_name = $1
            AND   has_text
        ) AS o
          ON o.text_hash = f.text_hash
    )
    GROUP BY
        text_hash
)
SELECT
    s.database_name,
    s.query_id,
    s.text_hash,
    s.executions,
    s.last_execution_time,
    CASE WHEN s.database_name = $1 OR t.mentions THEN t.query_text END AS query_text,
    s.has_text,
    (s.has_text AND t.text_hash IS NULL) AS text_missing
FROM sums AS s
LEFT JOIN texts AS t
  ON t.text_hash = s.text_hash";

    /// <summary>The parsed statements, shared across reads for the life of the app. A statement text is parsed once whichever window asks for it (#9885).</summary>
    internal static readonly QueryTextScanCache ObjectUsageScanCache = new();

    /// <summary>
    /// Reads the names the window's Query Store statements referenced that can be objects of <paramref name="databaseName"/>
    /// (#8784 part 2), parsing stored text at read time. A statement that does not parse is counted and not searched. The
    /// covered days are <paramref name="executions"/>'. <paramref name="phases"/> splits the time (#9885, #11909).
    /// A test passes <paramref name="scanCache"/> to count parses. <paramref name="throughUtc"/> takes only raw rows
    /// collected at or before it (#12648, #12758).
    /// </summary>
    internal async Task<ObjectReferenceWindow> GetObjectReferencesAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ObjectExecutionWindow executions, ReadPhaseSplit? phases = null,
        QueryTextScanCache? scanCache = null, ObjectUsageDayPlan? dayPlan = null, LockedConnection? open = null, DateTime? throughUtc = null) =>
        (await TryGetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, dayPlan, open, throughUtc, canGoOn: null))!;

    /// <summary><see cref="GetObjectReferencesAsync"/>, or null as soon as <paramref name="canGoOn"/> is false between two holds (#12739).</summary>
    private async Task<ObjectReferenceWindow?> TryGetObjectReferencesAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ObjectExecutionWindow executions, ReadPhaseSplit? phases,
        QueryTextScanCache? scanCache, ObjectUsageDayPlan? dayPlan, LockedConnection? open, DateTime? throughUtc, Func<bool>? canGoOn)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        ArgumentNullException.ThrowIfNull(executions);
        var holds = new ObjectUsageHolds(ObjectUsageStatementsReadName, open, canGoOn, phases);
        var aggregator = new ObjectReferenceAggregator(cache: scanCache ?? ObjectUsageScanCache);
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        /* #12459: no plan reads the rows. Only ReadObjectUsageStatementsAsync plans, and it handles a day file that cannot be read (#14293). */
        var statements = await ReadObjectUsageStatementTextsAsync(holds, serverId, databaseName, windowStartUtc, dayPlan ?? ObjectUsageDayPlan.None, throughUtc);

        /* The parse runs with no lock held, unless the caller holds one. */
        var parseStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        foreach (var s in statements ?? [])
        {
            aggregator.Add(s.DatabaseName, s.Text, s.Executions ?? 0, s.LastExecution);
        }

        if (phases is not null)
        {
            /* "statement open" is what the read spent outside its statements: opening and disposing the connections, and the merge. */
            phases.Add("statement open", parseStarted - readStarted - holds.ExecuteTicks - holds.FetchTicks - holds.WaitTicks);
            phases.Add("statement execute", holds.ExecuteTicks);
            phases.Add("statement fetch", holds.FetchTicks);
            phases.Add("statement slice waits", holds.WaitTicks);
            phases.Add("statement parse", System.Diagnostics.Stopwatch.GetTimestamp() - parseStarted);
        }

        return statements is null ? null : ToReferenceWindow(databaseName, aggregator, executions);
    }

    /// <summary>The aggregator's names that can be objects of <paramref name="databaseName"/>: its own statements' names with no other
    /// database part, and any statement's names that give it as the database part. Counts are its own statements'.</summary>
    internal static ObjectReferenceWindow ToReferenceWindow(string databaseName, ObjectReferenceAggregator aggregator, ObjectExecutionWindow executions)
    {
        var references = new List<ObjectReferenceTotals>();
        foreach (var r in aggregator.References)
        {
            var own = string.Equals(r.DatabaseName, databaseName, StringComparison.Ordinal) && r.ReferencedDatabase.Length == 0;
            var named = string.Equals(r.ReferencedDatabase, databaseName, StringComparison.OrdinalIgnoreCase);
            if (own || named)
            {
                references.Add(new ObjectReferenceTotals(r.SchemaName, r.ObjectName, r.Executions, r.LastExecution, r.TextMatched, r.IsFunction));
            }
        }

        long statements = 0, withoutText = 0, unparsed = 0;
        foreach (var d in aggregator.Databases)
        {
            if (string.Equals(d.DatabaseName, databaseName, StringComparison.Ordinal))
            {
                statements += d.Statements;
                withoutText += d.StatementsWithoutText;
                unparsed += d.StatementsUnparsed;
            }
        }

        return new ObjectReferenceWindow(
            executions.CoveredFromUtc,
            executions.CoveredToUtc,
            executions.DaysWithData,
            "Lite's stored Query Store rows, the statement text parsed at read time for the names each statement reads as a table, view or "
            + "table-valued function.",
            references,
            statements,
            withoutText,
            unparsed);
    }

    /// <summary>
    /// Reads the module executions for one database over the window, from the stored Query Store rows. The span, each slice of the rows and
    /// the capture mode have a read-lock hold each (#12739). With <paramref name="phases"/> the time is split (#11909) into "executions execute"
    /// (the slices' statements to their first row), "executions fetch" (the rest of their loops), "executions slice waits" (for a writer between two
    /// holds) and "executions" (the opens, the span read and the capture mode read). With <paramref name="throughUtc"/> it takes only raw
    /// rows collected at or before it, the span included (#12648, #12758).
    /// </summary>
    internal async Task<ObjectExecutionWindow> GetObjectExecutionsAsync(int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, ObjectUsageDayPlan? dayPlan = null, LockedConnection? open = null, DateTime? throughUtc = null) =>
        (await TryGetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, dayPlan, open, throughUtc, canGoOn: null))!;

    /// <summary><see cref="GetObjectExecutionsAsync"/>, or null as soon as <paramref name="canGoOn"/> is false between two holds (#12739).</summary>
    private async Task<ObjectExecutionWindow?> TryGetObjectExecutionsAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases, ObjectUsageDayPlan? dayPlan, LockedConnection? open, DateTime? throughUtc, Func<bool>? canGoOn)
    {
        var callStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        var holds = new ObjectUsageHolds(ObjectUsageExecutionsReadName, open, canGoOn, phases);
        try
        {
            var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
            /* #12459: no plan reads the rows, see TryGetObjectReferencesAsync. */
            var plan = dayPlan ?? ObjectUsageDayPlan.None;

            DateTime? from = null;
            DateTime? to = null;
            int? daysWithData = null;
            if (!await InNextHoldAsync(holds, async connection =>
                {
                    /* #12953: the caller's transaction keeps the statements over the view. */
                    var kept = open is null ? _duckDb.ArchiveDayRowsNow() : null;
                    using var span = connection.CreateCommand();
                    span.Parameters.Add(new DuckDBParameter { Value = serverId });
                    span.Parameters.Add(new DuckDBParameter { Value = databaseName });
                    span.Parameters.Add(new DuckDBParameter { Value = start });
                    using var reader = await ExecuteOverKeptFilesAsync(
                        span,
                        kept is null
                            ? null
                            : "SELECT MIN(min_start), MAX(max_ct), COUNT(DISTINCT day) FROM " + kept.SourceSql(serverId, start, "$3", throughUtc, databaseName, "$2"),
                        ObjectUsageThroughSqlFor(ObjectUsageExecutionSpanSql, throughUtc));
                    if (await reader.ReadAsync())
                    {
                        daysWithData = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture);
                        if (!reader.IsDBNull(0))
                        {
                            from = reader.GetDateTime(0);
                            to = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                        }
                    }
                }))
            {
                return null;
            }

            var modules = new Dictionary<string, ObjectExecutionTotals>(StringComparer.Ordinal);
            if (!await ReadObjectUsageSlicesAsync(
                    holds, serverId, databaseName, databaseName, start, plan, throughUtc, "object_usage_executions",
                    slice => ObjectUsageExecutionsSqlFor(plan, throughUtc, slice),
                    reader =>
                    {
                        var module = reader.GetString(0);
                        var executions = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
                        var last = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);
                        if (modules.TryGetValue(module, out var sum))
                        {
                            executions += sum.Executions;
                            last = last is null || sum.LastExecutionUtc > last ? sum.LastExecutionUtc : last;
                        }

                        modules[module] = new ObjectExecutionTotals(module, executions, last);
                    }))
            {
                return null;
            }

            string? captureMode = null;
            if (!await InNextHoldAsync(holds, async connection =>
                {
                    using var mode = connection.CreateCommand();
                    mode.CommandText = ObjectUsageCaptureModeSql;
                    mode.Parameters.Add(new DuckDBParameter { Value = serverId });
                    mode.Parameters.Add(new DuckDBParameter { Value = databaseName });
                    mode.Parameters.Add(new DuckDBParameter { Value = start });
                    using var reader = await mode.ExecuteReaderAsync();
                    if (await reader.ReadAsync() && !reader.IsDBNull(0))
                    {
                        captureMode = reader.GetString(0);
                    }
                }))
            {
                return null;
            }

            return new ObjectExecutionWindow(
                from,
                to,
                "Lite's stored Query Store rows, the newest snapshot of each interval summed.",
                modules.Values.ToList(),
                daysWithData,
                captureMode,
                plan.SummedDays.Count,
                plan.WindowDays);
        }
        finally
        {
            if (phases is not null)
            {
                phases.Add("executions execute", holds.ExecuteTicks);
                phases.Add("executions fetch", holds.FetchTicks);
                phases.Add("executions slice waits", holds.WaitTicks);
                phases.Add("executions", System.Diagnostics.Stopwatch.GetTimestamp() - callStarted - holds.ExecuteTicks - holds.FetchTicks - holds.WaitTicks);
            }
        }
    }
}
