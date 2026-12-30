/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
    /// The view usage read's statements (#8784 part 2): each Query Store statement's executions summed over the window (same
    /// dedup as <see cref="ObjectUsageExecutionsSql"/>) with its text. Takes the database's own statements, plus those of
    /// any other database whose text mentions its name, since a view can be read by a three-part name. $1 server_id,
    /// $2 database_name, $3 the window start (naive UTC). The mention test is a literal case-insensitive match, which avoids
    /// lowering a copy of every text (#11909).
    /// <para>Texts repeat in every snapshot, so <c>texts</c> reads each statement's distinct texts once and <c>wanted</c>
    /// tests each. A query id is wanted when any of its texts mentions the name (#11909). Query Store can reuse an id for another
    /// statement, so each text of an id is a row of its own (#14155).</para>
    /// <para>Only the snapshots of ids with several texts are read with their text, as a hash: with one text, every snapshot of the
    /// id counts for it, even one with a NULL text.</para>
    /// <para>The newest snapshot per interval is a hash aggregate, not a window function (window sorts cost more CPU in a
    /// long-lived process, #11909), grouped as in <see cref="ObjectUsageExecutionsSql"/>.</para>
    /// </summary>
    internal const string ObjectUsageStatementsSql = @"
WITH texts AS
(
    SELECT
        database_name,
        query_id,
        hash(query_text) AS text_hash,
        any_value(query_text) AS query_text
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'/*RESIDUAL*/
    GROUP BY
        database_name,
        query_id,
        hash(query_text)/*SUMS_TEXTS*/
),
wanted AS
(
    SELECT
        database_name,
        query_id,
        COUNT(DISTINCT text_hash) FILTER (WHERE query_text IS NOT NULL) AS text_count,
        list(DISTINCT struct_pack(text_hash := text_hash, query_text := query_text))
            FILTER (WHERE query_text IS NOT NULL AND (database_name = $2 OR regexp_matches(query_text, $2, 'il'))) AS named
    FROM texts
    WHERE database_name IS NOT NULL
    GROUP BY
        database_name,
        query_id
    HAVING database_name = $2
    OR     named IS NOT NULL
),
statements AS NOT MATERIALIZED
(
    /* text_key is NULL for an id with one text. */
    SELECT
        database_name,
        query_id,
        CASE WHEN text_count > 1 THEN struct_extract(named_text, 'text_hash') END AS text_key,
        struct_extract(named_text, 'query_text') AS query_text
    FROM (SELECT database_name, query_id, text_count, UNNEST(named) AS named_text FROM wanted)
),
deduped AS
(
    SELECT
        s.database_name,
        s.query_id,
        CAST(NULL AS UBIGINT) AS text_key,
        arg_max
        (
            struct_pack(execution_count := s.execution_count, last_execution_time := s.last_execution_time),
            (s.collection_time, COALESCE(s.execution_count, -1))
        ) AS newest
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
      AND w.text_count <= 1
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'/*RESIDUAL*/
    GROUP BY
        s.database_name,
        s.query_id,
        s.plan_id,
        s.runtime_stats_interval_id,
        s.first_execution_time,
        s.execution_type_desc,
        s.replica_role
    UNION ALL
    /* arg_max skips a NULL hash: an interval counts for the newest text it was stored with, and one with no text at all for none by
       name, because placing it by time needs a sort of every snapshot. */
    SELECT
        s.database_name,
        s.query_id,
        arg_max
        (
            CASE WHEN s.query_text IS NOT NULL THEN hash(s.query_text) END,
            (s.collection_time, COALESCE(s.execution_count, -1))
        ) AS text_key,
        arg_max
        (
            struct_pack(execution_count := s.execution_count, last_execution_time := s.last_execution_time),
            (s.collection_time, COALESCE(s.execution_count, -1))
        ) AS newest
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
      AND w.text_count > 1
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'/*RESIDUAL*/
    GROUP BY
        s.database_name,
        s.query_id,
        s.plan_id,
        s.runtime_stats_interval_id,
        s.first_execution_time,
        s.execution_type_desc,
        s.replica_role
),
grouped AS
(
    SELECT
        database_name,
        query_id,
        text_key,
        CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT) AS executions,
        MAX(struct_extract(newest, 'last_execution_time')) AS last_execution_time
    FROM /*SUMS_FROM*/deduped
    GROUP BY
        database_name,
        query_id,
        text_key
)
/* A text whose every interval has a newer text keeps its row with no executions. Another database's executions count only for a text that
   mentions the name. */
SELECT
    COALESCE(t.database_name, g.database_name) AS database_name,
    g.executions,
    g.last_execution_time,
    t.query_text
FROM grouped AS g
FULL JOIN statements AS t
  ON  t.database_name = g.database_name
  AND t.query_id IS NOT DISTINCT FROM g.query_id
  AND t.text_key IS NOT DISTINCT FROM g.text_key
WHERE t.query_text IS NOT NULL
OR    g.database_name = $2";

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
        QueryTextScanCache? scanCache = null, ObjectUsageDayPlan? dayPlan = null, LockedConnection? open = null, DateTime? throughUtc = null)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        ArgumentNullException.ThrowIfNull(executions);
        using var own = open is null ? await OpenConnectionAsync() : null;
        var connection = open ?? own!;
        /* #12459: no plan reads the rows. Only ReadObjectUsageStatementsAsync plans, and it reads the summed days' catalog rows again after its reads (#12496): an equal row means no build moved a day. */
        dayPlan ??= ObjectUsageDayPlan.None;

        var aggregator = new ObjectReferenceAggregator(cache: scanCache ?? ObjectUsageScanCache);
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        long parseTicks = 0, executeTicks = 0, fetchTicks = 0;
        using (var command = connection.CreateCommand())
        {
            var sql = ObjectUsageStatementsSqlFor(dayPlan, throughUtc);
            var keptSql = OverKeptFiles(sql, open is null ? _duckDb.ArchiveDayRowsNow() : null, serverId, windowStartUtc, dayPlan, throughUtc);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
            /* #11909: execute is ExecuteReaderAsync to the first ReadAsync returning (the engine runs the statement, the dedup and the
               aggregate before it hands over a row), fetch is the rest of the loop: the column reads and ReadAsync for each row, less the parse. */
            var executeStarted = System.Diagnostics.Stopwatch.GetTimestamp();
            /* #11909: the statement read is profiled when the diagnostic switch is on (DuckDbReadProfile), so a slow field read can be split by operator. */
            using var reader = await ExecuteOverKeptFilesAsync(command, keptSql, sql, "object_usage_statements");
            var hasRow = await reader.ReadAsync();
            var fetchStarted = System.Diagnostics.Stopwatch.GetTimestamp();
            executeTicks = fetchStarted - executeStarted;
            while (hasRow)
            {
                var database = reader.GetString(0);
                var text = reader.IsDBNull(3) ? null : reader.GetString(3);
                var executionCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
                var last = reader.IsDBNull(2) ? null : (DateTime?)reader.GetDateTime(2);
                var parseStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                aggregator.Add(database, text, executionCount, last);
                parseTicks += System.Diagnostics.Stopwatch.GetTimestamp() - parseStarted;
                hasRow = await reader.ReadAsync();
            }

            fetchTicks = System.Diagnostics.Stopwatch.GetTimestamp() - fetchStarted - parseTicks;
        }

        if (phases is not null)
        {
            /* "statement open" is what the read spent outside the reader: the connection's open and the disposal of the reader, command and connection. */
            phases.Add("statement open", System.Diagnostics.Stopwatch.GetTimestamp() - readStarted - executeTicks - fetchTicks - parseTicks);
            phases.Add("statement execute", executeTicks);
            phases.Add("statement fetch", fetchTicks);
            phases.Add("statement parse", parseTicks);
        }

        return ToReferenceWindow(databaseName, aggregator, executions);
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
    /// Reads the module executions for one database over the window, from the stored Query Store rows. With <paramref name="phases"/>
    /// the time is split (#11909) into "executions execute" (ExecuteReaderAsync to its first ReadAsync), "executions fetch" (the rest
    /// of that loop) and "executions" (the open, the span read and the capture mode read). With <paramref name="throughUtc"/> it takes only raw
    /// rows collected at or before it, the span included (#12648, #12758).
    /// </summary>
    internal async Task<ObjectExecutionWindow> GetObjectExecutionsAsync(int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, ObjectUsageDayPlan? dayPlan = null, LockedConnection? open = null, DateTime? throughUtc = null)
    {
        var callStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        long executeTicks = 0, fetchTicks = 0;
        try
        {
            var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
            using var own = open is null ? await OpenConnectionAsync() : null;
            var connection = open ?? own!;
            /* #12459: no plan reads the rows, see GetObjectReferencesAsync. */
            dayPlan ??= ObjectUsageDayPlan.None;

            /* #12953: the caller's transaction keeps the statements over the view. */
            var kept = open is null ? _duckDb.ArchiveDayRowsNow() : null;

            DateTime? from = null;
            DateTime? to = null;
            int? daysWithData = null;
            using (var span = connection.CreateCommand())
            {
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
            }

            var modules = new List<ObjectExecutionTotals>();
            using (var command = connection.CreateCommand())
            {
                var sql = ObjectUsageExecutionsSqlFor(dayPlan, throughUtc);
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = databaseName });
                command.Parameters.Add(new DuckDBParameter { Value = start });
                var executeStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                using var reader = await ExecuteOverKeptFilesAsync(
                    command, OverKeptFiles(sql, kept, serverId, start, dayPlan, throughUtc, databaseName), sql, "object_usage_executions");
                var hasRow = await reader.ReadAsync();
                var fetchStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                executeTicks = fetchStarted - executeStarted;
                while (hasRow)
                {
                    modules.Add(new ObjectExecutionTotals(
                        reader.GetString(0),
                        reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture),
                        reader.IsDBNull(2) ? null : reader.GetDateTime(2)));
                    hasRow = await reader.ReadAsync();
                }

                fetchTicks = System.Diagnostics.Stopwatch.GetTimestamp() - fetchStarted;
            }

            string? captureMode = null;
            using (var mode = connection.CreateCommand())
            {
                mode.CommandText = ObjectUsageCaptureModeSql;
                mode.Parameters.Add(new DuckDBParameter { Value = serverId });
                mode.Parameters.Add(new DuckDBParameter { Value = databaseName });
                mode.Parameters.Add(new DuckDBParameter { Value = start });
                using var reader = await mode.ExecuteReaderAsync();
                if (await reader.ReadAsync() && !reader.IsDBNull(0))
                {
                    captureMode = reader.GetString(0);
                }
            }

            return new ObjectExecutionWindow(
                from,
                to,
                "Lite's stored Query Store rows, the newest snapshot of each interval summed.",
                modules,
                daysWithData,
                captureMode,
                dayPlan.SummedDays.Count,
                dayPlan.WindowDays);
        }
        finally
        {
            if (phases is not null)
            {
                phases.Add("executions execute", executeTicks);
                phases.Add("executions fetch", fetchTicks);
                phases.Add("executions", System.Diagnostics.Stopwatch.GetTimestamp() - callStarted - executeTicks - fetchTicks);
            }
        }
    }
}
