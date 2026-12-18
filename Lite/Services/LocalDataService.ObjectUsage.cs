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
/// The reads behind Lite's <c>get_object_usage</c> (#8784): one database's index and object stats snapshots over the window (the shared
/// <see cref="ObjectUsageWindowRead"/> statement and mapper), fed to the shared <see cref="ObjectUsageWindow"/>, and its module executions summed from the stored Query Store rows. Lite keeps every collector for its one
/// retention horizon, so it needs no summary table: both reads go through the <c>v_</c> views, which union the hot tables with the parquet
/// archive. The window read answers from the persisted per-snapshot chain where it can (#9596, <see cref="GetObjectUsageWindowAsync"/>) and
/// folds every snapshot where it cannot.
/// </summary>
public partial class LocalDataService
{
    /// <summary>
    /// The window's module executions for one database. Query Store rows are cumulative per interval and the collector re-reads the open
    /// interval every cycle, so only the newest snapshot of each interval is kept before summing (the #1841 dedup, with the #1907
    /// execution_count tie-break every Query Store dedup carries). The window is on the interval start, with the collection_time floor as the
    /// archive-pruning bound the other Query Store reads use. $1 server_id, $2 database_name, $3 the window start (naive UTC).
    ///
    /// <para>The newest snapshot of each interval is a hash aggregate, not a window function (#11909), the same shape as
    /// <see cref="BuildObjectUsageStatementsSql"/>. <c>deduped</c> groups on the seven columns the window partitioned on (a GROUP BY puts NULLs
    /// in one group, as PARTITION BY does) and takes the newest row's values with one <c>arg_max</c> of a struct, so the count, the last
    /// execution time and the module name all come from the same row. The order is the window's: collection_time, then execution_count, with
    /// a NULL count lowest (it was NULLS LAST under DESC), kept by the COALESCE in the key only. The window took module_name from the newest
    /// row (rn = 1), so the aggregate takes it from the same row and the rows are equal whether or not the module name varies inside a
    /// partition. The module filters stay on the outer query, after the pick: a NULL or Adhoc newest row drops its interval, as it did.
    /// The window sort was 2.35 s of the read's CPU on the 85-day window.</para>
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
    AND   collection_time >= $3 - INTERVAL '1 day'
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
FROM deduped
WHERE struct_extract(newest, 'module_name') IS NOT NULL
AND   struct_extract(newest, 'module_name') NOT IN ('Adhoc', 'Unknown')
GROUP BY
    struct_extract(newest, 'module_name')";

    /// <summary>
    /// The span of the database's stored Query Store data in the window, whether or not any module ran: a database whose modules never ran has
    /// no module rows, and the reply still has to say which days were looked at. The third column is how many days of the window hold any
    /// Query Store row for the database, which shows a hole the oldest and newest alone would hide. $1 server_id, $2 database_name, $3 the
    /// window start.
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
AND   collection_time >= $3 - INTERVAL '1 day'";

    /// <summary>
    /// The database's Query Store capture mode in the window, from the stored health snapshots (v64's <c>query_capture_mode</c>): the newest
    /// one that is not <c>ALL</c> where there is one, otherwise the newest, the same rule as Darling's read. No row when none was stored.
    /// $1 server_id, $2 database_name, $3 the window start.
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
    /// The window's statements for the view usage read (#8784 part 2): each Query Store statement's executions summed over the window (the
    /// same newest-snapshot-per-interval dedup as <see cref="ObjectUsageExecutionsSql"/>) with its text. The database's own statements, and
    /// those of any other database on the server whose text mentions the database's name, since a view can be read from another database by
    /// a three-part name. $1 server_id, $2 database_name, $3 the window start (naive UTC). The mention test is a literal, case-insensitive
    /// match (#11909): it avoids lowering a copy of every text, measured equal at 3 KB texts and 28% faster at 6 KB on a 2.6M-row
    /// seeded store, with identical rows.
    ///
    /// <para>The same text repeats in every snapshot of every interval, so testing the name against each snapshot's text paid the test, and
    /// carried the text through the dedup window, for every snapshot (#11909). <c>texts</c> reads each statement's distinct texts once
    /// (grouped on the statement key and the text's hash, so the engine hashes the text and does not search it), <c>wanted</c> tests the name
    /// against each distinct text, and the snapshots are then read without their text, joined to the statements wanted. A statement is wanted
    /// when any of its texts mentions the name, and all its snapshots in the window count, so a statement whose text is missing from some
    /// snapshots (a NULL, or a row whose branch holds no text) is no longer cut to the snapshots that carry it. The text is joined back after
    /// the group, once per statement.</para>
    ///
    /// <para>The newest snapshot of each interval is a hash aggregate, not a window function (#11909). <c>deduped</c> groups on the seven
    /// columns the window partitioned on (a GROUP BY puts NULLs in one group, as PARTITION BY does) and takes the newest row's counts with one
    /// <c>arg_max</c> of a struct, so both values come from the same row. The order is the window's: collection_time, then execution_count, with
    /// a NULL count lowest (it was NULLS LAST under DESC), kept by the COALESCE in the key only. The long-lived process paid about twice the
    /// window's CPU a fresh one did, and the aggregate allocates less.</para>
    ///
    /// <para>The statement is built per store because <c>texts</c> reads the hot table and the archive files apart, which the
    /// <c>v_query_store_stats</c> view does not allow (#11909, <see cref="BuildObjectUsageStatementsSql"/>). A store with no archive files reads the
    /// hot rows alone, as does a store whose archive view fell back to table-only because the files could not be unioned with the hot table
    /// (<see cref="DuckDbInitializer.ArchiveViewParquetGlobs"/>), so the read returns what the view does instead of throwing on those files
    /// (#11909). Call it with the read lock held, as the read does, so the file listing and the read see the same archive.</para>
    /// </summary>
    internal static string ObjectUsageStatementsSqlFor(DuckDbInitializer store)
    {
        ArgumentNullException.ThrowIfNull(store);
        var globs = store.ArchiveViewParquetGlobs(QueryStoreTable);
        return BuildObjectUsageStatementsSql(globs.Count == 0 ? null : DuckDbInitializer.ParquetSourceSql(globs));
    }

    private const string QueryStoreTable = "query_store_stats";

    /// <summary>
    /// The statement read with the archive's files given as the <c>read_parquet</c> source (null when the store has none). $1 server_id,
    /// $2 database_name, $3 the window start (naive UTC).
    ///
    /// <para><c>texts</c> finds each statement's distinct texts without resolving every hot row's text (#11909). The view
    /// <c>v_query_store_stats</c> joins every hot row to the text dimension and then hashes the joined text row by row, so the distinct texts
    /// are found here in two reads that the view cannot split: the hot rows, grouped on the digest column (and the inline text's hash, for
    /// a row stored before the digest columns, which keeps its text inline) so the dimension is joined once per distinct digest, and the
    /// archive files, which carry the resolved text inline and no digest (the archive copies the <c>vh_</c> view), grouped on the text's hash
    /// as before. A hot row's text is the view's: the inline text where there is one, else the dimension's, and NULL where neither. The
    /// window filters are the view's, applied before the grouping. The archive's rows come through the same
    /// <c>UNION ALL BY NAME</c> the view uses, against an empty read of the hot source, so a column that no archive file has is NULL there as
    /// it is in the view. <c>deduped</c> reads the view, as before.</para>
    /// </summary>
    internal static string BuildObjectUsageStatementsSql(string? parquetSource)
    {
        var dim = LiteTextDimensions.For(QueryStoreTable).Single();
        var archived = parquetSource is null ? "" : $@"
    UNION ALL
    SELECT
        database_name,
        query_id,
        any_value(query_text) AS query_text
    FROM
    (
        (SELECT * FROM {LiteTextDimensions.HotSource(QueryStoreTable)} LIMIT 0)
        UNION ALL BY NAME
        (SELECT * FROM read_parquet({parquetSource}, union_by_name=true))
    )
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    GROUP BY
        database_name,
        query_id,
        hash(query_text)";
        return $@"
WITH texts AS
(
    SELECT
        g.database_name,
        g.query_id,
        COALESCE(g.query_text, d.{dim.TextColumn}) AS query_text
    FROM
    (
        SELECT
            database_name,
            query_id,
            {dim.DigestColumn},
            any_value({dim.TextColumn}) AS query_text
        FROM {dim.Table}
        WHERE server_id = $1
        AND   COALESCE(interval_start_time_utc, collection_time) >= $3
        AND   collection_time >= $3 - INTERVAL '1 day'
        GROUP BY
            database_name,
            query_id,
            {dim.DigestColumn},
            hash({dim.TextColumn})
    ) AS g
    LEFT JOIN {dim.DimTable} AS d
      ON d.digest = g.{dim.DigestColumn}{archived}
),
wanted AS
(
    SELECT
        database_name,
        query_id,
        MAX(query_text) AS query_text
    FROM texts
    WHERE database_name = $2
    OR    regexp_matches(query_text, $2, 'il')
    GROUP BY
        database_name,
        query_id
),
deduped AS
(
    SELECT
        s.database_name,
        s.query_id,
        arg_max
        (
            struct_pack(execution_count := s.execution_count, last_execution_time := s.last_execution_time),
            (s.collection_time, COALESCE(s.execution_count, -1))
        ) AS newest
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'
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
        CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT) AS executions,
        MAX(struct_extract(newest, 'last_execution_time')) AS last_execution_time
    FROM deduped
    GROUP BY
        database_name,
        query_id
)
SELECT
    g.database_name,
    g.executions,
    g.last_execution_time,
    w.query_text
FROM grouped AS g
JOIN wanted AS w
  ON  w.database_name = g.database_name
  AND w.query_id IS NOT DISTINCT FROM g.query_id";
    }

    /// <summary>The parsed statements, shared across reads for the life of the app. A statement text is parsed once whichever window asks for it (#9885).</summary>
    internal static readonly QueryTextScanCache ObjectUsageScanCache = new();

    /// <summary>
    /// Reads the names the window's Query Store statements referenced that can be objects of <paramref name="databaseName"/> (#8784 part 2),
    /// parsing the stored text here at read time: Lite keeps its text for its whole retention, so it needs no summary. Lite keeps no object
    /// list, so a statement that does not parse is counted and not searched. The covered days are <paramref name="executions"/>' (the same
    /// stored rows). With <paramref name="phases"/> the call's time is split into the statement open, execute and fetch and the statement parse (#9885, #11909): the parse
    /// is the time inside <see cref="ObjectReferenceAggregator.Add"/>, a hash lookup on a statement seen before and a parse on one that is new. A test passes its own
    /// <paramref name="scanCache"/> to count the parses.
    /// </summary>
    internal async Task<ObjectReferenceWindow> GetObjectReferencesAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ObjectExecutionWindow executions, ReadPhaseSplit? phases = null,
        QueryTextScanCache? scanCache = null)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        ArgumentNullException.ThrowIfNull(executions);

        var aggregator = new ObjectReferenceAggregator(cache: scanCache ?? ObjectUsageScanCache);
        var readStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        long parseTicks = 0, executeTicks = 0, fetchTicks = 0;
        using (var connection = await OpenConnectionAsync())
        using (var command = connection.CreateCommand())
        {
            command.CommandText = ObjectUsageStatementsSqlFor(_duckDb);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
            /* #11909: execute is ExecuteReaderAsync to the first ReadAsync returning (the engine runs the statement, the dedup and the
               aggregate before it hands over a row), fetch is the rest of the loop: the column reads and ReadAsync for each row, less the parse. */
            var executeStarted = System.Diagnostics.Stopwatch.GetTimestamp();
            /* #11909: the statement read is profiled when the diagnostic switch is on (DuckDbReadProfile), so a slow field read can be split by operator. */
            using var reader = await command.ExecuteProfiledReaderAsync("object_usage_statements");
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
    /// Reads the module executions for one database over the window, from the stored Query Store rows. With <paramref name="phases"/> the
    /// call's time is split (#11909) into "executions execute" (the module read's ExecuteReaderAsync to its first ReadAsync returning),
    /// "executions fetch" (the rest of that loop) and "executions" (the rest of the call: the open, the span read and the capture mode read).
    /// </summary>
    internal async Task<ObjectExecutionWindow> GetObjectExecutionsAsync(int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null)
    {
        var callStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        long executeTicks = 0, fetchTicks = 0;
        try
        {
            var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
            using var connection = await OpenConnectionAsync();

            DateTime? from = null;
            DateTime? to = null;
            int? daysWithData = null;
            using (var span = connection.CreateCommand())
            {
                span.CommandText = ObjectUsageExecutionSpanSql;
                span.Parameters.Add(new DuckDBParameter { Value = serverId });
                span.Parameters.Add(new DuckDBParameter { Value = databaseName });
                span.Parameters.Add(new DuckDBParameter { Value = start });
                using var reader = await span.ExecuteReaderAsync();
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
                command.CommandText = ObjectUsageExecutionsSql;
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = databaseName });
                command.Parameters.Add(new DuckDBParameter { Value = start });
                var executeStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                using var reader = await command.ExecuteProfiledReaderAsync("object_usage_executions");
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
                captureMode);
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
