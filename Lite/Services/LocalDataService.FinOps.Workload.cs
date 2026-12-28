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
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    private static readonly string[] WorkloadAndIoTables = ["query_stats", "file_io_stats"];

    /// <summary>#7725: marks each row whose database is in <paramref name="dropped"/> (null, unknown, marks none), the one rule the FinOps grids share.</summary>
    internal static void MarkDropped<T>(IEnumerable<T> rows, IReadOnlyList<string>? dropped, Func<T, string> databaseOf, Action<T, bool> mark)
    {
        if (dropped is null || dropped.Count == 0)
        {
            return;
        }

        var set = new HashSet<string>(dropped, StringComparer.Ordinal);
        foreach (var row in rows)
        {
            mark(row, set.Contains(databaseOf(row)));
        }
    }

    /// <summary>
    /// Computes per-database resource usage from query_stats + file_io_stats deltas.
    /// </summary>
    public async Task<List<DatabaseResourceUsageRow>> GetDatabaseResourceUsageAsync(int serverId, int hoursBack = 24, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddHours(-hoursBack);

        /* #7256: a table whose archive holds nothing at or after the cutoff is read as the hot table alone, each of the two on its own. A view opens every Parquet file of its archive (one per day) however short the window is. */
        var usage = await ReadWindowSkippingEmptyArchivesAsync(WorkloadAndIoTables, "collection_time", cutoff, ReadAsync, cancellationToken);

        /* #7725: a database the server no longer lists keeps its row and is marked, the rule the Viewer's grid and the web page use. */
        var dropped = await GetDroppedDatabasesAsync(serverId, windowStartUtc: cutoff);
        MarkDropped(usage, dropped, row => row.DatabaseName, (row, flag) => row.MarkDropped(flag));
        return usage;

        async Task<List<DatabaseResourceUsageRow>> ReadAsync(Func<string, string> relationFor)
        {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();


        command.CommandText = @"
WITH workload AS (
    SELECT
        database_name,
        SUM(delta_worker_time) / 1000.0 AS cpu_time_ms,
        SUM(delta_logical_reads) AS logical_reads,
        SUM(delta_physical_reads) AS physical_reads,
        SUM(delta_logical_writes) AS logical_writes,
        SUM(delta_execution_count) AS execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_worker_time IS NOT NULL
    GROUP BY database_name
),
io AS (
    SELECT
        database_name,
        SUM(delta_read_bytes) / 1048576.0 AS io_read_mb,
        SUM(delta_write_bytes) / 1048576.0 AS io_write_mb,
        SUM(delta_stall_read_ms + delta_stall_write_ms) AS io_stall_ms
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_read_bytes IS NOT NULL
    GROUP BY database_name
),
combined AS (
    SELECT
        COALESCE(w.database_name, i.database_name) AS database_name,
        COALESCE(w.cpu_time_ms, 0) AS cpu_time_ms,
        COALESCE(w.logical_reads, 0) AS logical_reads,
        COALESCE(w.physical_reads, 0) AS physical_reads,
        COALESCE(w.logical_writes, 0) AS logical_writes,
        COALESCE(w.execution_count, 0) AS execution_count,
        COALESCE(i.io_read_mb, 0) AS io_read_mb,
        COALESCE(i.io_write_mb, 0) AS io_write_mb,
        COALESCE(i.io_stall_ms, 0) AS io_stall_ms
    FROM workload w
    FULL JOIN io i ON i.database_name = w.database_name
),
totals AS (
    SELECT
        NULLIF(SUM(cpu_time_ms), 0) AS total_cpu,
        NULLIF(SUM(io_read_mb + io_write_mb), 0) AS total_io
    FROM combined
)
SELECT
    c.database_name,
    c.cpu_time_ms,
    c.logical_reads,
    c.physical_reads,
    c.logical_writes,
    c.execution_count,
    CAST(c.io_read_mb AS DECIMAL(19,2)),
    CAST(c.io_write_mb AS DECIMAL(19,2)),
    c.io_stall_ms,
    CAST(c.cpu_time_ms * 100.0 / t.total_cpu AS DECIMAL(5,2)) AS pct_cpu_share,
    CAST((c.io_read_mb + c.io_write_mb) * 100.0 / t.total_io AS DECIMAL(5,2)) AS pct_io_share
FROM combined c
CROSS JOIN totals t
WHERE c.database_name IS NOT NULL
ORDER BY c.cpu_time_ms DESC";
        command.CommandText = SwapViews(command.CommandText, WorkloadAndIoTables, relationFor);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<DatabaseResourceUsageRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new DatabaseResourceUsageRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                CpuTimeMs = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1)),
                LogicalReads = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2)),
                PhysicalReads = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3)),
                LogicalWrites = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4)),
                ExecutionCount = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5)),
                IoReadMb = reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                IoWriteMb = reader.IsDBNull(7) ? 0m : Convert.ToDecimal(reader.GetValue(7)),
                IoStallMs = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8)),
                PctCpuShare = reader.IsDBNull(9) ? 0m : Convert.ToDecimal(reader.GetValue(9)),
                PctIoShare = reader.IsDBNull(10) ? 0m : Convert.ToDecimal(reader.GetValue(10))
            });
        }

        return items;
        }
    }

    /// <summary>Gets per-application connection counts plus the per-app resource and session-status metrics from session_stats (last 24 hours),
    /// aggregated from sys.dm_exec_sessions snapshots grouped by program_name: AVG/MAX for the counts and the resource columns, which are
    /// nullable, so AVG/MAX yield NULL until populated.</summary>
    public async Task<List<ApplicationConnectionRow>> GetApplicationConnectionsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();

        var cutoff = DateTime.UtcNow.AddHours(-24);

        command.CommandText = @"
WITH samples AS MATERIALIZED (
    SELECT program_name, collection_time, connection_count, running_count, sleeping_count, dormant_count,
           total_cpu_time_ms, total_reads, total_writes, total_logical_reads
    FROM v_session_stats
    WHERE server_id = $1
    AND   collection_time >= $2
),
/* #13431: a capture stores no row for a program without a session, and none at all when no program has one. So every average divides by the
   stored captures and the collector's good runs with no row, and a missing row counts as 0. A run whose rows were purged had rows, so it does
   not count. A row whose figure was not collected (NULL) leaves its capture out of that figure's average. */
captures AS (
    SELECT (SELECT COUNT(DISTINCT collection_time) FROM samples)
        + (SELECT COUNT(*)
           FROM v_collection_log
           WHERE server_id = $1
           AND   collector_name = 'session_stats'
           AND   status = 'SUCCESS'
           AND   rows_collected = 0
           AND   collection_time >= $2) AS n
)
SELECT
    s.program_name,
    CAST(SUM(s.connection_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.connection_count), 0) AS DECIMAL(18,8)) AS avg_connections,
    MAX(s.connection_count) AS max_connections,
    CAST(SUM(s.running_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.running_count), 0) AS DECIMAL(18,8)) AS avg_running,
    MAX(s.running_count) AS max_running,
    CAST(SUM(s.sleeping_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.sleeping_count), 0) AS DECIMAL(18,8)) AS avg_sleeping,
    MAX(s.sleeping_count) AS max_sleeping,
    CAST(SUM(s.dormant_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.dormant_count), 0) AS DECIMAL(18,8)) AS avg_dormant,
    MAX(s.dormant_count) AS max_dormant,
    CAST(SUM(s.total_cpu_time_ms) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_cpu_time_ms), 0) AS BIGINT) AS avg_cpu_time_ms,
    MAX(s.total_cpu_time_ms) AS max_cpu_time_ms,
    CAST(SUM(s.total_reads) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_reads), 0) AS DOUBLE) AS avg_reads,
    MAX(s.total_reads) AS max_reads,
    CAST(SUM(s.total_writes) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_writes), 0) AS BIGINT) AS avg_writes,
    MAX(s.total_writes) AS max_writes,
    CAST(SUM(s.total_logical_reads) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_logical_reads), 0) AS DOUBLE) AS avg_logical_reads,
    MAX(s.total_logical_reads) AS max_logical_reads,
    COUNT(*) AS sample_count,
    MIN(s.collection_time) AS first_seen,
    MAX(s.collection_time) AS last_seen
FROM samples AS s
CROSS JOIN captures AS w
GROUP BY s.program_name
ORDER BY max_connections DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<ApplicationConnectionRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ApplicationConnectionRow
            {
                ApplicationName = reader.GetString(0),
                AvgConnections = reader.IsDBNull(1) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(1)), 1),
                MaxConnections = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
                AvgRunning = reader.IsDBNull(3) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(3)), 1),
                MaxRunning = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                AvgSleeping = reader.IsDBNull(5) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(5)), 1),
                MaxSleeping = reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
                AvgDormant = reader.IsDBNull(7) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(7)), 1),
                MaxDormant = reader.IsDBNull(8) ? 0 : Convert.ToInt32(reader.GetValue(8)),
                AvgCpuTimeMs = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9)),
                MaxCpuTimeMs = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10)),
                AvgReads = reader.IsDBNull(11) ? 0d : ToDouble(reader.GetValue(11)),
                MaxReads = reader.IsDBNull(12) ? 0L : ToInt64(reader.GetValue(12)),
                AvgWrites = reader.IsDBNull(13) ? 0L : ToInt64(reader.GetValue(13)),
                MaxWrites = reader.IsDBNull(14) ? 0L : ToInt64(reader.GetValue(14)),
                AvgLogicalReads = reader.IsDBNull(15) ? 0d : ToDouble(reader.GetValue(15)),
                MaxLogicalReads = reader.IsDBNull(16) ? 0L : ToInt64(reader.GetValue(16)),
                SampleCount = reader.IsDBNull(17) ? 0 : ToInt64(reader.GetValue(17)),
                FirstSeen = reader.GetDateTime(18),
                LastSeen = reader.GetDateTime(19)
            });
        }

        return items;
    }

    /// <summary>Both top-consumer grids (by total CPU, by average CPU per execution) for the utilization summary, from ONE pass over
    /// query_stats/file_io_stats (#4227, parity with Darling's merge), so the window is aggregated and the connection and read lock taken once.</summary>
    public async Task<(List<TopResourceConsumerRow> ByTotal, List<TopResourceConsumerRow> ByAvg)> GetTopResourceConsumersAsync(int serverId, int hoursBack = 24, int topN = 5, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddHours(-hoursBack);

        /* #7256: a table whose archive holds nothing at or after the cutoff is read as the hot table alone, each of the two on its own. A view opens every Parquet file of its archive (one per day) however short the window is. */
        var consumers = await ReadWindowSkippingEmptyArchivesAsync(WorkloadAndIoTables, "collection_time", cutoff, ReadAsync, cancellationToken);

        /* #7725: a database the server no longer lists keeps its row in both grids and is marked. */
        var dropped = await GetDroppedDatabasesAsync(serverId, windowStartUtc: cutoff);
        MarkDropped(consumers.ByTotal, dropped, row => row.DatabaseName, (row, flag) => row.MarkDropped(flag));
        MarkDropped(consumers.ByAvg, dropped, row => row.DatabaseName, (row, flag) => row.MarkDropped(flag));
        return consumers;

        async Task<(List<TopResourceConsumerRow> ByTotal, List<TopResourceConsumerRow> ByAvg)> ReadAsync(Func<string, string> relationFor)
        {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();


        command.CommandText = @"
WITH workload AS (
    SELECT
        database_name,
        SUM(delta_worker_time) / 1000.0 AS cpu_time_ms,
        SUM(delta_execution_count) AS execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_worker_time IS NOT NULL
    GROUP BY database_name
),
io AS (
    SELECT
        database_name,
        SUM(delta_read_bytes + delta_write_bytes) / 1048576.0 AS io_total_mb
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_read_bytes IS NOT NULL
    GROUP BY database_name
),
combined AS (
    SELECT
        COALESCE(w.database_name, i.database_name) AS database_name,
        COALESCE(w.cpu_time_ms, 0) AS cpu_time_ms,
        COALESCE(w.execution_count, 0) AS execution_count,
        COALESCE(i.io_total_mb, 0) AS io_total_mb
    FROM workload w
    FULL JOIN io i ON i.database_name = w.database_name
),
totals AS (
    SELECT
        NULLIF(SUM(cpu_time_ms), 0) AS total_cpu,
        NULLIF(SUM(io_total_mb), 0) AS total_io
    FROM combined
)
SELECT
    c.database_name,
    c.cpu_time_ms,
    c.execution_count,
    CAST(c.io_total_mb AS DECIMAL(19,2)),
    CAST(c.cpu_time_ms * 100.0 / t.total_cpu AS DECIMAL(5,2)),
    CAST(c.io_total_mb * 100.0 / t.total_io AS DECIMAL(5,2)),
    CASE WHEN c.execution_count > 0 THEN CAST(c.cpu_time_ms * 1.0 / c.execution_count AS DECIMAL(19,2)) END,
    CASE WHEN c.execution_count > 0 THEN CAST(c.io_total_mb * 1.0 / c.execution_count AS DECIMAL(19,4)) END
FROM combined c
CROSS JOIN totals t
ORDER BY lower(c.database_name), c.database_name";
        command.CommandText = SwapViews(command.CommandText, WorkloadAndIoTables, relationFor);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var totalCandidates = new List<TopResourceConsumerRow>();
        var avgCandidates = new List<TopResourceConsumerRow>();

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var dbName = reader.IsDBNull(0) ? "" : reader.GetString(0);
            var cpuTimeMs = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var executionCount = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var ioTotalMb = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3));

            /* #12805: an unattributed (NULL) database_name keeps its row in both grids, with a blank name. */
            totalCandidates.Add(new TopResourceConsumerRow
            {
                DatabaseName = dbName,
                CpuTimeMs = cpuTimeMs,
                ExecutionCount = executionCount,
                IoTotalMb = ioTotalMb,
                PctCpu = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                PctIo = reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5))
            });

            /* The ByAvg grid never filtered a NULL database_name, only a zero-execution one; avg_cpu_ms (col 6)
               is NULL exactly for those, so testing it here reproduces the old HAVING SUM(delta_execution_count) > 0. */
            if (!reader.IsDBNull(6))
            {
                avgCandidates.Add(new TopResourceConsumerRow
                {
                    DatabaseName = dbName,
                    /* #5644 W4: the average stays unrounded for the ranking; CpuTimeMs is only its whole-ms rounding. */
                    CpuTimeMs = (long)Math.Round(Convert.ToDecimal(reader.GetValue(6))),
                    AvgCpuMs = Convert.ToDecimal(reader.GetValue(6)),
                    ExecutionCount = executionCount,
                    IoTotalMb = ioTotalMb,
                    TotalCpuTimeMs = cpuTimeMs,
                    AvgIoMb = reader.IsDBNull(7) ? 0m : Convert.ToDecimal(reader.GetValue(7))
                });
            }
        }

        /* Both grids were "ORDER BY <metric> DESC LIMIT topN" in SQL; ranking moves here so the one row set
           can feed both orderings. OrderByDescending is a stable sort, so a tie now breaks by the shared
           statement's ORDER BY c.database_name — deterministic, where the old per-grid statements left a tie's
           order to whichever plan DuckDB picked (never a documented contract). */
        var byTotal = totalCandidates.OrderByDescending(r => r.CpuTimeMs).Take(topN).ToList();
        var byAvg = avgCandidates.OrderByDescending(r => r.AvgCpuMs).Take(topN).ToList();

        return (byTotal, byAvg);
        }
    }

    /// <summary>
    /// Gets wait stats grouped by cost category over the last 24 hours.
    /// </summary>
    public async Task<List<WaitCategorySummaryRow>> GetWaitCategorySummaryAsync(int serverId, int hoursBack = 24, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();

        var cutoff = DateTime.UtcNow.AddHours(-hoursBack);

        command.CommandText = @"
WITH categorized AS (
    SELECT
        CASE
            WHEN wait_type = 'SOS_SCHEDULER_YIELD' THEN 'CPU'
            WHEN wait_type IN ('CXPACKET', 'CXCONSUMER', 'CXSYNC_PORT', 'CXSYNC_CONSUMER', 'HTDELETE', 'HTBUILD', 'HTREPARTITION') THEN 'Parallelism'
            WHEN wait_type ILIKE 'PAGEIOLATCH%'
            OR   wait_type IN ('WRITELOG', 'IO_COMPLETION', 'ASYNC_IO_COMPLETION') THEN 'Storage'
            WHEN wait_type IN ('RESOURCE_SEMAPHORE', 'RESOURCE_SEMAPHORE_QUERY_COMPILE', 'CMEMTHREAD') THEN 'Memory'
            WHEN wait_type = 'ASYNC_NETWORK_IO' THEN 'Network'
            WHEN wait_type ILIKE 'LCK_M_%' THEN 'Locks'
            WHEN wait_type ILIKE 'LATCH_%'
            OR   wait_type ILIKE 'PAGELATCH_%' THEN 'Latches'
            ELSE 'Other'
        END AS category,
        rtrim(wait_type) AS wait_type,
        SUM(delta_wait_time_ms) AS wait_time_ms,
        SUM(delta_waiting_tasks) AS waiting_tasks
    FROM v_wait_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_wait_time_ms IS NOT NULL
    AND   delta_wait_time_ms > 0
    GROUP BY
        CASE
            WHEN wait_type = 'SOS_SCHEDULER_YIELD' THEN 'CPU'
            WHEN wait_type IN ('CXPACKET', 'CXCONSUMER', 'CXSYNC_PORT', 'CXSYNC_CONSUMER', 'HTDELETE', 'HTBUILD', 'HTREPARTITION') THEN 'Parallelism'
            WHEN wait_type ILIKE 'PAGEIOLATCH%'
            OR   wait_type IN ('WRITELOG', 'IO_COMPLETION', 'ASYNC_IO_COMPLETION') THEN 'Storage'
            WHEN wait_type IN ('RESOURCE_SEMAPHORE', 'RESOURCE_SEMAPHORE_QUERY_COMPILE', 'CMEMTHREAD') THEN 'Memory'
            WHEN wait_type = 'ASYNC_NETWORK_IO' THEN 'Network'
            WHEN wait_type ILIKE 'LCK_M_%' THEN 'Locks'
            WHEN wait_type ILIKE 'LATCH_%'
            OR   wait_type ILIKE 'PAGELATCH_%' THEN 'Latches'
            ELSE 'Other'
        END,
        rtrim(wait_type)
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY category ORDER BY wait_time_ms DESC) AS rn
    FROM categorized
),
by_category AS (
    SELECT
        category,
        SUM(wait_time_ms) AS total_wait_time_ms,
        SUM(waiting_tasks) AS total_waiting_tasks,
        MAX(CASE WHEN rn = 1 THEN wait_type END) AS top_wait_type,
        MAX(CASE WHEN rn = 1 THEN wait_time_ms END) AS top_wait_time_ms
    FROM ranked
    GROUP BY category
),
grand_total AS (
    SELECT NULLIF(SUM(total_wait_time_ms), 0) AS total
    FROM by_category
)
SELECT
    bc.category,
    bc.total_wait_time_ms,
    bc.total_waiting_tasks,
    CAST(bc.total_wait_time_ms * 100.0 / gt.total AS DECIMAL(5,1)),
    bc.top_wait_type,
    bc.top_wait_time_ms
FROM by_category bc
CROSS JOIN grand_total gt
ORDER BY bc.total_wait_time_ms DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<WaitCategorySummaryRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new WaitCategorySummaryRow
            {
                Category = reader.IsDBNull(0) ? "" : reader.GetString(0),
                TotalWaitTimeMs = reader.IsDBNull(1) ? 0 : ToInt64(reader.GetValue(1)),
                WaitingTasks = reader.IsDBNull(2) ? 0 : ToInt64(reader.GetValue(2)),
                PctOfTotal = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                TopWaitType = reader.IsDBNull(4) ? "" : reader.GetString(4),
                TopWaitTimeMs = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5))
            });
        }
        return items;
    }

    /// <summary>
    /// Gets top 20 most expensive queries by total CPU over the last 24 hours.
    /// </summary>
    public async Task<List<ExpensiveQueryRow>> GetExpensiveQueriesAsync(int serverId, int hoursBack = 24, int topN = 20, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddHours(-hoursBack);

        /* #7256: a window that starts after the newest archived row of query_stats reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", cutoff, ReadAsync, cancellationToken);

        async Task<List<ExpensiveQueryRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();


        command.CommandText = @"
SELECT
    database_name,
    SUM(delta_worker_time) / 1000.0 AS total_cpu_ms,
    CAST(SUM(delta_worker_time) / 1000.0 / NULLIF(SUM(delta_execution_count), 0) AS DECIMAL(19,2)) AS avg_cpu_ms,
    SUM(delta_logical_reads) AS total_reads,
    CAST(SUM(delta_logical_reads) * 1.0 / NULLIF(SUM(delta_execution_count), 0) AS DOUBLE) AS avg_reads,
    SUM(delta_execution_count) AS executions,
    LEFT(query_text, 200) AS query_preview,
    query_text AS full_query_text,
    SUM(SUM(delta_worker_time)) OVER () / 1000.0 AS window_cpu_ms,
    /* #13509: the read starts at the first good run of the collector: a run that found nothing stores no row. The first row stands in for a missing log. */
    COALESCE((SELECT MIN(l.collection_time)
              FROM v_collection_log AS l
              WHERE l.server_id = $1
              AND   l.collector_name = 'query_stats'
              AND   l.status = 'SUCCESS'
              AND   l.collection_time >= $2), MIN(MIN(collection_time)) OVER ()) AS read_from
FROM v_query_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   delta_worker_time IS NOT NULL
GROUP BY
    database_name,
    sql_handle,
    query_text
HAVING SUM(delta_worker_time) > 0
/* #13812: a WAITFOR shell takes no place, and its CPU stays in window_cpu_ms. */
QUALIFY query_text IS NULL OR " + PerformanceMonitor.Common.WaitForText.Before + "query_text" + PerformanceMonitor.Common.WaitForText.After + @"
ORDER BY SUM(delta_worker_time) DESC, database_name, sql_handle, query_text
LIMIT $3";
        command.CommandText = command.CommandText.Replace("v_query_stats", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });
        command.Parameters.Add(new DuckDBParameter { Value = topN });

        var items = new List<ExpensiveQueryRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ExpensiveQueryRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                TotalCpuMs = reader.IsDBNull(1) ? 0 : ToInt64(reader.GetValue(1)),
                AvgCpuMsPerExec = reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2)),
                TotalReads = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                AvgReadsPerExec = reader.IsDBNull(4) ? 0d : ToDouble(reader.GetValue(4)),
                Executions = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5)),
                QueryPreview = reader.IsDBNull(6) ? "" : reader.GetString(6),
                FullQueryText = reader.IsDBNull(7) ? "" : reader.GetString(7),
                WindowCpuMs = reader.IsDBNull(8) ? 0m : Convert.ToDecimal(reader.GetValue(8)),
                FirstCollectionUtc = reader.IsDBNull(9) ? null : reader.GetDateTime(9)
            });
        }
        return items;
        }
    }

    /// <summary>The scorer's per-measure keep count for the high-impact read: the top ten on each of its six measures.</summary>
    private const int HighImpactTopN = 10;

    /// <summary>How many of the window's newest hours the sample text is picked from (#10095), the same span Darling's lookup uses.</summary>
    internal const int SampleSpanHours = 24;

    /// <summary>Where the sample text span starts: <see cref="SampleSpanHours"/> hours before <paramref name="nowUtc"/>, never earlier than the cutoff.</summary>
    internal static DateTime SampleSpanStart(DateTime cutoffUtc, DateTime nowUtc)
    {
        var start = nowUtc.AddHours(-SampleSpanHours);
        return start > cutoffUtc ? start : cutoffUtc;
    }

    /// <summary>
    /// High-impact queries: 80/20 analysis across CPU/duration/reads/writes/memory/executions. Aggregates to query_hash level, keeps the hashes
    /// the scorer can keep (the top $3 on each of its six measures), looks up the sample text for those alone, and ships them to
    /// <see cref="HighImpactScorer"/> (#8117, same shape as Darling's HighImpactQueriesSql, #8084 and #6803). $1 server_id, $2 cutoff, $3 the
    /// scorer's per-measure keep count, $4 where the sample text span starts (<see cref="SampleSpanStart"/>). Names <c>v_query_stats</c>
    /// wherever it reads the window, so the archive relation swap finds every read.
    /// </summary>
    internal const string HighImpactQueriesSql = @"
WITH win AS MATERIALIZED
(
    -- #9058: the window's rows, read once and without the query text. The per-database totals and the grant lookup below
    -- both read from this set, so the statement scans the table (every Parquet file of it, when the window reaches the
    -- archive) twice, here and for the text of the kept hashes, instead of four times.
    SELECT query_hash, database_name, delta_execution_count, delta_worker_time, delta_elapsed_time,
           delta_logical_reads, delta_logical_writes, max_grant_kb, collection_time, creation_time
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000' -- #13865: a zero hash is no statement's identity
),
per_database AS
(
    -- One group per (hash, database): its CPU subtotal picks the hash's database (#7695).
    SELECT query_hash, database_name,
           SUM(delta_execution_count) AS executions,
           SUM(delta_worker_time) AS worker_time,
           SUM(delta_elapsed_time) AS elapsed_time,
           SUM(delta_logical_reads) AS logical_reads,
           SUM(delta_logical_writes) AS logical_writes
    FROM win
    WHERE delta_execution_count > 0
    GROUP BY query_hash, database_name
),
per_hash AS
(
    SELECT
        query_hash,
        -- #7695: the database that did the most CPU for the hash in the window, not the alphabetically first one. The
        -- name breaks a tie, case-insensitively and then exactly, so a tie picks the same database every read.
        (ARRAY_AGG(database_name ORDER BY worker_time DESC NULLS LAST, LOWER(database_name), database_name)
            FILTER (WHERE database_name IS NOT NULL))[1] AS database_name,
        SUM(executions) AS total_executions,
        SUM(worker_time) AS total_worker_time,
        SUM(elapsed_time) AS total_elapsed_time,
        SUM(logical_reads) AS total_reads,
        SUM(logical_writes) AS total_writes,
        COUNT(DISTINCT database_name) AS database_count
    FROM per_database
    GROUP BY query_hash
    HAVING SUM(executions) > 0
),
ranked AS
(
    -- The scorer keeps the top $3 hashes on each of its six measures and scores that union. Each rank breaks a tie the
    -- way the scorer's stable sort over this statement's final order does: more CPU first, then query_hash. A NULL
    -- measure ranks as 0. A NULL grant stays NULL in the row: the picked row carries none, which is not a grant of zero.
    SELECT h.*, g.max_grant_kb AS peak_grant_kb,
           -- #13749: the totals of every hash of the window, the denominators of the shares.
           CAST(SUM(h.total_worker_time) OVER () AS DOUBLE) / 1000.0 AS all_cpu_ms,
           CAST(SUM(h.total_elapsed_time) OVER () AS DOUBLE) / 1000.0 AS all_duration_ms,
           CAST(SUM(h.total_reads) OVER () AS DOUBLE) AS all_reads,
           CAST(SUM(h.total_writes) OVER () AS DOUBLE) AS all_writes,
           CAST(SUM(g.max_grant_kb) OVER () AS DOUBLE) / 1024.0 AS all_memory_mb,
           CAST(SUM(h.total_executions) OVER () AS DOUBLE) AS all_executions,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_worker_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS cpu_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_elapsed_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS duration_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_reads, 0) DESC, h.total_worker_time DESC, h.query_hash) AS reads_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_writes, 0) DESC, h.total_worker_time DESC, h.query_hash) AS writes_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(g.max_grant_kb, 0) DESC, h.total_worker_time DESC, h.query_hash) AS memory_rank,
           ROW_NUMBER() OVER (ORDER BY h.total_executions DESC, h.total_worker_time DESC, h.query_hash) AS executions_rank
    FROM per_hash AS h
    -- #7166: max_grant_kb is a per-plan high-water mark since that plan was cached, so MAX across a hash's plans is
    -- the largest grant any plan ever had (the max_dop trap, #3648). The reading is the hash's newest row's, the same
    -- choice max_dop makes: newest collection first, newest plan first within it. #9233: one grouped pass over win,
    -- where a per-hash LATERAL with ORDER BY ... LIMIT 1 sorted the whole window (the statement's costliest operator
    -- after the scan). arg_max over a struct ranks a NULL field ABOVE every value (#9195), so each key that sorted
    -- NULLS LAST maps to a value below every real one. The grant is the last key, so rows tied on the other three
    -- agree on the largest grant, not on whichever the sort met first. A missing grant is -1 in the pick, below every
    -- real grant, and the pick reads it back as NULL.
    LEFT JOIN
    (
        SELECT query_hash,
               NULLIF(arg_max(COALESCE(max_grant_kb, -1),
                              (collection_time,
                               COALESCE(creation_time, '-infinity'::TIMESTAMP),
                               COALESCE(delta_worker_time, -9223372036854775807),
                               COALESCE(max_grant_kb, -1))), -1) AS max_grant_kb
        FROM win
        WHERE delta_execution_count > 0
        GROUP BY query_hash
    ) AS g ON g.query_hash = h.query_hash
),
kept AS
(
    SELECT *
    FROM ranked
    WHERE cpu_rank <= $3 OR duration_rank <= $3 OR reads_rank <= $3
    OR    writes_rank <= $3 OR memory_rank <= $3 OR executions_rank <= $3
),
span_text AS
(
    -- The sample text for the kept hashes only (#6803), from each hash's busiest row in the window's newest 24 hours ($4 is
    -- where they start: the later of the cutoff and 24 hours before now), as Darling's lookup picks it (#10095). For a window of
    -- 24 hours or less that is the busiest row of the whole window. #9058: one pass for the whole set. The two per-hash lookups this replaces each scanned the window again. A NULL count ranks last. A tie
    -- on the count goes to the newest collection, then the newest plan creation, then the text itself, so the pick is
    -- the same on every read even for rows of one collection (several plans or databases). #9233: the pick is an
    -- arg_min over the key as a struct, not a ROW_NUMBER sort that carried the text of every row of the kept hashes.
    -- Each DESC key is negated and its NULL maps to the largest value, so a NULL still ranks last, and the text is the
    -- struct's last member, so a full tie still goes to the smallest text.
    SELECT qs2.query_hash,
           arg_min(qs2.query_text,
                   (COALESCE(-qs2.delta_execution_count, 9223372036854775807),
                    -epoch_us(qs2.collection_time),
                    COALESCE(-epoch_us(qs2.creation_time), 9223372036854775807),
                    qs2.query_text)) AS query_text
    FROM v_query_stats AS qs2
    JOIN kept AS kk ON kk.query_hash = qs2.query_hash
    WHERE qs2.server_id = $1
    AND   qs2.collection_time >= $4
    AND   qs2.query_text IS NOT NULL AND qs2.query_text != ''
    GROUP BY qs2.query_hash
),
earlier_text AS
(
    -- A kept hash with no row that has text in the span takes the newest row before the span that has one: newest collection
    -- first, then the newest plan creation, then the busiest count, then the text itself. NULL keys map to the largest value as above.
    SELECT qs2.query_hash,
           arg_min(qs2.query_text,
                   (-epoch_us(qs2.collection_time),
                    COALESCE(-epoch_us(qs2.creation_time), 9223372036854775807),
                    COALESCE(-qs2.delta_execution_count, 9223372036854775807),
                    qs2.query_text)) AS query_text
    FROM v_query_stats AS qs2
    JOIN kept AS kk ON kk.query_hash = qs2.query_hash
    WHERE qs2.server_id = $1
    AND   qs2.collection_time >= $2
    AND   qs2.collection_time < $4
    AND   qs2.query_text IS NOT NULL AND qs2.query_text != ''
    AND   NOT EXISTS (SELECT 1 FROM span_text AS s WHERE s.query_hash = qs2.query_hash)
    GROUP BY qs2.query_hash
)
SELECT
    k.query_hash,
    k.database_name,
    k.total_executions,
    k.total_worker_time / 1000.0 AS total_cpu_ms,
    k.total_elapsed_time / 1000.0 AS total_duration_ms,
    k.total_reads,
    k.total_writes,
    k.peak_grant_kb / 1024.0 AS peak_memory_mb,
    k.database_count,
    LEFT(COALESCE(t.query_text, e.query_text), 200) AS sample_query_text,
    COALESCE(t.query_text, e.query_text) AS full_query_text,
    k.all_cpu_ms,
    k.all_duration_ms,
    k.all_reads,
    k.all_writes,
    k.all_memory_mb,
    k.all_executions
FROM kept AS k
LEFT JOIN span_text AS t ON t.query_hash = k.query_hash
LEFT JOIN earlier_text AS e ON e.query_hash = k.query_hash
ORDER BY k.total_worker_time DESC, k.query_hash";

    /// <summary>
    /// Fetches high-impact queries — 80/20 analysis across CPU, duration, reads, writes, memory, executions.
    /// Aggregates to query_hash level from DuckDB, keeps the hashes the scorer can keep, then scores in C#.
    /// </summary>
    public async Task<List<HighImpactQueryRow>> GetHighImpactQueriesAsync(int serverId, int hoursBack = 24, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var cutoff = now.AddHours(-hoursBack);
        var spanStart = SampleSpanStart(cutoff, now);

        /* #7256: a window that starts after the newest archived row of query_stats reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        var impact = await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", cutoff, ReadAsync, cancellationToken);

        /* #7725: a row whose named database the server no longer lists is marked. */
        var dropped = await GetDroppedDatabasesAsync(serverId, windowStartUtc: cutoff);
        MarkDropped(impact, dropped, row => row.DatabaseName, (row, flag) => row.MarkDropped(flag));
        return impact;

        /* #13836: a WAITFOR takes no place on any measure. The statement ranks a few hashes more than the scorer keeps, and is asked for
           more only when a measure is left with too few. */
        async Task<List<HighImpactQueryRow>> ReadAsync(string relation)
        {
            var limit = TopFill.FirstCandidates(HighImpactTopN);
            for (var round = 1; ; round++)
            {
                var rows = await ReadCandidatesAsync(relation, limit);
                var (kept, fewest) = PerformanceMonitor.Common.HighImpactPlaces.Cut(rows, s_highImpactMeasures, IsHighImpactWaitFor, limit, HighImpactTopN);
                if (TopFill.NextCandidates(HighImpactTopN, round, limit, fewest, rows.Count) is int next)
                {
                    limit = next;
                    continue;
                }

                LeaveWaitForOutOfTotals(rows, kept);
                return HighImpactScorer.Score(kept, HighImpactTopN);
            }
        }

        async Task<List<HighImpactQueryRow>> ReadCandidatesAsync(string relation, int limit)
        {
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();

        command.CommandText = HighImpactQueriesSql.Replace("v_query_stats", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });
        command.Parameters.Add(new DuckDBParameter { Value = limit });
        command.Parameters.Add(new DuckDBParameter { Value = spanStart });

        var allRows = new List<HighImpactQueryRow>();
        HighImpactTotals? totals = null;
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            totals ??= new HighImpactTotals(Total(11), Total(12), Total(13), Total(14), Total(15), Total(16));
            allRows.Add(new HighImpactQueryRow
            {
                QueryHash = reader.IsDBNull(0) ? "" : reader.GetString(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TotalExecutions = reader.IsDBNull(2) ? 0 : ToInt64(reader.GetValue(2)),
                TotalCpuMs = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                TotalDurationMs = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                TotalReads = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5)),
                TotalWrites = reader.IsDBNull(6) ? 0 : ToInt64(reader.GetValue(6)),
                PeakMemoryMb = reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)),
                SampleQueryText = reader.IsDBNull(9) ? "" : reader.GetString(9),
                FullQueryText = reader.IsDBNull(10) ? "" : reader.GetString(10),
                DatabaseCount = reader.IsDBNull(8) ? 1 : Convert.ToInt32(reader.GetValue(8))
            });
            allRows[^1].SetWindowTotals(totals);
        }

        return allRows;

        decimal? Total(int ordinal) => reader.IsDBNull(ordinal) ? null : Convert.ToDecimal(reader.GetValue(ordinal));
        }
    }

    /* The orders of the statement's six ranks. The rows arrive with more CPU first, then by hash, which breaks each tie as the ranks do. */
    private static readonly Func<HighImpactQueryRow, decimal>[] s_highImpactMeasures =
    [
        r => r.TotalCpuMs, r => r.TotalDurationMs, r => r.TotalReads, r => r.TotalWrites, r => r.PeakMemoryMb ?? 0m, r => r.TotalExecutions
    ];

    private static bool IsHighImpactWaitFor(HighImpactQueryRow row) => PerformanceMonitor.Common.WaitForText.StartsWithWaitFor(row.FullQueryText);

    /// <summary>#13836: takes the WAITFOR hashes that were found out of the window totals the shares divide by.</summary>
    private static void LeaveWaitForOutOfTotals(List<HighImpactQueryRow> rows, List<HighImpactQueryRow> kept)
    {
        var waits = rows.FindAll(IsHighImpactWaitFor);
        if (waits.Count == 0 || kept.Count == 0 || kept[0].WindowTotals is not HighImpactTotals all) return;

        var totals = new HighImpactTotals(
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Cpu, waits.Sum(r => r.TotalCpuMs)),
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Duration, waits.Sum(r => r.TotalDurationMs)),
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Reads, waits.Sum(r => (decimal)r.TotalReads)),
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Writes, waits.Sum(r => (decimal)r.TotalWrites)),
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Memory, waits.Sum(r => r.PeakMemoryMb ?? 0m)),
            PerformanceMonitor.Common.HighImpactPlaces.Without(all.Executions, waits.Sum(r => (decimal)r.TotalExecutions)));
        kept.ForEach(r => r.SetWindowTotals(totals));
    }
}
