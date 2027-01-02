/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Execution history reads behind the drill-down windows: every per-snapshot row for one query, procedure or Query Store
/// query (across every plan), ported from Lite's <c>Get*HistoryAsync</c> to Postgres. <see cref="ItemTimelinePoint"/> (#1409)
/// is the overlay's smaller curve.
/// <para>Deviations from Lite: both window bounds are on naive-UTC <c>collection_time</c>. DMV wall-clock stamps
/// (creation, cached and last execution times) are server local and go through <see cref="FormatServerClock"/>. <c>collection_time</c> and Query Store
/// times (UTC) take <see cref="ViewerTimeHelper.ForDisplay"/>. <c>delta_*</c> is already per cycle. Numerics read through
/// <c>Convert.ToXxx(GetValue)</c> so bigint, integer and numeric all bind.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    // ══════════════════════════════ Query Stats history ══════════════════════════════

    /// <summary>
    /// Every collected query_stats snapshot for one (database, query_hash) over the window, with Lite's <c>GetQueryStatsHistoryAsync</c>
    /// columns from the base <c>query_stats</c> table (it already carries the per-cycle <c>delta_*</c> Lite's <c>v_query_stats</c> view computes).
    /// $1 server_id, $2 database_name, $3 query_hash, $4 window start, $5 window end (naive UTC).
    /// </summary>
    public const string QueryStatsHistorySql = """
        SELECT
            collection_time,
            delta_execution_count,
            delta_worker_time,
            delta_elapsed_time,
            delta_logical_reads,
            delta_logical_writes,
            delta_physical_reads,
            delta_rows,
            delta_spills,
            min_dop,
            max_dop,
            min_worker_time,
            max_worker_time,
            min_elapsed_time,
            max_elapsed_time,
            query_plan_hash,
            min_grant_kb,
            max_grant_kb,
            min_used_grant_kb,
            max_used_grant_kb,
            min_ideal_grant_kb,
            max_ideal_grant_kb,
            min_reserved_threads,
            max_reserved_threads,
            min_used_threads,
            max_used_threads,
            min_physical_reads,
            max_physical_reads,
            min_rows,
            max_rows,
            min_spills,
            max_spills,
            total_clr_time,
            creation_time,
            last_execution_time,
            execution_count,
            total_worker_time,
            total_elapsed_time,
            total_logical_reads,
            total_logical_writes,
            total_physical_reads,
            total_rows,
            total_spills,
            sql_handle,
            plan_handle,
            query_hash,
            sample_interval_seconds
        FROM query_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_hash = $3
        AND   collection_time > $4
        AND   collection_time <= $5
        ORDER BY collection_time
        """;

    /// <summary>The selected Top-Queries row's full per-collection history over [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], ordered by collection time (the drill-down window's grid + metric chart).</summary>
    public async Task<List<ViewerQueryStatsHistoryRow>> GetQueryStatsHistoryAsync(
        int serverId, string databaseName, string queryHash, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<ViewerQueryStatsHistoryRow>();

        await using var command = _dataSource.CreateCommand(QueryStatsHistorySql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddItemWindowParameters(command, serverId, databaseName, queryHash, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ViewerQueryStatsHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeltaExecutions = ReadLong(reader, 1),
                DeltaCpuUs = ReadLong(reader, 2),
                DeltaElapsedUs = ReadLong(reader, 3),
                DeltaLogicalReads = ReadLong(reader, 4),
                DeltaLogicalWrites = ReadLong(reader, 5),
                DeltaPhysicalReads = ReadLong(reader, 6),
                DeltaRows = ReadLong(reader, 7),
                DeltaSpills = ReadLong(reader, 8),
                MinDop = ReadInt(reader, 9),
                MaxDop = ReadInt(reader, 10),
                MinCpuUs = ReadLong(reader, 11),
                MaxCpuUs = ReadLong(reader, 12),
                MinElapsedUs = ReadLong(reader, 13),
                MaxElapsedUs = ReadLong(reader, 14),
                QueryPlanHash = reader.IsDBNull(15) ? "" : reader.GetString(15),
                MinGrantKb = ReadLong(reader, 16),
                MaxGrantKb = ReadLong(reader, 17),
                MinUsedGrantKb = ReadLong(reader, 18),
                MaxUsedGrantKb = ReadLong(reader, 19),
                MinIdealGrantKb = ReadLong(reader, 20),
                MaxIdealGrantKb = ReadLong(reader, 21),
                MinReservedThreads = ReadLong(reader, 22),
                MaxReservedThreads = ReadLong(reader, 23),
                MinUsedThreads = ReadLong(reader, 24),
                MaxUsedThreads = ReadLong(reader, 25),
                MinPhysicalReads = ReadLong(reader, 26),
                MaxPhysicalReads = ReadLong(reader, 27),
                MinRows = ReadLong(reader, 28),
                MaxRows = ReadLong(reader, 29),
                MinSpills = ReadLong(reader, 30),
                MaxSpills = ReadLong(reader, 31),
                TotalClrTimeUs = ReadLong(reader, 32),
                CreationTime = reader.IsDBNull(33) ? null : reader.GetDateTime(33),
                LastExecutionTime = reader.IsDBNull(34) ? null : reader.GetDateTime(34),
                TotalExecutions = ReadLong(reader, 35),
                TotalCpuUs = ReadLong(reader, 36),
                TotalElapsedUs = ReadLong(reader, 37),
                TotalLogicalReads = ReadLong(reader, 38),
                TotalLogicalWrites = ReadLong(reader, 39),
                TotalPhysicalReads = ReadLong(reader, 40),
                TotalRows = ReadLong(reader, 41),
                TotalSpills = ReadLong(reader, 42),
                SqlHandle = reader.IsDBNull(43) ? "" : reader.GetString(43),
                PlanHandle = reader.IsDBNull(44) ? "" : reader.GetString(44),
                QueryHash = reader.IsDBNull(45) ? "" : reader.GetString(45),
                SampleIntervalSeconds = reader.IsDBNull(46) ? null : ReadInt(reader, 46),
            });
        }

        return rows;
    }

    // ══════════════════════════════ Procedure stats history ══════════════════════════════

    /// <summary>
    /// Every collected procedure_stats snapshot for one (database, schema, object) over the window, with Lite's <c>GetProcedureStatsHistoryAsync</c>
    /// columns from the base <c>procedure_stats</c> table. The row's stored <c>sample_interval_seconds</c> (V128, #3540) is shown where it has one,
    /// as Lite does, and a NULL row derives it from the gap to the previous collection via <c>LAG(collection_time)</c>.
    /// $1 server_id, $2 database_name, $3 schema_name, $4 object_name, $5 window start, $6 window end (naive UTC).
    /// </summary>
    public const string ProcStatsHistorySql = """
        WITH history AS
        (
            SELECT
                collection_time,
                delta_execution_count,
                delta_worker_time,
                delta_elapsed_time,
                delta_logical_reads,
                delta_logical_writes,
                delta_physical_reads,
                min_worker_time,
                max_worker_time,
                min_elapsed_time,
                max_elapsed_time,
                total_spills,
                min_logical_reads,
                max_logical_reads,
                min_physical_reads,
                max_physical_reads,
                min_logical_writes,
                max_logical_writes,
                min_spills,
                max_spills,
                sql_handle,
                plan_handle,
                cached_time,
                last_execution_time,
                object_type,
                execution_count,
                total_worker_time,
                total_elapsed_time,
                total_logical_reads,
                total_physical_reads,
                total_logical_writes,
                delta_spills,
                COALESCE(sample_interval_seconds, CAST(extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS bigint)) AS sample_interval_seconds
            FROM procedure_stats
            WHERE server_id = $1
            AND   database_name = $2
            AND   schema_name = $3
            AND   object_name = $4
            /* A pre-V128 row takes its interval from the row before it, so the row stamped on $5 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($5, $6]. */
            AND   collection_time >= $5
            AND   collection_time <= $6
        )
        SELECT *
        FROM history
        WHERE collection_time > $5
        ORDER BY collection_time
        """;

    /// <summary>The selected Top-Procedures row's full per-collection history over [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], ordered by collection time.</summary>
    public async Task<List<ViewerProcedureStatsHistoryRow>> GetProcedureStatsHistoryAsync(
        int serverId, string databaseName, string schemaName, string objectName, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<ViewerProcedureStatsHistoryRow>();

        await using var command = _dataSource.CreateCommand(ProcStatsHistorySql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = schemaName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = objectName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ViewerProcedureStatsHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeltaExecutions = ReadLong(reader, 1),
                DeltaCpuUs = ReadLong(reader, 2),
                DeltaElapsedUs = ReadLong(reader, 3),
                DeltaLogicalReads = ReadLong(reader, 4),
                DeltaLogicalWrites = ReadLong(reader, 5),
                DeltaPhysicalReads = ReadLong(reader, 6),
                MinWorkerTimeUs = ReadLong(reader, 7),
                MaxWorkerTimeUs = ReadLong(reader, 8),
                MinElapsedTimeUs = ReadLong(reader, 9),
                MaxElapsedTimeUs = ReadLong(reader, 10),
                TotalSpills = ReadLong(reader, 11),
                MinLogicalReads = ReadLong(reader, 12),
                MaxLogicalReads = ReadLong(reader, 13),
                MinPhysicalReads = ReadLong(reader, 14),
                MaxPhysicalReads = ReadLong(reader, 15),
                MinLogicalWrites = ReadLong(reader, 16),
                MaxLogicalWrites = ReadLong(reader, 17),
                MinSpills = ReadLong(reader, 18),
                MaxSpills = ReadLong(reader, 19),
                SqlHandle = reader.IsDBNull(20) ? "" : reader.GetString(20),
                PlanHandle = reader.IsDBNull(21) ? "" : reader.GetString(21),
                CachedTime = reader.IsDBNull(22) ? null : reader.GetDateTime(22),
                LastExecutionTime = reader.IsDBNull(23) ? null : reader.GetDateTime(23),
                ObjectType = reader.IsDBNull(24) ? "" : reader.GetString(24),
                TotalExecutions = ReadLong(reader, 25),
                TotalCpuUs = ReadLong(reader, 26),
                TotalElapsedUs = ReadLong(reader, 27),
                TotalLogicalReads = ReadLong(reader, 28),
                TotalPhysicalReads = ReadLong(reader, 29),
                TotalLogicalWrites = ReadLong(reader, 30),
                DeltaSpills = ReadLong(reader, 31),
                SampleIntervalSeconds = reader.IsDBNull(32) ? null : ReadInt(reader, 32),
            });
        }

        return rows;
    }

    /// <summary>
    /// #5449: the <c>procedure_stats</c> SUCCESS runs in a window. The history chart plots 0 for a run that stored nothing for the
    /// procedure, since an idle cycle keeps no row. The log row is written after the run, so the 0 goes at log time minus
    /// <c>duration_ms</c> (<see cref="ViewerProcedureHistoryIdleRuns.IdleRunTimes"/>). $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string ProcStatsRunTimesSql = """
        SELECT collection_time, duration_ms
        FROM collect.collection_log
        WHERE server_id = $1
        AND   collector_name = 'procedure_stats'
        AND   status = 'SUCCESS'
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time
        """;

    /// <summary>
    /// #5449: the rows the per-procedure history CHART plots: <paramref name="history"/> plus a zero row at each collector run that stored
    /// nothing for this procedure between its first and last stored row (<see cref="ViewerProcedureHistoryIdleRuns"/>). An older store kept
    /// a zero row for a quiet minute, so without these the chart draws a line across it. The grid lists the stored rows.
    /// </summary>
    public async Task<List<ViewerProcedureStatsHistoryRow>> GetProcedureStatsHistoryChartRowsAsync(
        int serverId, IReadOnlyList<ViewerProcedureStatsHistoryRow> history, CancellationToken cancellationToken = default)
    {
        if (history.Count == 0)
        {
            return new List<ViewerProcedureStatsHistoryRow>();
        }

        var ordered = history.OrderBy(r => r.CollectionTime).ToList();
        var runs = new List<ViewerProcedureHistoryIdleRuns.Run>();
        await using var command = _dataSource.CreateCommand(ProcStatsRunTimesSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(ordered[0].CollectionTime, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(ordered[^1].CollectionTime, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add(new ViewerProcedureHistoryIdleRuns.Run(reader.GetDateTime(0), reader.IsDBNull(1) ? 0 : reader.GetInt32(1)));
        }

        var idle = ViewerProcedureHistoryIdleRuns.IdleRunTimes(ordered.Select(r => r.CollectionTime).ToList(), runs);
        return ViewerProcedureHistoryIdleRuns.ChartRows(ordered, idle);
    }

    // ══════════════════════════════ Query Store history ══════════════════════════════

    /// <summary>
    /// Every query_store_stats snapshot of the intervals one (database, query_id) started in the window, not plan-filtered, so plan switches
    /// draw as separate series. $1 server_id, $2 database_name, $3 query_id, $4/$5 window (naive UTC). Mirrors Lite.
    /// <para>The window is the grid's (<see cref="QueryStoreTopSql"/>), by interval start in [$4, $5), so the total is the grid's (#13341). A row
    /// without a start time is placed by its collection time. The <c>collection_time</c> bounds only exclude chunks.</para>
    /// <para>Not deduped per interval (#1841, tier 2): a restatement shows as rows with growing execution_count, told apart by
    /// first_execution_time. A total must take <see cref="ViewerQueryStoreHistoryRow.TotalExecutions"/>, the latest snapshot
    /// of each interval, never a sum of execution_count (#5306). runtime_stats_interval_id and replica_role, not shown in the grid,
    /// are the rest of that identity.</para>
    /// </summary>
    public const string QueryStoreHistorySql = QueryStoreHistoryColumns + "\n" + $$"""
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $4
        AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $5
        AND   collection_time >= $4 - {{QueryStoreClockAhead.CollectionFloorSql}}
        AND   collection_time <= $5 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
        ORDER BY collection_time
        """;

    /// <summary>
    /// <see cref="QueryStoreHistorySql"/> over <c>query_store_interval_wide</c> (#12998): the same columns and order, one row per interval,
    /// its newest snapshot. $4 is the gate's <c>ReadStart</c>. The window is the grid's, by interval start in [$4, $5), so a query the grid
    /// lists from the table has its rows here. The <c>first_execution_time</c> bounds let the per-query index and partition pruning serve it.
    /// </summary>
    public static readonly string QueryStoreHistoryTableSql = QueryStoreHistoryColumns + "\n" + $"""
        FROM query_store_interval_wide
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   COALESCE(interval_start_time_utc, collection_time) >= $4
        AND   COALESCE(interval_start_time_utc, collection_time) < $5
        AND   first_execution_time >= $4 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
        AND   first_execution_time <= $5 + {QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}
        ORDER BY collection_time
        """;

    private const string QueryStoreHistoryColumns = $$"""
        SELECT
            collection_time,
            execution_count,
            CAST(avg_duration_us AS double precision) / 1000.0 AS avg_duration_ms,
            CAST(avg_cpu_time_us AS double precision) / 1000.0 AS avg_cpu_time_ms,
            CAST(avg_logical_io_reads AS double precision) AS avg_logical_reads,
            CAST(avg_logical_io_writes AS double precision) AS avg_logical_writes,
            CAST(avg_physical_io_reads AS double precision) AS avg_physical_reads,
            CAST(avg_rowcount AS double precision) AS avg_rowcount,
            last_execution_time,
            min_dop,
            max_dop,
            execution_type_desc,
            first_execution_time,
            module_name,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(avg_num_physical_io_reads AS double precision){{QueryStoreVersionFigures.End}} AS avg_num_physical_reads,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(min_num_physical_io_reads AS double precision){{QueryStoreVersionFigures.End}} AS min_num_physical_reads,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(max_num_physical_io_reads AS double precision){{QueryStoreVersionFigures.End}} AS max_num_physical_reads,
            CAST(avg_clr_time_us AS double precision) / 1000.0 AS avg_clr_time_ms,
            CAST(min_clr_time_us AS double precision) / 1000.0 AS min_clr_time_ms,
            CAST(max_clr_time_us AS double precision) / 1000.0 AS max_clr_time_ms,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(avg_log_bytes_used AS double precision) / 1048576.0{{QueryStoreVersionFigures.End}} AS avg_log_mb,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(min_log_bytes_used AS double precision) / 1048576.0{{QueryStoreVersionFigures.End}} AS min_log_mb,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(max_log_bytes_used AS double precision) / 1048576.0{{QueryStoreVersionFigures.End}} AS max_log_mb,
            plan_id,
            CAST(min_duration_us AS double precision) / 1000.0 AS min_duration_ms,
            CAST(max_duration_us AS double precision) / 1000.0 AS max_duration_ms,
            CAST(min_cpu_time_us AS double precision) / 1000.0 AS min_cpu_time_ms,
            CAST(max_cpu_time_us AS double precision) / 1000.0 AS max_cpu_time_ms,
            CAST(min_logical_io_reads AS double precision) AS min_logical_reads,
            CAST(max_logical_io_reads AS double precision) AS max_logical_reads,
            CAST(min_logical_io_writes AS double precision) AS min_logical_writes,
            CAST(max_logical_io_writes AS double precision) AS max_logical_writes,
            CAST(min_physical_io_reads AS double precision) AS min_physical_reads,
            CAST(max_physical_io_reads AS double precision) AS max_physical_reads,
            CAST(min_rowcount AS double precision) AS min_rowcount,
            CAST(max_rowcount AS double precision) AS max_rowcount,
            CAST(avg_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS avg_memory_mb,
            CAST(min_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS min_memory_mb,
            CAST(max_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS max_memory_mb,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(avg_tempdb_space_used AS double precision) * 8.0 / 1024.0{{QueryStoreVersionFigures.End}} AS avg_tempdb_mb,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(min_tempdb_space_used AS double precision) * 8.0 / 1024.0{{QueryStoreVersionFigures.End}} AS min_tempdb_mb,
            {{QueryStoreVersionFigures.NullOn2016}}CAST(max_tempdb_space_used AS double precision) * 8.0 / 1024.0{{QueryStoreVersionFigures.End}} AS max_tempdb_mb,
            plan_type,
            is_forced_plan,
            force_failure_count,
            last_force_failure_reason,
            plan_forcing_type,
            compatibility_level,
            query_hash,
            query_plan_hash,
            runtime_stats_interval_id,
            replica_role
        """;

    /// <summary>The history for a caller that does not show where raw starts.</summary>
    public Task<List<ViewerQueryStoreHistoryRow>> GetQueryStoreHistoryAsync(
        int serverId, string databaseName, long queryId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
        => GetQueryStoreHistoryAsync(serverId, databaseName, queryId, startUtc, endUtc, rawStartsAt: null, cancellationToken);

    /// <summary>
    /// The selected Query Store row's history for its query_id (every plan) over the window, ordered by collection time. Two tiers can
    /// answer (#12998): raw, every snapshot, whenever it holds the window's start, and the interval table, one row per interval, when raw
    /// no longer does and the grid's gate proves the table. A start younger than raw's retention goes to raw with no gate read.
    /// <paramref name="rawStartsAt"/> gets raw's start when raw answers a window it holds only part of (#13010).
    /// </summary>
    public async Task<List<ViewerQueryStoreHistoryRow>> GetQueryStoreHistoryAsync(
        int serverId, string databaseName, long queryId, DateTime startUtc, DateTime endUtc,
        Action<DateTime>? rawStartsAt, CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        if (QueryStoreIntervalWide.StartIsOlderThanRaw(startUtc)
            && (_cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken)) is int version
            && version >= QueryStoreIntervalWideMinSchemaVersion
            && await TryGetQueryStoreHistoryFromTableAsync(serverId, databaseName, queryId, startUtc, endUtc, cancellationToken) is { } tableRows)
        {
            return tableRows;
        }

        if (rawStartsAt is not null && await QueryStoreRawStartInsideAsync(serverId, startUtc, endUtc, cancellationToken) is { } rawStart)
        {
            rawStartsAt(rawStart);
        }

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #10959: the grid's step for a server whose clock runs ahead, so the collection_time floor keeps the rows the grid keeps. When the
           probe fails, the read goes on with the usual floor: only such a server has rows below it. */
        const string beforeClockProbe = "before_clock_probe";
        await transaction.SaveAsync(beforeClockProbe, cancellationToken);
        try
        {
            await QueryStoreClockAhead.ApplyAsync(connection, transaction, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        }
        catch (PostgresException ex)
        {
            ViewerLogger.Warn("QueryStore", $"The clock probe of the Query Store history failed: {ex.Message}");
            await transaction.RollbackAsync(beforeClockProbe, cancellationToken);
        }

        await using var command = new NpgsqlCommand(QueryStoreHistorySql, connection, transaction);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        return await ReadQueryStoreHistoryAsync(command, serverId, databaseName, queryId, startUtc, endUtc, cancellationToken);
    }

    /// <summary>
    /// Whether raw reaches back to a history window's start for one server. $1 server_id, $2 the start (naive UTC). A store without raw
    /// chunks has no other sign of what its purge deleted (#12998).
    /// </summary>
    private const string RawReachesStartSql =
        "SELECT EXISTS (SELECT 1 FROM query_store_stats WHERE server_id = $1 AND collection_time <= $2)";

    /// <summary>
    /// The interval-table tier: gate and read in one read-only REPEATABLE READ transaction, as the grid's. Null when raw holds the window's
    /// start, when the table is not proven, or on any fault except cancellation, and raw answers then. A fault over a window raw holds none of
    /// is thrown (#13010).
    /// </summary>
    private async Task<List<ViewerQueryStoreHistoryRow>?> TryGetQueryStoreHistoryFromTableAsync(
        int serverId, string databaseName, long queryId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        var elapsed = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
            await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var probe = new NpgsqlCommand(RawReachesStartSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
            {
                probe.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                probe.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
                if (await probe.ExecuteScalarAsync(cancellationToken) is true)
                {
                    return null;
                }
            }

            /* No window is long enough by length alone: raw lists every snapshot, so the table serves only what raw dropped. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, minWindow: TimeSpan.MaxValue,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
                    LogTableReadFallback("Query Store history", elapsed, "the source decision failed", null);
                }

                return null;
            }

            await using var command = new NpgsqlCommand(QueryStoreHistoryTableSql, connection, transaction);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            return await ReadQueryStoreHistoryAsync(command, serverId, databaseName, queryId, plan.ReadStart, endUtc, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, _dataSource, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            LogTableReadFallback("Query Store history", elapsed, "the interval-table read failed", ex);
            return null;
        }
    }

    private static async Task<List<ViewerQueryStoreHistoryRow>> ReadQueryStoreHistoryAsync(
        NpgsqlCommand command, int serverId, string databaseName, long queryId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerQueryStoreHistoryRow>();
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ViewerQueryStoreHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                ExecutionCount = ReadLong(reader, 1),
                AvgDurationMs = ReadDouble(reader, 2),
                AvgCpuTimeMs = ReadDouble(reader, 3),
                AvgLogicalReads = ReadDouble(reader, 4),
                AvgLogicalWrites = ReadDouble(reader, 5),
                AvgPhysicalReads = ReadDouble(reader, 6),
                AvgRowcount = ReadDouble(reader, 7),
                LastExecutionTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                MinDop = ReadLong(reader, 9),
                MaxDop = ReadLong(reader, 10),
                ExecutionTypeDesc = reader.IsDBNull(11) ? "" : reader.GetString(11),
                FirstExecutionTime = reader.IsDBNull(12) ? null : reader.GetDateTime(12),
                ModuleName = reader.IsDBNull(13) ? "" : reader.GetString(13),
                AvgNumPhysicalReads = ReadNullableDouble(reader, 14),
                MinNumPhysicalReads = ReadNullableDouble(reader, 15),
                MaxNumPhysicalReads = ReadNullableDouble(reader, 16),
                AvgClrTimeMs = ReadDouble(reader, 17),
                MinClrTimeMs = ReadDouble(reader, 18),
                MaxClrTimeMs = ReadDouble(reader, 19),
                AvgLogMb = ReadNullableDouble(reader, 20),
                MinLogMb = ReadNullableDouble(reader, 21),
                MaxLogMb = ReadNullableDouble(reader, 22),
                PlanId = ReadLong(reader, 23),
                MinDurationMs = ReadDouble(reader, 24),
                MaxDurationMs = ReadDouble(reader, 25),
                MinCpuTimeMs = ReadDouble(reader, 26),
                MaxCpuTimeMs = ReadDouble(reader, 27),
                MinLogicalReads = ReadDouble(reader, 28),
                MaxLogicalReads = ReadDouble(reader, 29),
                MinLogicalWrites = ReadDouble(reader, 30),
                MaxLogicalWrites = ReadDouble(reader, 31),
                MinPhysicalReads = ReadDouble(reader, 32),
                MaxPhysicalReads = ReadDouble(reader, 33),
                MinRowcount = ReadDouble(reader, 34),
                MaxRowcount = ReadDouble(reader, 35),
                AvgMemoryMb = ReadDouble(reader, 36),
                MinMemoryMb = ReadDouble(reader, 37),
                MaxMemoryMb = ReadDouble(reader, 38),
                AvgTempdbMb = ReadNullableDouble(reader, 39),
                MinTempdbMb = ReadNullableDouble(reader, 40),
                MaxTempdbMb = ReadNullableDouble(reader, 41),
                PlanType = reader.IsDBNull(42) ? "" : reader.GetString(42),
                IsForcedPlan = !reader.IsDBNull(43) && reader.GetBoolean(43),
                ForceFailureCount = ReadLong(reader, 44),
                LastForceFailureReason = reader.IsDBNull(45) ? "" : reader.GetString(45),
                PlanForcingType = reader.IsDBNull(46) ? "" : reader.GetString(46),
                CompatibilityLevel = ReadInt(reader, 47),
                QueryHash = reader.IsDBNull(48) ? "" : reader.GetString(48),
                QueryPlanHash = reader.IsDBNull(49) ? "" : reader.GetString(49),
                RuntimeStatsIntervalId = reader.IsDBNull(50) ? null : ReadLong(reader, 50),
                ReplicaRole = reader.IsDBNull(51) ? null : reader.GetString(51),
            });
        }

        return rows;
    }

    // ── Type-tolerant column readers (the history reads pull raw bigint / integer / numeric columns) ──

    private static long ReadLong(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? 0L : Convert.ToInt64(reader.GetValue(ordinal));

    private static int ReadInt(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? 0 : Convert.ToInt32(reader.GetValue(ordinal));

    private static double? ReadNullableDouble(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : ReadDouble(reader, ordinal);

    private static double ReadDouble(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? 0.0 : Convert.ToDouble(reader.GetValue(ordinal));
}
