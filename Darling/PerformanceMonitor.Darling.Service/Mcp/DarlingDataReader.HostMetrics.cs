/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12489: CPU, waits, memory, file I/O, tempdb and perfmon reads. */
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── CPU ─────────────────────────── */

    /// <summary>
    /// Raw per-sample CPU (the viewer's <c>CpuUtilizationSql</c>) in naive UTC: <c>sample_time_utc</c> where present (V134, #3653),
    /// else <c>sample_time</c> de-skewed by the batch UTC offset (#1262), which can place a DST-straddling pre-V134 batch an hour
    /// wrong. Reads the base table because the de-skew needs both columns. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string CpuUtilizationSql = """
        SELECT
            COALESCE(
                sample_time_utc,
                sample_time
                    - INTERVAL '15 minutes'
                      * ROUND(EXTRACT(EPOCH FROM (
                            MAX(sample_time) OVER (PARTITION BY server_id, collection_time) - collection_time
                        )) / 900.0)::double precision) AS sample_time,
            sqlserver_cpu_utilization,
            other_process_cpu_utilization
        FROM cpu_utilization_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY sample_time
        """;

    public static async Task<List<CpuSample>> GetCpuUtilizationAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var samples = new List<CpuSample>();
        await using var command = postgres.CreateCommand(CpuUtilizationSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new CpuSample(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2)));
        }

        return samples;
    }

    /// <summary>
    /// CPU bucketed (#3960): <see cref="CpuUtilizationSql"/>'s samples averaged per <c>$4</c> minutes, with the busiest sample's CPU
    /// and the sample count. A NULL SQL reading counts as 0. A NULL other-process reading (#7682: SQL Server on Linux before 2025
    /// CU1) is not 0: the other, total, idle and peak-total figures skip it, so a bucket with none returns NULL for all four. Each
    /// point is stamped at its bucket start, the first clamped to the window start (#11218). $1 server_id, $2/$3 window, $4 bucket minutes.
    /// </summary>
    public const string CpuUtilizationBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', sample_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(sqlserver_cpu_utilization, 0)) AS sql_server_cpu,
            AVG(other_process_cpu_utilization) AS other_process_cpu,
            AVG(COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization) AS total_cpu,
            AVG(CASE WHEN other_process_cpu_utilization IS NOT NULL
                     THEN GREATEST(0, 100 - (COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization)) END) AS idle_cpu,
            MAX(COALESCE(sqlserver_cpu_utilization, 0)) AS peak_sql_server_cpu,
            MAX(COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization) AS peak_total_cpu,
            COUNT(*) AS samples
        FROM (
        {CpuUtilizationSql}
        ) AS samples
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="CpuUtilizationBucketedSql"/>.</summary>
    public static async Task<List<CpuBucketPoint>> GetCpuBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<CpuBucketPoint>();
        await using var command = postgres.CreateCommand(CpuUtilizationBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CpuBucketPoint(
                reader.GetDateTime(0),
                Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4)),
                Convert.ToInt32(reader.GetValue(5)),
                reader.IsDBNull(6) ? null : Convert.ToInt32(reader.GetValue(6)),
                reader.GetInt64(7)));
        }

        return items;
    }

    public sealed record CpuWindowAggregate(int SampleCount, DateTime? FirstSample, DateTime? LastSample, double? AvgSqlCpuPercent);

    /// <summary>
    /// The attributed-CPU denominator's pieces (#2320): sample count, coverage bounds and average SQL CPU%. Windowed on
    /// collection_time like the top-queries rankings so numerator and denominator share collection gaps. $1 server_id, $2/$3 window.
    /// </summary>
    public const string CpuWindowAggregateSql = """
        SELECT
            COUNT(*),
            MIN(collection_time),
            MAX(collection_time),
            AVG(sqlserver_cpu_utilization)::double precision
        FROM cpu_utilization_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        """;

    public static async Task<CpuWindowAggregate> GetCpuWindowAggregateAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CpuWindowAggregateSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CpuWindowAggregate(0, null, null, null);
        }

        return new CpuWindowAggregate(
            reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetDouble(3));
    }

    /* ─────────────────────────── wait stats ─────────────────────────── */

    /// <summary>
    /// Aggregated wait stats over the window (Lite's <c>GetWaitStatsAsync</c>): summed deltas per wait_type, heaviest first. The SUMs
    /// CAST to bigint because Postgres <c>SUM(bigint)</c> is numeric. $1 server_id, $2/$3 window, $4 row cap (a parameter so a caller
    /// can ask for every type, #3541). The tool passes <c>limit + 1</c> and reads the extra row as truncation.
    /// <para>Four wait names were stored with the trailing space <c>sys.dm_os_wait_stats</c> reports (#4884), so an upgraded store holds
    /// both spellings. The inner query aggregates per spelling to keep partial aggregation, the outer merges on <c>rtrim(wait_type)</c>.</para>
    /// </summary>
    public const string WaitStatsSql = """
        SELECT
            rtrim(wait_type) AS wait_type,
            CAST(SUM(waiting_tasks) AS bigint) AS total_waiting_tasks,
            CAST(SUM(wait_time_ms) AS bigint) AS total_wait_time_ms,
            CAST(SUM(signal_wait_time_ms) AS bigint) AS total_signal_wait_time_ms
        FROM
        (
            SELECT
                wait_type,
                SUM(delta_waiting_tasks) AS waiting_tasks,
                SUM(delta_wait_time_ms) AS wait_time_ms,
                SUM(delta_signal_wait_time_ms) AS signal_wait_time_ms
            FROM v_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY wait_type
        ) AS per_spelling
        GROUP BY rtrim(wait_type)
        ORDER BY SUM(wait_time_ms) DESC
        LIMIT $4
        """;

    /// <summary>The <paramref name="cap"/> heaviest wait types over the window. Callers detecting truncation
    /// pass <c>limit + 1</c> and read the extra row as the signal.</summary>
    public static async Task<List<WaitStatRow>> GetWaitStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default)
    {
        var rows = new List<WaitStatRow>();
        await using var command = postgres.CreateCommand(WaitStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, cap);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WaitStatRow(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3)));
        }

        return rows;
    }

    /// <summary>
    /// The distinct wait types over the window, heaviest first, for the get_wait_trend "not_collected" hint. Merges spellings on
    /// <c>rtrim(wait_type)</c> like <see cref="WaitStatsSql"/>. $1 server_id, $2/$3 window.
    /// </summary>
    public const string DistinctWaitTypesSql = """
        SELECT rtrim(wait_type) AS wait_type
        FROM
        (
            SELECT
                wait_type,
                SUM(delta_wait_time_ms) AS total_delta
            FROM v_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY wait_type
        ) AS per_spelling
        GROUP BY rtrim(wait_type)
        ORDER BY SUM(total_delta) DESC
        """;

    public static async Task<List<string>> GetDistinctWaitTypesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<string>();
        await using var command = postgres.CreateCommand(DistinctWaitTypesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        return items;
    }

    /// <summary>
    /// Whether this server has ever recorded a wait sample, ignoring any window, so an empty get_wait_types can tell a quiet
    /// window from a server with nothing stored. Reads <c>v_wait_stats</c> like <see cref="DistinctWaitTypesSql"/>.
    /// </summary>
    public const string HasAnyWaitStatSql = """
        SELECT 1
        FROM v_wait_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyWaitStatSql"/>.</summary>
    public static async Task<bool> HasAnyWaitStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyWaitStatSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// One wait type's per-second trend (Lite's <c>GetWaitStatsTrendAsync</c>): a collection's delta over the seconds it accrued.
    /// $1 server_id, $2 wait_type, $3/$4 window (naive UTC).
    /// <para>The interval is <c>sample_interval_seconds</c> since V127 (#3540), 0 when no delta was knowable, which <c>NULLIF</c> maps to
    /// NULL and the reader drops. A NULL interval is a pre-V127 row and uses the LAG over collection_time (NULL for the first row).</para>
    /// </summary>
    public const string WaitTrendSql = $"""
        WITH {WaitRawCte}
        SELECT
            collection_time,
            CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS wait_time_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS signal_wait_time_ms_per_second
        FROM raw
        WHERE collection_time > $3
        ORDER BY collection_time
        """;

    /// <summary>The wait trend's per-row read (#3960), shared by the per-collection and bucketed statements.
    /// <para>The name matches both spellings: <c>$2</c> and <c>$2 || ' '</c> (#4884, the trailing space stored before the
    /// collector trimmed it). One wait per call, so the <c>LAG</c> needs no partition and runs across the spelling change.</para></summary>
    private const string WaitRawCte = """
        raw AS
        (
            SELECT
                collection_time,
                delta_wait_time_ms,
                delta_signal_wait_time_ms,
                CASE WHEN sample_interval_seconds IS NULL
                     THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
                     ELSE NULLIF(sample_interval_seconds, 0)
                END AS interval_seconds
            FROM v_wait_stats
            WHERE server_id = $1
            AND   wait_type IN ($2, $2 || ' ')
            /* A pre-V127 row takes its interval from the row before it, so the row stamped on $3 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($3, $4]. */
            AND   collection_time >= $3
            AND   collection_time <= $4
        )
        """;

    /// <summary>
    /// The wait trend bucketed (#3960): <see cref="WaitTrendSql"/>'s rows in buckets of <c>$5</c> minutes. Collections with an unknowable
    /// rate are NULL (no-ELSE CASE) and a bucket with none is left out. The rate is time-weighted, the peak the busiest collection.
    /// $1 server_id, $2 wait_type, $3/$4 window (naive UTC), $5 bucket minutes.
    /// </summary>
    public const string WaitTrendBucketedSql = $"""
        WITH {WaitRawCte},
        rated AS
        (
            SELECT
                collection_time,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) END AS rated_wait_ms,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) END AS rated_signal_ms,
                CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS wait_time_ms_per_second
            FROM raw
            WHERE collection_time > $3
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            SUM(rated_wait_ms) / SUM(rated_seconds) AS wait_time_ms_per_second,
            SUM(rated_signal_ms) / SUM(rated_seconds) AS signal_wait_time_ms_per_second,
            MAX(wait_time_ms_per_second) AS peak_wait_time_ms_per_second
        FROM rated
        GROUP BY 1
        HAVING COUNT(rated_seconds) > 0
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="WaitTrendBucketedSql"/>: only buckets holding a rated collection come back.</summary>
    public static async Task<List<WaitBucketPoint>> GetWaitBucketsAsync(
        NpgsqlDataSource postgres, int serverId, string waitType, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var items = new List<WaitBucketPoint>();
        await using var command = postgres.CreateCommand(WaitTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddText(command, waitType);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new WaitBucketPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3))));
        }

        return items;
    }

    public static async Task<List<WaitTrendPoint>> GetWaitTrendAsync(
        NpgsqlDataSource postgres, int serverId, string waitType, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<WaitTrendPoint>();
        await using var command = postgres.CreateCommand(WaitTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddText(command, waitType);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is an unknowable interval (#3540) — the row is dropped rather than read as 0. Both
               rates share one interval, so they are NULL together; the first is the test. */
            if (reader.IsDBNull(1))
            {
                continue;
            }

            items.Add(new WaitTrendPoint(
                reader.GetDateTime(0),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
        }

        return items;
    }

    /* ─────────────────────────── memory ─────────────────────────── */

    /// <summary>
    /// The latest memory_stats snapshot — the viewer's <c>LatestMemoryStatsSql</c>. The eight MB metrics
    /// are <c>numeric(18,2)</c> and CAST to double precision for the typed reader. $1 server_id.
    /// </summary>
    public const string LatestMemoryStatsSql = """
        SELECT
            collection_time,
            CAST(total_physical_memory_mb AS double precision),
            CAST(available_physical_memory_mb AS double precision),
            CAST(total_page_file_mb AS double precision),
            CAST(available_page_file_mb AS double precision),
            system_memory_state,
            sql_memory_model,
            CAST(target_server_memory_mb AS double precision),
            CAST(total_server_memory_mb AS double precision),
            CAST(buffer_pool_mb AS double precision),
            CAST(plan_cache_mb AS double precision)
        FROM v_memory_stats
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    public static async Task<MemoryStatsRow?> GetLatestMemoryStatsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestMemoryStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new MemoryStatsRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
            reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
            reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
            reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
            reader.IsDBNull(5) ? "" : reader.GetString(5),
            reader.IsDBNull(6) ? "" : reader.GetString(6),
            reader.IsDBNull(7) ? 0 : reader.GetDouble(7),
            reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
            reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
            reader.IsDBNull(10) ? 0 : reader.GetDouble(10));
    }

    /// <summary>
    /// The latest memory-clerk breakdown (Lite's <c>GetLatestMemoryClerksAsync</c>): every clerk at the newest collection, heaviest
    /// first. <c>collection_time</c> rides on every row (#3541) so the stamp comes from the same statement. $1 server_id.
    /// </summary>
    public const string LatestMemoryClerksSql = """
        SELECT clerk_type, CAST(memory_mb AS double precision), collection_time
        FROM v_memory_clerks
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_memory_clerks WHERE server_id = $1)
        ORDER BY memory_mb DESC
        """;

    public static async Task<LatestSnapshot<MemoryClerkRow>> GetLatestMemoryClerksAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<MemoryClerkRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(LatestMemoryClerksSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new MemoryClerkRow(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1)));
            capturedAt ??= reader.GetDateTime(2);
        }

        return new LatestSnapshot<MemoryClerkRow>(capturedAt, rows);
    }

    /* ─────────────────────────── file I/O ─────────────────────────── */

    /// <summary>
    /// The latest file-I/O snapshot per database file (Lite's <c>GetLatestFileIoStatsAsync</c>), by total stall descending. size_mb is
    /// NULL for an Azure SQL Database Hyperscale log file. $1 server_id, $2 the chosen databases (#5244: one text[], NULL for all,
    /// the anchor subquery is not filtered). <c>collection_time</c> trails, published as <c>captured_at</c>.
    /// </summary>
    public const string LatestFileIoStatsSql = """
        SELECT
            database_name,
            file_name,
            file_type,
            physical_name,
            CAST(size_mb AS double precision),
            delta_reads,
            delta_writes,
            delta_read_bytes,
            delta_write_bytes,
            delta_stall_read_ms,
            delta_stall_write_ms,
            sample_interval_seconds,
            collection_time
        FROM v_file_io_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_file_io_stats WHERE server_id = $1)
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        ORDER BY (delta_stall_read_ms + delta_stall_write_ms) DESC, database_name, file_name
        """;

    /// <summary><see cref="LatestFileIoStatsSql"/> for the snapshot taken at $3 (#13582), a literal so the store reads its chunk only.</summary>
    public const string FileIoStatsAtSql = """
        SELECT
            database_name,
            file_name,
            file_type,
            physical_name,
            CAST(size_mb AS double precision),
            delta_reads,
            delta_writes,
            delta_read_bytes,
            delta_write_bytes,
            delta_stall_read_ms,
            delta_stall_write_ms,
            sample_interval_seconds,
            collection_time
        FROM v_file_io_stats
        WHERE server_id = $1
        AND   collection_time = $3
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        ORDER BY (delta_stall_read_ms + delta_stall_write_ms) DESC, database_name, file_name
        """;

    /// <summary>The newest file-I/O snapshot at or before a given time (#13582). $1 server_id, $2 search start, $3 the time.</summary>
    public const string FileIoCaptureAsOfSql = """
        SELECT MAX(collection_time)
        FROM v_file_io_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        """;

    /// <summary>
    /// When the newest file-I/O snapshot was taken, whatever databases it holds (#5244). A filtered read with no row asks this to tell
    /// <c>empty</c> (chosen databases not in the newest capture) from <c>unavailable</c> (never collected). NULL when no row. $1 server_id.
    /// </summary>
    public const string LatestFileIoCaptureSql = """
        SELECT MAX(collection_time) FROM v_file_io_stats WHERE server_id = $1
        """;

    /// <summary>Runs <see cref="LatestFileIoCaptureSql"/>: the newest file-I/O capture's stamp (at or before
    /// <paramref name="asOfUtc"/> when given), or null when none exists.</summary>
    public static async Task<DateTime?> GetLatestFileIoCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        if (asOfUtc is DateTime at)
        {
            return await DarlingObjectStatsReader.ProbeSnapshotTimeAsOfAsync(
                postgres, FileIoCaptureAsOfSql, serverId, at, AsOfSnapshot.FileIoLookback, cancellationToken);
        }

        await using var command = postgres.CreateCommand(LatestFileIoCaptureSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime stamp ? stamp : null;
    }

    /// <summary>
    /// The newest file-I/O snapshot (#5244: <paramref name="databases"/> keeps the rows of the chosen databases). The capture is
    /// the server's newest (at or before <paramref name="asOfUtc"/> when given) whatever the filter.
    /// </summary>
    public static async Task<LatestSnapshot<FileIoRow>> GetLatestFileIoStatsAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases = default, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<FileIoRow>();
        DateTime? capturedAt = null;
        DateTime? snapshotAt = null;
        if (asOfUtc is not null)
        {
            snapshotAt = await GetLatestFileIoCaptureAsync(postgres, serverId, asOfUtc, cancellationToken);
            if (snapshotAt is null)
            {
                return new LatestSnapshot<FileIoRow>(null, rows);
            }
        }

        await using var command = postgres.CreateCommand(snapshotAt is null ? LatestFileIoStatsSql : FileIoStatsAtSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        if (snapshotAt is DateTime snapshot)
        {
            AddTimestamp(command, snapshot);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new FileIoRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetInt32(11)));
            capturedAt ??= reader.GetDateTime(12);
        }

        return new LatestSnapshot<FileIoRow>(capturedAt, rows);
    }

    /* ─────────────────────────── tempdb ─────────────────────────── */

    /// <summary>
    /// tempdb space-usage samples over the window (the viewer's <c>TempDbTrendSql</c>). MB columns are <c>numeric(18,2)</c> cast to
    /// double precision. $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string TempDbTrendSql = """
        SELECT
            collection_time,
            CAST(user_object_reserved_mb AS double precision),
            CAST(internal_object_reserved_mb AS double precision),
            CAST(version_store_reserved_mb AS double precision),
            CAST(total_reserved_mb AS double precision),
            CAST(unallocated_mb AS double precision),
            total_sessions_using_tempdb,
            top_session_id,
            CAST(top_session_tempdb_mb AS double precision),
            CAST(log_total_mb AS double precision) AS log_total_mb,
            CAST(log_used_percent AS double precision) AS log_used_percent,
            log_reuse_wait_desc,
            log_truncation_holdup_reason,
            holder_session_id,
            holder_login_name,
            CAST(log_used_mb AS double precision) AS log_used_mb
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time
        """;

    public static async Task<List<TempDbSample>> GetTempDbTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var samples = new List<TempDbSample>();
        await using var command = postgres.CreateCommand(TempDbTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new TempDbSample(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                reader.IsDBNull(8) ? 0 : reader.GetDouble(8)));
        }

        return samples;
    }

    /// <summary>
    /// tempdb bucketed (#3960): <see cref="TempDbTrendSql"/>'s samples in buckets of <c>$4</c> minutes: space averaged, peaks from the
    /// fullest collection, the most sessions seen and the largest consumer (earliest on a tie). A NULL reading counts as 0.
    /// $1 server_id, $2/$3 window (naive UTC), $4 bucket minutes.
    /// </summary>
    public const string TempDbTrendBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(user_object_reserved_mb, 0)) AS user_objects_mb,
            AVG(COALESCE(internal_object_reserved_mb, 0)) AS internal_objects_mb,
            AVG(COALESCE(version_store_reserved_mb, 0)) AS version_store_mb,
            AVG(COALESCE(total_reserved_mb, 0)) AS total_reserved_mb,
            AVG(COALESCE(unallocated_mb, 0)) AS unallocated_mb,
            MAX(COALESCE(total_reserved_mb, 0)) AS peak_total_reserved_mb,
            MAX(COALESCE(version_store_reserved_mb, 0)) AS peak_version_store_mb,
            MAX(COALESCE(total_sessions_using_tempdb, 0)) AS sessions_using_tempdb,
            (array_agg(COALESCE(top_session_id, 0) ORDER BY COALESCE(top_session_tempdb_mb, 0) DESC, collection_time))[1] AS top_consumer_session_id,
            MAX(COALESCE(top_session_tempdb_mb, 0)) AS top_consumer_mb,
            MAX(log_used_percent) AS peak_log_used_percent,
            MAX(log_used_mb) AS peak_log_used_mb
        FROM (
        {TempDbTrendSql}
        ) AS samples
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="TempDbTrendBucketedSql"/>.</summary>
    public static async Task<List<TempDbBucketPoint>> GetTempDbBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<TempDbBucketPoint>();
        await using var command = postgres.CreateCommand(TempDbTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new TempDbBucketPoint(
                reader.GetDateTime(0),
                Convert.ToDouble(reader.GetValue(1)),
                Convert.ToDouble(reader.GetValue(2)),
                Convert.ToDouble(reader.GetValue(3)),
                Convert.ToDouble(reader.GetValue(4)),
                Convert.ToDouble(reader.GetValue(5)),
                Convert.ToDouble(reader.GetValue(6)),
                Convert.ToDouble(reader.GetValue(7)),
                Convert.ToInt64(reader.GetValue(8)),
                Convert.ToInt32(reader.GetValue(9)),
                Convert.ToDouble(reader.GetValue(10)),
                reader.IsDBNull(11) ? null : Convert.ToDouble(reader.GetValue(11)),
                reader.IsDBNull(12) ? null : Convert.ToDouble(reader.GetValue(12))));
        }

        return items;
    }

    /// <summary>
    /// The newest tempdb collection in the window, with the log's holder (#8881), so the web page can name who holds the oldest open
    /// tempdb transaction. The holder columns are NULL below 50 percent of the log used. $1 server_id, $2/$3 the window (naive UTC).
    /// </summary>
    public const string TempDbLogHolderSql = """
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>Runs <see cref="TempDbLogHolderSql"/>; null when the window has no collection.</summary>
    public static async Task<TempDbLogHolder?> GetNewestTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TempDbLogHolderSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new TempDbLogHolder(
            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)));
    }

    /// <summary>
    /// The worst row with a captured holder in the window (#10369), beside <see cref="TempDbPeakLogHolderSql"/>: it names who held the
    /// log when the peak has no holder columns. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string TempDbWorstHolderSql = """
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND (holder_session_id IS NOT NULL OR holder_begin_time IS NOT NULL OR holder_log_bytes_used IS NOT NULL)
        ORDER BY
            COALESCE(log_used_percent, -1) DESC,
            COALESCE(holder_log_bytes_used, -1) DESC,
            collection_time DESC
        LIMIT 1
        """;

    /// <summary>Runs <see cref="TempDbPeakLogHolderSql"/>; null when the window saw no log pressure or holder.</summary>
    public static Task<TempDbLogHolder?> GetPeakTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadTempDbLogRowAsync(postgres, TempDbPeakLogHolderSql, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Runs <see cref="TempDbWorstHolderSql"/>; null when no collection in the window carried a holder.</summary>
    public static Task<TempDbLogHolder?> GetWorstTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadTempDbLogRowAsync(postgres, TempDbWorstHolderSql, serverId, startUtc, endUtc, cancellationToken);

    private static async Task<TempDbLogHolder?> ReadTempDbLogRowAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new TempDbLogHolder(
            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)));
    }

    /* ─────────────────────────── perfmon ─────────────────────────── */

    /// <summary>
    /// The latest perfmon counters (Lite's <c>GetLatestPerfmonStatsAsync</c>) at the newest collection. <c>collection_time</c> trails
    /// (published as <c>captured_at</c>, #3541), then <c>cntr_type</c> (V132), then the <c>sample_interval_seconds</c> a rate row divides by. $1 server_id.
    /// </summary>
    public const string LatestPerfmonStatsSql = """
        SELECT
            counter_name,
            instance_name,
            cntr_value,
            delta_cntr_value,
            collection_time,
            cntr_type,
            sample_interval_seconds,
            object_name
        FROM v_perfmon_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_perfmon_stats WHERE server_id = $1)
        ORDER BY lower(counter_name), counter_name, instance_name
        """;

    public static async Task<LatestSnapshot<PerfmonRow>> GetLatestPerfmonStatsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<PerfmonRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(LatestPerfmonStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PerfmonRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                /* NULL stays NULL: a gauge row stores no delta (V132); 0 here would be a fabricated zero. */
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
            capturedAt ??= reader.GetDateTime(4);
        }

        return new LatestSnapshot<PerfmonRow>(capturedAt, rows);
    }
}
