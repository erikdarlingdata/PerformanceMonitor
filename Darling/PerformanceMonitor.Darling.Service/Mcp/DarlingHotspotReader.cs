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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// PostgreSQL store reads backing <c>find_hotspots</c> and <c>analyze_window</c> (#10353, Part 1(e) of #10346).
/// Zero schema migrations: reads existing <c>v_tempdb_stats</c>, <c>v_database_size_stats</c>, <c>v_perfmon_stats</c>,
/// <c>v_query_snapshots</c>, and <c>default_trace_events</c> (through <see cref="DarlingDefaultTraceReader"/> for
/// server-local to UTC conversion).
/// </summary>
internal static class DarlingHotspotReader
{
    public const string TempDbSamplesSql = """
        SELECT
            collection_time,
            CAST(COALESCE(user_object_reserved_mb, 0) AS double precision) AS user_object_reserved_mb,
            CAST(COALESCE(internal_object_reserved_mb, 0) AS double precision) AS internal_object_reserved_mb,
            CAST(COALESCE(version_store_reserved_mb, 0) AS double precision) AS version_store_reserved_mb,
            CAST(COALESCE(total_reserved_mb, 0) AS double precision) AS total_reserved_mb,
            CAST(COALESCE(unallocated_mb, 0) AS double precision) AS unallocated_mb,
            CAST(max_size_mb AS double precision) AS max_size_mb,
            COALESCE(total_sessions_using_tempdb, 0) AS total_sessions_using_tempdb,
            top_session_id,
            CAST(COALESCE(top_session_tempdb_mb, 0) AS double precision) AS top_session_tempdb_mb,
            CAST(log_total_mb AS double precision) AS log_total_mb,
            CAST(log_used_mb AS double precision) AS log_used_mb,
            CAST(log_used_percent AS double precision) AS log_used_percent,
            log_reuse_wait_desc,
            log_truncation_holdup_reason,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            holder_log_bytes_reserved
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time
        """;

    /* #10373 item 4: the retention probes ask whether retention reaches the window start instead of reading the whole history.
       A row at or before the start answers with the start itself (every caller only compares the answer with the start).
       No such row means retention begins inside or after the window, and only then is the real earliest time read, from
       the rows after the start. NULL means the server has no row in the day before the start and none after it.
       The "at or before the start" probe also stops a day before the start: the hypertable holds other servers' chunks, so with
       no row for this server at or before the start the unbounded probe visits every older chunk. Both tables sample about
       every minute, so a row within a day of the start means retention reaches it. A collection gap of over a day before the
       start reads as coverage starting at the first row after the start, which is true for the window. */
    public const string EarliestTempDbTimeSql = """
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM v_tempdb_stats
                WHERE server_id = $1
                AND   collection_time <= $2
                AND   collection_time > $2 - INTERVAL '1 day')
            THEN CAST($2 AS timestamp)
            ELSE (
                SELECT MIN(collection_time)
                FROM v_tempdb_stats
                WHERE server_id = $1
                AND   collection_time > $2)
        END
        """;

    public const string EarliestQuerySnapshotTimeSql = """
        SELECT CASE
            WHEN EXISTS (
                SELECT 1
                FROM v_query_snapshots
                WHERE server_id = $1
                AND   collection_time <= $2
                AND   collection_time > $2 - INTERVAL '1 day')
            THEN CAST($2 AS timestamp)
            ELSE (
                SELECT MIN(collection_time)
                FROM v_query_snapshots
                WHERE server_id = $1
                AND   collection_time > $2)
        END
        """;

    public const string NearestTempDbSizeSnapshotBeforeSql = """
        SELECT MAX(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   database_name = 'tempdb'
        AND   collection_time <= $2
        AND   collection_time >= $2 - INTERVAL '7 days'
        """;

    public const string NearestTempDbSizeSnapshotAfterSql = """
        SELECT MIN(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   database_name = 'tempdb'
        AND   collection_time > $2
        AND   collection_time <= $2 + INTERVAL '7 days'
        """;

    public const string TempDbSizeFilesAtSnapshotSql = """
        SELECT
            collection_time,
            file_name,
            file_type_desc,
            CAST(total_size_mb AS double precision) AS total_size_mb,
            CAST(used_size_mb AS double precision) AS used_size_mb,
            CAST(auto_growth_mb AS double precision) AS auto_growth_mb,
            CAST(max_size_mb AS double precision) AS max_size_mb,
            is_percent_growth,
            CAST(growth_pct AS double precision) AS growth_pct,

        """ + VolumeKey.Sql + """
         AS volume_mount_point,
            CAST(volume_total_mb AS double precision) AS volume_total_mb,
            CAST(volume_free_mb AS double precision) AS volume_free_mb,
            file_id,
            is_autogrow_all_files
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   database_name = 'tempdb'
        AND   collection_time = $2
        ORDER BY file_type_desc, file_name
        """;

    public const int MaxCollapsedQuerySnapshotRows = HotspotPayloads.MaxCollapsedQuerySnapshotRows;

    public const string TempDbVersionRatesSql = """
        SELECT
            collection_time,
            counter_name,
            cntr_value,
            delta_cntr_value,
            sample_interval_seconds,
            cntr_type
        FROM v_perfmon_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   counter_name IN ('Version Generation rate (KB/s)', 'Version Cleanup rate (KB/s)')
        ORDER BY collection_time
        """;

    /// <summary>
    /// Reads <c>v_query_snapshots</c> collapsed to one row per <c>(collection_time, session_id)</c> via
    /// <c>ROW_NUMBER()</c> to prevent MARS double-counting. Deliberately omits <c>tran_start_time</c> (ServerLocal).
    /// <para>#10373 item 3: the 20,000-row cap cuts the quietest snapshots, not the newest. Snapshots come heaviest first
    /// (sum of tempdb use across the snapshot's sessions, then sum of transaction log use, then newest), and sessions
    /// inside a snapshot by tempdb use, so a peak late in a long window survives the cut and a snapshot that straddles the
    /// cut loses its lightest sessions. The payload only groups and takes maxima, so row order does not change its
    /// counts, and its own <c>Take(cap)</c> drops the same tail.</para>
    /// </summary>
    public static readonly string CollapsedQuerySnapshotsSql = $"""
        WITH ranked AS (
            SELECT
                collection_time,
                session_id,
                database_name,
                login_name,
                host_name,
                program_name,
                status,
                wait_type,
                blocking_session_id,
                total_elapsed_time_ms,
                cpu_time_ms,
                CAST(tempdb_current_mb AS double precision) AS tempdb_current_mb,
                CAST(tempdb_allocations_mb AS double precision) AS tempdb_allocations_mb,
                CAST(tran_log_used_mb AS double precision) AS tran_log_used_mb,
                open_transaction_count,
                query_hash,
                query_text,
                ROW_NUMBER() OVER (
                    PARTITION BY collection_time, session_id
                    ORDER BY COALESCE(tempdb_current_mb, 0) DESC,
                             COALESCE(tempdb_allocations_mb, 0) DESC,
                             COALESCE(tran_log_used_mb, 0) DESC,
                             COALESCE(request_id, 0) ASC
                ) AS rn
            FROM v_query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   session_id IS NOT NULL
            AND   {MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
        ),
        collapsed AS (
            SELECT *
            FROM ranked
            WHERE rn = 1
        ),
        snapshot_load AS (
            SELECT
                collection_time,
                SUM(COALESCE(tempdb_current_mb, 0)) AS load_tempdb_mb,
                SUM(COALESCE(tran_log_used_mb, 0)) AS load_tran_log_mb
            FROM collapsed
            GROUP BY collection_time
        )
        SELECT
            c.collection_time,
            c.session_id,
            c.database_name,
            c.login_name,
            c.host_name,
            c.program_name,
            c.status,
            c.wait_type,
            c.blocking_session_id,
            c.total_elapsed_time_ms,
            c.cpu_time_ms,
            c.tempdb_current_mb,
            c.tempdb_allocations_mb,
            c.tran_log_used_mb,
            c.open_transaction_count,
            c.query_hash,
            c.query_text
        FROM collapsed AS c
        JOIN snapshot_load AS l
          ON l.collection_time = c.collection_time
        ORDER BY l.load_tempdb_mb DESC,
                 l.load_tran_log_mb DESC,
                 c.collection_time DESC,
                 COALESCE(c.tempdb_current_mb, 0) DESC,
                 c.session_id
        LIMIT {HotspotPayloads.MaxCollapsedQuerySnapshotRows + 1}
        """;

    public static async Task<List<HotspotPayloads.TempDbHotspotSample>> GetTempDbSamplesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<HotspotPayloads.TempDbHotspotSample>();
        await using var command = postgres.CreateCommand(TempDbSamplesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new HotspotPayloads.TempDbHotspotSample(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                UserObjectReservedMb: reader.GetDouble(1),
                InternalObjectReservedMb: reader.GetDouble(2),
                VersionStoreReservedMb: reader.GetDouble(3),
                TotalReservedMb: reader.GetDouble(4),
                UnallocatedMb: reader.GetDouble(5),
                MaxSizeMb: reader.IsDBNull(6) ? null : reader.GetDouble(6),
                TotalSessionsUsingTempDb: reader.GetInt64(7),
                TopSessionId: reader.IsDBNull(8) ? null : reader.GetInt32(8),
                TopSessionTempDbMb: reader.GetDouble(9),
                LogTotalMb: reader.IsDBNull(10) ? null : reader.GetDouble(10),
                LogUsedMb: reader.IsDBNull(11) ? null : reader.GetDouble(11),
                LogUsedPercent: reader.IsDBNull(12) ? null : reader.GetDouble(12),
                LogReuseWaitDesc: reader.IsDBNull(13) ? null : reader.GetString(13),
                LogTruncationHoldupReason: reader.IsDBNull(14) ? null : reader.GetString(14),
                HolderSessionId: reader.IsDBNull(15) ? null : reader.GetInt32(15),
                HolderLoginName: reader.IsDBNull(16) ? null : reader.GetString(16),
                HolderProgramName: reader.IsDBNull(17) ? null : reader.GetString(17),
                HolderBeginTimeUtc: reader.IsDBNull(18) ? null : DateTime.SpecifyKind(reader.GetDateTime(18), DateTimeKind.Utc),
                HolderLogBytesUsed: reader.IsDBNull(19) ? null : reader.GetInt64(19),
                HolderLogBytesReserved: reader.IsDBNull(20) ? null : reader.GetInt64(20)));
        }

        return items;
    }

    /// <summary>
    /// Answers where retention starts relative to <paramref name="windowStartUtc"/> (#10373 item 4): the window start itself
    /// when the table holds a row at or before it, the real earliest time when retention begins after it, null when the
    /// server has no rows.
    /// </summary>
    public static async Task<DateTime?> GetEarliestTimeAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, windowStartUtc);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }

    public static async Task<List<HotspotPayloads.TempDbFileGrowthState>> GetNearestTempDbFilesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime targetUtc, bool lookAfterIfMissing, CancellationToken cancellationToken = default)
    {
        var snap = await ProbeSnapshotTimeAsync(postgres, NearestTempDbSizeSnapshotBeforeSql, serverId, targetUtc, cancellationToken);
        if (snap is null && lookAfterIfMissing)
        {
            snap = await ProbeSnapshotTimeAsync(postgres, NearestTempDbSizeSnapshotAfterSql, serverId, targetUtc, cancellationToken);
        }

        if (snap is null)
        {
            return [];
        }

        return await ReadTempDbFilesAtAsync(postgres, serverId, snap.Value, cancellationToken);
    }

    public static async Task<(List<HotspotPayloads.TempDbFileGrowthState> BeforeOrStart, List<HotspotPayloads.TempDbFileGrowthState> AfterOrEnd)> GetBracketingTempDbFilesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var beforeTime = await ProbeSnapshotTimeAsync(postgres, NearestTempDbSizeSnapshotBeforeSql, serverId, startUtc, cancellationToken);
        var endTime = await ProbeSnapshotTimeAsync(postgres, NearestTempDbSizeSnapshotBeforeSql, serverId, endUtc, cancellationToken);
        var afterOrEndTime = endTime ?? await ProbeSnapshotTimeAsync(postgres, NearestTempDbSizeSnapshotAfterSql, serverId, endUtc, cancellationToken);

        List<HotspotPayloads.TempDbFileGrowthState> beforeFiles = [];
        List<HotspotPayloads.TempDbFileGrowthState> afterFiles = [];

        if (beforeTime.HasValue)
        {
            beforeFiles = await ReadTempDbFilesAtAsync(postgres, serverId, beforeTime.Value, cancellationToken);
        }

        if (afterOrEndTime.HasValue && afterOrEndTime != beforeTime)
        {
            afterFiles = await ReadTempDbFilesAtAsync(postgres, serverId, afterOrEndTime.Value, cancellationToken);
        }

        return (beforeFiles, afterFiles);
    }

    private static async Task<DateTime?> ProbeSnapshotTimeAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime anchorUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, anchorUtc);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }

    private static async Task<List<HotspotPayloads.TempDbFileGrowthState>> ReadTempDbFilesAtAsync(
        NpgsqlDataSource postgres, int serverId, DateTime snapshotUtc, CancellationToken cancellationToken)
    {
        var files = new List<HotspotPayloads.TempDbFileGrowthState>();
        await using var command = postgres.CreateCommand(TempDbSizeFilesAtSnapshotSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, snapshotUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            files.Add(new HotspotPayloads.TempDbFileGrowthState(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                FileName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                FileTypeDesc: reader.IsDBNull(2) ? "" : reader.GetString(2),
                TotalSizeMb: reader.IsDBNull(3) ? null : reader.GetDouble(3),
                UsedSizeMb: reader.IsDBNull(4) ? null : reader.GetDouble(4),
                AutoGrowthMb: reader.IsDBNull(5) ? null : reader.GetDouble(5),
                MaxSizeMb: reader.IsDBNull(6) ? null : reader.GetDouble(6),
                IsPercentGrowth: reader.IsDBNull(7) ? null : reader.GetBoolean(7),
                GrowthPct: reader.IsDBNull(8) ? null : reader.GetDouble(8),
                VolumeMountPoint: reader.IsDBNull(9) ? null : reader.GetString(9),
                VolumeTotalMb: reader.IsDBNull(10) ? null : reader.GetDouble(10),
                VolumeFreeMb: reader.IsDBNull(11) ? null : reader.GetDouble(11),
                FileId: reader.IsDBNull(12) ? 0 : Convert.ToInt32(reader.GetValue(12), System.Globalization.CultureInfo.InvariantCulture),
                IsAutogrowAllFiles: reader.IsDBNull(13) ? null : reader.GetBoolean(13)));
        }

        return files;
    }

    public static async Task<List<HotspotPayloads.TempDbPerfmonVersionRate>> GetTempDbVersionRatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<HotspotPayloads.TempDbPerfmonVersionRate>();
        await using var command = postgres.CreateCommand(TempDbVersionRatesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new HotspotPayloads.TempDbPerfmonVersionRate(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                CounterName: reader.GetString(1),
                CntrValue: reader.IsDBNull(2) ? 0L : reader.GetInt64(2),
                DeltaCntrValue: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                SampleIntervalSeconds: reader.IsDBNull(4) ? null : reader.GetInt32(4),
                CntrType: reader.IsDBNull(5) ? null : reader.GetInt32(5)));
        }

        return items;
    }

    public static async Task<List<HotspotPayloads.TempDbQuerySnapshotRow>> GetCollapsedQuerySnapshotsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<HotspotPayloads.TempDbQuerySnapshotRow>();
        await using var command = postgres.CreateCommand(CollapsedQuerySnapshotsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new HotspotPayloads.TempDbQuerySnapshotRow(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                SessionId: reader.GetInt32(1),
                DatabaseName: reader.IsDBNull(2) ? null : reader.GetString(2),
                LoginName: reader.IsDBNull(3) ? null : reader.GetString(3),
                HostName: reader.IsDBNull(4) ? null : reader.GetString(4),
                ProgramName: reader.IsDBNull(5) ? null : reader.GetString(5),
                Status: reader.IsDBNull(6) ? null : reader.GetString(6),
                WaitType: reader.IsDBNull(7) ? null : reader.GetString(7),
                BlockingSessionId: reader.IsDBNull(8) ? null : reader.GetInt32(8),
                TotalElapsedTimeMs: reader.IsDBNull(9) ? null : reader.GetInt64(9),
                CpuTimeMs: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                TempDbCurrentMb: reader.IsDBNull(11) ? null : reader.GetDouble(11),
                TempDbAllocationsMb: reader.IsDBNull(12) ? null : reader.GetDouble(12),
                TranLogUsedMb: reader.IsDBNull(13) ? null : reader.GetDouble(13),
                OpenTransactionCount: reader.IsDBNull(14) ? null : reader.GetInt32(14),
                QueryHash: reader.IsDBNull(15) ? null : reader.GetString(15),
                QueryText: reader.IsDBNull(16) ? null : reader.GetString(16)));
        }

        return items;
    }

    public static async Task<List<HotspotPayloads.TempDbDefaultTraceGrowthEvent>> GetTempDbDefaultTraceEventsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rows = await DarlingDefaultTraceReader.ReadEventsAsync(
            postgres, serverId, startUtc, endUtc, DatabaseFilter.One("tempdb"), cancellationToken);

        return rows
            .Where(r => DefaultTraceEventSignificance.Classify(r.EventName) == DefaultTraceEventCategory.AutoGrowShrink
                && r.EventName?.Contains("Auto Grow", StringComparison.OrdinalIgnoreCase) == true)
            .Select(r => new HotspotPayloads.TempDbDefaultTraceGrowthEvent(
                EventTimeUtc: r.EventTimeUtc,
                EventName: r.EventName,
                Filename: r.Filename,
                DurationUs: r.DurationUs,
                IntegerData: r.IntegerData,
                LoginName: r.LoginName,
                ApplicationName: r.ApplicationName,
                Spid: r.Spid))
            .ToList();
    }
}
