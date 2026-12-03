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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// DuckDB reads backing Lite's <c>find_hotspots</c> and <c>analyze_window</c> MCP tools (#10353, Part 1(e) of #10346).
/// Twin of Darling's <c>DarlingHotspotReader</c>. Zero schema migrations.
/// </summary>
public partial class LocalDataService
{
    internal const string HotspotTempDbSamplesSql = @"
SELECT
    collection_time,
    COALESCE(user_object_reserved_mb, 0) AS user_object_reserved_mb,
    COALESCE(internal_object_reserved_mb, 0) AS internal_object_reserved_mb,
    COALESCE(version_store_reserved_mb, 0) AS version_store_reserved_mb,
    COALESCE(total_reserved_mb, 0) AS total_reserved_mb,
    COALESCE(unallocated_mb, 0) AS unallocated_mb,
    max_size_mb,
    COALESCE(total_sessions_using_tempdb, 0) AS total_sessions_using_tempdb,
    top_session_id,
    COALESCE(top_session_tempdb_mb, 0) AS top_session_tempdb_mb,
    log_total_mb,
    log_used_mb,
    log_used_percent,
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
ORDER BY collection_time";

    internal const string HotspotEarliestTempDbTimeSql = @"
SELECT MIN(collection_time)
FROM v_tempdb_stats
WHERE server_id = $1";

    internal const string HotspotEarliestQuerySnapshotTimeSql = @"
SELECT MIN(collection_time)
FROM v_query_snapshots
WHERE server_id = $1";

    internal const string HotspotNearestTempDbSizeBeforeSql = @"
SELECT MAX(collection_time)
FROM v_database_size_stats
WHERE server_id = $1
AND   database_name = 'tempdb'
AND   collection_time <= $2
AND   collection_time >= CAST($2 AS TIMESTAMP) - INTERVAL '7 days'";

    internal const string HotspotNearestTempDbSizeAfterSql = @"
SELECT MIN(collection_time)
FROM v_database_size_stats
WHERE server_id = $1
AND   database_name = 'tempdb'
AND   collection_time > $2
AND   collection_time <= CAST($2 AS TIMESTAMP) + INTERVAL '7 days'";

    internal const string HotspotTempDbSizeFilesAtSql = @"
SELECT
    collection_time,
    file_name,
    file_type_desc,
    total_size_mb,
    used_size_mb,
    auto_growth_mb,
    max_size_mb,
    is_percent_growth,
    growth_pct,
    volume_mount_point,
    volume_total_mb,
    volume_free_mb
FROM v_database_size_stats
WHERE server_id = $1
AND   database_name = 'tempdb'
AND   collection_time = $2
ORDER BY file_type_desc, file_name";

    internal const string HotspotTempDbVersionRatesSql = @"
SELECT
    collection_time,
    counter_name,
    CAST(delta_cntr_value AS DOUBLE) / CAST(sample_interval_seconds AS DOUBLE) AS rate_kb_per_sec
FROM v_perfmon_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   counter_name IN ('Version Generation rate (KB/s)', 'Version Cleanup rate (KB/s)')
AND   delta_cntr_value IS NOT NULL
AND   sample_interval_seconds > 0
ORDER BY collection_time";

    /// <summary>
    /// Reads <c>v_query_snapshots</c> collapsed to one row per <c>(collection_time, session_id)</c> via
    /// <c>ROW_NUMBER()</c> to prevent MARS double-counting. Deliberately omits <c>tran_start_time</c> (ServerLocal).
    /// </summary>
    internal const string HotspotCollapsedQuerySnapshotsSql = $@"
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
        tempdb_current_mb,
        tempdb_allocations_mb,
        tran_log_used_mb,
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
)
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
    tempdb_current_mb,
    tempdb_allocations_mb,
    tran_log_used_mb,
    open_transaction_count,
    query_hash,
    query_text
FROM ranked
WHERE rn = 1
ORDER BY collection_time, session_id";

    internal async Task<List<HotspotPayloads.TempDbHotspotSample>> GetHotspotTempDbSamplesAsync(
        int serverId, DateTime startUtc, DateTime endUtc)
    {
        var items = new List<HotspotPayloads.TempDbHotspotSample>();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = HotspotTempDbSamplesSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new HotspotPayloads.TempDbHotspotSample(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                UserObjectReservedMb: ToDouble(reader.GetValue(1)),
                InternalObjectReservedMb: ToDouble(reader.GetValue(2)),
                VersionStoreReservedMb: ToDouble(reader.GetValue(3)),
                TotalReservedMb: ToDouble(reader.GetValue(4)),
                UnallocatedMb: ToDouble(reader.GetValue(5)),
                MaxSizeMb: reader.IsDBNull(6) ? null : ToDouble(reader.GetValue(6)),
                TotalSessionsUsingTempDb: Convert.ToInt64(reader.GetValue(7)),
                TopSessionId: reader.IsDBNull(8) ? null : reader.GetInt32(8),
                TopSessionTempDbMb: ToDouble(reader.GetValue(9)),
                LogTotalMb: reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                LogUsedMb: reader.IsDBNull(11) ? null : ToDouble(reader.GetValue(11)),
                LogUsedPercent: reader.IsDBNull(12) ? null : ToDouble(reader.GetValue(12)),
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

    internal async Task<DateTime?> GetHotspotEarliestTimeAsync(string sql, int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        var result = await command.ExecuteScalarAsync();
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }

    internal async Task<List<HotspotPayloads.TempDbFileGrowthState>> GetHotspotNearestTempDbFilesAsync(
        int serverId, DateTime targetUtc, bool lookAfterIfMissing)
    {
        using var connection = await OpenConnectionAsync();
        var snap = await ProbeHotspotSnapshotTimeAsync(connection, HotspotNearestTempDbSizeBeforeSql, serverId, targetUtc);
        if (snap is null && lookAfterIfMissing)
        {
            snap = await ProbeHotspotSnapshotTimeAsync(connection, HotspotNearestTempDbSizeAfterSql, serverId, targetUtc);
        }

        if (snap is null)
        {
            return [];
        }

        return await ReadHotspotTempDbFilesAtAsync(connection, serverId, snap.Value);
    }

    internal async Task<(List<HotspotPayloads.TempDbFileGrowthState> BeforeOrStart, List<HotspotPayloads.TempDbFileGrowthState> AfterOrEnd)> GetHotspotBracketingTempDbFilesAsync(
        int serverId, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        var beforeTime = await ProbeHotspotSnapshotTimeAsync(connection, HotspotNearestTempDbSizeBeforeSql, serverId, startUtc);
        var endTime = await ProbeHotspotSnapshotTimeAsync(connection, HotspotNearestTempDbSizeBeforeSql, serverId, endUtc);
        var afterOrEndTime = endTime ?? await ProbeHotspotSnapshotTimeAsync(connection, HotspotNearestTempDbSizeAfterSql, serverId, endUtc);

        List<HotspotPayloads.TempDbFileGrowthState> beforeFiles = [];
        List<HotspotPayloads.TempDbFileGrowthState> afterFiles = [];

        if (beforeTime.HasValue)
        {
            beforeFiles = await ReadHotspotTempDbFilesAtAsync(connection, serverId, beforeTime.Value);
        }

        if (afterOrEndTime.HasValue && afterOrEndTime != beforeTime)
        {
            afterFiles = await ReadHotspotTempDbFilesAtAsync(connection, serverId, afterOrEndTime.Value);
        }

        return (beforeFiles, afterFiles);
    }

    private static async Task<DateTime?> ProbeHotspotSnapshotTimeAsync(
        LockedConnection connection, string sql, int serverId, DateTime anchorUtc)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = anchorUtc });
        var result = await command.ExecuteScalarAsync();
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }

    private static async Task<List<HotspotPayloads.TempDbFileGrowthState>> ReadHotspotTempDbFilesAtAsync(
        LockedConnection connection, int serverId, DateTime snapshotUtc)
    {
        var files = new List<HotspotPayloads.TempDbFileGrowthState>();
        using var command = connection.CreateCommand();
        command.CommandText = HotspotTempDbSizeFilesAtSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = snapshotUtc });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            files.Add(new HotspotPayloads.TempDbFileGrowthState(
                CollectionTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                FileName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                FileTypeDesc: reader.IsDBNull(2) ? "" : reader.GetString(2),
                TotalSizeMb: reader.IsDBNull(3) ? null : ToDouble(reader.GetValue(3)),
                UsedSizeMb: reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
                AutoGrowthMb: reader.IsDBNull(5) ? null : ToDouble(reader.GetValue(5)),
                MaxSizeMb: reader.IsDBNull(6) ? null : ToDouble(reader.GetValue(6)),
                IsPercentGrowth: reader.IsDBNull(7) ? null : reader.GetBoolean(7),
                GrowthPct: reader.IsDBNull(8) ? null : ToDouble(reader.GetValue(8)),
                VolumeMountPoint: reader.IsDBNull(9) ? null : reader.GetString(9),
                VolumeTotalMb: reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                VolumeFreeMb: reader.IsDBNull(11) ? null : ToDouble(reader.GetValue(11))));
        }

        return files;
    }

    internal async Task<List<HotspotPayloads.TempDbPerfmonVersionRate>> GetHotspotTempDbVersionRatesAsync(
        int serverId, DateTime startUtc, DateTime endUtc)
    {
        var items = new List<HotspotPayloads.TempDbPerfmonVersionRate>();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = HotspotTempDbVersionRatesSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new HotspotPayloads.TempDbPerfmonVersionRate(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetString(1),
                ToDouble(reader.GetValue(2))));
        }

        return items;
    }

    internal async Task<List<HotspotPayloads.TempDbQuerySnapshotRow>> GetHotspotCollapsedQuerySnapshotsAsync(
        int serverId, DateTime startUtc, DateTime endUtc)
    {
        var items = new List<HotspotPayloads.TempDbQuerySnapshotRow>();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = HotspotCollapsedQuerySnapshotsSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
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
                TotalElapsedTimeMs: reader.IsDBNull(9) ? null : Convert.ToInt64(reader.GetValue(9)),
                CpuTimeMs: reader.IsDBNull(10) ? null : Convert.ToInt64(reader.GetValue(10)),
                TempDbCurrentMb: reader.IsDBNull(11) ? null : ToDouble(reader.GetValue(11)),
                TempDbAllocationsMb: reader.IsDBNull(12) ? null : ToDouble(reader.GetValue(12)),
                TranLogUsedMb: reader.IsDBNull(13) ? null : ToDouble(reader.GetValue(13)),
                OpenTransactionCount: reader.IsDBNull(14) ? null : reader.GetInt32(14),
                QueryHash: reader.IsDBNull(15) ? null : reader.GetString(15),
                QueryText: reader.IsDBNull(16) ? null : reader.GetString(16)));
        }

        return items;
    }

    internal const string HotspotTempDbDefaultTraceSql = @"
SELECT DISTINCT
    event_time,
    event_name,
    filename,
    duration_us,
    integer_data,
    login_name,
    application_name,
    spid,
    event_sequence
FROM v_default_trace_events
WHERE server_id = $1
AND   database_name = 'tempdb'
AND   event_time >= $2
AND   event_time <= $3
ORDER BY event_time DESC";

    internal async Task<List<HotspotPayloads.TempDbDefaultTraceGrowthEvent>> GetHotspotTempDbDefaultTraceEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, ServerClock serverClock)
    {
        var items = new List<HotspotPayloads.TempDbDefaultTraceGrowthEvent>();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = HotspotTempDbDefaultTraceSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        /* Pre-filter widely in server-local time (+/- 15h covers all UTC offsets + DST), then apply exact UTC bounds via serverClock.ToUtc. */
        command.Parameters.Add(new DuckDBParameter { Value = startUtc.AddHours(-15) });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc.AddHours(15) });

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var eventTimeUtc = reader.IsDBNull(0) ? (DateTime?)null : serverClock.ToUtc(reader.GetDateTime(0));
            if (eventTimeUtc is { } utc && (utc <= startUtc || utc > endUtc))
            {
                continue;
            }

            items.Add(new HotspotPayloads.TempDbDefaultTraceGrowthEvent(
                EventTimeUtc: eventTimeUtc,
                EventName: reader.IsDBNull(1) ? null : reader.GetString(1),
                Filename: reader.IsDBNull(2) ? null : reader.GetString(2),
                DurationUs: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                IntegerData: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                LoginName: reader.IsDBNull(5) ? null : reader.GetString(5),
                ApplicationName: reader.IsDBNull(6) ? null : reader.GetString(6),
                Spid: reader.IsDBNull(7) ? null : reader.GetInt32(7)));
        }

        return items;
    }
}
