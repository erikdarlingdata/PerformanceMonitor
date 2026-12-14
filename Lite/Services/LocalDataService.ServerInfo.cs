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
using PerformanceMonitor.Common;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Gets the latest server properties snapshot (edition, version, CPU, memory).
    /// </summary>
    public async Task<ServerPropertiesRow?> GetLatestServerPropertiesAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of server_properties.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var propertiesRelation = await HotTableHasServerAsync(connection, "server_properties", serverId) ? "server_properties" : "v_server_properties";
        command.CommandText = $@"
SELECT edition, product_version, product_level, product_update_level,
       engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb,
       socket_count, cores_per_socket, is_hadr_enabled, is_clustered,
       enterprise_features, service_objective, collection_time,
       utc_offset_minutes, time_zone_id, vcore_count, sqlserver_start_time
FROM {propertiesRelation}
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync()) return null;

        return new ServerPropertiesRow
        {
            Edition = reader.IsDBNull(0) ? "" : reader.GetString(0),
            ProductVersion = reader.IsDBNull(1) ? "" : reader.GetString(1),
            ProductLevel = reader.IsDBNull(2) ? "" : reader.GetString(2),
            ProductUpdateLevel = reader.IsDBNull(3) ? "" : reader.GetString(3),
            EngineEdition = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            CpuCount = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            HyperthreadRatio = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            PhysicalMemoryMb = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
            SocketCount = reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
            CoresPerSocket = reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
            IsHadrEnabled = !reader.IsDBNull(10) && reader.GetBoolean(10),
            IsClustered = !reader.IsDBNull(11) && reader.GetBoolean(11),
            EnterpriseFeatures = reader.IsDBNull(12) ? "" : reader.GetString(12),
            ServiceObjective = reader.IsDBNull(13) ? "" : reader.GetString(13),
            CollectionTime = reader.GetDateTime(14),
            /* v42 / v63 (#3653 item 13): both nullable in the store and both read null-or-value — a 0 offset
               would claim UTC of a row that never recorded one, and "" would claim a zone name. */
            UtcOffsetMinutes = reader.IsDBNull(15) ? null : reader.GetInt32(15),
            TimeZoneId = reader.IsDBNull(16) ? null : reader.GetString(16),
            /* The vCore count parsed from an Azure SQL Database's service objective; null elsewhere and for a
               DTU-model objective or an elastic pool. It is what the database is given, where cpu_count is the schedulers it can see. */
            VcoreCount = reader.IsDBNull(17) ? null : reader.GetInt32(17),
            /* #11197: the instance start in the SERVER's local wall clock, as sys.dm_os_sys_info reports it; null where the engine
               did not report it. get_server_properties moves it to UTC with this row's own offset and zone. */
            SqlServerStartTime = reader.IsDBNull(18) ? null : reader.GetDateTime(18)
        };
    }

    /// <summary>
    /// One server's OWN clock: the newest <c>server_properties</c> row that
    /// carries an offset, with its <c>time_zone_id</c> (schema v42 - <c>CURRENT_TIMEZONE_ID()</c>, a Windows zone
    /// id such as "Eastern Standard Time" on SQL Server 2022 and later, NULL before). Both columns come from the
    /// SAME row, so the id and the offset describe one snapshot. The zone is what lets Server-time mode follow a
    /// daylight-saving change (#4766); a server with no zone id keeps its fixed offset.
    /// <para>Returns <c>null</c> when the store holds no offset for the server yet, so a caller keeps the clock
    /// it already has rather than falling back to UTC on a server whose properties are still uncollected.</para>
    ///
    /// <para><b>Why the STORE and not the live probe.</b> <c>ServerManager</c> also learns an offset — its
    /// detection query selects <c>DATEDIFF(MINUTE, GETUTCDATE(), GETDATE())</c> — but that value only
    /// exists once something has opened a connection to that server, and is keyed by the registry's own
    /// string id. <c>server_properties.utc_offset_minutes</c> is the same fact, collected, keyed by the
    /// numeric <c>server_id</c> these reads already filter on, and available to a caller that has connected
    /// to nothing.</para>
    ///
    /// <para>Skips NULL offsets rather than taking the newest row blindly: the column arrived in schema v42
    /// and is nullable, so a store migrated from earlier holds pre-v42 snapshots that predate it. Ordering
    /// by <c>collection_time DESC</c> alone would let one of those mask an offset the store does have.</para>
    /// </summary>
    public async Task<ServerClock?> GetServerClockAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = ServerClockSqlFor(await ServerPropertiesWithOffsetRelationAsync(connection, serverId));
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return null;
        }

        var offset = reader.IsDBNull(0) ? (int?)null : Convert.ToInt32(reader.GetValue(0));
        var zoneId = reader.IsDBNull(1) ? null : reader.GetString(1);
        return offset.HasValue ? ServerClock.Resolve(zoneId, offset) : null;
    }

    /// <summary>The statement behind <see cref="GetServerClockAsync"/>: <c>$1</c> server_id. <paramref name="relation"/> is the
    /// result of <see cref="ServerPropertiesWithOffsetRelationAsync(DuckDBConnection, int)"/> (#7216), a literal and never user text.</summary>
    internal static string ServerClockSqlFor(string relation) => $@"
SELECT utc_offset_minutes, time_zone_id
FROM {relation}
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// Gets the latest database size stats (file sizes, volume space).
    /// <para>#5244: <paramref name="databaseNames"/> (null or empty = every database) limits the ROWS of the newest snapshot. The
    /// snapshot itself is the server's newest whatever the filter, so a filtered and an unfiltered call carry the same
    /// <c>collection_time</c>. Darling's <c>GetLatestDatabaseSizesAsync</c> is the twin.</para>
    /// </summary>
    public async Task<List<DatabaseSizeStatsRow>> GetLatestDatabaseSizeStatsAsync(
        int serverId, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of database_size_stats.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var sizeRelation = await HotTableHasServerAsync(connection, "database_size_stats", serverId) ? "database_size_stats" : "v_database_size_stats";
        var dbClause = BuildDbInClause(databaseNames, "database_name", 2, out var dbValues);
        command.CommandText = $@"
SELECT database_name, file_name, file_type_desc, physical_name,
       total_size_mb, used_size_mb, auto_growth_mb, max_size_mb,
       {VolumeKey.Sql} AS volume_mount_point, volume_total_mb, volume_free_mb,
       collection_time, file_id, is_percent_growth, growth_pct
FROM {sizeRelation}
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM {sizeRelation} WHERE server_id = $1){dbClause}
ORDER BY lower(database_name), database_name, file_type_desc, file_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<DatabaseSizeStatsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new DatabaseSizeStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                FileName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                FileTypeDesc = reader.IsDBNull(2) ? "" : reader.GetString(2),
                PhysicalName = reader.IsDBNull(3) ? "" : reader.GetString(3),
                /* NULL size, growth and ceiling are the Hyperscale log file (the log service): they stay null so
                   get_database_sizes says so, the same as Darling's twin, instead of reporting a size of 0. */
                TotalSizeMb = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
                /* NULL used space stays null: it is not 0 MB used. A row stored before the allocated/used fix for
                   another database on an Azure SQL Database server has none, and so does a file whose probe failed. */
                UsedSizeMb = reader.IsDBNull(5) ? null : ToDouble(reader.GetValue(5)),
                AutoGrowthMb = reader.IsDBNull(6) ? null : ToDouble(reader.GetValue(6)),
                MaxSizeMb = reader.IsDBNull(7) ? null : ToDouble(reader.GetValue(7)),
                VolumeMountPoint = reader.IsDBNull(8) ? null : reader.GetString(8),
                VolumeTotalMb = reader.IsDBNull(9) ? null : ToDouble(reader.GetValue(9)),
                VolumeFreeMb = reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                CollectionTime = reader.GetDateTime(11),
                /* NULL is the one row another database on an Azure SQL Database server gets: it has no file id. */
                FileId = reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)),
                /* #5633 item 6: a percent-growth file stores its step as a percentage, so auto_growth_mb alone read as null. */
                IsPercentGrowth = reader.IsDBNull(13) ? null : reader.GetBoolean(13),
                GrowthPct = reader.IsDBNull(14) ? null : ToDouble(reader.GetValue(14))
            });
        }

        return items;
    }

    /// <summary>
    /// Gets the latest session stats (connection counts by application).
    /// </summary>
    public async Task<List<SessionStatsRow>> GetLatestSessionStatsAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of session_stats.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var sessionRelation = await HotTableHasServerAsync(connection, "session_stats", serverId) ? "session_stats" : "v_session_stats";
        command.CommandText = $@"
SELECT program_name, connection_count, running_count, sleeping_count, dormant_count,
       total_cpu_time_ms, total_reads, total_writes, total_logical_reads,
       collection_time
FROM {sessionRelation}
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM {sessionRelation} WHERE server_id = $1)
ORDER BY connection_count DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<SessionStatsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new SessionStatsRow
            {
                ProgramName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                ConnectionCount = reader.IsDBNull(1) ? 0 : ToInt64(reader.GetValue(1)),
                RunningCount = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                SleepingCount = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                DormantCount = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                TotalCpuTimeMs = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5)),
                TotalReads = reader.IsDBNull(6) ? 0 : ToInt64(reader.GetValue(6)),
                TotalWrites = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
                TotalLogicalReads = reader.IsDBNull(8) ? 0 : ToInt64(reader.GetValue(8)),
                CollectionTime = reader.GetDateTime(9)
            });
        }

        return items;
    }

    /// <summary>
    /// The host platform the newest <c>server_properties</c> row that carries one recorded (#7416 item 1): the one stored
    /// fact that says whether this is SQL Server on Linux. Null when none was ever stored. It lives here, not in
    /// <c>LocalDataService.SystemEvents.cs</c>, because that file's grid reads carry no row cap and a data-start
    /// test keeps it free of <c>LIMIT</c>. Darling twin: <c>DarlingSystemHealthReader.GetHostOsVersionAsync</c>.
    /// </summary>
    public async Task<string?> GetHostOsVersionAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT host_os_version
FROM v_server_properties
WHERE server_id = $1
AND   host_os_version IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() as string;
    }
}

public class ServerPropertiesRow
{
    public string Edition { get; set; } = "";
    public string ProductVersion { get; set; } = "";
    public string ProductLevel { get; set; } = "";
    public string ProductUpdateLevel { get; set; } = "";
    public int EngineEdition { get; set; }
    public int CpuCount { get; set; }
    public int HyperthreadRatio { get; set; }
    public long PhysicalMemoryMb { get; set; }
    public int SocketCount { get; set; }
    public int CoresPerSocket { get; set; }
    public bool IsHadrEnabled { get; set; }
    public bool IsClustered { get; set; }
    public string EnterpriseFeatures { get; set; } = "";
    public string ServiceObjective { get; set; } = "";
    public DateTime CollectionTime { get; set; }

    /// <summary>The UTC offset IN FORCE at <see cref="CollectionTime"/> (v42); null on a pre-v42 snapshot.</summary>
    public int? UtcOffsetMinutes { get; set; }

    /// <summary>The engine's own time-zone name from <c>CURRENT_TIMEZONE_ID()</c> (v63, #3653 item 13, Q8); null
    /// where the engine cannot say — every SQL Server before 2022 — which is a real value, not a miss.</summary>
    public string? TimeZoneId { get; set; }

    /// <summary>The vCore count parsed from an Azure SQL Database's service objective (null off Azure SQL Database,
    /// and for a DTU-model objective or an elastic pool, which name no vCores).</summary>
    public int? VcoreCount { get; set; }

    /// <summary>The instance start in the monitored server's LOCAL wall clock (<c>sys.dm_os_sys_info.sqlserver_start_time</c>, #11197); null when
    /// the engine did not report it. Naive: pair it with <see cref="UtcOffsetMinutes"/> and <see cref="TimeZoneId"/> to place it in UTC.</summary>
    public DateTime? SqlServerStartTime { get; set; }
}

public class DatabaseSizeStatsRow
{
    public string DatabaseName { get; set; } = "";
    public string FileName { get; set; } = "";
    public string FileTypeDesc { get; set; } = "";
    public string PhysicalName { get; set; } = "";
    /// <summary>Null for the LOG file of an Azure SQL Database Hyperscale database (the log service): see
    /// <see cref="PerformanceMonitor.Common.HyperscaleLogSize"/>. The growth and ceiling are null with it.</summary>
    public double? TotalSizeMb { get; set; }
    /// <summary>Null when the store holds no used space for the row: a row stored before the allocated/used fix for
    /// another database on an Azure SQL Database server, or a file whose probe failed. It is not 0 MB used.</summary>
    public double? UsedSizeMb { get; set; }
    public double? AutoGrowthMb { get; set; }
    public double? MaxSizeMb { get; set; }
    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public string? VolumeMountPoint { get; set; }
    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public double? VolumeTotalMb { get; set; }
    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public double? VolumeFreeMb { get; set; }
    public DateTime CollectionTime { get; set; }
    /// <summary>The file id; null for the one row another database on an Azure SQL Database server gets.</summary>
    public int? FileId { get; set; }
    /// <summary>True when the file grows by a percentage (<see cref="GrowthPct"/>) rather than a fixed MB step; null when the store does not say.</summary>
    public bool? IsPercentGrowth { get; set; }
    /// <summary>The percent step of a percent-growth file; null for a fixed-step file or when the store does not say.</summary>
    public double? GrowthPct { get; set; }

    /// <summary>True for the one row another database on an Azure SQL Database server gets: it holds the database's
    /// data size, and its log size is not reported. See <see cref="PerformanceMonitor.Common.AzureSiblingDatabaseSize"/>.</summary>
    public bool IsAzureSiblingRow => PerformanceMonitor.Common.AzureSiblingDatabaseSize.IsSiblingRow(FileId, FileName);
}

public class SessionStatsRow
{
    public string ProgramName { get; set; } = "";
    public long ConnectionCount { get; set; }
    public int RunningCount { get; set; }
    public int SleepingCount { get; set; }
    public int DormantCount { get; set; }
    public long TotalCpuTimeMs { get; set; }
    public long TotalReads { get; set; }
    public long TotalWrites { get; set; }
    public long TotalLogicalReads { get; set; }
    public DateTime CollectionTime { get; set; }
}
