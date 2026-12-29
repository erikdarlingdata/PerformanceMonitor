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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Inventory facts. Every value needs no special permission, so any connected login succeeds, even an Azure SQL DB one lacking VIEW
    /// DATABASE STATE. Hardware columns are typed NULLs that keep the reader's column order.
    /// <see cref="HardwareQueryText"/> fills them, so that sys.dm_os_sys_info is never referenced here and a permission
    /// gap cannot sink the row (#1535).
    /// </summary>
    internal const string InventoryQueryText = @"
DECLARE
    @storage_sql nvarchar(max) =
        CASE
            WHEN CONVERT(integer, SERVERPROPERTY('EngineEdition')) = 5
            THEN N'SELECT @gb = SUM(CAST(size AS bigint)) * 8.0 / 1024.0 / 1024.0 FROM sys.database_files'
            ELSE N'SELECT @gb = SUM(CAST(size AS bigint)) * 8.0 / 1024.0 / 1024.0 FROM sys.master_files'
        END,
    @storage_gb decimal(19,2),
    @host_os nvarchar(256),
    @ag_role nvarchar(20) = N'Standalone';

EXEC sys.sp_executesql @storage_sql, N'@gb decimal(19,2) OUTPUT', @gb = @storage_gb OUTPUT;

IF OBJECT_ID(N'sys.dm_os_host_info', N'V') IS NOT NULL
    EXEC sys.sp_executesql N'SELECT @os = host_distribution FROM sys.dm_os_host_info',
        N'@os nvarchar(256) OUTPUT', @os = @host_os OUTPUT;

IF @host_os IS NULL
BEGIN
    DECLARE @ver nvarchar(4000) = @@VERSION;
    DECLARE @on_pos integer = CHARINDEX(N' on ', @ver);
    IF @on_pos > 0
        SET @host_os = LTRIM(SUBSTRING(@ver, @on_pos + 4, LEN(@ver)));
END;

/* Availability Group replica role. The DMV is referenced only inside
   OBJECT_ID-guarded dynamic SQL, so this batch still compiles on Azure SQL
   Database and non-AG instances — both leave @ag_role at 'Standalone' (#980). */
IF CONVERT(integer, ISNULL(SERVERPROPERTY('IsHadrEnabled'), 0)) = 1
   AND OBJECT_ID(N'sys.dm_hadr_availability_replica_states') IS NOT NULL
BEGIN
    DECLARE @ag_detected nvarchar(20);
    EXEC sys.sp_executesql N'
        SELECT @r = CASE
            WHEN MAX(CASE WHEN ars.role = 1 THEN 1 ELSE 0 END) = 1 THEN N''Primary''
            WHEN MAX(CASE WHEN ars.role = 2 THEN 1 ELSE 0 END) = 1 THEN N''Secondary''
            ELSE N''Standalone'' END
        FROM sys.dm_hadr_availability_replica_states AS ars
        WHERE ars.is_local = 1;',
        N'@r nvarchar(20) OUTPUT', @r = @ag_detected OUTPUT;
    SET @ag_role = ISNULL(@ag_detected, N'Standalone');
END;

SELECT
    /* Azure SQL DB reports the legacy 'SQL Azure' for SERVERPROPERTY('Edition');
       show the actual product name + service tier (e.g. 'Azure SQL Database
       (General Purpose)') instead. */
    CASE
        WHEN CONVERT(integer, SERVERPROPERTY('EngineEdition')) = 5
        THEN N'Azure SQL Database'
             + ISNULL(N' (' +
                 CASE CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Edition'))
                     WHEN N'GeneralPurpose'   THEN N'General Purpose'
                     WHEN N'BusinessCritical' THEN N'Business Critical'
                     ELSE CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Edition'))
                 END + N')', N'')
        ELSE CONVERT(nvarchar(256), SERVERPROPERTY('Edition'))
    END,
    CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')),
    CONVERT(nvarchar(128), SERVERPROPERTY('ProductLevel')),
    CONVERT(nvarchar(128), SERVERPROPERTY('ProductUpdateLevel')),
    CONVERT(integer, NULL),
    CONVERT(bigint, NULL),
    CONVERT(datetime, NULL),
    @storage_gb,
    CONVERT(integer, NULL),
    CONVERT(integer, NULL),
    CONVERT(integer, SERVERPROPERTY('EngineEdition')),
    CONVERT(integer, SERVERPROPERTY('IsHadrEnabled')),
    CONVERT(integer, SERVERPROPERTY('IsClustered')),
    @host_os,
    @ag_role;";

    /// <summary>
    /// Hardware facts need VIEW SERVER STATE (VIEW DATABASE STATE on Azure SQL DB), so they are a separate best-effort read (#1535).
    /// The uptime is two tick counts of one DMV row, and this subtracts it from a UTC instant, so no DST shift enters it (#7176).
    /// </summary>
    internal static DateTime StartUtcFromUptimeSeconds(double uptimeSeconds, DateTime utcNow) => utcNow.AddSeconds(-uptimeSeconds);

    internal const string HardwareQueryText =
        "SELECT cpu_count, CONVERT(bigint, ROUND(physical_memory_kb / 1024.0, 0)), sqlserver_start_time, socket_count, cores_per_socket, (ms_ticks - sqlserver_start_time_ms_ticks) / 1000, virtual_machine_type_desc FROM sys.dm_os_sys_info;";

    /// <summary>
    /// Queries a SQL Server directly for its properties. Inventory facts come from a permission-free query and hardware facts from a separate
    /// best-effort read of sys.dm_os_sys_info, so a login without VIEW DATABASE STATE still gets the inventory row with
    /// <see cref="ServerPropertyRow.HardwareUnavailableReason"/> set. Works from any database context.
    /// </summary>
    public static async Task<ServerPropertyRow> GetServerPropertiesLiveAsync(string connectionString, System.Threading.CancellationToken cancellationToken = default)
    {
        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        ServerPropertyRow result;

        // Inventory read. Scoped closed in a using(...) block BEFORE the hardware read opens: the
        // connection has no MARS, so an overlapping second reader would throw (#1535/#1589).
        using (var command = new SqlCommand(InventoryQueryText, connection) { CommandTimeout = 30 })
        using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
                return new ServerPropertyRow();

            var version = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var level = reader.IsDBNull(2) ? "" : reader.GetString(2);
            var updateLevel = reader.IsDBNull(3) ? null : reader.GetString(3);
            var versionDisplay = !string.IsNullOrEmpty(updateLevel)
                ? $"{version} - {updateLevel}"
                : $"{version} - {level}";

            result = new ServerPropertyRow
            {
                Edition = reader.IsDBNull(0) ? "" : reader.GetString(0),
                ProductVersion = versionDisplay,
                CpuCount = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                PhysicalMemoryMb = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                SqlServerStartTime = reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                StorageTotalGb = reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)),
                SocketCount = reader.IsDBNull(8) ? null : Convert.ToInt32(reader.GetValue(8)),
                CoresPerSocket = reader.IsDBNull(9) ? null : Convert.ToInt32(reader.GetValue(9)),
                EngineEdition = reader.IsDBNull(10) ? 0 : Convert.ToInt32(reader.GetValue(10)),
                IsHadrEnabled = reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11)) == 1,
                IsClustered = reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)) == 1,
                HostOsVersion = HostOsText.Clean(reader.IsDBNull(13) ? null : reader.GetString(13)),
                AgReplicaRole = reader.IsDBNull(14) ? "Standalone" : reader.GetString(14),
                LastUpdated = DateTime.UtcNow
            };
        }

        // Hardware read: best-effort in its OWN try/catch. sys.dm_os_sys_info needs VIEW SERVER STATE
        // (VIEW DATABASE STATE on Azure SQL DB); a login without it loses only these fields, and the
        // inventory row above still renders edition/version/storage (#1535).
        try
        {
            using var hardwareCommand = new SqlCommand(HardwareQueryText, connection) { CommandTimeout = 30 };
            using var hardwareReader = await hardwareCommand.ExecuteReaderAsync(cancellationToken);
            if (await hardwareReader.ReadAsync(cancellationToken))
            {
                result.CpuCount = hardwareReader.IsDBNull(0) ? 0 : Convert.ToInt32(hardwareReader.GetValue(0));
                result.PhysicalMemoryMb = hardwareReader.IsDBNull(1) ? 0L : Convert.ToInt64(hardwareReader.GetValue(1));
                result.SqlServerStartTime = hardwareReader.IsDBNull(2) ? null : hardwareReader.GetDateTime(2);
                result.SocketCount = hardwareReader.IsDBNull(3) ? null : Convert.ToInt32(hardwareReader.GetValue(3));
                result.CoresPerSocket = hardwareReader.IsDBNull(4) ? null : Convert.ToInt32(hardwareReader.GetValue(4));
                result.VirtualMachineType = hardwareReader.IsDBNull(6) ? null : hardwareReader.GetString(6);
                result.SqlServerStartUtc = hardwareReader.IsDBNull(5) ? null : StartUtcFromUptimeSeconds(Convert.ToDouble(hardwareReader.GetValue(5)), DateTime.UtcNow);
            }
        }
        catch (SqlException ex) when (!cancellationToken.IsCancellationRequested)
        {
            result.HardwareUnavailableReason = HardwareUnavailableNote;
            AppLogger.Warn("FinOps", $"Hardware inventory unavailable for '{connection.DataSource}': {ex.Message}");
        }

        return result;
    }

    /// <summary>The Hardware Note of an inventory row whose hardware read was denied: set here when the live read's
    /// sys.dm_os_sys_info query fails, and by <see cref="FinOpsServerInventory.FromCollected"/> for a collected row the
    /// collector stored with no CPU count and no memory, which is what it stores after the same denial.</summary>
    internal const string HardwareUnavailableNote =
        "Hardware inventory (CPU, memory, sockets) unavailable - the monitoring login likely lacks VIEW DATABASE STATE on this database.";

    /// <summary>
    /// The relation a newest-row lookup reads for <paramref name="serverIds"/> (#7014): the hot <paramref name="table"/>, plus the archive view
    /// <paramref name="view"/> restricted to servers with no hot row (collection stopped and archival moved every row out), so such a server
    /// still shows its last values. With no such server the archive is not read. The ids are ints from this process, never text.
    /// <paramref name="columns"/> is a literal column list from this file.
    /// </summary>
    private static async Task<string> HotFirstRelationAsync(LockedConnection connection, List<int> serverIds, string table, string view, string columns)
    {
        var hotIds = new HashSet<int>();
        using (var hot = connection.CreateCommand())
        {
            hot.CommandText = "SELECT DISTINCT server_id FROM " + table;
            using var reader = await hot.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                hotIds.Add(Convert.ToInt32(reader.GetValue(0)));
        }

        var archiveOnly = serverIds.Where(id => !hotIds.Contains(id)).ToList();
        if (archiveOnly.Count == 0)
            return "(SELECT " + columns + " FROM " + table + ")";

        return "(SELECT " + columns + " FROM " + table + " UNION ALL SELECT " + columns + " FROM " + view
            + " WHERE server_id IN (" + string.Join(", ", archiveOnly) + "))";
    }

    /// <summary>The replica role of each server's newest Availability Group snapshot in <paramref name="agRelation"/> (#13616): a failover stores no
    /// properties row, so a snapshot newer than that row decides the role. The primary of any group reads PRIMARY, RESOLVING and an unknown role
    /// are neither. The caller joins it on <c>collection_time</c> at or after the properties row's.</summary>
    private static string NewestAgRoleSql(string agRelation) => @"SELECT server_id, collection_time, MIN(role_desc) AS role
    FROM " + agRelation + @"
    WHERE is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
    GROUP BY server_id, collection_time
    QUALIFY ROW_NUMBER() OVER (PARTITION BY server_id ORDER BY collection_time DESC) = 1";

    /// <summary>The servers whose newest link snapshot in <paramref name="linkRelation"/> has a local group as the secondary of a distributed group
    /// (#13748, <see cref="DistributedGroupRole"/>), and when it was taken. <c>other_primary_at</c> is the time of the newest group snapshot in
    /// <paramref name="agRelation"/> when a local primary group there is not such a secondary, which leaves the server a primary. A group snapshot
    /// more than an hour older than the link snapshot does not count (#13879). A server with a local group that is only the primary in the link
    /// snapshot itself is not in the result, nor is one whose later link run in <paramref name="logRelation"/> found no distributed group.</summary>
    private static string ForwardersSql(string agRelation, string linkRelation, string logRelation) => @"SELECT f.server_id, f.collection_time, MAX(g.collection_time) AS other_primary_at
    FROM (
        SELECT server_id, collection_time, LIST(lower(member_ag_name)) FILTER (WHERE role_desc = 'SECONDARY') AS groups,
            LIST(lower(member_ag_name)) FILTER (WHERE role_desc = 'PRIMARY') AS primary_groups
        FROM " + linkRelation + @"
        WHERE is_local
        AND   role_desc IN ('PRIMARY', 'SECONDARY')
        GROUP BY server_id, collection_time
        QUALIFY ROW_NUMBER() OVER (PARTITION BY server_id ORDER BY collection_time DESC) = 1
    ) AS f
    LEFT JOIN (
        SELECT server_id, collection_time, role_desc, ag_name
        FROM " + agRelation + @"
        WHERE is_local
        QUALIFY RANK() OVER (PARTITION BY server_id ORDER BY collection_time DESC) = 1
    ) AS g
      ON  g.server_id = f.server_id
      AND g.collection_time >= f.collection_time - INTERVAL '1 hour'
      AND g.role_desc = 'PRIMARY'
      AND NOT list_contains(f.groups, lower(g.ag_name))
    WHERE f.groups IS NOT NULL
    AND   (f.primary_groups IS NULL OR list_has_all(f.groups, f.primary_groups))
    AND   NOT EXISTS (
        SELECT 1
        FROM " + logRelation + @" AS g
        WHERE g.server_id = f.server_id
        AND   g.collection_time > f.collection_time
        AND   g.collector_name = 'dag_link_states'
        AND   " + DistributedGroupRole.EmptyRunSql + @")
    GROUP BY f.server_id, f.collection_time";

    /// <summary>#13748: whether a server whose own read says Primary gets its data through a distributed group. Asked for such a server only.</summary>
    internal async Task<bool> IsDistributedForwarderAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        const string Recent = " WHERE server_id = $1 AND collection_time >= $2)";
        command.CommandText = "SELECT COUNT(*) FROM (" + ForwardersSql("(SELECT * FROM v_ag_replica_states" + Recent, "(SELECT * FROM v_dag_link_states" + Recent, "(SELECT * FROM v_collection_log" + Recent)
            + ") AS f WHERE f.other_primary_at IS NULL";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-1) });
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>One fleet server's overlay metrics — <see cref="GetServerMetricsAsync"/>'s per-server result.</summary>
    public readonly record struct ServerMetricsRow(
        decimal? AvgCpuPct, decimal? StorageTotalGb, int? IdleDbCount, string? ProvisioningStatus, int? HealthScore = null)
    {
        /// <summary>The role of the newest Availability Group snapshot since the properties row, in the live read's words, or null, and when it
        /// was taken (UTC).</summary>
        public (string? Role, DateTime AtUtc) AgRole { get; init; }

        /// <summary>When the link snapshot was taken that makes this server, as the primary of its own group, a secondary through a distributed
        /// group (UTC, #13748), or null. Set whatever the stored group role is, which can be older than a failover (#13879).</summary>
        public DateTime? ForwarderAtUtc { get; init; }

        /// <summary>The stored role that <see cref="ProvisioningStatus"/> goes by, or null when the store has none.</summary>
        public string? VerdictRole { get; init; }
    }

    /// <summary>
    /// Collected metrics for every server in the local DuckDB in one read (#4227). A server with a <c>server_properties</c> row and no
    /// source rows still gets an entry, all fields null. The set comes from <c>server_properties</c>, not
    /// <c>servers</c>, which nothing in this SKU inserts into.
    /// A removed server stays until retention purges it, which is harmless because callers look up by their own server ids.
    /// </summary>
    public async Task<Dictionary<int, ServerMetricsRow>> GetServerMetricsAsync()
    {
        using var _profiler = Helpers.MethodProfiler.StartTiming("FinOps-ServerInventory-Store");

        /* #14022: one connection for every statement of this read, so it waits for the store lock once. Nothing below may open another. */
        using var connection = await OpenConnectionAsync(_profiler.Phases, System.Threading.CancellationToken.None);

        /* The servers that meet the idle-coverage rule. A fleet with none gets an empty set, which no server is in. */
        var idleCovered = await IdleCoveredServerIdsAsync(connection, DateTime.UtcNow, serverId: null);
        var idleCoverageSql = idleCovered.Count == 0
            ? "SELECT server_id FROM known_servers WHERE false"
            : "SELECT * FROM (VALUES " + string.Join(", ", idleCovered.Select(id => "(" + id + ")")) + ") AS c(server_id)";

        using var command = connection.CreateCommand();

        var cpuCutoff = DateTime.UtcNow.AddHours(-24);
        var idleCutoff = DateTime.UtcNow.AddDays(-7);

        /* #7014: the newest-row lookups below (memory, size snapshot, properties) have no time bound, so through the v_ views they
           scanned every archived row of those tables, and database_size_stats holds a row per database per collection. Each reads the
           hot table for a server that still has rows there and the archive view only for a server whose rows are all archived
           (collection stopped), which still shows its last values, as the Utilization card does (#7000). The set of servers keeps the
           view: a server known only from the archive must still be listed, and the properties archive is one narrow row per collection. */
        var knownIds = new List<int>();
        using (var known = connection.CreateCommand())
        {
            known.CommandText = "SELECT DISTINCT server_id FROM v_server_properties ORDER BY server_id";
            using var knownReader = await known.ExecuteReaderAsync();
            while (await knownReader.ReadAsync())
                knownIds.Add(Convert.ToInt32(knownReader.GetValue(0)));
        }

        if (knownIds.Count == 0)
            return [];

        var knownServersSql = "SELECT * FROM (VALUES " + string.Join(", ", knownIds.Select(id => "(" + id + ")")) + ") AS k(server_id)";
        var memoryRelation = await HotFirstRelationAsync(connection, knownIds, "memory_stats", "v_memory_stats",
            "server_id, collection_time, max_workers_count, current_workers_count, total_physical_memory_mb, buffer_pool_mb, total_server_memory_mb, target_server_memory_mb");
        var sizeRelation = await HotFirstRelationAsync(connection, knownIds, "database_size_stats", "v_database_size_stats",
            "server_id, collection_time, database_name, total_size_mb, used_size_mb");
        var propertiesRelation = await HotFirstRelationAsync(connection, knownIds, "server_properties", "v_server_properties",
            "server_id, collection_time, engine_edition, edition, ag_replica_role");
        var agRelation = await HotFirstRelationAsync(connection, knownIds, "ag_replica_states", "v_ag_replica_states",
            "server_id, collection_time, is_local, role_desc, ag_name");
        var linkRelation = await HotFirstRelationAsync(connection, knownIds, "dag_link_states", "v_dag_link_states",
            "server_id, collection_time, is_local, role_desc, member_ag_name");
        var logRelation = await HotFirstRelationAsync(connection, knownIds, "collection_log", "v_collection_log",
            "server_id, collection_time, collector_name, status, rows_collected");

        command.CommandText = @"
WITH known_servers AS (
    " + knownServersSql + @"
),
ag_role AS (
    " + NewestAgRoleSql(agRelation) + @"
),
forwarders AS (
    " + ForwardersSql(agRelation, linkRelation, logRelation) + @"
),
cpu_24h AS (
    SELECT
        server_id,
        AVG(CAST(sqlserver_cpu_utilization AS DECIMAL(5,2))) AS avg_cpu_pct,
        MAX(sqlserver_cpu_utilization) AS max_cpu_pct,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) AS p95_cpu_pct,
        COUNT(*) AS cpu_samples
    FROM v_cpu_utilization_stats
    WHERE collection_time >= $1
    GROUP BY server_id
),
/* The worker counts feed the verdict (memory_ratio used to feed this read's own CASE, and that CASE was the #2246 bug), and the
   physical memory and buffer pool of the same newest row feed the health score, exactly as the Utilization read takes them
   (GetUtilizationEfficiencyAsync). mem_time is NULL for a server with no memory row in the 24 hours, so an old reading decides neither the
   verdict nor the score (#13443). */
mem_latest AS (
    SELECT
        s.server_id,
        latest.max_workers_count,
        latest.current_workers_count,
        latest.total_physical_memory_mb,
        latest.buffer_pool_mb,
        latest.total_server_memory_mb,
        latest.target_server_memory_mb,
        latest.collection_time AS mem_time
    FROM known_servers s
    LEFT JOIN LATERAL (
        SELECT max_workers_count, current_workers_count, total_physical_memory_mb, buffer_pool_mb, total_server_memory_mb, target_server_memory_mb, collection_time
        FROM " + memoryRelation + @"
        WHERE server_id = s.server_id
        AND   collection_time >= $1
        ORDER BY collection_time DESC
        LIMIT 1
    ) AS latest ON true
),
/* Same workspace-memory pressure signals as the drill-down read, so the INVENTORY GRID cannot classify a
   server by a rule the drill-down no longer uses (#2246 — this grid is the screen the field report was
   looking at). */
grants AS (
    SELECT
        server_id,
        MAX(waiter_count) AS max_grant_waiters,
        SUM(COALESCE(timeout_error_count_delta, 0)) AS grant_timeouts,
        SUM(COALESCE(forced_grant_count_delta, 0)) AS forced_grants,
        MAX(100.0 * granted_memory_mb / NULLIF(target_memory_mb, 0)) AS grant_utilization_pct
    FROM v_memory_grant_stats
    WHERE collection_time >= $1
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
    GROUP BY server_id
),
/* The latest size-snapshot TIME per server, shared by storage_totals (sums every database at that instant)
   and latest_dbs (the idle check's known-databases universe) so neither re-derives it. */
size_latest AS (
    SELECT
        s.server_id,
        latest_time.collection_time
    FROM known_servers s
    LEFT JOIN LATERAL (
        SELECT collection_time
        FROM " + sizeRelation + @"
        WHERE server_id = s.server_id
        ORDER BY collection_time DESC
        LIMIT 1
    ) AS latest_time ON true
),
storage_totals AS (
    SELECT
        sl.server_id,
        SUM(vd.total_size_mb) / 1024.0 AS total_storage_gb,
        /* The allocated and free totals the Utilization tab scores storage from (DatabaseSizeRow.AllocatedTotalMb and FreeTotalMb over the
           same newest snapshot): a row with no total adds nothing to either, a row with no used size has no free space. */
        COALESCE(SUM(vd.total_size_mb), 0) AS alloc_mb,
        COALESCE(SUM(CASE WHEN vd.total_size_mb IS NOT NULL AND vd.used_size_mb IS NOT NULL THEN vd.total_size_mb - vd.used_size_mb END), 0) AS free_mb
    FROM size_latest sl
    JOIN " + sizeRelation + @" vd
      ON vd.server_id = sl.server_id
     AND vd.collection_time = sl.collection_time
    GROUP BY sl.server_id
),
latest_dbs AS (
    SELECT DISTINCT
        sl.server_id,
        vd.database_name
    FROM size_latest sl
    JOIN " + sizeRelation + @" vd
      ON vd.server_id = sl.server_id
     AND vd.collection_time = sl.collection_time
    WHERE vd.database_name NOT IN ('master', 'model', 'msdb', 'tempdb', 'PerformanceMonitor')
),
active_dbs AS (
    SELECT DISTINCT server_id, database_name
    FROM v_query_stats
    WHERE collection_time >= $2
    AND   delta_execution_count > 0
),
/* The recommendation row's coverage rule (IdleCoveredServerIdsAsync, shared with HasQueryStatsCoverageAsync): a database is called idle for 7
   days only when the oldest query-stats sample is at least 7 days old AND each of the 7 complete UTC days before today holds a sample; today
   is not required. The servers that meet it are worked out before this statement, from a windowed scan and, where it cannot settle a
   server, a bounded probe (#7014, #14013). A server without that coverage has no idle_dbs row, so its count is NULL (a dash), never a count made
   from a window nothing watched. Covered servers count 0 when nothing is idle. */
idle_coverage AS (
    " + idleCoverageSql + @"
),
idle_dbs AS (
    SELECT
        ld.server_id,
        COUNT(*) FILTER (WHERE ad.database_name IS NULL) AS idle_db_count
    FROM latest_dbs ld
    JOIN idle_coverage ic ON ic.server_id = ld.server_id
    LEFT JOIN active_dbs ad
      ON ad.server_id = ld.server_id
     AND ad.database_name = ld.database_name
    GROUP BY ld.server_id
)
SELECT
    s.server_id,
    c.avg_cpu_pct,
    st.total_storage_gb,
    id.idle_db_count,
    c.max_cpu_pct,
    c.p95_cpu_pct,
    COALESCE(m.max_workers_count, 0),
    m.current_workers_count,
    g.max_grant_waiters,
    g.grant_timeouts,
    g.forced_grants,
    g.grant_utilization_pct,
    props.engine_edition,
    props.edition,
    m.total_physical_memory_mb,
    m.buffer_pool_mb,
    m.mem_time,
    st.alloc_mb,
    st.free_mb,
    c.cpu_samples,
    m.total_server_memory_mb,
    CASE WHEN dag.server_id IS NOT NULL AND upper(COALESCE(ag_role.role, props.ag_replica_role)) = 'PRIMARY' THEN '" + DistributedGroupRole.SecondaryRole + @"' ELSE COALESCE(ag_role.role, props.ag_replica_role) END,
    m.target_server_memory_mb,
    ag_role.role,
    ag_role.collection_time,
    dag.collection_time
FROM known_servers s
LEFT JOIN LATERAL (
    SELECT collection_time, engine_edition, edition, ag_replica_role
    FROM " + propertiesRelation + @"
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS props ON true
LEFT JOIN ag_role ON ag_role.server_id = s.server_id AND ag_role.collection_time >= props.collection_time
LEFT JOIN forwarders dag
  ON  dag.server_id = s.server_id
  AND dag.collection_time >= COALESCE(ag_role.collection_time, props.collection_time) - INTERVAL '1 hour'
  AND (dag.other_primary_at IS NULL OR dag.other_primary_at < props.collection_time - INTERVAL '1 hour')
LEFT JOIN cpu_24h c ON c.server_id = s.server_id
LEFT JOIN mem_latest m ON m.server_id = s.server_id
LEFT JOIN storage_totals st ON st.server_id = s.server_id
LEFT JOIN idle_dbs id ON id.server_id = s.server_id
LEFT JOIN grants g ON g.server_id = s.server_id";

        command.Parameters.Add(new DuckDBParameter { Value = cpuCutoff });
        command.Parameters.Add(new DuckDBParameter { Value = idleCutoff });

        var results = new Dictionary<int, ServerMetricsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var serverId = Convert.ToInt32(reader.GetValue(0));

            /* The verdict is computed HERE rather than as a SQL CASE, so this grid and the drill-down cannot
               disagree — they now call the same predicate. The old inline CASE was copies 5 and 6 of the
               ratio bug, on the screen the field report was actually looking at (#2246). */
            var status = FleetProvisioningStatusFor(reader);

            results[serverId] = new ServerMetricsRow(
                reader.IsDBNull(1) ? null : Convert.ToDecimal(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3)),
                status,
                FleetHealthScoreFor(reader))
            {
                AgRole = reader.IsDBNull(23)
                    ? default
                    : (reader.GetString(23) != "PRIMARY" ? "Secondary" : reader.IsDBNull(25) ? "Primary" : DistributedGroupRole.SecondaryRole, DateTime.SpecifyKind(reader.GetDateTime(24), DateTimeKind.Utc)),
                ForwarderAtUtc = reader.IsDBNull(25) ? null : DateTime.SpecifyKind(reader.GetDateTime(25), DateTimeKind.Utc),
                VerdictRole = reader.IsDBNull(21) ? null : reader.GetString(21),
            };
        }

        return results;
    }

    /// <summary>
    /// The inventory health score for one fleet-read row, the same score and inputs as the Utilization tab
    /// (<see cref="FinOpsHealthCalculator.Score"/>).
    /// Null (Not collected) with no CPU sample in the window or no memory row.
    /// </summary>
    internal static int? FleetHealthScoreFor(System.Data.Common.DbDataReader reader)
    {
        if (reader.IsDBNull(1) || reader.IsDBNull(16)) return null;

        var allocatedMb = reader.IsDBNull(17) ? 0m : Convert.ToDecimal(reader.GetValue(17));
        var freeMb = reader.IsDBNull(18) ? 0m : Convert.ToDecimal(reader.GetValue(18));
        return FinOpsHealthCalculator.Score(
            hasCpuSample: true,
            p95CpuPct: reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)),
            physicalMemoryMb: reader.IsDBNull(14) ? 0 : Convert.ToInt32(reader.GetValue(14)),
            bufferPoolMb: reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15)),
            freeSpacePct: FinOpsHealthCalculator.FreeSpacePct(allocatedMb, freeMb));
    }

    /// <summary>
    /// The provisioning verdict for one fleet-read row, null when the 24-hour window has no CPU sample: judging zeros would call the server
    /// OVER_PROVISIONED. See <c>Evaluate</c> for the verdicts (#7705, #6139).
    /// </summary>
    internal static string? FleetProvisioningStatusFor(System.Data.Common.DbDataReader reader)
    {
        if (reader.IsDBNull(1)) return null;

        return ProvisioningVerdict.Evaluate(
            avgCpuPercent: Convert.ToDecimal(reader.GetValue(1)),
            maxCpuPercent: reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
            p95CpuPercent: reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)),
            maxGrantWaiters: reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8)),
            grantTimeouts: reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9)),
            forcedGrants: reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10)),
            grantUtilizationPercent: reader.IsDBNull(11) ? 0m : Convert.ToDecimal(reader.GetValue(11)),
            maxWorkers: reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
            currentWorkers: reader.IsDBNull(7) ? (int?)null : Convert.ToInt32(reader.GetValue(7)),
            engineEdition: reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)),
            edition: reader.IsDBNull(13) ? null : reader.GetString(13),
            cpuSamples: reader.IsDBNull(19) ? 0L : ToInt64(reader.GetValue(19)),
            stolenMemory: new StolenMemory(
                reader.IsDBNull(20) ? 0 : Convert.ToInt32(reader.GetValue(20)),
                reader.IsDBNull(22) ? 0 : Convert.ToInt32(reader.GetValue(22)),
                reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15))),
            isAgSecondary: ProvisioningVerdict.IsSecondaryReplicaRole(reader.IsDBNull(21) ? null : reader.GetString(21)));
    }
}
