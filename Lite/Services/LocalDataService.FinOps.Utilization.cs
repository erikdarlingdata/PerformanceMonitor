/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>True when the hot table (not its archive view) holds a row for the server: any row, or with
    /// <paramref name="collectedAtOrBeforeUtc"/> a row whose collection_time is at or before it, which is the row a newest-snapshot
    /// read bounded at that instant answers from. <paramref name="table"/> is a literal from this file, never user text.</summary>
    private static async Task<bool> HotTableHasServerAsync(LockedConnection connection, string table, int serverId, DateTime? collectedAtOrBeforeUtc = null)
    {
        using var probe = connection.CreateCommand();
        probe.CommandText = "SELECT EXISTS (SELECT 1 FROM " + table + " WHERE server_id = $1" + (collectedAtOrBeforeUtc.HasValue ? " AND collection_time <= $2" : "") + ")";
        probe.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (collectedAtOrBeforeUtc is { } bound)
            probe.Parameters.Add(new DuckDBParameter { Value = bound });
        return Convert.ToBoolean(await probe.ExecuteScalarAsync());
    }

    /// <summary>The predicate that keeps one snapshot of <paramref name="relation"/>: the server's newest, or with
    /// <paramref name="asOfUtc"/> its newest at or before that time (#13582), searched from <c>$first</c> to <c>$first+1</c>
    /// (<see cref="AddAsOf"/>). An as-of read uses the archive view: the time range prunes its files. $1 is the server.</summary>
    private static string NewestSnapshotClause(string relation, DateTime? asOfUtc, int first = 2)
    {
        if (asOfUtc is null)
            return $"collection_time = (SELECT MAX(collection_time) FROM {relation} WHERE server_id = $1)";
        var range = $"collection_time >= ${first} AND collection_time <= ${first + 1}";
        return $"{range} AND collection_time = (SELECT MAX(collection_time) FROM {relation} WHERE server_id = $1 AND {range})";
    }

    /// <summary>Adds the two search bounds of <see cref="NewestSnapshotClause"/>; nothing without an as-of time.</summary>
    private static void AddAsOf(DuckDBCommand command, DateTime? asOfUtc, TimeSpan lookback)
    {
        if (asOfUtc is not DateTime at) return;
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(at - lookback, DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
    }

    /// <summary>#7216: the relation that answers "the newest server_properties row that carries a utc_offset_minutes". Archival moves
    /// only OLDER rows out, so when the hot table holds a non-NULL offset for the server, the newest such row is in it and the view
    /// need not be read. Otherwise (a pre-v42 store whose rows predate the column, or a server whose rows are all archived) the view
    /// answers, as before. A bare hot-row probe would not decide this: a hot row with a NULL offset says nothing about the archive.</summary>
    internal static string ServerPropertiesWithOffsetRelation(bool hotHasOffset) => hotHasOffset ? "server_properties" : "v_server_properties";

    private static Task<string> ServerPropertiesWithOffsetRelationAsync(LockedConnection connection, int serverId)
        => ServerPropertiesWithOffsetRelationAsync(connection.CreateCommand(), serverId);

    internal static Task<string> ServerPropertiesWithOffsetRelationAsync(DuckDBConnection connection, int serverId)
        => ServerPropertiesWithOffsetRelationAsync(connection.CreateCommand(), serverId);

    private static async Task<string> ServerPropertiesWithOffsetRelationAsync(DuckDBCommand probe, int serverId)
    {
        using (probe)
        {
            probe.CommandText = "SELECT EXISTS (SELECT 1 FROM server_properties WHERE server_id = $1 AND utc_offset_minutes IS NOT NULL)";
            probe.Parameters.Add(new DuckDBParameter { Value = serverId });
            return ServerPropertiesWithOffsetRelation(Convert.ToBoolean(await probe.ExecuteScalarAsync()));
        }
    }

    /// <summary>
    /// Computes utilization efficiency from cpu_utilization_stats + memory_stats (last 24 hours).
    /// </summary>
    public async Task<UtilizationEfficiencyRow?> GetUtilizationEfficiencyAsync(int serverId, CancellationToken cancellationToken = default)
    {
        using var _q = TimeQuery("GetUtilizationEfficiencyAsync", "utilization efficiency stats");
        using var connection = await OpenConnectionAsync(null, cancellationToken);
        using var command = connection.CreateCommand();

        var cutoff = DateTime.UtcNow.AddHours(-24);

        /* #7000: the two "newest row" lookups below have no time bound, so through the v_ view they scanned every archived row of
           memory_stats and server_properties (96 rows with one archived day, 768 with eight, on a field-shaped store: it grows with
           the archive, not the window). The hot table holds the newest row of any server that is still being collected, so the
           view is read only for a server with no hot row (collection stopped and archival moved every row out), which still shows
           the last values it had. */
        var memoryRelation = await HotTableHasServerAsync(connection, "memory_stats", serverId) ? "memory_stats" : "v_memory_stats";
        var propertiesRelation = await HotTableHasServerAsync(connection, "server_properties", serverId) ? "server_properties" : "v_server_properties";

        command.CommandText = @"
WITH cpu_stats AS (
    SELECT
        AVG(CAST(sqlserver_cpu_utilization AS DECIMAL(5,2))) AS avg_cpu_pct,
        MAX(sqlserver_cpu_utilization) AS max_cpu_pct,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) AS p95_cpu_pct,
        COUNT(*) AS cpu_samples
    FROM v_cpu_utilization_stats
    WHERE server_id = $1
    AND   collection_time >= $2
),
mem_latest AS (
    SELECT
        total_server_memory_mb,
        target_server_memory_mb,
        total_physical_memory_mb,
        buffer_pool_mb,
        max_workers_count,
        current_workers_count,
        collection_time,
        CAST(total_server_memory_mb AS DECIMAL(10,2)) / NULLIF(target_server_memory_mb, 0) AS memory_ratio
    FROM " + memoryRelation + @"
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
),
/* cpu_count is the count CPU percent is measured against. On an Azure SQL Database (engine_edition 5) the stored cpu_count
   is the number of schedulers the database can see (a 1-vCore serverless database read 2), not what it is given, so there it
   is the vcore_count parsed from the service objective, and NULL for an objective that names no vCores (a DTU-model objective
   or an elastic pool): never the scheduler count. A Managed Instance (8) keeps cpu_count with its vCores recorded (#10566): its CPU
   percent is the ring buffer's, a share of the logical CPUs cpu_count counts. Every other edition reads as it always did. The same
   CASE is in the Darling read. */
server_info AS (
    SELECT CASE WHEN engine_edition = 5 THEN vcore_count WHEN engine_edition = 8 THEN cpu_count ELSE COALESCE(vcore_count, cpu_count) END AS cpu_count, engine_edition, edition, ag_replica_role
    FROM " + propertiesRelation + @"
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
),
/* Workspace-memory pressure, which is what being short of memory actually looks like: a query asked the
   resource semaphore for a grant and did not simply get it. Counts of events, so no threshold to tune
   (#2246). The utilization peak rides along to stop a CPU-quiet server that is straining its semaphore
   from being called idle. Same CTE as Darling's read, against the same column names. */
grants AS (
    SELECT
        MAX(waiter_count) AS max_grant_waiters,
        SUM(COALESCE(timeout_error_count_delta, 0)) AS grant_timeouts,
        SUM(COALESCE(forced_grant_count_delta, 0)) AS forced_grants,
        MAX(100.0 * granted_memory_mb / NULLIF(target_memory_mb, 0)) AS grant_utilization_pct
    FROM v_memory_grant_stats
    WHERE server_id = $1
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
    AND   collection_time >= $2
),
/* #13748: the roles below count the forwarder of a distributed group as a secondary. */
ag_local AS (
    SELECT collection_time, lower(ag_name) AS ag, role_desc
    FROM v_ag_replica_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
dag_local AS (
    SELECT collection_time, lower(member_ag_name) AS ag, role_desc
    FROM v_dag_link_states
    WHERE server_id = $1
    AND   collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
/* #14354: the link runs that found no distributed group. The second bound reads no log row for a server without a link row. */
dag_empty AS (
    SELECT g.collection_time
    FROM v_collection_log AS g
    WHERE g.server_id = $1
    AND   g.collector_name = 'dag_link_states'
    AND   g.collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   g.collection_time > (SELECT MIN(collection_time) FROM dag_local)
    AND   " + DistributedGroupRole.EmptyRunSql + @"
)," + DistributedGroupRole.RoleRowsCtes + @"
SELECT
    c.avg_cpu_pct,
    c.max_cpu_pct,
    c.p95_cpu_pct,
    c.cpu_samples,
    m.total_server_memory_mb,
    m.target_server_memory_mb,
    m.total_physical_memory_mb,
    m.buffer_pool_mb,
    m.memory_ratio,
    m.max_workers_count,
    m.current_workers_count,
    s.cpu_count,
    /* #7906: NULL when the window holds no grant sample, so a server whose grant collector is off, gated or not yet run does not read as
       0 waiters and 0% utilization. */
    g.max_grant_waiters,
    g.grant_timeouts,
    g.forced_grants,
    g.grant_utilization_pct,
    s.engine_edition,
    s.edition,
    /* #13432: the replica roles of the window, by the trend's rule for a day: from the Availability Group snapshots, else from the window's own
       server_properties rows, else from the newest row before it. */
    COALESCE(
        (SELECT STRING_AGG(DISTINCT a.role, '|') FROM ag_role_rows AS a),
        (SELECT STRING_AGG(DISTINCT l.role, '|')
         FROM dag_role_rows AS l
         WHERE l.collection_time >= $2
         HAVING MAX(l.role) = 'SECONDARY'),
        (SELECT STRING_AGG(DISTINCT p.ag_replica_role, '|')
         FROM " + propertiesRelation + @" AS p
         WHERE p.server_id = $1
         AND   p.collection_time >= $2),
        s.ag_replica_role) AS replica_roles,
    /* #13443: the newest memory row has no time bound, so the read says when it was taken and whether the window holds it. */
    m.collection_time AS memory_collected,
    m.collection_time >= $2 AS memory_in_window
FROM cpu_stats c
CROSS JOIN mem_latest m
LEFT JOIN server_info s ON true
LEFT JOIN grants g ON true";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)) return null;

        var avgCpu = reader.IsDBNull(0) ? 0m : Convert.ToDecimal(reader.GetValue(0));
        var maxCpu = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1));
        var p95Cpu = reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2));
        var memRatio = reader.IsDBNull(8) ? 0m : Convert.ToDecimal(reader.GetValue(8));

        var maxWorkers = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));
        /* NULL is "not collected" (an Azure SQL Database), not 0 workers in use: it shows as n/a and the verdict reads it as unknown. */
        int? currentWorkers = reader.IsDBNull(10) ? null : Convert.ToInt32(reader.GetValue(10));

        /* #13443: a memory row from before the window is shown with its time and decides nothing. */
        var memoryIsStale = !reader.GetBoolean(20);

        /* memory_ratio is still SELECTed and still displayed — it is a real fact about the instance — but it
           is no longer part of the verdict: Total over Target Server Memory converges at 1.0 on any warmed
           server, so it reported every server as under-provisioned (#2246).

           A window with no CPU sample at all has no verdict: its NULL average read as 0% CPU would call the
           server OVER_PROVISIONED. The row's empty status is its no-verdict value; the tab shows "No Data". */
        /* #7705: a secondary replica's own load does not size it, so it gets the not-judged verdict whatever it measured. */
        var (isAgSecondary, roleChanged) = ProvisioningVerdict.DayRole(reader.IsDBNull(18) ? null : reader.GetString(18));
        var status = reader.IsDBNull(0) ? "" : ProvisioningVerdict.Evaluate(
            avgCpu, maxCpu, p95Cpu,
            maxGrantWaiters: reader.IsDBNull(12) ? 0L : ToInt64(reader.GetValue(12)),
            grantTimeouts: reader.IsDBNull(13) ? 0L : ToInt64(reader.GetValue(13)),
            forcedGrants: reader.IsDBNull(14) ? 0L : ToInt64(reader.GetValue(14)),
            grantUtilizationPercent: reader.IsDBNull(15) ? 0m : Convert.ToDecimal(reader.GetValue(15)),
            maxWorkers: memoryIsStale ? 0 : maxWorkers,
            currentWorkers: memoryIsStale ? null : currentWorkers,
            engineEdition: reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16)),
            edition: reader.IsDBNull(17) ? null : reader.GetString(17),
            cpuSamples: reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3)),
            stolenMemory: memoryIsStale ? null : new StolenMemory(
                reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7))),
            isAgSecondary: isAgSecondary,
            replicaRoleChanged: roleChanged);

        return new UtilizationEfficiencyRow
        {
            AvgCpuPct = avgCpu,
            MaxCpuPct = maxCpu,
            P95CpuPct = p95Cpu,
            CpuSamples = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3)),
            TotalMemoryMb = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
            TargetMemoryMb = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
            PhysicalMemoryMb = reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
            BufferPoolMb = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7)),
            MemoryRatio = memRatio,
            ProvisioningStatus = status,
            /* #7906: null with no grant sample in the window; the verdict above reads the same absence as no grant pressure. */
            MaxGrantWaiters = reader.IsDBNull(12) ? null : ToInt64(reader.GetValue(12)),
            GrantTimeouts = reader.IsDBNull(13) ? null : ToInt64(reader.GetValue(13)),
            ForcedGrants = reader.IsDBNull(14) ? null : ToInt64(reader.GetValue(14)),
            GrantUtilizationPct = reader.IsDBNull(15) ? null : Convert.ToDecimal(reader.GetValue(15)),
            MaxWorkersCount = maxWorkers,
            CurrentWorkersCount = currentWorkers,
            CpuCount = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11)),
            EngineEdition = reader.IsDBNull(16) ? 0 : Convert.ToInt32(reader.GetValue(16)),
            IsAgSecondary = isAgSecondary,
            ReplicaRoleChanged = roleChanged,
            MemoryCollectedUtc = reader.GetDateTime(19),
            MemoryIsStale = memoryIsStale
        };
    }

    /// <summary>Gets 7-day daily provisioning classification trend. Each row is one day as <paramref name="dayZone"/> counts days (see
    /// <see cref="DisplayDays"/>): the tab's selected zone, UTC when null, so labels read in the same clock as the page. The days are the seven
    /// of <see cref="ProvisioningTrendWindow"/>: the six whole days before today and today so far, whose row is marked partial.</summary>
    public async Task<List<ProvisioningTrendRow>> GetProvisioningTrendAsync(int serverId, TimeZoneInfo? dayZone = null, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(null, cancellationToken);

        var nowUtc = DateTime.UtcNow;
        var zone = dayZone ?? TimeZoneInfo.Utc;
        var cutoff = DisplayZone.ToUtcBound(ProvisioningTrendWindow.FirstDay(DisplayZone.ToDisplay(nowUtc, zone)), zone, BoundSide.From);

        /* The window's newest CPU sample, read first so the days table runs through it (#8503): the collector can stamp a sample after
           this read took its clock, and a sample at or after the last day's end would otherwise match no day and leave the table. The
           trend's rows come from the CPU samples, so with none in the window there is no row to return. */
        DateTime? latestTime;
        using (var newestCommand = connection.CreateCommand())
        {
            newestCommand.CommandText = @"
SELECT MAX(collection_time)
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2";
            newestCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            newestCommand.Parameters.Add(new DuckDBParameter { Value = cutoff });
            latestTime = await newestCommand.ExecuteScalarAsync(cancellationToken) is DateTime latest ? latest : null;
        }

        if (latestTime is not DateTime newest)
        {
            return [];
        }

        var daysEnd = newest > nowUtc ? newest : nowUtc;

        /* Never more than the trend's seven days: a sample stamped past today's end adds a day, and the oldest then leaves. */
        var days = DisplayDays(cutoff, daysEnd, zone);
        if (days.Count > ProvisioningTrendWindow.Days)
        {
            days = days.GetRange(days.Count - ProvisioningTrendWindow.Days, ProvisioningTrendWindow.Days);
        }
        var dayEnds = days.ToDictionary(d => d.Day, d => d.EndUtc);

        using var command = connection.CreateCommand();
        command.CommandText = $@"
WITH days(day, start_utc, end_utc) AS (
    VALUES {DayBucketValues(days)}
),
daily_cpu AS (
    SELECT
        d.day,
        AVG(CAST(sqlserver_cpu_utilization AS DECIMAL(5,2))) AS avg_cpu_pct,
        MAX(sqlserver_cpu_utilization) AS max_cpu_pct,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) AS p95_cpu_pct,
        COUNT(*) AS cpu_samples
    FROM v_cpu_utilization_stats
    JOIN days d
      ON collection_time >= d.start_utc
     AND collection_time < d.end_utc
    WHERE server_id = $1
    AND   collection_time >= $2
    GROUP BY d.day
),
daily_mem AS (
    SELECT
        d.day,
        AVG(total_server_memory_mb) AS avg_total_mb,
        AVG(target_server_memory_mb) AS avg_target_mb,
        AVG(buffer_pool_mb) AS avg_buffer_pool_mb,
        AVG(CAST(total_server_memory_mb AS DECIMAL(10,2)) / NULLIF(target_server_memory_mb, 0)) AS avg_memory_ratio,
        MAX(max_workers_count) AS max_workers_count,
        MAX(current_workers_count) AS current_workers_count
    FROM v_memory_stats
    JOIN days d
      ON collection_time >= d.start_utc
     AND collection_time < d.end_utc
    WHERE server_id = $1
    AND   collection_time >= $2
    GROUP BY d.day
),
/* Same pressure signals as the point-in-time read, per day, so a day cannot be classified by a rule the
   current verdict does not use (#2246). */
daily_grants AS (
    SELECT
        d.day,
        MAX(waiter_count) AS max_grant_waiters,
        SUM(COALESCE(timeout_error_count_delta, 0)) AS grant_timeouts,
        SUM(COALESCE(forced_grant_count_delta, 0)) AS forced_grants,
        MAX(100.0 * granted_memory_mb / NULLIF(target_memory_mb, 0)) AS grant_utilization_pct
    FROM v_memory_grant_stats
    JOIN days d
      ON collection_time >= d.start_utc
     AND collection_time < d.end_utc
    WHERE server_id = $1
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
    AND   collection_time >= $2
    GROUP BY d.day
),
/* #13432: a day takes the local replica's roles from the minute-by-minute Availability Group snapshots. As server_properties does, a server that is
   the primary of any group reads PRIMARY, but the forwarder of a distributed group is a secondary (#13748). RESOLVING and an unknown role are neither. */
ag_local AS (
    SELECT collection_time, lower(ag_name) AS ag, role_desc
    FROM v_ag_replica_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
dag_local AS (
    SELECT collection_time, lower(member_ag_name) AS ag, role_desc
    FROM v_dag_link_states
    WHERE server_id = $1
    AND   collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
/* #14354: the link runs that found no distributed group. The second bound reads no log row for a server without a link row. */
dag_empty AS (
    SELECT g.collection_time
    FROM v_collection_log AS g
    WHERE g.server_id = $1
    AND   g.collector_name = 'dag_link_states'
    AND   g.collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   g.collection_time > (SELECT MIN(collection_time) FROM dag_local)
    AND   " + DistributedGroupRole.EmptyRunSql + @"
)," + DistributedGroupRole.RoleRowsCtes + @",
daily_ag_role AS (
    SELECT d.day, STRING_AGG(DISTINCT r.role, '|') AS roles
    FROM days d
    JOIN ag_role_rows r
      ON r.collection_time >= d.start_utc
     AND r.collection_time < d.end_utc
    GROUP BY d.day
),
/* Without group snapshots, the link rows still name a day of a forwarder (#13748). */
daily_dag_role AS (
    SELECT d.day, STRING_AGG(DISTINCT r.role, '|') AS roles
    FROM days d
    JOIN dag_role_rows r
      ON r.collection_time >= d.start_utc
     AND r.collection_time < d.end_utc
    GROUP BY d.day
    HAVING MAX(r.role) = 'SECONDARY'
),
role_rows AS MATERIALIZED (
    SELECT collection_time, engine_edition, edition, ag_replica_role
    FROM v_server_properties
    WHERE server_id = $1
),
/* A day without such a snapshot takes the roles of its own server_properties rows, or of the newest row before it when it has none. A day
   before the first row has no role. */
role_from AS (
    SELECT d.day, d.end_utc, COALESCE(MIN(r.collection_time) FILTER (WHERE r.collection_time >= d.start_utc), MAX(r.collection_time)) AS from_utc
    FROM days d
    JOIN role_rows r ON r.collection_time < d.end_utc
    GROUP BY d.day, d.end_utc
),
daily_role AS (
    SELECT f.day, STRING_AGG(DISTINCT r.ag_replica_role, '|') AS roles
    FROM role_from f
    JOIN role_rows r
      ON r.collection_time >= f.from_utc
     AND r.collection_time < f.end_utc
    GROUP BY f.day
)
SELECT
    c.day,
    c.avg_cpu_pct,
    c.max_cpu_pct,
    c.p95_cpu_pct,
    COALESCE(m.avg_memory_ratio, 0),
    g.max_grant_waiters,
    g.grant_timeouts,
    g.forced_grants,
    g.grant_utilization_pct,
    COALESCE(m.max_workers_count, 0),
    m.current_workers_count,
    sp.engine_edition,
    sp.edition,
    c.cpu_samples,
    m.avg_total_mb,
    m.avg_buffer_pool_mb,
    COALESCE(a.roles, l.roles, r.roles),
    m.avg_target_mb
FROM daily_cpu c
LEFT JOIN daily_mem m ON m.day = c.day
LEFT JOIN daily_grants g ON g.day = c.day
LEFT JOIN daily_role r ON r.day = c.day
LEFT JOIN daily_ag_role a ON a.day = c.day
LEFT JOIN daily_dag_role l ON l.day = c.day
LEFT JOIN (
    SELECT engine_edition, edition
    FROM role_rows
    ORDER BY collection_time DESC
    LIMIT 1
) sp ON true
ORDER BY c.day";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<ProvisioningTrendRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var avgCpu = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1));
            var maxCpu = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2));
            var p95Cpu = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3));
            var memRatio = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4));

            var maxGrantWaiters = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var grantTimeouts = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
            var forcedGrants = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
            var maxWorkers = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));
            var currentWorkers = reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10));
            var engineEdition = reader.IsDBNull(11) ? (int?)null : Convert.ToInt32(reader.GetValue(11));
            StolenMemory? stolenMemory = reader.IsDBNull(14) || reader.IsDBNull(15)
                ? null
                : new StolenMemory(
                    Convert.ToDouble(reader.GetValue(14)),
                    reader.IsDBNull(17) ? null : Convert.ToDouble(reader.GetValue(17)),
                    Convert.ToDouble(reader.GetValue(15)));
            var (isSecondary, roleChanged) = ProvisioningVerdict.DayRole(reader.IsDBNull(16) ? null : reader.GetString(16));
            var status = ProvisioningVerdict.Evaluate(
                avgCpu, maxCpu, p95Cpu,
                maxGrantWaiters: reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5)),
                grantTimeouts: reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6)),
                forcedGrants: reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7)),
                grantUtilizationPercent: reader.IsDBNull(8) ? 0m : Convert.ToDecimal(reader.GetValue(8)),
                maxWorkers: reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9)),
                currentWorkers: reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10)),
                engineEdition: reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11)),
                edition: reader.IsDBNull(12) ? null : reader.GetString(12),
                cpuSamples: ToInt64(reader.GetValue(13)),
                stolenMemory: stolenMemory,
                isAgSecondary: isSecondary,
                replicaRoleChanged: roleChanged);

            var day = reader.GetDateTime(0);
            items.Add(new ProvisioningTrendRow
            {
                Day = day,
                /* A day that has not ended is judged on the hours collected so far, and its row says so. */
                IsPartial = dayEnds.TryGetValue(day, out var dayEnd) && dayEnd > nowUtc,
                AvgCpuPct = avgCpu,
                MaxCpuPct = maxCpu,
                P95CpuPct = p95Cpu,
                MemoryRatio = memRatio,
                Status = status,
                StolenMemoryPct = stolenMemory?.Percent,
                /* The reason comes from the same place as the verdict, as the badge's does. */
                StatusReason = status == ProvisioningVerdict.UnderProvisioned
                    ? ProvisioningVerdict.UnderProvisionedReason(p95Cpu, maxGrantWaiters, grantTimeouts, forcedGrants, maxWorkers, currentWorkers, stolenMemory, engineEdition)
                    : roleChanged ? ProvisioningVerdict.NotJudgedRoleChangedExplanation : null
            });
        }
        return items;
    }

    /// <summary>Gets memory grant efficiency stats for the Optimization tab: pool-level grant vs used efficiency from resource semaphore
    /// snapshots. Each row is one day as <paramref name="dayZone"/> counts days (see <see cref="DisplayDays"/>): the tab's selected zone, UTC
    /// when null.</summary>
    public async Task<List<MemoryGrantEfficiencyRow>> GetMemoryGrantEfficiencyAsync(int serverId, int hoursBack = 24, TimeZoneInfo? dayZone = null, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(null, cancellationToken);

        var nowUtc = DateTime.UtcNow;
        var cutoff = nowUtc.AddHours(-hoursBack);

        /* The window's newest grant sample, read first so the days table runs through it (#8503), as the provisioning trend does. */
        DateTime? latestTime;
        using (var newestCommand = connection.CreateCommand())
        {
            newestCommand.CommandText = @"
SELECT MAX(collection_time)
FROM v_memory_grant_stats
WHERE server_id = $1
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
AND   collection_time >= $2";
            newestCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            newestCommand.Parameters.Add(new DuckDBParameter { Value = cutoff });
            latestTime = await newestCommand.ExecuteScalarAsync(cancellationToken) is DateTime latest ? latest : null;
        }

        if (latestTime is not DateTime newest)
        {
            return [];
        }

        var daysEnd = newest > nowUtc ? newest : nowUtc;

        using var command = connection.CreateCommand();
        command.CommandText = $@"
WITH days(day, start_utc, end_utc) AS (
    VALUES {DayBucketValues(DisplayDays(cutoff, daysEnd, dayZone))}
)
SELECT
    d.day,
    AVG(granted_memory_mb) AS avg_granted_mb,
    AVG(used_memory_mb) AS avg_used_mb,
    CAST(AVG(used_memory_mb) * 100.0 / NULLIF(AVG(granted_memory_mb), 0) AS DECIMAL(5,1)) AS efficiency_pct,
    MAX(granted_memory_mb) AS peak_granted_mb,
    SUM(grantee_count) AS total_grantees,
    SUM(waiter_count) AS total_waiters,
    SUM(timeout_error_count_delta) AS timeout_errors,
    SUM(forced_grant_count_delta) AS forced_grants
FROM v_memory_grant_stats
JOIN days d
  ON collection_time >= d.start_utc
 AND collection_time < d.end_utc
WHERE server_id = $1
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before the small-query row (id 1) was collected */
AND   collection_time >= $2
GROUP BY d.day
ORDER BY d.day";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });

        var items = new List<MemoryGrantEfficiencyRow>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryGrantEfficiencyRow
            {
                Day = reader.GetDateTime(0),
                AvgGrantedMb = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                AvgUsedMb = reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2)),
                EfficiencyPct = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                PeakGrantedMb = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                TotalGrantees = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5)),
                TotalWaiters = reader.IsDBNull(6) ? 0 : ToInt64(reader.GetValue(6)),
                TimeoutErrors = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
                ForcedGrants = reader.IsDBNull(8) ? 0 : ToInt64(reader.GetValue(8))
            });
        }
        return items;
    }

    /// <summary>The days of [<paramref name="fromUtc"/>, <paramref name="toUtc"/>] as <paramref name="zone"/> counts them: one row per wall-clock
    /// day of the zone with the UTC instants its midnights fall on. Null, like UTC, gives UTC days. Adjacent days share a bound, so every
    /// instant lands in exactly one day, on clock-change days too. The day reads bucket by these rows, so a row labelled "Sun 11/08" holds the
    /// selected display's Sunday rather than UTC's.</summary>
    internal static List<(DateTime Day, DateTime StartUtc, DateTime EndUtc)> DisplayDays(DateTime fromUtc, DateTime toUtc, TimeZoneInfo? zone)
    {
        zone ??= TimeZoneInfo.Utc;
        var days = new List<(DateTime Day, DateTime StartUtc, DateTime EndUtc)>();
        var last = DisplayZone.ToDisplay(fromUtc <= toUtc ? toUtc : fromUtc, zone).Date;
        for (var day = DisplayZone.ToDisplay(fromUtc <= toUtc ? fromUtc : toUtc, zone).Date; day <= last; day = day.AddDays(1))
        {
            days.Add((day, DisplayZone.ToUtcBound(day, zone, BoundSide.From), DisplayZone.ToUtcBound(day.AddDays(1), zone, BoundSide.From)));
        }
        return days;
    }

    /// <summary>The rows of a <c>days(day, start_utc, end_utc)</c> VALUES list: literal dates and timestamps this class formats, never user text.</summary>
    internal static string DayBucketValues(IEnumerable<(DateTime Day, DateTime StartUtc, DateTime EndUtc)> days) =>
        string.Join(",\n           ", days.Select(d =>
            $"(DATE '{d.Day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}', " +
            $"TIMESTAMP '{d.StartUtc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}', " +
            $"TIMESTAMP '{d.EndUtc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}')"));
}
