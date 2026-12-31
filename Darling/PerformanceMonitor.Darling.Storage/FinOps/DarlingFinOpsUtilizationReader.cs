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
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>Utilization efficiency summary for one server over the last 24 hours. No display or WPF state. The four grant figures
/// are null when the window holds no memory grant sample (#7906): a grant collector that is off, gated by the engine edition or not
/// yet run is not the 0 waiters and 0% utilization a healthy idle server reads.</summary>
public sealed record UtilizationEfficiencyDto(
    decimal AvgCpuPct,
    int MaxCpuPct,
    decimal P95CpuPct,
    long CpuSamples,
    int TotalMemoryMb,
    int TargetMemoryMb,
    int PhysicalMemoryMb,
    int BufferPoolMb,
    decimal MemoryRatio,
    long? MaxGrantWaiters,
    long? GrantTimeouts,
    long? ForcedGrants,
    decimal? GrantUtilizationPct,
    int MaxWorkersCount,
    int? CurrentWorkersCount,
    int CpuCount,
    int EngineEdition,
    string ProvisioningStatus)
{
    /// <summary>When the memory reading was taken (naive UTC).</summary>
    public DateTime? MemoryCollectedUtc { get; init; }

    /// <summary>The memory reading is older than the window: it is shown with its time, and neither the verdict nor the score uses it (#13443).</summary>
    public bool MemoryIsStale { get; init; }

    /// <summary>The server was a secondary replica for the whole window (#7705): its own load does not size it.</summary>
    public bool IsAgSecondary { get; init; }

    /// <summary>The server was a secondary replica for only a part of the window (#13432): its load sizes nothing either.</summary>
    public bool ReplicaRoleChanged { get; init; }
}

/// <summary>One day of the 7-day provisioning classification trend. <paramref name="Day"/> is the day the read bucketed by (<see cref="DayBucket"/>): a UTC date unless the caller gave the display's days.</summary>
public sealed record ProvisioningTrendDto(
    DateTime Day,
    decimal AvgCpuPct,
    int MaxCpuPct,
    decimal P95CpuPct,
    decimal MemoryRatio,
    string Status,
    decimal? StolenMemoryPct = null,
    string? StatusReason = null,
    bool IsPartial = false);

/// <summary>One day of pool-level memory-grant vs used efficiency. <paramref name="Day"/> is the day the read bucketed by (<see cref="DayBucket"/>): a UTC date unless the caller gave the display's days.</summary>
public sealed record MemoryGrantEfficiencyDto(
    DateTime Day,
    decimal AvgGrantedMb,
    decimal AvgUsedMb,
    decimal EfficiencyPct,
    decimal PeakGrantedMb,
    long TotalGrantees,
    long TotalWaiters,
    long TimeoutErrors,
    long ForcedGrants);

/// <summary>
/// One day of a per-day read: the label <paramref name="Day"/> and the half-open range [<paramref name="StartUtc"/>, <paramref name="EndUtc"/>)
/// of naive-UTC instants it holds. Adjacent buckets share a bound, so every sample lands in exactly one day.
/// <see cref="DarlingFinOpsUtilizationReader.UtcDays"/> builds UTC days, the Viewer builds the selected time display's days.
/// </summary>
public readonly record struct DayBucket(DateTime Day, DateTime StartUtc, DateTime EndUtc);

/// <summary>
/// The FinOps Utilization reads (utilization efficiency, 7-day provisioning trend, memory-grant efficiency) as plain DTOs with naive-UTC times.
/// The SQL is Lite's <c>LocalDataService.FinOps.Utilization.cs</c> in PostgreSQL form, except that Lite's <c>server_info</c> CTE reads <c>v_server_properties</c>,
/// which Darling has no view for, so it reads the <c>server_properties</c> base table (bare name, resolved through the Search Path).
/// The two per-day reads bucket by a days table the caller passes (<see cref="DayBucket"/>): UTC days for a caller with no display, the selected time display's days for the Viewer.
/// </summary>
public static class DarlingFinOpsUtilizationReader
{
    /// <summary>
    /// Utilization efficiency from cpu_utilization_stats + memory_stats (last 24h) + latest
    /// server_properties for the core count. $1 server_id, $2 cutoff (naive UTC).
    /// </summary>
    public const string UtilizationEfficiencySql = @"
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
    FROM v_memory_stats
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
),
/* cpu_count is the count CPU percent is measured against. On an Azure SQL Database (engine_edition 5) the stored cpu_count
   is the number of schedulers the database can see (a 1-vCore serverless database read 2), not what it is given, so there it
   is the vcore_count parsed from the service objective, and NULL for an objective that names no vCores (a DTU-model objective
   or an elastic pool): never the scheduler count. A Managed Instance (8) keeps cpu_count with its vCores recorded (#10566): its CPU
   percent is the ring buffer's, a share of the logical CPUs cpu_count counts. Every other edition reads as it always did. The same
   CASE is in the Lite read. */
server_info AS (
    SELECT CASE WHEN engine_edition = 5 THEN vcore_count WHEN engine_edition = 8 THEN cpu_count ELSE COALESCE(vcore_count, cpu_count) END AS cpu_count, engine_edition, edition, ag_replica_role
    FROM server_properties
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
),
/* Workspace-memory pressure, which is what being short of memory actually looks like: a query asked the
   resource semaphore for a grant and did not simply get it. Counts of events, so no threshold to tune
   (#2246). The utilization peak rides along to stop a CPU-quiet server that is straining its semaphore
   from being called idle. */
grants AS (
    SELECT
        MAX(waiter_count) AS max_grant_waiters,
        SUM(COALESCE(timeout_error_count_delta, 0)) AS grant_timeouts,
        SUM(COALESCE(forced_grant_count_delta, 0)) AS forced_grants,
        MAX(100.0 * granted_memory_mb / NULLIF(target_memory_mb, 0)) AS grant_utilization_pct
    FROM v_memory_grant_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
),
/* #13748: the roles below count the forwarder of a distributed group as a secondary. */
ag_local AS (
    SELECT collection_time, lower(ag_name) AS ag, role_desc
    FROM ag_replica_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
dag_local AS (
    SELECT collection_time, lower(member_ag_name) AS ag, role_desc
    FROM dag_link_states
    WHERE server_id = $1
    AND   collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
/* #14354: the link runs that found no distributed group. The second bound reads no log row for a server without a link row. */
dag_empty AS (
    SELECT g.collection_time
    FROM collection_log AS g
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
         FROM server_properties AS p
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

    /// <summary>7-day daily provisioning classification trend. $1 server_id, $2 cutoff (naive UTC), $3 the days' labels (date[]),
    /// $4 their starts and $5 their ends (timestamp[], naive UTC, half-open): one element per <see cref="DayBucket"/>.</summary>
    public const string ProvisioningTrendSql = @"
WITH days AS (
    SELECT day, start_utc, end_utc
    FROM unnest($3::date[], $4::timestamp[], $5::timestamp[]) AS d(day, start_utc, end_utc)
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
/* Same pressure signals as the point-in-time read, per day, so a day cannot be classified by a rule
   the current verdict does not use (#2246). */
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
    AND   collection_time >= $2
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
    GROUP BY d.day
),
/* #13432: a day takes the local replica's roles from the minute-by-minute Availability Group snapshots. As server_properties does, a server that is
   the primary of any group reads PRIMARY, but the forwarder of a distributed group is a secondary (#13748). RESOLVING and an unknown role are neither. */
ag_local AS (
    SELECT collection_time, lower(ag_name) AS ag, role_desc
    FROM ag_replica_states
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
dag_local AS (
    SELECT collection_time, lower(member_ag_name) AS ag, role_desc
    FROM dag_link_states
    WHERE server_id = $1
    AND   collection_time >= CAST($2 AS timestamp) - INTERVAL '1 hour'
    AND   is_local
    AND   role_desc IN ('PRIMARY', 'SECONDARY')
),
/* #14354: the link runs that found no distributed group. The second bound reads no log row for a server without a link row. */
dag_empty AS (
    SELECT g.collection_time
    FROM collection_log AS g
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
    SELECT collection_time, ag_replica_role
    FROM server_properties
    WHERE server_id = $1
    AND   collection_time >= $2
    UNION ALL
    (SELECT collection_time, ag_replica_role
     FROM server_properties
     WHERE server_id = $1
     AND   collection_time < $2
     ORDER BY collection_time DESC
     LIMIT 1)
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
    FROM server_properties
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
) sp ON true
ORDER BY c.day";

    /// <summary>
    /// Memory-grant vs used efficiency per day from resource-semaphore snapshots (Optimization sub-tab). $1 server_id, $2 cutoff (naive UTC),
    /// $3 the days' labels (date[]), $4 their starts and $5 their ends (timestamp[], naive UTC, half-open), one element per <see cref="DayBucket"/>.
    /// </summary>
    public const string MemoryGrantEfficiencySql = @"
WITH days AS (
    SELECT day, start_utc, end_utc
    FROM unnest($3::date[], $4::timestamp[], $5::timestamp[]) AS d(day, start_utc, end_utc)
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
AND   collection_time >= $2
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
GROUP BY d.day
ORDER BY d.day";

    /// <summary>The last-24-hour utilization efficiency, or <c>null</c> when the store has no row to join.</summary>
    public static async Task<UtilizationEfficiencyDto?> GetUtilizationEfficiencyAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var cutoff = DateTime.UtcNow.AddHours(-24);

        await using var command = dataSource.CreateCommand(UtilizationEfficiencySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoff, DateTimeKind.Unspecified) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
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

        var (isSecondary, roleChanged) = ProvisioningVerdict.DayRole(reader.IsDBNull(18) ? null : reader.GetString(18));

        /* memory_ratio is still SELECTed and still displayed — it is a real fact about the instance — but it
           is no longer part of the verdict: Total over Target Server Memory converges at 1.0 on any warmed
           server, so it reported every server as under-provisioned (#2246).

           A window with no CPU sample at all has no verdict: its NULL average read as 0% CPU would call the
           server OVER_PROVISIONED. The row's empty status is its no-verdict value; the tab shows "No Data". */
        var status = reader.IsDBNull(0) ? "" : ProvisioningVerdict.Evaluate(
            avgCpu, maxCpu, p95Cpu,
            maxGrantWaiters: reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
            grantTimeouts: reader.IsDBNull(13) ? 0L : Convert.ToInt64(reader.GetValue(13)),
            forcedGrants: reader.IsDBNull(14) ? 0L : Convert.ToInt64(reader.GetValue(14)),
            grantUtilizationPercent: reader.IsDBNull(15) ? 0m : Convert.ToDecimal(reader.GetValue(15)),
            maxWorkers: memoryIsStale ? 0 : maxWorkers,
            currentWorkers: memoryIsStale ? null : currentWorkers,
            engineEdition: reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16)),
            edition: reader.IsDBNull(17) ? null : reader.GetString(17),
            cpuSamples: reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
            stolenMemory: memoryIsStale ? null : new StolenMemory(
                reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
                reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7))),
            isAgSecondary: isSecondary,
            replicaRoleChanged: roleChanged);

        return new UtilizationEfficiencyDto(
            AvgCpuPct: avgCpu,
            MaxCpuPct: maxCpu,
            P95CpuPct: p95Cpu,
            CpuSamples: reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
            TotalMemoryMb: reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
            TargetMemoryMb: reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5)),
            PhysicalMemoryMb: reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
            BufferPoolMb: reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7)),
            MemoryRatio: memRatio,
            /* #7906: null with no grant sample in the window; the verdict above reads the same absence as no grant pressure. */
            MaxGrantWaiters: reader.IsDBNull(12) ? null : Convert.ToInt64(reader.GetValue(12)),
            GrantTimeouts: reader.IsDBNull(13) ? null : Convert.ToInt64(reader.GetValue(13)),
            ForcedGrants: reader.IsDBNull(14) ? null : Convert.ToInt64(reader.GetValue(14)),
            GrantUtilizationPct: reader.IsDBNull(15) ? null : Convert.ToDecimal(reader.GetValue(15)),
            MaxWorkersCount: maxWorkers,
            CurrentWorkersCount: currentWorkers,
            CpuCount: reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11)),
            EngineEdition: reader.IsDBNull(16) ? 0 : Convert.ToInt32(reader.GetValue(16)),
            ProvisioningStatus: status)
        {
            MemoryCollectedUtc = reader.GetDateTime(19),
            MemoryIsStale = memoryIsStale,
            IsAgSecondary = isSecondary,
            ReplicaRoleChanged = roleChanged
        };
    }

    /// <summary>
    /// The 7-day daily provisioning classification trend, oldest day first, each row a UTC calendar day (for a caller with no display, such as the MCP tools).
    /// The days are the seven of <see cref="ProvisioningTrendWindow"/>: the six whole UTC days before today and today so far.
    /// </summary>
    public static Task<List<ProvisioningTrendDto>> GetProvisioningTrendAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var nowUtc = DateTime.UtcNow;
        var cutoff = ProvisioningTrendWindow.FirstDay(nowUtc);
        return GetProvisioningTrendAsync(dataSource, serverId, cutoff, UtcDays(cutoff, nowUtc), commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>
    /// The daily provisioning classification trend of the samples at or after <paramref name="fromUtc"/>, oldest day first, one row per
    /// <paramref name="days"/> entry (samples inside its bounds, labelled with its Day). The Viewer passes the selected time display's days.
    /// It keeps the newest <see cref="ProvisioningTrendWindow.Days"/> days and marks a row partial when its day has not ended on the wall clock.
    /// </summary>
    public static async Task<List<ProvisioningTrendDto>> GetProvisioningTrendAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime fromUtc, IReadOnlyList<DayBucket> days, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        /* The window's newest CPU sample, read first so the days run through it (#8503): the caller builds its days through its own
           clock, and a sample the store's host wrote at or after the last day's end would otherwise match no day and leave the table.
           The trend's rows come from the CPU samples, so with none in the window there is no row to return. */
        if (await NewestSampleAsync(dataSource, ProvisioningTrendNewestSampleSql, serverId, fromUtc, commandTimeoutSeconds, cancellationToken) is not DateTime newest)
        {
            return [];
        }
        days = DaysThrough(days, newest);
        if (days.Count > ProvisioningTrendWindow.Days)
        {
            days = days.Skip(days.Count - ProvisioningTrendWindow.Days).ToList();
        }
        var asOfUtc = DateTime.UtcNow;
        var dayEnds = days.ToDictionary(d => d.Day.Date, d => d.EndUtc);

        await using var command = dataSource.CreateCommand(ProvisioningTrendSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        AddDayBuckets(command, days);

        var items = new List<ProvisioningTrendDto>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var avgCpu = reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1));
            var maxCpu = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2));
            var p95Cpu = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3));
            var memRatio = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4));

            var maxGrantWaiters = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5));
            var grantTimeouts = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6));
            var forcedGrants = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7));
            var maxWorkers = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));
            var currentWorkers = reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10));
            var engineEdition = reader.IsDBNull(11) ? (int?)null : Convert.ToInt32(reader.GetValue(11));
            StolenMemory? stolenMemory = reader.IsDBNull(14) || reader.IsDBNull(15) || Convert.ToDouble(reader.GetValue(14)) <= 0
                ? null
                : new StolenMemory(
                    Convert.ToDouble(reader.GetValue(14)),
                    reader.IsDBNull(17) ? null : Convert.ToDouble(reader.GetValue(17)),
                    Convert.ToDouble(reader.GetValue(15)));
            var (isSecondary, roleChanged) = ProvisioningVerdict.DayRole(reader.IsDBNull(16) ? null : reader.GetString(16));
            var status = ProvisioningVerdict.Evaluate(
                avgCpu, maxCpu, p95Cpu,
                maxGrantWaiters: reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                grantTimeouts: reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6)),
                forcedGrants: reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)),
                grantUtilizationPercent: reader.IsDBNull(8) ? 0m : Convert.ToDecimal(reader.GetValue(8)),
                maxWorkers: reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9)),
                currentWorkers: reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10)),
                engineEdition: reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11)),
                edition: reader.IsDBNull(12) ? null : reader.GetString(12),
                cpuSamples: Convert.ToInt64(reader.GetValue(13)),
                stolenMemory: stolenMemory,
                isAgSecondary: isSecondary,
                replicaRoleChanged: roleChanged);

            var day = reader.GetDateTime(0);
            items.Add(new ProvisioningTrendDto(
                day,
                avgCpu,
                maxCpu,
                p95Cpu,
                memRatio,
                status,
                stolenMemory?.Percent,
                /* The reason comes from the same place as the verdict, as the Viewer's badge does. */
                status == ProvisioningVerdict.UnderProvisioned
                    ? ProvisioningVerdict.UnderProvisionedReason(p95Cpu, maxGrantWaiters, grantTimeouts, forcedGrants, maxWorkers, currentWorkers, stolenMemory, engineEdition)
                    : roleChanged ? ProvisioningVerdict.NotJudgedRoleChangedExplanation : null,
                IsPartial: dayEnds.TryGetValue(day.Date, out var dayEnd) && dayEnd > asOfUtc));
        }
        return items;
    }

    /// <summary>
    /// Memory-grant vs used efficiency over the last <paramref name="hoursBack"/> hours, each row a UTC calendar day: the day a caller
    /// with no display, such as the MCP tools, names.
    /// </summary>
    public static Task<List<MemoryGrantEfficiencyDto>> GetMemoryGrantEfficiencyAsync(
        NpgsqlDataSource dataSource, int serverId, int hoursBack, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var nowUtc = DateTime.UtcNow;
        var cutoff = nowUtc.AddHours(-hoursBack);
        return GetMemoryGrantEfficiencyAsync(dataSource, serverId, cutoff, UtcDays(cutoff, nowUtc), commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>
    /// Memory-grant vs used efficiency of the samples at or after <paramref name="fromUtc"/>, each row one of <paramref name="days"/>:
    /// the samples inside its bounds, labelled with its Day. The Viewer passes the selected time display's days.
    /// </summary>
    public static async Task<List<MemoryGrantEfficiencyDto>> GetMemoryGrantEfficiencyAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime fromUtc, IReadOnlyList<DayBucket> days, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        /* The window's newest grant sample, read first so the days run through it (#8503), as the provisioning trend does. */
        if (await NewestSampleAsync(dataSource, MemoryGrantEfficiencyNewestSampleSql, serverId, fromUtc, commandTimeoutSeconds, cancellationToken) is not DateTime newest)
        {
            return [];
        }
        days = DaysThrough(days, newest);

        await using var command = dataSource.CreateCommand(MemoryGrantEfficiencySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        AddDayBuckets(command, days);

        var items = new List<MemoryGrantEfficiencyDto>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryGrantEfficiencyDto(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5)),
                reader.IsDBNull(6) ? 0 : Convert.ToInt64(reader.GetValue(6)),
                reader.IsDBNull(7) ? 0 : Convert.ToInt64(reader.GetValue(7)),
                reader.IsDBNull(8) ? 0 : Convert.ToInt64(reader.GetValue(8))));
        }
        return items;
    }

    /// <summary>The newest CPU sample at or after $2 for server $1: the newest sample <see cref="ProvisioningTrendSql"/> can return,
    /// since its rows come from the CPU samples.</summary>
    internal const string ProvisioningTrendNewestSampleSql = @"
SELECT MAX(collection_time)
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2";

    /// <summary>The newest regular-semaphore grant sample at or after $2 for server $1: the newest sample
    /// <see cref="MemoryGrantEfficiencySql"/> can return.</summary>
    internal const string MemoryGrantEfficiencyNewestSampleSql = @"
SELECT MAX(collection_time)
FROM v_memory_grant_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */";

    /// <summary>The newest sample a per-day read can return, by its own statement, or null with no sample in the window.</summary>
    private static async Task<DateTime?> NewestSampleAsync(
        NpgsqlDataSource dataSource, string sql, int serverId, DateTime fromUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime latest ? latest : null;
    }

    /// <summary>
    /// <paramref name="days"/> with days appended until the last one ends after <paramref name="latest"/>, the window's newest sample (#8503).
    /// A sample stamped at or after the last day's end (the store's host clock ahead of the caller's) would otherwise match no day.
    /// Each appended day starts where the last ends and runs a day. A day with no sample adds no row.
    /// </summary>
    internal static IReadOnlyList<DayBucket> DaysThrough(IReadOnlyList<DayBucket> days, DateTime latest)
    {
        if (days.Count == 0 || days[^1].EndUtc > latest)
        {
            return days;
        }

        var covered = new List<DayBucket>(days);
        while (covered[^1].EndUtc <= latest)
        {
            var last = covered[^1];
            covered.Add(new DayBucket(last.Day.AddDays(1), last.EndUtc, last.EndUtc.AddDays(1)));
        }
        return covered;
    }

    /// <summary>
    /// The UTC calendar days from <paramref name="fromUtc"/> to <paramref name="toUtc"/>, each bounded by its midnights: what a read
    /// with no display buckets by, and the day the MCP <c>day</c> field names.
    /// </summary>
    public static List<DayBucket> UtcDays(DateTime fromUtc, DateTime toUtc)
    {
        var (first, last) = fromUtc <= toUtc ? (fromUtc, toUtc) : (toUtc, fromUtc);
        var days = new List<DayBucket>();
        for (var day = first.Date; day <= last.Date; day = day.AddDays(1))
        {
            days.Add(new DayBucket(day, day, day.AddDays(1)));
        }
        return days;
    }

    /// <summary>The days of a per-day read as its next three parameters: the days' labels, starts and ends as three arrays, one element per day.</summary>
    internal static void AddDayBuckets(NpgsqlCommand command, IReadOnlyList<DayBucket> days)
    {
        var labels = new DateOnly[days.Count];
        var starts = new DateTime[days.Count];
        var ends = new DateTime[days.Count];
        for (var i = 0; i < days.Count; i++)
        {
            labels[i] = DateOnly.FromDateTime(days[i].Day);
            starts[i] = DateTime.SpecifyKind(days[i].StartUtc, DateTimeKind.Unspecified);
            ends[i] = DateTime.SpecifyKind(days[i].EndUtc, DateTimeKind.Unspecified);
        }
        command.Parameters.Add(new NpgsqlParameter { Value = labels, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date });
        command.Parameters.Add(new NpgsqlParameter { Value = starts, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter { Value = ends, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp });
    }
}
