/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One fleet server's overlay metrics. No display or WPF state.</summary>
public readonly record struct ServerMetricsDto(
    decimal? AvgCpuPct, decimal? StorageTotalGb, int? IdleDbCount, string? ProvisioningStatus, int? HealthScore = null);

/// <summary>One Server Inventory base row. Times are naive-UTC instants, except <c>SqlServerStartTime</c>, which is
/// the server's own local clock, stored verbatim; <c>UtcOffsetMinutes</c> and <c>TimeZoneId</c> are the collected zone that turn it into UTC (#7176). No display or WPF state.</summary>
public sealed record ServerInventoryDto(
    int ServerId,
    string ServerName,
    string Edition,
    string ProductVersion,
    int EngineEdition,
    int CpuCount,
    long PhysicalMemoryMb,
    string? HardwareUnavailableReason,
    int? SocketCount,
    int? CoresPerSocket,
    bool? IsHadrEnabled,
    bool? IsClustered,
    DateTime? InventoryAsOfUtc,
    DateTime? SqlServerStartTime,
    string HostOsVersion,
    string AgReplicaRole,
    bool IsEnabled,
    decimal MonthlyCost,
    DateTime? LastCollectedUtc,
    int? UtcOffsetMinutes = null,
    string? TimeZoneId = null,
    string? VirtualMachineType = null,
    string? ConnectionKey = null);

/// <summary>
/// The FinOps Server Inventory reads: the COLLECTED <c>server_properties</c> table joined to the <c>servers</c> registry, with the
/// collected metrics (<see cref="ServerMetricsSql"/>) overlaid per server by the caller. Times are naive UTC.
/// </summary>
public static class DarlingFinOpsInventoryReader
{
    /// <summary>The host OS version as stored, trimmed (#7467): the collected text can end in a line break, and every surface
    /// (the MCP tool, the web page and both desktop grids) reads it through here, so none shows one. A SQL Server 2016
    /// row stored with the <c>@@VERSION</c> tail is cut to the product name (#7699 item 3, <c>HostOsText</c>).</summary>
    internal static string CleanHostOsVersion(string? raw) => PerformanceMonitor.Common.HostOsText.Clean(raw);

    /// <summary>
    /// Collected CPU, storage, idle-database and provisioning metrics for every server in one round trip (#4227).
    /// $1 cpu cutoff (24h), $2 idle cutoff (7d), $3 idle-coverage start (first of the last 7 UTC days), $4 days that must be covered.
    /// <para><c>active_dbs</c> here reads raw. <see cref="ServerMetricsSqlFor"/> routes it through the stitched rollup (#3653) plus
    /// raw for the edges: the aggregate is <c>materialized_only = true</c> (#4186), so never read it alone.</para>
    /// </summary>
    public const string ServerMetricsSql = FleetHeader + "WITH " + CpuCtes + MemoryLatestCte + GrantsCte + SizeCtes + IdleActiveDbsRawCte + "\n"
        + IdleCoverageComment + IdleCoverageRawCte + "\n" + IdleDbsCte + FleetSelect;

    /* #9149: the same text as ServerMetricsSql, in the pieces the reader runs at the same time. */
    /// <summary>The single statement's leading comment (#8570).</summary>
    private const string FleetHeader = @"/* #8570: the window's rows are read first, on their own, and aggregated after. Grouped straight off the table, the planner fed the ordered-set
   PERCENTILE_CONT through the (server_id, collection_time) index to skip a sort, which walks the heap server by server: every server revisits the whole
   chunk's pages in a scattered order, and the index's own pages come with it (1,073 pages for 60,000 rows on a 42 server store, against 625 read in
   file order here). A cold first call pays a disk wait for each scattered page. The 60,000 rows sort in memory in a few milliseconds. */
";

    /// <summary>The 24 hour CPU window and its per-server figures.</summary>
    private const string CpuCtes = @"cpu_rows AS MATERIALIZED (
    SELECT server_id, sqlserver_cpu_utilization
    FROM v_cpu_utilization_stats
    WHERE collection_time >= $1
),
cpu_24h AS (
    SELECT
        server_id,
        AVG(CAST(sqlserver_cpu_utilization AS DECIMAL(5,2))) AS avg_cpu_pct,
        MAX(sqlserver_cpu_utilization) AS max_cpu_pct,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) AS p95_cpu_pct,
        COUNT(*) AS cpu_samples
    FROM cpu_rows
    GROUP BY server_id
),
";

    /// <summary>The newest memory row per server.</summary>
    private const string MemoryLatestCte = @"/* The worker counts feed the verdict (memory_ratio used to feed this read's own CASE, and that CASE was the #2246 bug), and the
   physical memory and buffer pool of the same newest row feed the health score, exactly as the Utilization read takes them
   (DarlingFinOpsUtilizationReader). A server with no memory row in the 24 hours has no row here (CROSS JOIN LATERAL), so an old reading
   decides neither the verdict nor the score (#13443). */
mem_latest AS (
    SELECT
        s.server_id,
        latest.max_workers_count,
        latest.current_workers_count,
        latest.total_physical_memory_mb,
        latest.buffer_pool_mb,
        latest.total_server_memory_mb,
        latest.target_server_memory_mb
    FROM servers s
    CROSS JOIN LATERAL (
        SELECT max_workers_count, current_workers_count, total_physical_memory_mb, buffer_pool_mb, total_server_memory_mb, target_server_memory_mb
        FROM v_memory_stats
        WHERE server_id = s.server_id
        AND   collection_time >= $1
        ORDER BY collection_time DESC
        LIMIT 1
    ) AS latest
),
";

    /// <summary>The 24 hour memory grant pressure per server.</summary>
    private const string GrantsCte = @"/* Same workspace-memory pressure signals as the drill-down read, so the INVENTORY GRID cannot classify a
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
    AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
    GROUP BY server_id
),
";

    /// <summary>The newest size snapshot per server, its totals and its known databases.</summary>
    private const string SizeCtes = @"/* #8570: the newest size snapshot of every server, read ONCE. Its rows are the totals (storage_totals) and the idle check's known-databases
   universe (latest_dbs). The snapshot's time is not known when the statement is planned (it comes from each server's own newest row), so
   no chunk can be dropped at plan time: every reference to the hypertable plans every chunk of the size history, and the ones above the
   newest snapshot are only skipped while it runs. This read used to name the table three times (the newest time, then the totals and the
   databases each joined back on that time), 133 chunks each on a store with 133 days of history. FETCH FIRST (SELECT 1) ROWS WITH TIES returns every row
   that ties the newest collection_time of the server, which is exactly the rows an equality on that time returned, from one reference. The
   per-server LATERAL keeps the descent through the (server_id, collection_time) index, newest chunk first, as the old probe did. */
latest_size AS MATERIALIZED (
    SELECT
        s.server_id,
        newest.database_name,
        newest.total_size_mb,
        newest.used_size_mb
    FROM servers s
    CROSS JOIN LATERAL (
        SELECT d.database_name, d.total_size_mb, d.used_size_mb
        FROM v_database_size_stats d
        WHERE d.server_id = s.server_id
        ORDER BY d.collection_time DESC
        /* #12831: a limit the planner knows is pushed into a compressed chunk's sort, which then fails on WITH TIES. */
        FETCH FIRST (SELECT 1) ROWS WITH TIES
    ) AS newest
),
storage_totals AS (
    SELECT
        ls.server_id,
        SUM(ls.total_size_mb) / 1024.0 AS total_storage_gb,
        /* The allocated and free totals the Utilization view scores storage from (FinOpsUtilizationFigures.LatestStorageTotalsSql) at the same
           newest snapshot: a row with no total adds nothing to either, a row with no used size has no free space. */
        COALESCE(SUM(ls.total_size_mb), 0) AS alloc_mb,
        COALESCE(SUM(CASE WHEN ls.total_size_mb IS NOT NULL AND ls.used_size_mb IS NOT NULL THEN ls.total_size_mb - ls.used_size_mb END), 0) AS free_mb
    FROM latest_size ls
    GROUP BY ls.server_id
),
latest_dbs AS (
    SELECT DISTINCT
        ls.server_id,
        ls.database_name
    FROM latest_size ls
    WHERE ls.database_name NOT IN ('master', 'model', 'msdb', 'tempdb', 'PerformanceMonitor')
),
";

    /// <summary>The coverage rule comment above the idle coverage CTE in the single statement.</summary>
    private const string IdleCoverageComment = @"/* The recommendation row's coverage rule (DarlingFinOpsOptimizationReader.HasIdleCoverageAsync): a database is called idle for 7
   days only when the oldest query-stats sample is at or before $2 (now - 7 days) AND each complete UTC day in [$3, $5) -- D-7 through
   D-1, today excluded -- holds a sample ($4 is how many days). A server without that coverage gets NO idle_dbs row, so its
   count is NULL (a dash), never a count made from a window nothing watched. Covered servers count 0 when nothing is idle. */
";

    /// <summary>The per-server idle database count behind the coverage join, as the single statement has it.</summary>
    private const string IdleDbsCte = @"/* LEFT JOIN from servers, not an EXCEPT grouped by server_id: a server whose every known database is
   active has ZERO rows surviving an EXCEPT, and GROUP BY over zero rows contributes NO ROW for that
   server at all -- the outer LEFT JOIN then reads idle_db_count as NULL, not 0, and the loader's overlay-
   only-what-arrived rule (FinOpsTab.Loaders.cs) leaves the grid showing whatever idle count it last had
   instead of the fresh, correct zero. The old per-server statement never had this trap: its idle_dbs was
   a bare COUNT(DISTINCT ...) with no GROUP BY, which always returns exactly one row, 0 for zero matches.
   Rooting this CTE at servers (like size_latest/mem_latest) keeps that same one-row-always guarantee once
   the read went fleet-wide (#4227, caught by the live parity test). */
idle_dbs AS (
    SELECT
        s.server_id,
        COUNT(ld.database_name) FILTER (WHERE ad.database_name IS NULL) AS idle_db_count
    FROM servers s
    JOIN idle_coverage ic ON ic.server_id = s.server_id
    LEFT JOIN latest_dbs ld ON ld.server_id = s.server_id
    LEFT JOIN active_dbs ad
      ON ad.server_id = ld.server_id
     AND ad.database_name = ld.database_name
    GROUP BY s.server_id
)
";

    /// <summary>The single statement's final SELECT.</summary>
    private const string FleetSelect = @"SELECT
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
    m.server_id AS mem_server_id,
    st.alloc_mb,
    st.free_mb,
    c.cpu_samples,
    m.total_server_memory_mb,
    COALESCE(dag_role.ag_replica_role, ag_role.ag_replica_role, props.ag_replica_role),
    m.target_server_memory_mb
FROM servers s
LEFT JOIN LATERAL (
    SELECT server_id, collection_time, engine_edition, edition, ag_replica_role
    FROM server_properties
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS props ON true
" + NewestAgRoleJoin + "\n" + DagForwarderJoin + @"
LEFT JOIN cpu_24h c ON c.server_id = s.server_id
LEFT JOIN mem_latest m ON m.server_id = s.server_id
LEFT JOIN storage_totals st ON st.server_id = s.server_id
LEFT JOIN idle_dbs id ON id.server_id = s.server_id
LEFT JOIN grants g ON g.server_id = s.server_id
WHERE s.server_id <> 0";

    /// <summary>The local replica's role from the newest Availability Group snapshot taken since the <c>props</c> row (#13616), in that row's
    /// spelling. The primary of any group reads Primary, RESOLVING and an unknown role are neither. No row: the <c>props</c> role stands.</summary>
    internal const string NewestAgRoleJoin = @"LEFT JOIN LATERAL (
    SELECT CASE a.role_desc WHEN 'PRIMARY' THEN 'Primary' ELSE 'Secondary' END AS ag_replica_role, a.collection_time AS taken
    FROM ag_replica_states AS a
    WHERE a.server_id = props.server_id
    AND   a.collection_time >= props.collection_time
    AND   a.is_local
    AND   a.role_desc IN ('PRIMARY', 'SECONDARY')
    ORDER BY a.collection_time DESC, a.role_desc
    LIMIT 1
) AS ag_role ON true";

    /// <summary>#13748: the role of a primary that is a secondary through a distributed group (<see cref="DistributedGroupRole"/>), after
    /// <see cref="NewestAgRoleJoin"/>. The newest link snapshot decides, when it is no more than an hour older than the row the role comes from.
    /// A local primary group that is not the secondary of a distributed group leaves the server a primary, unless that group snapshot is more
    /// than an hour older than the link snapshot (#13879). So does a local group that is only the primary in the link snapshot itself, and
    /// a later link run that found no distributed group.</summary>
    internal const string DagForwarderJoin = @"LEFT JOIN LATERAL (
    SELECT '" + DistributedGroupRole.SecondaryRole + @"' AS ag_replica_role
    FROM (
        SELECT MAX(n.collection_time) AS taken
        FROM dag_link_states AS n
        WHERE n.server_id = props.server_id
        AND   n.collection_time >= COALESCE(ag_role.taken, props.collection_time) - INTERVAL '1 hour'
        AND   n.is_local
        AND   n.role_desc IN ('PRIMARY', 'SECONDARY')
    ) AS link
    WHERE COALESCE(ag_role.ag_replica_role, props.ag_replica_role) = 'Primary'
    AND   NOT EXISTS (
        SELECT 1
        FROM collection_log AS g
        WHERE g.server_id = props.server_id
        AND   g.collection_time > link.taken
        AND   g.collector_name = 'dag_link_states'
        AND   " + DistributedGroupRole.EmptyRunSql + @")
    AND   (
        SELECT MIN(r.role_desc)
        FROM (
            SELECT MAX(f.role_desc) AS role_desc
            FROM dag_link_states AS f
            WHERE f.server_id = props.server_id
            AND   f.collection_time = link.taken
            AND   f.is_local
            AND   f.role_desc IN ('PRIMARY', 'SECONDARY')
            GROUP BY lower(f.member_ag_name)
        ) AS r) = 'SECONDARY'
    AND   NOT EXISTS (
        SELECT 1
        FROM ag_replica_states AS g
        WHERE g.server_id = props.server_id
        AND   g.collection_time = COALESCE(ag_role.taken, (
            SELECT MAX(x.collection_time)
            FROM ag_replica_states AS x
            WHERE x.server_id = props.server_id
            AND   x.collection_time >= props.collection_time - INTERVAL '1 hour'
            AND   x.is_local))
        AND   g.collection_time >= link.taken - INTERVAL '1 hour'
        AND   g.is_local
        AND   g.role_desc = 'PRIMARY'
        AND   NOT EXISTS (
            SELECT 1
            FROM dag_link_states AS f
            WHERE f.server_id = props.server_id
            AND   f.collection_time = link.taken
            AND   f.is_local
            AND   f.role_desc = 'SECONDARY'
            AND   lower(f.member_ag_name) = lower(g.ag_name)))
) AS dag_role ON true";

    /// <summary>The per-server memory, grant and property columns the fleet read selects, in <see cref="FleetQueries.Base"/>'s order: server id, max workers,
    /// current workers, grant waiters, grant timeouts, forced grants, grant utilization, engine edition, edition, physical memory, buffer pool, the
    /// memory row's server id, total server memory, AG replica role, target server memory. It roots the answer at <c>servers</c>, so every registered server has a row.</summary>
    private const string BaseSelect = @"
SELECT
    s.server_id,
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
    m.server_id AS mem_server_id,
    m.total_server_memory_mb,
    COALESCE(dag_role.ag_replica_role, ag_role.ag_replica_role, props.ag_replica_role),
    m.target_server_memory_mb
FROM servers s
LEFT JOIN LATERAL (
    SELECT server_id, collection_time, engine_edition, edition, ag_replica_role
    FROM server_properties
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS props ON true
" + NewestAgRoleJoin + "\n" + DagForwarderJoin + @"
LEFT JOIN mem_latest m ON m.server_id = s.server_id
LEFT JOIN grants g ON g.server_id = s.server_id
WHERE s.server_id <> 0";

    /// <summary><see cref="IdleDbsCte"/> without its coverage join: the count for every server, which the caller keeps only for the servers the
    /// coverage read returns (a server without coverage has no idle count, the same NULL the single statement gives it).</summary>
    private const string IdleDbsAllCte = @"/* Same one-row-per-server rule as the single statement's idle_dbs (#4227), rooted at servers. The coverage join is applied by the caller. */
idle_dbs AS (
    SELECT
        s.server_id,
        COUNT(ld.database_name) FILTER (WHERE ad.database_name IS NULL) AS idle_db_count
    FROM servers s
    LEFT JOIN latest_dbs ld ON ld.server_id = s.server_id
    LEFT JOIN active_dbs ad
      ON ad.server_id = ld.server_id
     AND ad.database_name = ld.database_name
    GROUP BY s.server_id
)";

    /// <summary>The storage totals and the uncovered idle counts, per server (columns: server id, total storage GB, allocated MB, free MB, idle count).</summary>
    private const string SizeIdleSelect = @"
SELECT
    s.server_id,
    st.total_storage_gb,
    st.alloc_mb,
    st.free_mb,
    id.idle_db_count
FROM servers s
LEFT JOIN storage_totals st ON st.server_id = s.server_id
LEFT JOIN idle_dbs id ON id.server_id = s.server_id
WHERE s.server_id <> 0";

    /// <summary>A CTE list without its trailing comma, so a SELECT can follow it.</summary>
    private static string EndCtes(string cteText) => cteText.TrimEnd().TrimEnd(',');

    /// <summary>
    /// #9149: the four independent reads <see cref="ServerMetricsSql"/> is made of. Each takes the same five parameters (<c>$1</c> the CPU
    /// cutoff, <c>$2</c> the idle cutoff, <c>$3</c> the coverage start, <c>$4</c> the days to cover, <c>$5</c> the coverage end) and keys rows by
    /// server id in column 0. <see cref="Cpu"/> is the 24 hour CPU figures, <see cref="Base"/> the server list, <see cref="SizeIdle"/> the storage totals and idle count,
    /// and <see cref="IdleCoverage"/> the servers whose idle count counts.
    /// </summary>
    internal sealed record FleetQueries(string Cpu, string Base, string SizeIdle, string IdleCoverage)
    {
        /// <summary>The queries with the idle check reading the raw query stats table, the always correct form (<see cref="ServerMetricsSql"/>'s raw shape).</summary>
        internal static readonly FleetQueries Raw = new(
            Cpu: FleetHeader + "WITH " + EndCtes(CpuCtes) + "\nSELECT server_id, avg_cpu_pct, max_cpu_pct, p95_cpu_pct, cpu_samples FROM cpu_24h",
            Base: "WITH " + EndCtes(MemoryLatestCte + GrantsCte) + BaseSelect,
            SizeIdle: "WITH " + SizeCtes + IdleActiveDbsRawCte + "\n" + IdleDbsAllCte + SizeIdleSelect,
            IdleCoverage: "WITH " + EndCtes(IdleCoverageRawCte) + "\nSELECT server_id FROM idle_coverage");
    }

    /// <summary>The RAW <c>idle_coverage</c> CTE in <see cref="ServerMetricsSql"/>, verbatim — the second anchor <see cref="ServerMetricsSqlFor"/>
    /// replaces, so the coverage days come from the same hourly rollup as the activity check rather than a raw 7-day scan of every server. The raw days are one <c>EXISTS</c> probe per complete day and server (an index range seek
    /// on <c>(server_id, collection_time)</c> each, written in the select list so the planner keeps one index scan per day, see <c>IdleCoverageSql</c>), not a <c>COUNT(DISTINCT ...)</c> over every raw row of the 7 days (#5492).</summary>
    private const string IdleCoverageRawCte = @"idle_coverage AS (
    SELECT s.server_id
    FROM servers s
    WHERE (SELECT COUNT(*)
           FROM (SELECT EXISTS (SELECT 1
                                FROM v_query_stats q
                                WHERE q.server_id = s.server_id
                                AND   q.collection_time >= d.day_start
                                AND   q.collection_time <  d.day_start + INTERVAL '1 day') AS has_sample
                 FROM generate_series(CAST($3 AS timestamp), CAST($5 AS timestamp) - INTERVAL '1 day', INTERVAL '1 day') AS d(day_start)) AS probes
           WHERE has_sample) >= $4
    AND   EXISTS (SELECT 1 FROM v_query_stats o WHERE o.server_id = s.server_id AND o.collection_time <= $2)
),";

    /// <summary>
    /// The routed <c>idle_coverage</c>: the distinct complete UTC days ([$3, $5)) holding a rollup bucket from <paramref name="relationSql"/>,
    /// UNION the raw days at or after <paramref name="watermarkUtc"/> the aggregate has not materialized yet. The oldest-sample check is a bucket
    /// starting before the hour of <paramref name="idleCutoffUtc"/>, or a raw sample at or before the cutoff. Only the hour holding the cutoff is judged conservatively.
    /// </summary>
    private static string IdleCoverageForCagg(string relationSql, DateTime watermarkUtc, DateTime idleCutoffUtc)
    {
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var watermark = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{watermarkUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var floorHour = TimescaleSupport.AlignDown(idleCutoffUtc, TimescaleSupport.HourlyBucket);
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var oldestBucketBefore = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{floorHour:yyyy-MM-dd HH:mm:ss.ffffff}'");

        return $@"idle_coverage AS (
    SELECT d.server_id
    FROM (
        SELECT server_id
        FROM (
            SELECT server_id, CAST(bucket AS DATE) AS sample_day
            FROM {relationSql}
            WHERE bucket >= $3
            AND   bucket <  $5

            UNION

            SELECT server_id, CAST(collection_time AS DATE) AS sample_day
            FROM v_query_stats
            WHERE collection_time >= {watermark}
            AND   collection_time >= $3
            AND   collection_time <  $5
        ) AS days
        GROUP BY server_id
        HAVING COUNT(DISTINCT sample_day) >= $4
    ) AS d
    WHERE EXISTS (SELECT 1 FROM {relationSql} WHERE server_id = d.server_id AND bucket < {oldestBucketBefore})
       OR EXISTS (SELECT 1 FROM v_query_stats r WHERE r.server_id = d.server_id AND r.collection_time <= $2)
),";
    }

    /// <summary>The RAW <c>active_dbs</c> CTE in <see cref="ServerMetricsSql"/>, verbatim — the anchor
    /// <see cref="ServerMetricsSqlFor"/> replaces to route the idle check through the rollup.</summary>
    private const string IdleActiveDbsRawCte = @"active_dbs AS (
    SELECT DISTINCT server_id, database_name
    FROM v_query_stats
    WHERE collection_time >= $2
    AND   delta_execution_count > 0
),";

    /// <summary>
    /// The routed <c>active_dbs</c>: every whole hour from <paramref name="relationSql"/> (#3653) from <paramref name="ceilingHourUtc"/>,
    /// UNION the raw leading edge <c>[$2, ceilingHour)</c>, UNION the raw trailing edge <c>[watermark, now)</c> (<see cref="RollupMaterializationWatermark"/>).
    /// A database is active if any arm shows an execution (#4227). The trailing edge is the expensive one, so it is read only for a server
    /// with a known database still idle after the first two arms (<c>edge_servers</c>), one server at a time through the <c>(server_id, collection_time)</c> index (#8570).
    /// </summary>
    private static string IdleActiveDbsForCagg(string relationSql, DateTime ceilingHourUtc, DateTime watermarkUtc)
    {
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var ceiling = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{ceilingHourUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var watermark = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{watermarkUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");

        return $@"/* #8570: the trailing raw edge is probed only for what the rest of the window has not already shown active. Read whole, it was the third arm of
   a UNION over every raw row since the watermark: 1.7 million rows (the whole current chunk, 371,600 pages on a 42 server store) to find a few hundred
   (server, database) pairs. The rollup and the leading edge answer first. The edge is then read, one server at a time through the
   (server_id, collection_time) index, only for a server that still has a known database with no execution so far, and a server whose known
   databases are all active is not read at all. The result is the same set of pairs for every known database, which is the only thing idle_dbs asks of it. */
window_active_dbs AS (
    SELECT DISTINCT server_id, database_name
    FROM {relationSql}
    WHERE bucket >= {ceiling}
    AND   execution_count_sum > 0

    UNION

    SELECT DISTINCT server_id, database_name
    FROM v_query_stats
    WHERE collection_time >= $2
    AND   collection_time < {ceiling}
    AND   delta_execution_count > 0
),
edge_servers AS (
    SELECT DISTINCT ld.server_id
    FROM latest_dbs ld
    WHERE NOT EXISTS (SELECT 1
                      FROM window_active_dbs wa
                      WHERE wa.server_id = ld.server_id
                      AND   wa.database_name = ld.database_name)
),
active_dbs AS (
    SELECT server_id, database_name
    FROM window_active_dbs

    UNION

    SELECT es.server_id, edge.database_name
    FROM edge_servers es
    CROSS JOIN LATERAL (
        SELECT DISTINCT q.database_name
        FROM v_query_stats q
        WHERE q.server_id = es.server_id
        AND   q.collection_time >= {watermark}
        AND   q.delta_execution_count > 0
    ) AS edge
),";
    }

    /// <summary>
    /// <see cref="ServerMetricsSql"/> with the idle check routed through the hourly stitched rollup (<paramref name="coverage"/>) from
    /// <c>ceilingHour(idleCutoffUtc)</c> to <paramref name="watermarkUtc"/>'s bucket ceiling, raw for the two edges outside that.
    /// Call it only once <see cref="RollupMaterializationWatermark.GetAsync"/> has answered a real watermark for the database-grain hourly family,
    /// otherwise the unrouted <see cref="ServerMetricsSql"/> is the correct read.
    /// </summary>
    public static string ServerMetricsSqlFor(RollupCoverage coverage, DateTime idleCutoffUtc, DateTime watermarkUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        var (ceilingHour, relationSql) = IdleRelation(coverage, idleCutoffUtc);

        var activeRouted = FinOpsRollupRouting.RouteOrThrow(
            ServerMetricsSql,
            IdleActiveDbsRawCte,
            IdleActiveDbsForCagg(relationSql, ceilingHour, watermarkUtc),
            "server inventory idle databases");
        return FinOpsRollupRouting.RouteOrThrow(
            activeRouted,
            IdleCoverageRawCte,
            IdleCoverageForCagg(relationSql, watermarkUtc, idleCutoffUtc),
            "server inventory idle coverage");
    }

    /// <summary><see cref="FleetQueries"/> with the idle check routed through the hourly stitched rollup, by the same substitutions
    /// <see cref="ServerMetricsSqlFor"/> makes in the single statement.</summary>
    internal static FleetQueries FleetQueriesFor(RollupCoverage coverage, DateTime idleCutoffUtc, DateTime watermarkUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        var (ceilingHour, relationSql) = IdleRelation(coverage, idleCutoffUtc);
        var raw = FleetQueries.Raw;
        return raw with
        {
            SizeIdle = FinOpsRollupRouting.RouteOrThrow(
                raw.SizeIdle, IdleActiveDbsRawCte, IdleActiveDbsForCagg(relationSql, ceilingHour, watermarkUtc), "server inventory idle databases"),
            IdleCoverage = "WITH " + EndCtes(IdleCoverageForCagg(relationSql, watermarkUtc, idleCutoffUtc)) + "\nSELECT server_id FROM idle_coverage"
        };
    }

    /// <summary>The ceiling hour of the idle cutoff and the stitched hourly relation the routed idle reads share.</summary>
    private static (DateTime CeilingHour, string RelationSql) IdleRelation(RollupCoverage coverage, DateTime idleCutoffUtc)
    {
        var floorHour = TimescaleSupport.AlignDown(idleCutoffUtc, TimescaleSupport.HourlyBucket);
        var ceilingHour = floorHour == idleCutoffUtc ? floorHour : floorHour + TimescaleSupport.HourlyBucket;
        return (ceilingHour, coverage.StitchedRelationSql(
            TimescaleSupport.QueryStatsDbHourlyView, "f", ceilingHour, RollupCoverage.StitchTier.Hourly));
    }

    /// <summary>One read of <paramref name="sql"/> with the five fleet parameters, returning every row's values (DBNull kept).</summary>
    private static async Task<List<object?[]>> ReadRowsAsync(
        NpgsqlDataSource dataSource, string sql, DateTime now, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(now.AddHours(-24), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(now.AddDays(-7), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(DarlingFinOpsOptimizationReader.IdleCoverageStartUtc(now), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = DarlingFinOpsOptimizationReader.IdleCoverageDays });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(DarlingFinOpsOptimizationReader.IdleCoverageEndUtc(now), DateTimeKind.Unspecified) });

        var rows = new List<object?[]>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(values);
        }

        return rows;
    }

    /// <summary>
    /// The fleet read's single-statement columns (the ordinals the <c>Fleet...For</c> readers use, 0 to 22), filled from the four reads. A column
    /// whose read has no row for the server stays NULL, as the single statement's LEFT JOINs left it.
    /// </summary>
    private static System.Data.DataTable JoinFleetRows(
        List<object?[]> cpuRows, List<object?[]> baseRows, List<object?[]> sizeIdleRows, List<object?[]> coverageRows)
    {
        var cpu = cpuRows.ToDictionary(r => (int)r[0]!);
        var sizeIdle = sizeIdleRows.ToDictionary(r => (int)r[0]!);
        var covered = new HashSet<int>(coverageRows.Select(r => (int)r[0]!));

        var table = new System.Data.DataTable();
        for (var i = 0; i < 23; i++) table.Columns.Add("c" + i, typeof(object));

        foreach (var b in baseRows)
        {
            var id = (int)b[0]!;
            var row = new object?[23];
            Array.Fill(row, DBNull.Value);
            row[0] = id;
            if (cpu.TryGetValue(id, out var c))
            {
                row[1] = c[1];
                row[4] = c[2];
                row[5] = c[3];
                row[19] = c[4];
            }

            if (sizeIdle.TryGetValue(id, out var z))
            {
                row[2] = z[1];
                row[17] = z[2];
                row[18] = z[3];
                if (covered.Contains(id)) row[3] = z[4];
            }

            row[6] = b[1];
            row[7] = b[2];
            row[8] = b[3];
            row[9] = b[4];
            row[10] = b[5];
            row[11] = b[6];
            row[12] = b[7];
            row[13] = b[8];
            row[14] = b[9];
            row[15] = b[10];
            row[16] = b[11];
            row[20] = b[12];
            row[21] = b[13];
            row[22] = b[14];
            table.Rows.Add(row);
        }

        return table;
    }

    /// <summary>
    /// Every server's overlay metrics in one round trip (#4227). Routes the idle check through the rollup when the database-grain hourly family
    /// exists and has a real materialization watermark (the successor's, else the legacy's), otherwise falls back to the slower, always correct
    /// <see cref="ServerMetricsSql"/>. <paramref name="rollups"/> and <paramref name="coverage"/> are the caller's cached availability probe.
    /// </summary>
    public static async Task<Dictionary<int, ServerMetricsDto>> GetServerMetricsAsync(
        NpgsqlDataSource dataSource, RollupAvailability rollups, RollupCoverage coverage, int commandTimeoutSeconds,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var now = nowUtc ?? DateTime.UtcNow;
        var idleCutoff = now.AddDays(-7);

        /* #9149: the four independent inputs run at the same time, each on its own pooled connection (at most four open at once), so a cold first call
           waits for the slowest one instead of the sum of all of them. The CPU and the server-list reads do not depend on the watermark, so they start
           first and the watermark probe overlaps them. The rows are joined by server id below, into the single statement's columns. */
        var cpuTask = ReadRowsAsync(dataSource, FleetQueries.Raw.Cpu, now, commandTimeoutSeconds, cancellationToken);
        var baseTask = ReadRowsAsync(dataSource, FleetQueries.Raw.Base, now, commandTimeoutSeconds, cancellationToken);

        DateTime? watermark = null;
        if (rollups.DbGrainHourly)
        {
            var liveRelation = rollups.DbGrainIntervalHourly
                ? TimescaleSupport.QueryStatsDbIntervalHourlyView
                : TimescaleSupport.QueryStatsDbHourlyView;
            watermark = await RollupMaterializationWatermark.GetAsync(
                dataSource, liveRelation, TimescaleSupport.HourlyBucket,
                commandTimeoutSeconds, cancellationToken);
        }

        var queries = watermark is DateTime mark
            ? FleetQueriesFor(coverage, idleCutoff, mark)
            : FleetQueries.Raw;
        var sizeIdleTask = ReadRowsAsync(dataSource, queries.SizeIdle, now, commandTimeoutSeconds, cancellationToken);
        var coverageTask = ReadRowsAsync(dataSource, queries.IdleCoverage, now, commandTimeoutSeconds, cancellationToken);
        await Task.WhenAll(cpuTask, baseTask, sizeIdleTask, coverageTask);

        var results = new Dictionary<int, ServerMetricsDto>();
        using var joined = JoinFleetRows(await cpuTask, await baseTask, await sizeIdleTask, await coverageTask);
        using var reader = joined.CreateDataReader();
        while (reader.Read())
        {
            /* The verdict is computed HERE rather than as a SQL CASE, so this grid and the drill-down
               cannot disagree — they now call the same predicate. The old inline CASE was copies 5 and 6
               of the ratio bug, on the screen the field report was actually looking at (#2246). */
            var status = FleetProvisioningStatusFor(reader);

            results[reader.GetInt32(0)] = new ServerMetricsDto(
                reader.IsDBNull(1) ? null : Convert.ToDecimal(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDecimal(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3)),
                status,
                FleetHealthScoreFor(reader));
        }

        return results;
    }

    /// <summary>
    /// The Server Inventory health score for one fleet-read row: the same score the Utilization view shows, from the same inputs and window
    /// (<see cref="FinOpsUtilizationFigures.HealthScore(bool, decimal, int, int, decimal)"/>): 24-hour p95 CPU, the newest memory row's buffer pool over
    /// physical memory, and the free share of the newest database-size snapshot. Null when the window holds no CPU sample or no memory row.
    /// Ordinals: 1 avg CPU, 5 p95 CPU, 14 physical memory, 15 buffer pool, 16 memory-row server id, 17 allocated MB, 18 free MB.
    /// </summary>
    public static int? FleetHealthScoreFor(System.Data.Common.DbDataReader reader)
    {
        if (reader.IsDBNull(1) || reader.IsDBNull(16)) return null;

        var allocatedMb = reader.IsDBNull(17) ? 0m : Convert.ToDecimal(reader.GetValue(17));
        var freeMb = reader.IsDBNull(18) ? 0m : Convert.ToDecimal(reader.GetValue(18));
        return FinOpsUtilizationFigures.HealthScore(
            hasCpuSample: true,
            p95CpuPct: reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)),
            physicalMemoryMb: reader.IsDBNull(14) ? 0 : Convert.ToInt32(reader.GetValue(14)),
            bufferPoolMb: reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15)),
            freeSpacePct: FinOpsUtilizationFigures.FreeSpacePct(allocatedMb, freeMb));
    }

    /// <summary>
    /// The provisioning verdict for one fleet row, or null with no CPU sample, since <c>Evaluate</c> would read 0% as
    /// OVER_PROVISIONED. A master gets N/A, a secondary NOT_JUDGED_SECONDARY (#7705), too few samples NOT_ENOUGH_DATA,
    /// matching the drill-down (#6139). Ordinals follow the fleet SELECT.
    /// </summary>
    public static string? FleetProvisioningStatusFor(System.Data.Common.DbDataReader reader)
    {
        if (reader.IsDBNull(1)) return null;

        return ProvisioningVerdict.Evaluate(
            avgCpuPercent: Convert.ToDecimal(reader.GetValue(1)),
            maxCpuPercent: reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
            p95CpuPercent: reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)),
            maxGrantWaiters: reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
            grantTimeouts: reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
            forcedGrants: reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
            grantUtilizationPercent: reader.IsDBNull(11) ? 0m : Convert.ToDecimal(reader.GetValue(11)),
            maxWorkers: reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
            currentWorkers: reader.IsDBNull(7) ? (int?)null : Convert.ToInt32(reader.GetValue(7)),
            engineEdition: reader.IsDBNull(12) ? null : Convert.ToInt32(reader.GetValue(12)),
            edition: reader.IsDBNull(13) ? null : reader.GetString(13),
            cpuSamples: reader.IsDBNull(19) ? 0L : Convert.ToInt64(reader.GetValue(19)),
            stolenMemory: new StolenMemory(
                reader.IsDBNull(20) ? 0 : Convert.ToInt32(reader.GetValue(20)),
                reader.IsDBNull(22) ? 0 : Convert.ToInt32(reader.GetValue(22)),
                reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15))),
            isAgSecondary: ProvisioningVerdict.IsSecondaryReplicaRole(reader.IsDBNull(21) ? null : reader.GetString(21)));
    }

    /// <summary>
    /// #1591: the Hardware Note for one inventory row, or null when hardware is present. Both cpu_count and physical_memory_mb must be absent,
    /// because they come from the same guarded <c>sys.dm_os_sys_info</c> read: both NULL means it was denied, one NULL is only an odd value.
    /// Without it the grid shows the <c>IsDBNull ? 0</c> coalesce as a literal 0.
    /// </summary>
    public static string? HardwareNoteFor(bool cpuCountIsNull, bool physicalMemoryIsNull) =>
        cpuCountIsNull && physicalMemoryIsNull
            ? "Hardware inventory (CPU, memory, sockets) unavailable - the monitoring login likely lacks VIEW SERVER STATE (VIEW DATABASE STATE on Azure SQL DB) on this server."
            : null;

    /// <summary>
    /// Latest collected properties per server joined to the registry, the Server Inventory base rows. DISTINCT ON keeps each server's newest server_properties row.
    /// <para>Only configured servers by default (Web 11): a row stays when <c>is_enabled</c> is true or a <c>config.config_monitored_servers</c> row exists.
    /// A removed server is <c>is_enabled = FALSE</c> with no config row (<c>DisableOrphanedServersSql</c>) and drops out of every count.
    /// <c>$1</c> (include_removed) keeps those rows.</para>
    /// </summary>
    public const string ServerInventorySql = $@"
SELECT
    sp.server_id,
    COALESCE(s.display_name, s.server_name) AS server_name,
    sp.edition,
    sp.product_version,
    sp.product_level,
    sp.product_update_level,
    sp.engine_edition,
    sp.cpu_count,
    sp.physical_memory_mb,
    sp.socket_count,
    sp.cores_per_socket,
    sp.is_hadr_enabled,
    sp.is_clustered,
    sp.collection_time,
    sp.sqlserver_start_time,
    sp.host_os_version,
    /* #13616: a failover stores no properties row, so a newer Availability Group snapshot decides the role. */
    COALESCE(dag_role.ag_replica_role, ag_role.ag_replica_role, sp.ag_replica_role) AS ag_replica_role,
    s.is_enabled,
    COALESCE(s.monthly_cost_usd, 0) AS monthly_cost_usd,
    /* #2359: real collection freshness, which is NOT what sp.collection_time means. server_properties
       has FrequencyMinutes 0 - collected once on server load - so its timestamp is the last service
       start, not a heartbeat. Appended LAST so no existing reader ordinal moves. */
    (SELECT MAX(cl.collection_time) FROM v_collection_log cl WHERE cl.server_id = sp.server_id AND {CollectionRunSql.SuccessfulCollectorRun}) AS last_collection,
    /* #7176: the zone id and offset that turn sqlserver_start_time (server-local) into UTC. Appended LAST so no existing reader ordinal moves. */
    sp.utc_offset_minutes,
    sp.time_zone_id,
    sp.virtual_machine_type,
    s.server_name AS connection_key
FROM (
    SELECT DISTINCT ON (server_id)
        server_id, edition, product_version, product_level, product_update_level,
        engine_edition, cpu_count, physical_memory_mb, socket_count, cores_per_socket,
        is_hadr_enabled, is_clustered, collection_time,
        sqlserver_start_time, host_os_version, ag_replica_role, utc_offset_minutes, time_zone_id, virtual_machine_type
    FROM server_properties
    ORDER BY server_id, collection_time DESC
) sp
JOIN servers s ON s.server_id = sp.server_id
CROSS JOIN LATERAL (SELECT sp.server_id, sp.collection_time, sp.ag_replica_role) AS props
{NewestAgRoleJoin}
{DagForwarderJoin}
WHERE $1
   OR s.is_enabled
   OR EXISTS (SELECT 1 FROM config.config_monitored_servers c WHERE c.server_id = s.server_id)
ORDER BY s.is_enabled DESC, server_name";

    public static async Task<List<ServerInventoryDto>> GetServerInventoryAsync(
        NpgsqlDataSource dataSource, int commandTimeoutSeconds, bool includeRemoved = false,
        CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(ServerInventorySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeRemoved });

        var items = new List<ServerInventoryDto>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var version = reader.IsDBNull(3) ? "" : reader.GetString(3);
            var level = reader.IsDBNull(4) ? "" : reader.GetString(4);
            var updateLevel = reader.IsDBNull(5) ? null : reader.GetString(5);
            var versionDisplay = !string.IsNullOrEmpty(updateLevel)
                ? $"{version} - {updateLevel}"
                : $"{version} - {level}";

            items.Add(new ServerInventoryDto(
                ServerId: reader.GetInt32(0),
                ServerName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                Edition: reader.IsDBNull(2) ? "" : reader.GetString(2),
                ProductVersion: versionDisplay,
                EngineEdition: reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
                CpuCount: reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7)),
                PhysicalMemoryMb: reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                HardwareUnavailableReason: HardwareNoteFor(reader.IsDBNull(7), reader.IsDBNull(8)),
                SocketCount: reader.IsDBNull(9) ? null : Convert.ToInt32(reader.GetValue(9)),
                CoresPerSocket: reader.IsDBNull(10) ? null : Convert.ToInt32(reader.GetValue(10)),
                IsHadrEnabled: reader.IsDBNull(11) ? null : reader.GetBoolean(11),
                IsClustered: reader.IsDBNull(12) ? null : reader.GetBoolean(12),
                /* #2359: the CONFIG SNAPSHOT time, not a freshness heartbeat. */
                InventoryAsOfUtc: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                /* sqlserver_start_time is the server's LOCAL clock — read verbatim. host OS + AG role are the collected guarded values. */
                SqlServerStartTime: reader.IsDBNull(14) ? null : reader.GetDateTime(14),
                HostOsVersion: CleanHostOsVersion(reader.IsDBNull(15) ? null : reader.GetString(15)),
                AgReplicaRole: reader.IsDBNull(16) ? "Standalone" : reader.GetString(16),
                IsEnabled: reader.IsDBNull(17) || reader.GetBoolean(17),
                MonthlyCost: reader.IsDBNull(18) ? 0m : Convert.ToDecimal(reader.GetValue(18)),
                LastCollectedUtc: reader.IsDBNull(19) ? null : reader.GetDateTime(19),
                UtcOffsetMinutes: reader.IsDBNull(20) ? null : reader.GetInt32(20),
                TimeZoneId: reader.IsDBNull(21) ? null : reader.GetString(21),
                VirtualMachineType: reader.IsDBNull(22) ? null : reader.GetString(22),
                ConnectionKey: reader.GetString(23)));
        }
        return items;
    }
}
