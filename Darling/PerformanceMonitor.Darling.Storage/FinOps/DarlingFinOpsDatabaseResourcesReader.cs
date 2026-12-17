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

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One database's resource usage over the window (CPU, reads, writes, I/O and their shares).</summary>
public sealed record DatabaseResourceUsage(
    string DatabaseName, long CpuTimeMs, long LogicalReads, long PhysicalReads, long LogicalWrites, long ExecutionCount,
    decimal IoReadMb, decimal IoWriteMb, long IoStallMs, decimal PctCpuShare, decimal PctIoShare);

/// <summary>One database in a top-consumer list. By-total rows carry CPU in <see cref="CpuTimeMs"/>; by-average rows
/// carry the total in <see cref="TotalCpuTimeMs"/> and the average CPU per execution, unrounded, in
/// <see cref="AvgCpuMs"/> (#5644 W4: <see cref="CpuTimeMs"/> on those rows is only the whole-ms rounding of it, kept
/// for older callers; rank and display on <see cref="AvgCpuMs"/>).</summary>
public sealed record TopResourceConsumer(
    string DatabaseName, long CpuTimeMs, long ExecutionCount, decimal IoTotalMb, decimal PctCpu, decimal PctIo,
    long TotalCpuTimeMs, decimal AvgIoMb, decimal AvgCpuMs = 0m);

/// <summary>
/// The FinOps Database Resources reads (per-database usage and the top consumers), shared by the viewer and the
/// service so there is one copy of the SQL and of the retention-tier routing. The caller passes the rollup
/// availability and coverage it probed and the window start it computed; this reader resolves the tier from
/// them and reads the clock again when it does, exactly as the viewer did before the move.
/// </summary>
public static class DarlingFinOpsDatabaseResourcesReader
{
    /* ── #1661: retention-tier routing for the aggregate workload queries ───────────────────────────────
       These sum additively over database_name, which is exactly what the rollups materialize, so routing
       them is lossless. Each swap throws if it matches nothing, so editing the SQL without updating the
       matching fragment fails loudly instead of silently leaving the panel on raw. */

    /// <summary>The database-grain CTE in <see cref="DatabaseResourceUsageSql"/>, verbatim.</summary>
    private const string WorkloadCteRaw = $"""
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
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY database_name
""";

    /// <summary>
    /// The same CTE over the per-database rollup. This is the ONE reader that needs
    /// <c>query_stats_db_hourly</c>: it sums the I/O columns, which the query-grain aggregate does not carry.
    /// The rollup already applies the same <c>delta_worker_time IS NOT NULL</c> filter, so it is dropped here.
    /// <paramref name="relationSql"/> is the FROM-clause item (#3653 A6): either <c>collect.&lt;relation&gt; AS f</c>
    /// unchanged, or <see cref="RollupCoverage.StitchedRelationSql"/>'s stitched form when a successor applies —
    /// either way the alias is <c>f</c>, so the rest of the CTE reads through it unqualified exactly as before.
    /// </summary>
    private static string WorkloadCteForCagg(string relationSql) => $"""
        database_name,
        SUM(worker_time_sum) / 1000.0 AS cpu_time_ms,
        SUM(logical_reads_sum) AS logical_reads,
        SUM(physical_reads_sum) AS physical_reads,
        SUM(logical_writes_sum) AS logical_writes,
        SUM(execution_count_sum) AS execution_count
    FROM {relationSql}
    WHERE server_id = $1
    AND   bucket >= $2
    GROUP BY database_name
""";

    /// <summary>The CPU/execution CTE shared by both top-consumer queries, verbatim.</summary>
    private const string ConsumerCteRaw = $"""
        database_name,
        SUM(delta_worker_time) / 1000.0 AS cpu_time_ms,
        SUM(delta_execution_count) AS execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_worker_time IS NOT NULL
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY database_name
""";

    /// <summary>
    /// The same CTE over the QUERY-grain rollup — these two need only CPU and executions, both of which
    /// <c>query_stats_hourly</c> already carries, so they route without the per-database aggregate.
    /// <paramref name="relationSql"/> is the FROM-clause item (#3653 A6) — see <see cref="WorkloadCteForCagg"/>.
    /// </summary>
    private static string ConsumerCteForCagg(string relationSql) => $"""
        database_name,
        SUM(worker_time_sum) / 1000.0 AS cpu_time_ms,
        SUM(execution_count_sum) AS execution_count
    FROM {relationSql}
    WHERE server_id = $1
    AND   bucket >= $2
    GROUP BY database_name
""";

    /// <summary>
    /// The CPU/execution CTE over the io hourly rollup for the window's whole hours plus raw for the edges (#11563), in the one statement. $3 is the
    /// first hour read from the rollup and $4 the rollup's ceiling, both from <see cref="FinOpsIoHourlyRoute.Route"/>. Three parts that never overlap:
    /// rollup buckets in <c>[$3, $4)</c>, raw rows in <c>[$2, $3)</c> (the partial first hour, or the hours before a rollup younger than the
    /// window), and raw rows from <c>$4</c> on (the hours the rollup has not built). The raw parts keep <see cref="ConsumerCteRaw"/>'s row rule, so a
    /// zero-interval row is left out of every part (the rollup leaves it out when it materializes). A rollup bucket whose worker time is NULL in every
    /// row is a database the raw rule never counts, so it is left out too.
    /// </summary>
    private static string ConsumerCteWholeHours(string relationSql) => $"""
        u.database_name,
        SUM(u.worker_time) / 1000.0 AS cpu_time_ms,
        SUM(u.executions) AS execution_count
    FROM (
        SELECT f.database_name, f.worker_time_sum AS worker_time, f.execution_count_sum AS executions
        FROM {relationSql}
        WHERE f.server_id = $1
        AND   f.bucket >= $3
        AND   f.bucket <  $4
        AND   f.worker_time_sum IS NOT NULL

        UNION ALL

        SELECT database_name, delta_worker_time, delta_execution_count
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <  $3
        AND   delta_worker_time IS NOT NULL
        AND   {TimescaleSupport.IntervalHonestSourceFilter}

        UNION ALL

        SELECT database_name, delta_worker_time, delta_execution_count
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $4
        AND   delta_worker_time IS NOT NULL
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
    ) AS u
    GROUP BY u.database_name
""";

    /// <summary>
    /// <see cref="WorkloadCteRaw"/> over the io hourly rollup for the window's whole hours plus raw for the edges (#11777), in the one statement. The
    /// parameters and the three parts are <see cref="ConsumerCteWholeHours"/>'s own ($2 cutoff, $3 first rollup hour, $4 rollup ceiling), with the
    /// five sums this CTE reads: worker time, logical reads, physical reads, logical writes and executions. The io hourly carries all of them. The
    /// raw parts keep <see cref="WorkloadCteRaw"/>'s row rule, so a zero-interval row is left out of every part, and a rollup bucket whose worker time
    /// is NULL in every row is a database the raw rule never counts, so it is left out too. Every sum is over the same column types as the raw
    /// statement's, so the result columns keep its types.
    /// </summary>
    private static string WorkloadCteWholeHours(string relationSql) => $"""
        u.database_name,
        SUM(u.worker_time) / 1000.0 AS cpu_time_ms,
        SUM(u.logical_reads) AS logical_reads,
        SUM(u.physical_reads) AS physical_reads,
        SUM(u.logical_writes) AS logical_writes,
        SUM(u.executions) AS execution_count
    FROM (
        SELECT
            f.database_name, f.worker_time_sum AS worker_time, f.logical_reads_sum AS logical_reads,
            f.physical_reads_sum AS physical_reads, f.logical_writes_sum AS logical_writes, f.execution_count_sum AS executions
        FROM {relationSql}
        WHERE f.server_id = $1
        AND   f.bucket >= $3
        AND   f.bucket <  $4
        AND   f.worker_time_sum IS NOT NULL

        UNION ALL

        SELECT database_name, delta_worker_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, delta_execution_count
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <  $3
        AND   delta_worker_time IS NOT NULL
        AND   {TimescaleSupport.IntervalHonestSourceFilter}

        UNION ALL

        SELECT database_name, delta_worker_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, delta_execution_count
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $4
        AND   delta_worker_time IS NOT NULL
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
    ) AS u
    GROUP BY u.database_name
""";

    /// <summary>Database resource usage for <paramref name="tier"/>. Raw returns the constant untouched. The
    /// one-argument form reads the legacy relation for that tier, unstitched (<see cref="RollupCoverage.Unknown"/>
    /// carries <see cref="RollupAvailability.None"/>, so <see cref="RollupCoverage.StitchedRelationSql"/> names
    /// the legacy alone — the same bytes as before #3653 A6 routed this through the builder); the callers below
    /// pass the coverage/window they resolved so a successor can be stitched in instead.</summary>
    public static string DatabaseResourceUsageSqlFor(RetentionTier tier) =>
        DatabaseResourceUsageSqlFor(tier, RollupCoverage.Unknown, DateTime.MinValue);

    /// <summary>
    /// <see cref="DatabaseResourceUsageSqlFor(RetentionTier)"/> over the relation <paramref name="coverage"/>
    /// resolves for <paramref name="windowStartUtc"/> (#3653 A6): <see cref="RollupCoverage.StitchedRelationSql"/>
    /// stitches the legacy <c>query_stats_db_hourly</c>/<c>query_stats_db_daily</c> to its interval-honest
    /// successor at the successor's floor (F for hourly, F_d for daily), or names the legacy alone where there is
    /// no successor — the SAME single-relation text the one-argument overload builds, with an <c>AS f</c> alias
    /// the stitch needs (harmless: neither CTE qualifies a column, so the alias changes no result). The tier
    /// CHOICE stays on the legacy pair; only the relation within the chosen tier can stitch.
    /// </summary>
    public static string DatabaseResourceUsageSqlFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc) =>
        tier == RetentionTier.Raw
            ? DatabaseResourceUsageSql
            : FinOpsRollupRouting.RouteOrThrow(
                DatabaseResourceUsageSql,
                WorkloadCteRaw,
                WorkloadCteForCagg(tier == RetentionTier.Hourly
                    ? coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDbHourlyView, "f", windowStartUtc, RollupCoverage.StitchTier.Hourly)
                    : coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDbDailyView, "f", windowStartUtc, RollupCoverage.StitchTier.Daily)),
                "database resource usage");

    /// <summary>Top consumers (by total AND by average — one statement, #4227) for <paramref name="tier"/>,
    /// over the legacy relation for that tier, unstitched (see <see cref="DatabaseResourceUsageSqlFor(RetentionTier)"/>
    /// for why routing this through the stitch builder with <see cref="RollupCoverage.Unknown"/> reproduces that).</summary>
    public static string TopResourceConsumersSqlFor(RetentionTier tier) =>
        TopResourceConsumersSqlFor(tier, RollupCoverage.Unknown, DateTime.MinValue);

    /// <summary>Top consumers (by total and by average) over the stitched relation (#3653 A6) — see
    /// <see cref="DatabaseResourceUsageSqlFor(RetentionTier, RollupCoverage, DateTime)"/>. The I/O side
    /// (<c>v_file_io_stats</c>) has no rollup and is never routed, on either tier — unchanged from before #4227
    /// merged the two statements.</summary>
    public static string TopResourceConsumersSqlFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc) =>
        tier == RetentionTier.Raw
            ? TopResourceConsumersSql
            : FinOpsRollupRouting.RouteOrThrow(
                TopResourceConsumersSql,
                ConsumerCteRaw,
                ConsumerCteForCagg(tier == RetentionTier.Hourly
                    /* #10226: the io hourly where the interval hourly alone serves the window and the io view reaches it (RollupCoverage.IoServedHourlyFor);
                       it holds the interval hourly's buckets, query_hash grain and the three sums this CTE reads. */
                    ? coverage.StitchedRelationSql(coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, windowStartUtc), "f", windowStartUtc, RollupCoverage.StitchTier.Hourly)
                    /* #10226: the io daily where the interval daily alone serves the window and the io daily reaches it (RollupCoverage.IoServedDailyFor);
                       it holds the interval daily's days, query_hash grain and the three sums this CTE reads. */
                    : coverage.StitchedRelationSql(coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, windowStartUtc), "f", windowStartUtc, RollupCoverage.StitchTier.Daily)),
                "top consumers");

    /// <summary>
    /// <see cref="TopResourceConsumersSql"/> for a window the retention router sends to raw, with its CPU and execution half read from the io
    /// hourly rollup for <paramref name="route"/>'s whole hours and from raw rows only before the route's start and from its end on (#11563).
    /// $1 server_id, $2 cutoff, $3 the route's first rollup hour, $4 the route's ceiling. The I/O half, the combine and the final select are
    /// <see cref="TopResourceConsumersSql"/>'s own, so the columns, their order and the ranking are the same.
    ///
    /// <para><b>What differs from the raw statement.</b> The rollup sums every sample of a bucket whose interval is not zero, and it has no column for
    /// the samples that carry a worker time. A sample with an execution delta and no worker-time delta that shares its hour, database, hash
    /// and sql_handle with a sample that has one adds its executions in the rollup, where the raw statement leaves it out (it counts executions only on
    /// rows with a worker time). CPU is the same sum either way, and a database whose every sample in a bucket has no worker time is left out of both.
    /// So <c>execution_count</c> can read higher here, and with it the per-execution columns and the by-average ranking, in a bucket that mixes the
    /// two kinds of sample. The High Impact route reads the same rollup under the same difference (<see cref="DarlingFinOpsHighImpactReader.HighImpactQueriesSqlFor"/>).</para>
    /// </summary>
    public static string TopResourceConsumersSqlForRoute(FinOpsIoHourlyRoute.Route route)
    {
        ArgumentNullException.ThrowIfNull(route);
        return FinOpsRollupRouting.RouteOrThrow(TopResourceConsumersSql, ConsumerCteRaw, ConsumerCteWholeHours(route.RelationSql), "top consumers whole hours");
    }

    /// <summary>
    /// <see cref="DatabaseResourceUsageSql"/> for a window the retention router sends to raw, with its workload half read from the io hourly rollup
    /// for <paramref name="route"/>'s whole hours and from raw rows only before the route's start and from its end on (#11777), the route the top
    /// consumers read takes (<see cref="TopResourceConsumersSqlForRoute"/>). $1 server_id, $2 cutoff, $3 the route's first rollup hour, $4 the
    /// route's ceiling. The I/O half, the combine and the final select are <see cref="DatabaseResourceUsageSql"/>'s own, so the columns and their
    /// order are the same.
    ///
    /// <para><b>What differs from the raw statement.</b> The rollup sums every sample of a bucket whose interval is not zero, and it has no column for
    /// the samples that carry a worker time. A sample with no worker-time delta that shares its hour, database, hash and sql_handle with a sample
    /// that has one adds its executions, and here its logical reads, physical reads and logical writes too, in the rollup, where the raw statement
    /// leaves it out (it counts every column only on rows with a worker time). CPU is the same sum either way, and a database whose every sample in a
    /// bucket has no worker time is left out of both. So <c>execution_count</c> and the three I/O sums can read higher here in a bucket that mixes
    /// the two kinds of sample. The top consumers and High Impact routes read the same rollup under the same difference.</para>
    /// </summary>
    public static string DatabaseResourceUsageSqlForRoute(FinOpsIoHourlyRoute.Route route)
    {
        ArgumentNullException.ThrowIfNull(route);
        return FinOpsRollupRouting.RouteOrThrow(DatabaseResourceUsageSql, WorkloadCteRaw, WorkloadCteWholeHours(route.RelationSql), "database resource usage whole hours");
    }

    public const string DatabaseResourceUsageSql = $@"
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
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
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

    /// <summary>
    /// Top databases by total CPU AND by average CPU per execution for the Utilization summary — ONE pass
    /// over query_stats/file_io_stats feeding BOTH grids (#4227; the two statements this replaced each
    /// aggregated the same 24h of raw query_stats independently, ~27k buffers apiece). $1 server_id, $2 cutoff.
    /// Returns every database with a workload or an I/O row in the window, not just the topN of either
    /// ordering — <see cref="GetTopResourceConsumersAsync"/> ranks and slices both grids from this one row set,
    /// since a single statement can only LIMIT one ordering and the two grids rank by different columns.
    ///
    /// <para>Deliberately does NOT filter out a NULL database_name (an unattributed query_stats row) here.
    /// The old ByTotal statement did (<c>WHERE c.database_name IS NOT NULL</c>); the old ByAvg statement never
    /// did. Baking either rule in would apply it to both grids, so the NULL-name filter is applied client-side,
    /// per grid, in <see cref="GetTopResourceConsumersAsync"/> instead.</para>
    /// </summary>
    public const string TopResourceConsumersSql = $@"
WITH workload AS (
    SELECT
        database_name,
        SUM(delta_worker_time) / 1000.0 AS cpu_time_ms,
        SUM(delta_execution_count) AS execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_worker_time IS NOT NULL
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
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

    /// <summary>
    /// The whole-hours route for a read whose tier is <see cref="RetentionTier.Raw"/>, or null for any other tier. #11777: a caller that makes both
    /// reads of one answer passes the one <paramref name="shared"/> lazy, so the route and its hole check run once, and only if a read reaches here
    /// with a raw tier. Without one the route is resolved here over the caller's rollups and coverage.
    /// </summary>
    private static async Task<FinOpsIoHourlyRoute.Route?> RouteForRawTierAsync(
        NpgsqlDataSource dataSource, int serverId, RetentionTier tier, RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc,
        Lazy<Task<FinOpsIoHourlyRoute.Route?>>? shared, CancellationToken cancellationToken)
    {
        if (tier != RetentionTier.Raw)
        {
            return null;
        }

        return shared is not null
            ? await shared.Value
            : await FinOpsIoHourlyRoute.ResolveAsync(dataSource, serverId, rollups, coverage, cutoffUtc, cancellationToken);
    }

    /// <summary>
    /// A route to share between <see cref="GetDatabaseResourceUsageAsync"/> and <see cref="GetTopResourceConsumersAsync"/> for one answer (#11777).
    /// It resolves over the rollups and coverage the two reads are given, the first time a read with a raw tier asks.
    /// </summary>
    public static Lazy<Task<FinOpsIoHourlyRoute.Route?>> SharedRoute(
        NpgsqlDataSource dataSource, int serverId, RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc, CancellationToken cancellationToken) =>
        new(() => FinOpsIoHourlyRoute.ResolveAsync(dataSource, serverId, rollups, coverage, cutoffUtc, cancellationToken));

    /// <summary>
    /// The relations the CPU half of one database-resources answer reads (#11918): <paramref name="RowsTier"/> for the per-database rows,
    /// <paramref name="TopTier"/> for the two top lists, and <paramref name="WholeHours"/> the io hourly route either takes when its tier is raw.
    /// <paramref name="RowsArms"/> and <paramref name="TopArms"/> are the relations the stitched FROM item of each read names on a rollup tier
    /// (<see cref="RollupCoverage.StitchedArmsOf"/>, #11944): the successor alone, the frozen rollup and its successor, or those two and the io rollup,
    /// so a caller that reports the source or probes where the read starts names the relations that answered. Empty for a raw tier. The I/O half is
    /// always raw <c>file_io_stats</c> and is not part of this.
    /// </summary>
    public sealed record CpuReadRoute(
        RetentionTier RowsTier, RetentionTier TopTier, FinOpsIoHourlyRoute.Route? WholeHours,
        IReadOnlyList<RollupCoverage.StitchedArm> RowsArms, IReadOnlyList<RollupCoverage.StitchedArm> TopArms);

    /// <summary>
    /// The tiers and route <see cref="GetDatabaseResourceUsageAsync"/> and <see cref="GetTopResourceConsumersAsync"/> take for the same arguments,
    /// so a caller can say which relation answered. It resolves the tiers exactly as those two do and shares <paramref name="sharedRoute"/>.
    /// </summary>
    public static async Task<CpuReadRoute> ResolveCpuReadRouteAsync(
        RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc, Lazy<Task<FinOpsIoHourlyRoute.Route?>> sharedRoute)
    {
        var now = DateTime.UtcNow;
        var rowsTier = RetentionTierRouter.Resolve(
            now, cutoffUtc, rollups.DbGrainHourly, rollups.DbGrainDaily,
            coverage.For(TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbDailyView));
        var topTier = RetentionTierRouter.Resolve(
            now, cutoffUtc, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
        var route = rowsTier == RetentionTier.Raw || topTier == RetentionTier.Raw ? await sharedRoute.Value : null;
        /* #11944: the arms come from the same StitchedRelationSql call the reads make (DatabaseResourceUsageSqlFor, TopResourceConsumersSqlFor). */
        var rowsArms = rowsTier switch
        {
            RetentionTier.Hourly => coverage.StitchedArmsOf(TimescaleSupport.QueryStatsDbHourlyView, RollupCoverage.StitchTier.Hourly, cutoffUtc),
            RetentionTier.Daily => coverage.StitchedArmsOf(TimescaleSupport.QueryStatsDbDailyView, RollupCoverage.StitchTier.Daily, cutoffUtc),
            _ => [],
        };
        var topArms = topTier switch
        {
            RetentionTier.Hourly => coverage.StitchedArmsOf(
                coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, cutoffUtc), RollupCoverage.StitchTier.Hourly, cutoffUtc),
            RetentionTier.Daily => coverage.StitchedArmsOf(
                coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, cutoffUtc), RollupCoverage.StitchTier.Daily, cutoffUtc),
            _ => [],
        };
        return new CpuReadRoute(rowsTier, topTier, route, rowsArms, topArms);
    }

    /// <summary>
    /// Per-database resource usage for the window starting at <paramref name="cutoffUtc"/>. #11777: a window the retention router sends to raw
    /// reads its whole hours from the io hourly rollup, the route the top consumers read takes. The tier comes from the database-grain pair and the
    /// route from the caller's rollups and coverage. <paramref name="sharedRoute"/> is that route, resolved once for a caller that also reads the top
    /// consumers (<see cref="SharedRoute"/>).
    /// </summary>
    public static async Task<List<DatabaseResourceUsage>> GetDatabaseResourceUsageAsync(
        NpgsqlDataSource dataSource, int serverId, RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken, Lazy<Task<FinOpsIoHourlyRoute.Route?>>? sharedRoute = null)
    {
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, cutoffUtc, rollups.DbGrainHourly, rollups.DbGrainDaily,
            coverage.For(TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbDailyView));

        var route = await RouteForRawTierAsync(dataSource, serverId, tier, rollups, coverage, cutoffUtc, sharedRoute, cancellationToken);
        return await ReadDatabaseResourceUsageWithRouteAsync(dataSource, serverId, tier, coverage, cutoffUtc, route, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>
    /// <see cref="GetDatabaseResourceUsageAsync"/> for a tier and route already resolved: <paramref name="route"/> non-null reads
    /// <see cref="DatabaseResourceUsageSqlForRoute"/> (only for <see cref="RetentionTier.Raw"/>), null reads <see cref="DatabaseResourceUsageSqlFor(RetentionTier, RollupCoverage, DateTime)"/>.
    /// </summary>
    public static async Task<List<DatabaseResourceUsage>> ReadDatabaseResourceUsageWithRouteAsync(
        NpgsqlDataSource dataSource, int serverId, RetentionTier tier, RollupCoverage coverage, DateTime cutoffUtc, FinOpsIoHourlyRoute.Route? route,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (route is not null && tier != RetentionTier.Raw)
        {
            throw new ArgumentException("The whole-hours route answers only a window the retention router sends to raw.", nameof(route));
        }

        /* #3653 (Q12): tier over the legacy pair above; the hourly relation by the supply rule. */
        await using var command = dataSource.CreateCommand(route is null ? DatabaseResourceUsageSqlFor(tier, coverage, cutoffUtc) : DatabaseResourceUsageSqlForRoute(route));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });
        if (route is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyStartUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyEndUtc, DateTimeKind.Unspecified) });
        }

        var items = new List<DatabaseResourceUsage>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new DatabaseResourceUsage(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5)),
                reader.IsDBNull(6) ? 0m : Convert.ToDecimal(reader.GetValue(6)),
                reader.IsDBNull(7) ? 0m : Convert.ToDecimal(reader.GetValue(7)),
                reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8)),
                reader.IsDBNull(9) ? 0m : Convert.ToDecimal(reader.GetValue(9)),
                reader.IsDBNull(10) ? 0m : Convert.ToDecimal(reader.GetValue(10))));
        }
        return items;
    }

    /// <summary>
    /// Both top-consumer grids from the one <see cref="TopResourceConsumersSql"/> round trip. Column 6
    /// (avg_cpu_ms) is NULL exactly when execution_count = 0, which is the old ByAvg statement's
    /// <c>HAVING SUM(delta_execution_count) > 0</c> restated as a per-row test instead of a group filter — the
    /// same rows survive either way, since HAVING on an aggregate is equivalent to filtering the already-grouped
    /// result on that same aggregate.
    /// </summary>
    public static async Task<(IReadOnlyList<TopResourceConsumer> ByTotal, IReadOnlyList<TopResourceConsumer> ByAvg)> GetTopResourceConsumersAsync(
        NpgsqlDataSource dataSource, int serverId, RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc,
        int commandTimeoutSeconds, int topN, CancellationToken cancellationToken, Lazy<Task<FinOpsIoHourlyRoute.Route?>>? sharedRoute = null)
    {
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, cutoffUtc, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));

        /* #11563: a window the router sends to raw reads its whole hours from the io hourly rollup and raw rows only at the edges, on the
           route High Impact reads (FinOpsIoHourlyRoute.ResolveAsync: rollup present, a measured floor and ceiling, a whole hour, no hole for
           this server). A null route is the raw statement, unchanged. #11584: the route is resolved over the caller's rollups and coverage,
           the snapshot the tier came from, so one probe decides both and the store's probe is not run a second time. #11777: a caller that also
           reads the database usage passes the one route both reads take (SharedRoute). */
        var route = await RouteForRawTierAsync(dataSource, serverId, tier, rollups, coverage, cutoffUtc, sharedRoute, cancellationToken);

        return await ReadTopResourceConsumersWithRouteAsync(dataSource, serverId, tier, coverage, cutoffUtc, route, commandTimeoutSeconds, topN, cancellationToken);
    }

    /// <summary>
    /// <see cref="GetTopResourceConsumersAsync"/> for a tier and route already resolved: <paramref name="route"/> non-null reads
    /// <see cref="TopResourceConsumersSqlForRoute"/> (only for <see cref="RetentionTier.Raw"/>), null reads <see cref="TopResourceConsumersSqlFor(RetentionTier, RollupCoverage, DateTime)"/>.
    /// </summary>
    public static async Task<(IReadOnlyList<TopResourceConsumer> ByTotal, IReadOnlyList<TopResourceConsumer> ByAvg)> ReadTopResourceConsumersWithRouteAsync(
        NpgsqlDataSource dataSource, int serverId, RetentionTier tier, RollupCoverage coverage, DateTime cutoffUtc, FinOpsIoHourlyRoute.Route? route,
        int commandTimeoutSeconds, int topN, CancellationToken cancellationToken)
    {
        if (route is not null && tier != RetentionTier.Raw)
        {
            throw new ArgumentException("The whole-hours route answers only a window the retention router sends to raw.", nameof(route));
        }

        /* #3653 (Q12): the hourly relation by the supply rule, over the tier the caller resolved. */
        await using var command = dataSource.CreateCommand(route is null ? TopResourceConsumersSqlFor(tier, coverage, cutoffUtc) : TopResourceConsumersSqlForRoute(route));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });
        if (route is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyStartUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyEndUtc, DateTimeKind.Unspecified) });
        }

        var totalCandidates = new List<TopResourceConsumer>();
        var avgCandidates = new List<TopResourceConsumer>();

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var dbNameIsNull = reader.IsDBNull(0);
            var dbName = dbNameIsNull ? "" : reader.GetString(0);
            var cpuTimeMs = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
            var executionCount = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
            var ioTotalMb = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3));

            /* The ByTotal grid has always excluded an unattributed (NULL) database_name — the old
               TopResourceConsumersByTotalSql's WHERE c.database_name IS NOT NULL. */
            if (!dbNameIsNull)
            {
                totalCandidates.Add(new TopResourceConsumer(dbName, cpuTimeMs, executionCount, ioTotalMb,
                    reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                    reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)), 0L, 0m));
            }

            /* The ByAvg grid never filtered a NULL database_name, only a zero-execution one; avg_cpu_ms is
               NULL exactly for those, so testing it here reproduces the old HAVING. */
            if (!reader.IsDBNull(6))
            {
                /* #5644 W4: carry the average unrounded. Convert.ToInt64 here turned 2.3, 1.95 and 1.56 into 2, 2 and 2,
                   so the tie broke on database name and the top-N cut dropped the busiest database. */
                var avgCpuMs = Convert.ToDecimal(reader.GetValue(6));
                avgCandidates.Add(new TopResourceConsumer(dbName, (long)Math.Round(avgCpuMs), executionCount, ioTotalMb, 0m, 0m,
                    cpuTimeMs,
                    reader.IsDBNull(7) ? 0m : Convert.ToDecimal(reader.GetValue(7)), avgCpuMs));
            }
        }

        /* Both grids were "ORDER BY <metric> DESC LIMIT $3" in SQL; ranking moves here so the one row set can
           feed both orderings. OrderByDescending is a stable sort, so a tie now breaks by the shared
           statement's ORDER BY c.database_name — deterministic, where the old per-grid statements left a
           tie's order to whichever plan Postgres picked (never a documented contract, and cpu_time_ms /
           avg_cpu_ms are sums of independent per-database deltas, so an exact tie is not expected in practice). */
        var byTotal = totalCandidates.OrderByDescending(r => r.CpuTimeMs).Take(topN).ToList();
        var byAvg = avgCandidates.OrderByDescending(r => r.AvgCpuMs).Take(topN).ToList();

        return (byTotal, byAvg);
    }
}
