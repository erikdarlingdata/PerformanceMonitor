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
/// The FinOps Database Resources reads (per-database usage and the top consumers), shared by the viewer and the service. The caller
/// passes the rollup availability and coverage it probed and the window start it computed, and this reader resolves the tier from
/// them and reads the clock again when it does.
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
    /// The same CTE over the per-database rollup. The only reader that needs <c>query_stats_db_hourly</c>: it sums the I/O columns the
    /// query-grain aggregate lacks. The rollup already applies the <c>delta_worker_time IS NOT NULL</c> filter, so it is dropped.
    /// <paramref name="relationSql"/> is the FROM-clause item (#3653 A6): <c>collect.&lt;relation&gt; AS f</c> or
    /// <see cref="RollupCoverage.StitchedRelationSql"/>'s stitched form. The alias is <c>f</c> either way.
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
    /// The same CTE over the query-grain rollup. These two need only CPU and executions, which <c>query_stats_hourly</c> carries.
    /// <paramref name="relationSql"/> is the FROM-clause item (#3653 A6), see <see cref="WorkloadCteForCagg"/>.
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
    /// The CPU and execution CTE over the io hourly rollup for whole hours plus raw for the edges (#11563). $3 is the first
    /// rollup hour and $4 the rollup's ceiling (<see cref="FinOpsIoHourlyRoute.Route"/>). The parts never overlap: rollup
    /// <c>[$3, $4)</c>, raw <c>[$2, $3)</c> and raw from <c>$4</c> on. Raw parts keep <see cref="ConsumerCteRaw"/>'s row
    /// rule, and a rollup bucket with NULL worker time in every row is left out.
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
    /// <see cref="WorkloadCteRaw"/> over the io hourly rollup plus raw edges (#11777), with the parameters and parts of
    /// <see cref="ConsumerCteWholeHours"/>. Raw parts keep <see cref="WorkloadCteRaw"/>'s row rule, and a rollup bucket with
    /// NULL worker time in every row is left out. Sums are over the raw column types, so the result keeps them.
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

    /// <summary>
    /// The whole hours an hourly-tier read takes from the rollup, bound as $3 and $4 (#13381): raw rows answer the partial first hour and
    /// everything from the rollup's ceiling on. Null off the hourly tier and when the ceiling is unknown, and the rollup alone then answers.
    /// </summary>
    public static (DateTime StartUtc, DateTime EndUtc)? HourlySplitOf(RetentionTier tier, RollupCoverage coverage, string hourlyView, DateTime cutoffUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        if (tier != RetentionTier.Hourly || coverage.HourlyEndCeiling(hourlyView, cutoffUtc) is not DateTime ceiling)
        {
            return null;
        }

        var start = FinOpsIoHourlyRoute.CeilingHour(cutoffUtc);
        var end = FinOpsIoHourlyRoute.FloorHour(ceiling);
        return (start, end > start ? end : start);
    }

    /// <summary>
    /// What the CPU half of an answer leaves out (#13381). <paramref name="StartDroppedFromUtc"/> is the requested start when the first partial
    /// bucket was not read, <paramref name="ServedStartUtc"/> the first instant read. <paramref name="MaterializedToUtc"/> is where the figures
    /// end when they stop before now, and <paramref name="EndUnknown"/> says that end was not measured. Both hold when only one of the two reads
    /// has a measured end.
    /// </summary>
    public sealed record CpuEdges(bool Daily, DateTime ServedStartUtc, DateTime? StartDroppedFromUtc, DateTime? MaterializedToUtc, bool EndUnknown);

    /// <summary>
    /// The edges of the database rows, and of the top lists too when <paramref name="includeTop"/>. Null when nothing is left out. Where both
    /// reads are short, the later start and the earlier end are given.
    /// </summary>
    public static async Task<CpuEdges?> ReadCpuEdgesAsync(
        NpgsqlDataSource dataSource, int serverId, RollupCoverage coverage, CpuReadRoute route, bool includeTop, DateTime cutoffUtc, DateTime nowUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        ArgumentNullException.ThrowIfNull(route);
        var rowsSplit = HourlySplitOf(route.RowsTier, coverage, TimescaleSupport.QueryStatsDbHourlyView, cutoffUtc);
        var topView = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, cutoffUtc);
        var topSplit = includeTop ? HourlySplitOf(route.TopTier, coverage, topView, cutoffUtc) : null;
        /* Each list has its own rollup, and a store can have one without the other. */
        async Task<bool> HeldAsync(bool split, string view) =>
            !split || FinOpsIoHourlyRoute.FloorHour(cutoffUtc) == cutoffUtc
            || await FirstHourHeldAsync(dataSource, serverId, coverage, view, cutoffUtc, commandTimeoutSeconds, cancellationToken);
        var rowsHeld = await HeldAsync(rowsSplit is not null, TimescaleSupport.QueryStatsDbHourlyView);
        var topHeld = await HeldAsync(topSplit is not null, topView);

        var rows = EdgesOf(route.RowsTier, rowsSplit is not null, rowsHeld, coverage, route.RowsArms, cutoffUtc, nowUtc);
        var top = includeTop ? EdgesOf(route.TopTier, topSplit is not null, topHeld, coverage, route.TopArms, cutoffUtc, nowUtc) : null;
        if (rows is null || top is null)
        {
            return rows ?? top;
        }

        return new CpuEdges(
            rows.Daily || top.Daily,
            rows.ServedStartUtc > top.ServedStartUtc ? rows.ServedStartUtc : top.ServedStartUtc,
            rows.StartDroppedFromUtc ?? top.StartDroppedFromUtc,
            rows.MaterializedToUtc is DateTime a && top.MaterializedToUtc is DateTime b ? (a < b ? a : b) : rows.MaterializedToUtc ?? top.MaterializedToUtc,
            rows.EndUnknown || top.EndUnknown);
    }

    private static CpuEdges? EdgesOf(
        RetentionTier tier, bool split, bool firstHourHeld, RollupCoverage coverage, IReadOnlyList<RollupCoverage.StitchedArm> arms, DateTime cutoffUtc, DateTime nowUtc)
    {
        if (tier == RetentionTier.Raw || (split && firstHourHeld))
        {
            return null;
        }

        var daily = tier == RetentionTier.Daily;
        var start = !daily ? FinOpsIoHourlyRoute.CeilingHour(cutoffUtc) : cutoffUtc.Date == cutoffUtc ? cutoffUtc : cutoffUtc.Date.AddDays(1);
        DateTime? dropped = start == cutoffUtc ? null : cutoffUtc;
        if (split)
        {
            return new CpuEdges(false, start, dropped, null, false);
        }

        /* The last arm is the relation that serves the window's end. An hourly read without a split has no known ceiling. */
        var ceiling = daily && arms.Count > 0 ? coverage.CeilingOf(arms[^1].Relation) : null;
        DateTime? end = ceiling is DateTime built && built < nowUtc ? built : null;
        return dropped is null && end is null && ceiling is not null ? null : new CpuEdges(daily, start, dropped, end, ceiling is null);
    }

    /// <summary>False when <paramref name="hourlyView"/> has the hour the window starts in and raw no longer does, so the partial first hour is not counted.</summary>
    private static async Task<bool> FirstHourHeldAsync(
        NpgsqlDataSource dataSource, int serverId, RollupCoverage coverage, string hourlyView, DateTime cutoffUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var hour = FinOpsIoHourlyRoute.FloorHour(cutoffUtc);
        var relation = coverage.StitchedRelationSql(hourlyView, "f", hour, RollupCoverage.StitchTier.Hourly);
        await using var command = dataSource.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM v_query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3) "
            + $"OR NOT EXISTS (SELECT 1 FROM {relation} WHERE f.server_id = $1 AND f.bucket = $2)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hour, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hour.AddHours(1), DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Database resource usage for <paramref name="tier"/>. Raw returns the constant untouched. The one-argument form reads
    /// the legacy relation for that tier, unstitched (<see cref="RollupCoverage.Unknown"/> carries <see cref="RollupAvailability.None"/>,
    /// so <see cref="RollupCoverage.StitchedRelationSql"/> names the legacy alone). The callers below pass the coverage and window they
    /// resolved so a successor can be stitched in.</summary>
    public static string DatabaseResourceUsageSqlFor(RetentionTier tier) =>
        DatabaseResourceUsageSqlFor(tier, RollupCoverage.Unknown, DateTime.MinValue);

    /// <summary>
    /// <see cref="DatabaseResourceUsageSqlFor(RetentionTier)"/> over the relation <paramref name="coverage"/> resolves for
    /// <paramref name="windowStartUtc"/> (#3653). The <c>AS f</c> alias the stitch needs changes no result because neither CTE
    /// qualifies a column. The tier choice stays on the legacy pair.
    /// </summary>
    public static string DatabaseResourceUsageSqlFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc) =>
        tier == RetentionTier.Raw
            ? DatabaseResourceUsageSql
            : FinOpsRollupRouting.RouteOrThrow(
                DatabaseResourceUsageSql,
                WorkloadCteRaw,
                HourlySplitOf(tier, coverage, TimescaleSupport.QueryStatsDbHourlyView, windowStartUtc) is not null
                    ? WorkloadCteWholeHours(coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDbHourlyView, "f", windowStartUtc, RollupCoverage.StitchTier.Hourly))
                    : WorkloadCteForCagg(tier == RetentionTier.Hourly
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
                HourlySplitOf(tier, coverage, coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, windowStartUtc), windowStartUtc) is not null
                    ? ConsumerCteWholeHours(coverage.StitchedRelationSql(
                        coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, windowStartUtc), "f", windowStartUtc, RollupCoverage.StitchTier.Hourly))
                    : ConsumerCteForCagg(tier == RetentionTier.Hourly
                    /* #10226: the io hourly where the interval hourly alone serves the window and the io view reaches it (RollupCoverage.IoServedHourlyFor);
                       it holds the interval hourly's buckets, query_hash grain and the three sums this CTE reads. */
                    ? coverage.StitchedRelationSql(coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, windowStartUtc), "f", windowStartUtc, RollupCoverage.StitchTier.Hourly)
                    /* #10226: the io daily where the interval daily alone serves the window and the io daily reaches it (RollupCoverage.IoServedDailyFor);
                       it holds the interval daily's days, query_hash grain and the three sums this CTE reads. */
                    : coverage.StitchedRelationSql(coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, windowStartUtc), "f", windowStartUtc, RollupCoverage.StitchTier.Daily)),
                "top consumers");

    /// <summary>
    /// <see cref="TopResourceConsumersSql"/> for a window routed to raw, with its CPU and execution half from the io hourly
    /// rollup for <paramref name="route"/>'s whole hours (#11563). $1 server_id, $2 cutoff, $3 first rollup hour, $4 ceiling.
    ///
    /// <para>The rollup has no column for samples carrying a worker time. Where a bucket mixes samples with and without one,
    /// <c>execution_count</c>, the per-execution columns and the by-average ranking can read higher than raw. CPU is the same.
    /// High Impact differs the same way (<see cref="DarlingFinOpsHighImpactReader.HighImpactQueriesSqlFor"/>).</para>
    /// </summary>
    public static string TopResourceConsumersSqlForRoute(FinOpsIoHourlyRoute.Route route)
    {
        ArgumentNullException.ThrowIfNull(route);
        return FinOpsRollupRouting.RouteOrThrow(TopResourceConsumersSql, ConsumerCteRaw, ConsumerCteWholeHours(route.RelationSql), "top consumers whole hours");
    }

    /// <summary>
    /// <see cref="DatabaseResourceUsageSql"/> for a window routed to raw, with its workload half from the io hourly rollup
    /// (#11777), with the parameters of <see cref="TopResourceConsumersSqlForRoute"/>.
    ///
    /// <para>Where a bucket mixes samples with and without a worker-time delta, <c>execution_count</c> and the three I/O sums
    /// can read higher than raw. CPU is the same.</para>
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
    /// Top databases by total CPU and by average CPU per execution, feeding both grids in one pass (#4227). $1 server_id,
    /// $2 cutoff. Returns every database, since one statement can LIMIT only one ordering:
    /// <see cref="GetTopResourceConsumersAsync"/> ranks and slices. A NULL database_name is kept, in both grids.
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
    /// The whole-hours route for a read whose tier is <see cref="RetentionTier.Raw"/>, or null for any other tier. #11777: a caller that
    /// makes both reads of one answer passes the one <paramref name="shared"/> lazy, so the route and its hole check run once and only
    /// if a read reaches here with a raw tier. Without one the route is resolved here.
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
    /// The relations the CPU half of one database-resources answer reads (#11918): <paramref name="RowsTier"/> for the rows,
    /// <paramref name="TopTier"/> for the top lists, <paramref name="WholeHours"/> the io hourly route either takes when raw.
    /// <paramref name="RowsArms"/> and <paramref name="TopArms"/> are what each stitched read names on a rollup tier (#11944),
    /// empty for raw. The I/O half is always raw <c>file_io_stats</c>.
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
    /// Per-database resource usage for the window starting at <paramref name="cutoffUtc"/>. #11777: a window the retention router sends
    /// to raw reads its whole hours from the io hourly rollup, as the top consumers do. The tier comes from the database-grain pair and
    /// the route from the caller's rollups and coverage. <paramref name="sharedRoute"/> is that route, resolved once for a caller that
    /// also reads the top consumers (<see cref="SharedRoute"/>).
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
        var wholeHours = route is not null
            ? (StartUtc: route.HourlyStartUtc, EndUtc: route.HourlyEndUtc)
            : HourlySplitOf(tier, coverage, TimescaleSupport.QueryStatsDbHourlyView, cutoffUtc);
        if (wholeHours is (DateTime hoursStart, DateTime hoursEnd))
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hoursStart, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hoursEnd, DateTimeKind.Unspecified) });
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
    /// Both top-consumer grids from the one <see cref="TopResourceConsumersSql"/> round trip. Column 6 (avg_cpu_ms) is NULL exactly when
    /// execution_count = 0, a per-row test equivalent to filtering the grouped result on <c>SUM(delta_execution_count) > 0</c>.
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
        var wholeHours = route is not null
            ? (StartUtc: route.HourlyStartUtc, EndUtc: route.HourlyEndUtc)
            : HourlySplitOf(tier, coverage, coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, cutoffUtc), cutoffUtc);
        if (wholeHours is (DateTime hoursStart, DateTime hoursEnd))
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hoursStart, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hoursEnd, DateTimeKind.Unspecified) });
        }

        var totalCandidates = new List<TopResourceConsumer>();
        var avgCandidates = new List<TopResourceConsumer>();

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var dbName = reader.IsDBNull(0) ? "" : reader.GetString(0);
            var cpuTimeMs = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
            var executionCount = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
            var ioTotalMb = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3));

            /* #12805: an unattributed (NULL) database_name keeps its row in both grids, with a blank name. */
            totalCandidates.Add(new TopResourceConsumer(dbName, cpuTimeMs, executionCount, ioTotalMb,
                reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)), 0L, 0m));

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
