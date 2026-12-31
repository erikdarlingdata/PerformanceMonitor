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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>A database with zero query executions over the window. <see cref="LastExecutionTime"/> is
/// <c>query_stats.last_execution_time</c>, the monitored server's own wall clock, read verbatim.</summary>
public sealed record IdleDatabase(string DatabaseName, decimal TotalSizeMb, int FileCount, DateTime? LastExecutionTime);

/// <summary>The idle-database read: whether query stats cover each of the last 7 UTC days (<see cref="Covered"/>), and the idle
/// databases, which are empty when they do not (an idle claim needs the days to have been watched).</summary>
public sealed record IdleDatabaseRead(bool Covered, List<IdleDatabase> Rows);

/// <summary>One tempdb pressure metric: the latest value against the window's peak.</summary>
public sealed record TempdbSummaryMetric(string Metric, decimal CurrentMb, decimal Peak24hMb, string Warning);

/// <summary>Wait time grouped by cost category over the window.</summary>
public sealed record WaitCategorySummary(
    string Category, long TotalWaitTimeMs, long WaitingTasks, decimal PctOfTotal, string TopWaitType, long TopWaitTimeMs);

/// <summary>One of the most expensive statements by total CPU over the window.</summary>
public sealed record ExpensiveQuery(
    string DatabaseName, long TotalCpuMs, decimal AvgCpuMsPerExec, long TotalReads, double AvgReadsPerExec,
    long Executions, string QueryPreview, string FullQueryText, string? QueryPlanXml, string? QueryHash = null)
{
    /// <summary>The CPU of every query in the window, not only of the listed ones: what a cost share is a share of (#13509).</summary>
    public decimal WindowCpuMs { get; init; }

    /// <summary>The first good run of the query collector in the window (naive UTC), or the first stored sample when no run is logged: the budget
    /// does not start before it (#13509).</summary>
    public DateTime? FirstCollectionUtc { get; init; }
}

/// <summary>
/// The FinOps Optimization reads: idle databases, the tempdb summary, wait time by category and the most expensive queries.
/// Every method takes the window's lower bound as a naive-UTC <c>cutoffUtc</c> from the caller.
/// </summary>
public static class DarlingFinOpsOptimizationReader
{
    /// <summary>The RAW <c>db_activity</c> CTE of <see cref="IdleDatabasesSql"/>, verbatim: the anchor <see cref="IdleDatabasesSqlFor"/>
    /// replaces to route the activity sum through the hourly rollup.</summary>
    private const string IdleActivityRawCte = $@"db_activity AS (
    SELECT
        database_name,
        SUM(delta_execution_count) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS total_executions,
        MAX(last_execution_time) AS last_execution
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_execution_count IS NOT NULL
    GROUP BY database_name
)";

    /// <summary>Databases with zero query executions over the last N days, read from the raw tier alone. $1 server_id, $2 cutoff.
    /// <see cref="GetIdleDatabasesAsync"/> runs this text only on a store with no materialized database-grain hourly rollup; otherwise it runs
    /// <see cref="IdleDatabasesSqlFor"/>, because on a Timescale store the raw tier (<see cref="TimescaleSupport.RawRetentionSpan"/>) is shorter
    /// than the 7-day window, and a sum over raw alone would judge idleness over the days raw still holds, not the 7 the claim names.</summary>
    public const string IdleDatabasesSql = $@"
WITH db_sizes AS (
    SELECT
        database_name,
        SUM(total_size_mb) AS total_size_mb,
        COUNT(*) AS file_count
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time = (
        SELECT MAX(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
    )
    GROUP BY database_name
),
{IdleActivityRawCte}
SELECT
    ds.database_name,
    ds.total_size_mb,
    ds.file_count,
    a.last_execution
FROM db_sizes ds
LEFT JOIN db_activity a ON a.database_name = ds.database_name
WHERE COALESCE(a.total_executions, 0) = 0
AND   (a.last_execution IS NULL OR a.last_execution < $2)
AND   ds.database_name NOT IN ('master', 'model', 'msdb', 'tempdb', 'PerformanceMonitor')
ORDER BY ds.total_size_mb DESC";

    /// <summary>
    /// The routed <c>db_activity</c>: every whole hour from <paramref name="relationSql"/> (the stitched database-grain hourly rollup) from
    /// <paramref name="ceilingHourUtc"/>, UNION ALL the raw leading edge <c>[$2, ceilingHour)</c>, UNION ALL the raw trailing edge <c>[watermark, now)</c>.
    /// <c>last_execution_time_max</c> covers the rows the relation holds: on the interval-honest successor only honest rows, because its definition
    /// filters restart rows (<c>sample_interval_seconds = 0</c>) out of every column. The interval-honest filter rides on the raw arms only.
    /// </summary>
    private static string IdleActivityForCagg(string relationSql, DateTime ceilingHourUtc, DateTime watermarkUtc)
    {
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var ceiling = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{ceilingHourUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var watermark = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{watermarkUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");

        return $@"db_activity AS (
    SELECT
        database_name,
        SUM(executions) AS total_executions,
        MAX(last_execution) AS last_execution
    FROM (
        SELECT f.database_name, f.execution_count_sum AS executions, f.last_execution_time_max AS last_execution
        FROM {relationSql}
        WHERE f.server_id = $1
        AND   f.bucket >= {ceiling}

        UNION ALL

        SELECT database_name, CASE WHEN {TimescaleSupport.IntervalHonestSourceFilter} THEN delta_execution_count END, last_execution_time
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time < {ceiling}
        AND   delta_execution_count IS NOT NULL

        UNION ALL

        SELECT database_name, CASE WHEN {TimescaleSupport.IntervalHonestSourceFilter} THEN delta_execution_count END, last_execution_time
        FROM v_query_stats
        WHERE server_id = $1
        AND   collection_time >= {watermark}
        AND   delta_execution_count IS NOT NULL
    ) AS parts
    GROUP BY database_name
)";
    }

    /// <summary>
    /// <see cref="IdleDatabasesSql"/> with the activity sum routed through the stitched database-grain hourly rollup (<paramref name="coverage"/>) for whole hours
    /// from the ceiling hour of <paramref name="cutoffUtc"/>, raw for the partial leading hour and for everything at or after <paramref name="watermarkUtc"/>.
    /// On a Timescale store the raw tier is shorter than 7 days, so this read judges the window. Call it only once
    /// <see cref="RollupMaterializationWatermark.GetAsync"/> has answered a real watermark, otherwise run <see cref="IdleDatabasesSql"/>.
    /// </summary>
    public static string IdleDatabasesSqlFor(RollupCoverage coverage, DateTime cutoffUtc, DateTime watermarkUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        var ceilingHour = CeilingHour(cutoffUtc);
        var relationSql = coverage.StitchedRelationSql(
            TimescaleSupport.QueryStatsDbHourlyView, "f", ceilingHour, RollupCoverage.StitchTier.Hourly);
        return FinOpsRollupRouting.RouteOrThrow(
            IdleDatabasesSql, IdleActivityRawCte, IdleActivityForCagg(relationSql, ceilingHour, watermarkUtc), "idle databases");
    }

    private static DateTime CeilingHour(DateTime instant)
    {
        var floor = TimescaleSupport.AlignDown(instant, TimescaleSupport.HourlyBucket);
        return floor == instant ? floor : floor + TimescaleSupport.HourlyBucket;
    }

    /// <summary>The number of COMPLETE UTC days (D-7 through D-1, today excluded) that must each hold a query-stats sample before a database is called idle for 7 days.</summary>
    public const int IdleCoverageDays = 7;

    /// <summary>The first complete UTC day of the idle-coverage window, D-7 at 00:00. Every idle claim (the recommendation row, the Idle Databases grid, the Server Inventory count) shares it.</summary>
    public static DateTime IdleCoverageStartUtc(DateTime? nowUtc = null) => (nowUtc ?? DateTime.UtcNow).Date.AddDays(-IdleCoverageDays);

    /// <summary>The end of the idle-coverage days: today at 00:00 (exclusive). Today is not required to hold a sample, so just after 00:00 UTC a covered server stays covered.</summary>
    public static DateTime IdleCoverageEndUtc(DateTime? nowUtc = null) => (nowUtc ?? DateTime.UtcNow).Date;

    /// <summary>
    /// The coverage rule: the oldest query-stats sample is at or before now - 7 days (six days can touch seven UTC dates) AND each of the
    /// 7 complete UTC days before today holds a sample (a gap inside the window is not covered). The inventory SQL (<c>idle_coverage</c>) is the same rule fleet-wide.
    /// </summary>
    public static bool IdleCoverageHolds(DateTime? oldestSampleUtc, long completeDaysWithSamples, DateTime? nowUtc = null) =>
        oldestSampleUtc is DateTime oldest
        && oldest <= (nowUtc ?? DateTime.UtcNow).AddDays(-IdleCoverageDays)
        && completeDaysWithSamples >= IdleCoverageDays;

    /// <summary>What the Idle Databases grid says when it is empty: that no database is idle, or (when the query stats do not cover
    /// the last 7 UTC days) that idle cannot be judged yet. An empty grid after a collection gap must not read as a clean bill.</summary>
    public static string IdleDatabasesEmptyText(bool hasCoverage) => hasCoverage
        ? "No idle databases detected"
        : "Idle databases cannot be judged yet: query stats do not cover each of the last 7 days.";

    /// <summary>
    /// Oldest query-stats sample and the count of complete UTC days in [$2, $3) holding one (<see cref="IdleCoverageHolds"/>).
    /// One <c>EXISTS</c> per day is an index seek (#5492). It sits in the select list because <c>WHERE EXISTS</c> flattens to a
    /// semi join that reads every chunk. <c>ORDER BY ... LIMIT 1</c>, not <c>MIN</c>, which reads all history through the view.
    /// $1 server_id, $2 D-7 00:00, $3 today 00:00 (naive UTC). Raw-tier form, only for a store with no materialized
    /// database-grain hourly rollup, else <see cref="IdleCoverageSqlFor"/>: a Timescale raw tier is shorter than 7 days.
    /// </summary>
    public const string IdleCoverageSql = @"
SELECT (SELECT collection_time FROM v_query_stats WHERE server_id = $1 ORDER BY collection_time LIMIT 1),
       (SELECT COUNT(*)
        FROM (SELECT EXISTS (SELECT 1
                             FROM v_query_stats q
                             WHERE q.server_id = $1
                             AND   q.collection_time >= d.day_start
                             AND   q.collection_time <  d.day_start + INTERVAL '1 day') AS has_sample
              FROM generate_series(CAST($2 AS timestamp), CAST($3 AS timestamp) - INTERVAL '1 day', INTERVAL '1 day') AS d(day_start)) AS probes
        WHERE has_sample)";

    /// <summary>
    /// <see cref="IdleCoverageSql"/> over the database-grain hourly rollup, raw only at or after
    /// <paramref name="watermarkUtc"/>. The oldest sample is the lesser of the first bucket's END and the oldest raw sample,
    /// so 7 days of history is never claimed on a bucket's start. Days are distinct UTC dates in [$2, $3).
    /// $1 server_id, $2 D-7 00:00, $3 today 00:00 (naive UTC).
    /// </summary>
    public static string IdleCoverageSqlFor(RollupCoverage coverage, DateTime coverageStartUtc, DateTime watermarkUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var watermark = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{watermarkUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var relationSql = coverage.StitchedRelationSql(
            TimescaleSupport.QueryStatsDbHourlyView, "f", coverageStartUtc, RollupCoverage.StitchTier.Hourly);

        return $@"
SELECT (SELECT MIN(first_sample)
        FROM ((SELECT f.bucket + INTERVAL '1 hour' AS first_sample FROM {relationSql} WHERE f.server_id = $1 ORDER BY f.bucket LIMIT 1)
              UNION ALL
              (SELECT collection_time FROM v_query_stats WHERE server_id = $1 ORDER BY collection_time LIMIT 1)) AS firsts),
       (SELECT COUNT(DISTINCT sample_day)
        FROM (SELECT CAST(f.bucket AS DATE) AS sample_day
              FROM {relationSql}
              WHERE f.server_id = $1
              AND   f.bucket >= $2
              AND   f.bucket <  $3

              UNION ALL

              SELECT CAST(collection_time AS DATE)
              FROM v_query_stats
              WHERE server_id = $1
              AND   collection_time >= {watermark}
              AND   collection_time >= $2
              AND   collection_time <  $3) AS days)";
    }

    /// <summary>The hourly rollup route of the idle read: the store's stitched coverage and the live database-grain hourly relation's
    /// materialization watermark. Null when the store has no such family or nothing has materialized yet, and raw answers everything.</summary>
    private readonly record struct IdleRollupRoute(RollupCoverage Coverage, DateTime WatermarkUtc);

    /// <summary>Resolves <see cref="IdleRollupRoute"/> from the cached availability probe (<see cref="ComposeStoreAvailability.GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>)
    /// and the watermark of the live relation (the interval-honest successor when it exists, else the legacy), the Server Inventory's rule.</summary>
    private static async Task<IdleRollupRoute?> ResolveIdleRouteAsync(
        NpgsqlDataSource dataSource, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dataSource, cancellationToken);
        if (!rollups.DbGrainHourly)
            return null;

        var liveRelation = rollups.DbGrainIntervalHourly
            ? TimescaleSupport.QueryStatsDbIntervalHourlyView
            : TimescaleSupport.QueryStatsDbHourlyView;
        var watermark = await RollupMaterializationWatermark.GetAsync(
            dataSource, liveRelation, TimescaleSupport.HourlyBucket, commandTimeoutSeconds, cancellationToken);
        return watermark is DateTime mark ? new IdleRollupRoute(coverage, mark) : null;
    }

    /// <summary>True once <see cref="IdleCoverageHolds"/>: 7 days of query-stats history and a sample on each complete UTC day of them.</summary>
    public static Task<bool> HasIdleCoverageAsync(
        NpgsqlDataSource dataSource, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        HasIdleCoverageAtAsync(dataSource, serverId, DateTime.UtcNow, commandTimeoutSeconds, cancellationToken);

    /// <summary><see cref="HasIdleCoverageAsync"/> as of <paramref name="now"/> (UTC), so a test can ask just after 00:00. Reads the hourly
    /// rollup where the store has one materialized (<see cref="IdleCoverageSqlFor"/>), the raw tier otherwise (<see cref="IdleCoverageSql"/>).</summary>
    public static async Task<bool> HasIdleCoverageAtAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime now, int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        await HasIdleCoverageAtAsync(
            dataSource, serverId, now, await ResolveIdleRouteAsync(dataSource, commandTimeoutSeconds, cancellationToken), commandTimeoutSeconds, cancellationToken);

    private static async Task<bool> HasIdleCoverageAtAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime now, IdleRollupRoute? route, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var sql = route is { } r ? IdleCoverageSqlFor(r.Coverage, IdleCoverageStartUtc(now), r.WatermarkUtc) : IdleCoverageSql;
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(IdleCoverageStartUtc(now), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(IdleCoverageEndUtc(now), DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
            return false;
        var days = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
        return IdleCoverageHolds(reader.GetDateTime(0), days, now);
    }

    /// <summary>The idle databases, only when the query stats cover each of the last 7 UTC days; otherwise an uncovered read with no rows.
    /// The rollup route is resolved once and both reads take it, so the coverage and the activity are judged over the same tiers.</summary>
    public static async Task<IdleDatabaseRead> GetIdleDatabaseReadAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var route = await ResolveIdleRouteAsync(dataSource, commandTimeoutSeconds, cancellationToken);
        if (!await HasIdleCoverageAtAsync(dataSource, serverId, DateTime.UtcNow, route, commandTimeoutSeconds, cancellationToken))
            return new IdleDatabaseRead(false, new List<IdleDatabase>());
        return new IdleDatabaseRead(true, await GetIdleDatabasesAsync(dataSource, serverId, cutoffUtc, route, commandTimeoutSeconds, cancellationToken));
    }

    /// <summary>The idle databases over <c>[cutoffUtc, now)</c>: through the hourly rollup where the store has one materialized
    /// (<see cref="IdleDatabasesSqlFor"/>), the raw tier otherwise (<see cref="IdleDatabasesSql"/>).</summary>
    public static async Task<List<IdleDatabase>> GetIdleDatabasesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        await GetIdleDatabasesAsync(
            dataSource, serverId, cutoffUtc, await ResolveIdleRouteAsync(dataSource, commandTimeoutSeconds, cancellationToken), commandTimeoutSeconds, cancellationToken);

    private static async Task<List<IdleDatabase>> GetIdleDatabasesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, IdleRollupRoute? route, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var sql = route is { } r ? IdleDatabasesSqlFor(r.Coverage, cutoffUtc, r.WatermarkUtc) : IdleDatabasesSql;
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });

        var items = new List<IdleDatabase>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new IdleDatabase(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
                /* last_execution_time (sys.dm_exec_query_stats) is SERVER-LOCAL in the store, not naive UTC, so it is
                   read verbatim: no caller may shift it as if it were a collection_time. */
                reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
        }
        return items;
    }

    /// <summary>tempdb pressure summary: latest and 24h peak values. $1 server_id, $2 cutoff.</summary>
    public const string TempdbSummarySql = @"
WITH latest AS (
    SELECT
        user_object_reserved_mb,
        internal_object_reserved_mb,
        version_store_reserved_mb,
        total_reserved_mb
    FROM v_tempdb_stats
    WHERE server_id = $1
    ORDER BY collection_time DESC
    LIMIT 1
),
peak AS (
    SELECT
        MAX(user_object_reserved_mb) AS max_user_mb,
        MAX(internal_object_reserved_mb) AS max_internal_mb,
        MAX(version_store_reserved_mb) AS max_version_store_mb,
        MAX(total_reserved_mb) AS max_total_mb
    FROM v_tempdb_stats
    WHERE server_id = $1
    AND   collection_time >= $2
)
SELECT 'User Objects', l.user_object_reserved_mb, p.max_user_mb,
    CASE WHEN p.max_user_mb > 1024 THEN 'High user object usage' ELSE '' END
FROM latest l CROSS JOIN peak p
UNION ALL
SELECT 'Internal Objects', l.internal_object_reserved_mb, p.max_internal_mb,
    CASE WHEN p.max_internal_mb > 1024 THEN 'High internal object usage (sorts/hashes)' ELSE '' END
FROM latest l CROSS JOIN peak p
UNION ALL
SELECT 'Version Store', l.version_store_reserved_mb, p.max_version_store_mb,
    CASE WHEN p.max_version_store_mb > 2048 THEN 'Version store pressure: check long-running transactions' ELSE '' END
FROM latest l CROSS JOIN peak p
UNION ALL
SELECT 'Total Reserved', l.total_reserved_mb, p.max_total_mb, ''
FROM latest l CROSS JOIN peak p";

    public static async Task<List<TempdbSummaryMetric>> GetTempdbSummaryAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(TempdbSummarySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });

        var items = new List<TempdbSummaryMetric>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new TempdbSummaryMetric(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2)),
                reader.IsDBNull(3) ? "" : reader.GetString(3)));
        }
        return items;
    }

    /// <summary>Wait stats grouped by cost category over the window. A wait stored with and without the trailing space the collector
    /// trimmed from #4884 on is one wait: <c>per_spelling</c> sums per stored name, <c>per_wait</c> merges the spellings on
    /// <c>rtrim(wait_type)</c>, and the category comes from the clean name. $1 server_id, $2 cutoff.</summary>
    public static readonly string WaitCategorySummarySql = @"
WITH per_spelling AS (
    SELECT
        wait_type,
        SUM(delta_wait_time_ms) AS wait_time_ms,
        SUM(delta_waiting_tasks) AS waiting_tasks
    FROM v_wait_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   delta_wait_time_ms IS NOT NULL
    AND   delta_wait_time_ms > 0
    GROUP BY wait_type
),
per_wait AS (
    SELECT
        rtrim(wait_type) AS wait_type,
        SUM(wait_time_ms) AS wait_time_ms,
        SUM(waiting_tasks) AS waiting_tasks
    FROM per_spelling
    GROUP BY rtrim(wait_type)
),
categorized AS (
    SELECT
        " + WaitCategorySql.CaseExpression("wait_type") + @" AS category,
        wait_type,
        wait_time_ms,
        waiting_tasks
    FROM per_wait
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY category ORDER BY wait_time_ms DESC) AS rn
    FROM categorized
),
by_category AS (
    SELECT
        category,
        SUM(wait_time_ms) AS total_wait_time_ms,
        SUM(waiting_tasks) AS total_waiting_tasks,
        MAX(CASE WHEN rn = 1 THEN wait_type END) AS top_wait_type,
        MAX(CASE WHEN rn = 1 THEN wait_time_ms END) AS top_wait_time_ms
    FROM ranked
    GROUP BY category
),
grand_total AS (
    SELECT NULLIF(SUM(total_wait_time_ms), 0) AS total
    FROM by_category
)
SELECT
    bc.category,
    bc.total_wait_time_ms,
    bc.total_waiting_tasks,
    CAST(bc.total_wait_time_ms * 100.0 / gt.total AS DECIMAL(5,1)),
    bc.top_wait_type,
    bc.top_wait_time_ms
FROM by_category bc
CROSS JOIN grand_total gt
ORDER BY bc.total_wait_time_ms DESC";

    public static async Task<List<WaitCategorySummary>> GetWaitCategorySummaryAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(WaitCategorySummarySql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });

        var items = new List<WaitCategorySummary>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new WaitCategorySummary(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                reader.IsDBNull(4) ? "" : reader.GetString(4),
                reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5))));
        }
        return items;
    }

    /// <summary>
    /// Top-N most expensive queries by total CPU. $1 server_id, $2 cutoff, $3 topN.
    /// <para>#6803: groups on the narrow text and plan digests, merges on the resolved text, then joins the plan dimension
    /// only for the top N (joining every row spills heavily). A statement keeps the greatest plan of its rows.</para>
    /// <para>#8552: scans every chunk in the window, so it runs only where the hourly rollup does not cover the window
    /// (<see cref="ResolveExpensiveQueriesRouteAsync"/>), else <see cref="ExpensiveQueriesSqlFor"/>.</para>
    /// </summary>
    public static readonly string ExpensiveQueriesSql = $@"
WITH grp AS (
    SELECT
        f.database_name,
        f.sql_handle,
        f.query_text AS inline_text,
        f.query_text_digest AS text_digest,
        f.query_plan_digest AS plan_digest,
        SUM(f.delta_worker_time) AS cpu,
        SUM(f.delta_logical_reads) AS reads,
        SUM(f.delta_execution_count) AS execs,
        MIN(f.collection_time) AS first_at,
        MAX(f.query_hash) AS query_hash,
        MAX(f.query_plan_xml) AS inline_plan,
        BOOL_OR(f.query_plan_xml IS NULL) AS has_row_without_inline_plan
    FROM query_stats AS f
    WHERE f.server_id = $1
    AND   f.collection_time >= $2
    AND   f.delta_worker_time IS NOT NULL
    AND   f.{TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY
        f.database_name,
        f.sql_handle,
        f.query_text,
        f.query_text_digest,
        f.query_plan_digest
    /* #13509: a sample with a measured CPU of 0 keeps its executions and reads. A group with none of the three adds nothing. */
    HAVING SUM(f.delta_worker_time) > 0 OR SUM(f.delta_execution_count) > 0 OR SUM(f.delta_logical_reads) > 0
),
resolved AS (
    SELECT
        g.database_name,
        g.sql_handle,
        COALESCE(g.inline_text, (SELECT d.query_text FROM query_text_dim AS d WHERE d.digest = g.text_digest)) AS query_text,
        g.cpu,
        g.reads,
        g.execs,
        g.query_hash,
        g.plan_digest,
        g.inline_plan,
        g.has_row_without_inline_plan,
        g.first_at
    FROM grp AS g
),
top AS (
    SELECT
        database_name,
        sql_handle,
        query_text,
        SUM(cpu) AS cpu,
        SUM(reads) AS reads,
        SUM(execs) AS executions,
        MAX(query_hash) AS query_hash
    FROM resolved
    /* #13812: a WAITFOR shell takes no place, and its CPU stays in window_cpu_ms. */
    WHERE query_text IS NULL OR {PerformanceMonitor.Common.WaitForText.Before}query_text{PerformanceMonitor.Common.WaitForText.After}
    GROUP BY
        database_name,
        sql_handle,
        query_text
    HAVING SUM(cpu) > 0
    ORDER BY SUM(cpu) DESC, database_name, sql_handle, query_text
    LIMIT $3
)
SELECT
    t.database_name,
    t.cpu / 1000.0 AS total_cpu_ms,
    CAST(t.cpu / 1000.0 / NULLIF(t.executions, 0) AS DECIMAL(19,2)) AS avg_cpu_ms,
    t.reads AS total_reads,
    CAST(t.reads * 1.0 / NULLIF(t.executions, 0) AS DOUBLE PRECISION) AS avg_reads,
    t.executions,
    LEFT(t.query_text, 200) AS query_preview,
    t.query_text AS full_query_text,
    MAX(GREATEST(r.inline_plan, CASE WHEN r.has_row_without_inline_plan THEN p.query_plan_xml END)) AS query_plan_xml,
    /* #9802: the largest stored plan, in the form PostgreSQL 16 and 17 run too, which have no max(bytea). */
    {ByteaMaxSql.Before}p.query_plan_gz{ByteaMaxSql.After} AS query_plan_gz,
    t.query_hash,
    (SELECT SUM(a.cpu) FROM resolved AS a) / 1000.0 AS window_cpu_ms,
    /* #13509: the read starts at the first good run of the collector: a run that found nothing stores no row. The first row stands in for a missing log. */
    COALESCE((SELECT MIN(l.collection_time)
              FROM v_collection_log AS l
              WHERE l.server_id = $1
              AND   l.collector_name = 'query_stats'
              AND   l.status = 'SUCCESS'
              AND   l.collection_time >= $2), (SELECT MIN(a.first_at) FROM resolved AS a)) AS read_from
FROM top AS t
JOIN resolved AS r
    ON  r.database_name IS NOT DISTINCT FROM t.database_name
    AND r.sql_handle IS NOT DISTINCT FROM t.sql_handle
    AND r.query_text IS NOT DISTINCT FROM t.query_text{PayloadDimensions.RoutedPlanContentLateral("ps", "r.plan_digest", "p")}
GROUP BY
    t.database_name,
    t.sql_handle,
    t.query_text,
    t.cpu,
    t.reads,
    t.executions,
    t.query_hash
ORDER BY t.cpu DESC, t.database_name, t.sql_handle, t.query_text";

    /// <summary>The split of the window for <see cref="ExpensiveQueriesSqlFor"/>: whole hours from <see cref="CeilingHourUtc"/> up to
    /// <see cref="TrailingStartUtc"/> come from the hourly rollup, the partial leading hour before the ceiling and everything from the trailing
    /// start on (the hours the rollup has not materialized) from raw. The three ranges never overlap.</summary>
    public readonly record struct ExpensiveQueriesRoute(DateTime CeilingHourUtc, DateTime TrailingStartUtc);

    /// <summary>
    /// #8552: the hourly rollup route of the expensive-queries read, or null when the raw statement must answer. The route needs the per-statement
    /// rollup with CPU and logical reads (<see cref="TimescaleSupport.QueryStatsIoHourlyView"/>), its oldest bucket at or before the first whole hour of
    /// the window (a later start holds only part of the window), and a materialization watermark past that hour. The text and plan lookups need
    /// <c>idx_query_stats_server_hash_time</c>, which the service's tuning pass creates: without it each lookup walks the window's rows, so a store that lacks it reads raw.
    /// </summary>
    public static async Task<ExpensiveQueriesRoute?> ResolveExpensiveQueriesRouteAsync(
        NpgsqlDataSource dataSource, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dataSource, cancellationToken);
        if (!rollups.Has(TimescaleSupport.QueryStatsIoHourlyView))
            return null;

        var ceilingHour = CeilingHour(cutoffUtc);
        if (coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView) is not DateTime floor || floor > ceilingHour)
            return null;

        await using (var indexProbe = dataSource.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_stats' AND indexname = 'idx_query_stats_server_hash_time')"))
        {
            indexProbe.CommandTimeout = commandTimeoutSeconds;
            if (await indexProbe.ExecuteScalarAsync(cancellationToken) is not true)
                return null;
        }

        var watermark = await RollupMaterializationWatermark.GetAsync(
            dataSource, TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.HourlyBucket, commandTimeoutSeconds, cancellationToken);
        return watermark is DateTime mark && mark > ceilingHour ? new ExpensiveQueriesRoute(ceilingHour, mark) : null;
    }

    /// <summary>
    /// #8552: <see cref="ExpensiveQueriesSql"/> over the hourly rollup, same parameters and columns. Whole hours come from
    /// <see cref="TimescaleSupport.QueryStatsIoHourlyView"/>, the partial leading hour and the unmaterialized tail from raw.
    /// Statements rank at (database, sql_handle, query_hash), and only the top N have text and plan read, newest sample first.
    /// <para>Unlike raw: literal variants sharing a hash are one row, one text with two hashes is two, and CPU ties break on
    /// the hash. Executions, reads and averages also count samples with an unknown CPU delta. CPU, ranking and window are the same.
    /// Text and plan are the newest sample's that has one, not the greatest plan. A NULL query_hash reads no text or plan.</para>
    /// <para>Text and plan are looked for in the last hour the statement was seen, then before it. The index has no sql_handle, so a
    /// search from the end of the window would read every newer row of the other statements that share the hash.</para>
    /// </summary>
    public static string ExpensiveQueriesSqlFor(ExpensiveQueriesRoute route)
    {
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var ceiling = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{route.CeilingHourUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var trailing = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{route.TrailingStartUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");

        const string lastHour = "q.collection_time >= GREATEST($2, t.until_at - interval '1 hour') AND q.collection_time < t.until_at";
        const string before = " AND q.collection_time >= $2 AND q.collection_time < t.until_at - interval '1 hour'";

        static string TextLookup(string condition) => $@"
        SELECT COALESCE(q.query_text, d.query_text) AS query_text
        FROM query_stats AS q
        LEFT JOIN query_text_dim AS d ON d.digest = q.query_text_digest
        WHERE q.server_id = $1
        AND   q.query_hash = t.query_hash
        AND   q.database_name IS NOT DISTINCT FROM t.database_name
        AND   q.sql_handle IS NOT DISTINCT FROM t.sql_handle
        AND   {condition}
        AND   (q.query_text IS NOT NULL OR d.digest IS NOT NULL)
        ORDER BY q.collection_time DESC, q.collection_id DESC
        LIMIT 1";

        static string PlanLookup(string condition) => $@"
    SELECT COALESCE(q.query_plan_xml, p.query_plan_xml) AS query_plan_xml, p.query_plan_gz
    FROM query_stats AS q{PayloadDimensions.RoutedPlanContentLateral("ps", "q.query_plan_digest", "p")}
    WHERE q.server_id = $1
    AND   q.query_hash = t.query_hash
    AND   q.database_name IS NOT DISTINCT FROM t.database_name
    AND   q.sql_handle IS NOT DISTINCT FROM t.sql_handle
    AND   {condition}
    AND   (q.query_plan_xml IS NOT NULL OR p.query_plan_xml IS NOT NULL OR p.query_plan_gz IS NOT NULL)
    ORDER BY q.collection_time DESC, q.collection_id DESC
    LIMIT 1";

        var nearText = TextLookup(lastHour);
        var farText = TextLookup("near.query_text IS NULL" + before);
        var nearPlan = PlanLookup(lastHour);
        var farPlan = PlanLookup("np.query_plan_xml IS NULL AND np.query_plan_gz IS NULL" + before);

        /* The last arm of parts holds the restart rows (interval 0). They only move until_at, so a newer text or plan is found:
           their figures are 0 and their first_at is NULL. */
        return $@"
WITH parts AS (
    SELECT f.database_name, f.sql_handle, f.query_hash, f.bucket AS first_at, f.bucket + interval '1 hour' AS until_at,
           f.worker_time_sum AS cpu, f.logical_reads_sum AS reads, f.execution_count_sum AS execs
    FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f
    WHERE f.server_id = $1
    AND   f.bucket >= {ceiling}
    AND   f.bucket <  {trailing}

    UNION ALL

    SELECT database_name, sql_handle, query_hash, collection_time, collection_time + interval '1 microsecond', delta_worker_time, delta_logical_reads, delta_execution_count
    FROM query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <  {ceiling}
    AND   {TimescaleSupport.IntervalHonestSourceFilter}

    UNION ALL

    SELECT database_name, sql_handle, query_hash, collection_time, collection_time + interval '1 microsecond', delta_worker_time, delta_logical_reads, delta_execution_count
    FROM query_stats
    WHERE server_id = $1
    AND   collection_time >= {trailing}
    AND   {TimescaleSupport.IntervalHonestSourceFilter}

    UNION ALL

    SELECT database_name, sql_handle, query_hash, NULL::timestamp, collection_time + interval '1 microsecond', 0, 0, 0
    FROM query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   sample_interval_seconds = 0
),
top AS (
    SELECT database_name, sql_handle, query_hash,
           SUM(cpu) AS cpu, SUM(reads) AS reads, SUM(execs) AS executions,
           SUM(SUM(cpu)) OVER () AS window_cpu, MIN(MIN(first_at)) OVER () AS first_sample, MAX(until_at) AS until_at
    FROM parts
    GROUP BY database_name, sql_handle, query_hash
    HAVING SUM(cpu) > 0
    ORDER BY SUM(cpu) DESC, database_name, sql_handle, query_hash
    LIMIT $3 + {TopFill.MaxExtraCandidates}
),
/* #13812: texts are read in rank order until $3 statements that are no WAITFOR shell are found. */
named AS (
    SELECT t.*, tx.query_text
    FROM top AS t
    LEFT JOIN LATERAL ({nearText}
    ) AS near ON TRUE
    LEFT JOIN LATERAL ({farText}
    ) AS far ON TRUE
    CROSS JOIN LATERAL (SELECT COALESCE(near.query_text, far.query_text) AS query_text) AS tx
    WHERE tx.query_text IS NULL OR {PerformanceMonitor.Common.WaitForText.Before}tx.query_text{PerformanceMonitor.Common.WaitForText.After}
    ORDER BY t.cpu DESC, t.database_name, t.sql_handle, t.query_hash
    LIMIT $3
)
SELECT
    t.database_name,
    t.cpu / 1000.0 AS total_cpu_ms,
    CAST(t.cpu / 1000.0 / NULLIF(t.executions, 0) AS DECIMAL(19,2)) AS avg_cpu_ms,
    t.reads AS total_reads,
    CAST(t.reads * 1.0 / NULLIF(t.executions, 0) AS DOUBLE PRECISION) AS avg_reads,
    t.executions,
    LEFT(t.query_text, 200) AS query_preview,
    t.query_text AS full_query_text,
    pl.query_plan_xml,
    pl.query_plan_gz,
    t.query_hash,
    t.window_cpu / 1000.0 AS window_cpu_ms,
    /* #13509: the read starts at the first good run of the collector: a run that found nothing stores no row. The first row stands in for a missing log. */
    COALESCE((SELECT MIN(l.collection_time)
              FROM v_collection_log AS l
              WHERE l.server_id = $1
              AND   l.collector_name = 'query_stats'
              AND   l.status = 'SUCCESS'
              AND   l.collection_time >= $2), t.first_sample) AS read_from
FROM named AS t
LEFT JOIN LATERAL ({nearPlan}
) AS np ON TRUE
LEFT JOIN LATERAL ({farPlan}
) AS fp ON TRUE
CROSS JOIN LATERAL (SELECT COALESCE(np.query_plan_xml, fp.query_plan_xml) AS query_plan_xml, COALESCE(np.query_plan_gz, fp.query_plan_gz) AS query_plan_gz) AS pl
ORDER BY t.cpu DESC, t.database_name, t.sql_handle, t.query_hash";
    }

    /// <summary>Reads the top-N statements, from the hourly rollup where the store has one that covers the window (<see cref="ExpensiveQueriesSqlFor"/>),
    /// from raw otherwise (<see cref="ExpensiveQueriesSql"/>). The caller clamps <paramref name="cutoffUtc"/> to the horizon that still
    /// retains query text, because no rollup carries per-row text.</summary>
    public static async Task<List<ExpensiveQuery>> GetExpensiveQueriesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int topN, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        /* #8552: the hourly rollup answers every whole hour of the window when the store has one that covers it; raw otherwise. */
        var route = await ResolveExpensiveQueriesRouteAsync(dataSource, cutoffUtc, commandTimeoutSeconds, cancellationToken);
        await using var command = dataSource.CreateCommand(route is { } r ? ExpensiveQueriesSqlFor(r) : ExpensiveQueriesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });

        var items = new List<ExpensiveQuery>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ExpensiveQuery(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0m : Convert.ToDecimal(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0d : Convert.ToDouble(reader.GetValue(4)),
                reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5)),
                reader.IsDBNull(6) ? "" : reader.GetString(6),
                reader.IsDBNull(7) ? "" : reader.GetString(7),
                /* #2069: plans written since V54 ride as gzip bytes with the text column NULL: text-else-gz. */
                PayloadDimensions.ResolveContent(
                    reader.IsDBNull(8) ? null : reader.GetString(8),
                    reader.IsDBNull(9) ? null : reader.GetFieldValue<byte[]>(9)),
                reader.IsDBNull(10) ? null : reader.GetString(10))
            {
                WindowCpuMs = reader.IsDBNull(11) ? 0m : Convert.ToDecimal(reader.GetValue(11), CultureInfo.InvariantCulture),
                FirstCollectionUtc = reader.IsDBNull(12) ? null : reader.GetDateTime(12)
            });
        }
        return items;
    }
}
