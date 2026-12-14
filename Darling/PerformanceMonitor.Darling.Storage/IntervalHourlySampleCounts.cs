/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V323 (#9960): the hourly sample-count hierarchical continuous aggregates over <c>collect.query_stats_interval_hourly</c> and
/// <c>collect.procedure_stats_interval_hourly</c>. Each child holds one row per (server_id, server_name, hour): the hour's
/// <c>sum(sample_count)</c> over its parent's rows. <see cref="IntervalRollupCountGuard"/> reads it for the hours it has materialized, so the
/// guard's rollup half reads about one row per (server, hour) there instead of every rollup row of the window.
///
/// <para><b>Shape.</b> Hierarchical from the interval hourly, the way <c>query_stats_interval_daily</c> and <c>procedure_stats_interval_daily</c>
/// are: <c>WITH (timescaledb.continuous)</c> over the parent, <c>WITH NO DATA</c>, TimescaleDB's own group indexes. The daily tier names no
/// <c>materialized_only</c> option and takes TimescaleDB's default, which is true. The child names it, so a store whose default differs still
/// holds a materialized-only child, the same as its parent.</para>
///
/// <para><b>Created empty, filled by its refresh.</b> The rung creates each child <c>WITH NO DATA</c>, which is catalog-only and reads no row,
/// and only where its parent is a continuous aggregate. A store without TimescaleDB has no interval rollup and no guard, so the rung creates
/// nothing there. A fresh TimescaleDB store reaches the rung before the service creates the parents, so the rung creates nothing there either and
/// the ensure sweep that runs after the ladder creates the children after their parents (<see cref="TimescaleSupport.OffGridAggregates"/>). The
/// child's refresh policy (<see cref="AddQueryStatsRefreshPolicySql"/>) fills it over its parent's own refresh window.</para>
///
/// <para><b>Refresh slot.</b> Each child refreshes at a fixed minute of the hour after its parent's slot on the phase grid: the query_stats
/// child at <see cref="QueryStatsRefreshMinute"/>, after <c>query_stats_interval_hourly</c> at :07, and the procedure_stats child at
/// <see cref="ProcedureStatsRefreshMinute"/>, after <c>procedure_stats_interval_hourly</c> at :00. Both sit past the light band's last minute and
/// before the heaviest refresh, on minutes no grid refresh and no compression policy takes.</para>
///
/// <para><b>Retention.</b> <see cref="TimescaleSupport.HourlyRetentionInterval"/>, its parent's. Each child is a leaf: nothing is built from it
/// and its one reader is the guard, whose window starts inside raw's retention.</para>
/// </summary>
public static class IntervalHourlySampleCounts
{
    /// <summary>The store schema version of the rung that creates the two children.</summary>
    public const int Version = 323;

    /// <summary>The query_stats child.</summary>
    public const string QueryStatsView = "query_stats_interval_hour_counts";

    /// <summary>The procedure_stats child.</summary>
    public const string ProcedureStatsView = "procedure_stats_interval_hour_counts";

    /// <summary>The minute of the hour the query_stats child's refresh starts on.</summary>
    public const int QueryStatsRefreshMinute = 13;

    /// <summary>The minute of the hour the procedure_stats child's refresh starts on.</summary>
    public const int ProcedureStatsRefreshMinute = 14;

    /// <summary>The query_stats child's CREATE.</summary>
    public const string CreateQueryStatsSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_interval_hour_counts
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    server_name,
    time_bucket('1 hour', bucket) AS bucket,
    sum(sample_count) AS n
FROM collect.query_stats_interval_hourly
GROUP BY server_id, server_name, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The procedure_stats child's CREATE.</summary>
    public const string CreateProcedureStatsSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_interval_hour_counts
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    server_name,
    time_bucket('1 hour', bucket) AS bucket,
    sum(sample_count) AS n
FROM collect.procedure_stats_interval_hourly
GROUP BY server_id, server_name, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The query_stats child's refresh policy: its parent's window, cadence and end offset, started on <see cref="QueryStatsRefreshMinute"/>.</summary>
    public static string AddQueryStatsRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            QueryStatsView,
            TimescaleSupport.HourlyRefreshStartOffset,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            QueryStatsRefreshMinute);

    /// <summary>The procedure_stats child's refresh policy: its parent's window, cadence and end offset, started on <see cref="ProcedureStatsRefreshMinute"/>.</summary>
    public static string AddProcedureStatsRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            ProcedureStatsView,
            TimescaleSupport.HourlyRefreshStartOffset,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            ProcedureStatsRefreshMinute);

    /// <summary>The child of <paramref name="parentView"/>, or null when the parent has none.</summary>
    public static string? ChildOf(string parentView) => parentView switch
    {
        TimescaleSupport.QueryStatsIntervalHourlyView => QueryStatsView,
        TimescaleSupport.ProcedureStatsIntervalHourlyView => ProcedureStatsView,
        _ => null,
    };

    /// <summary>The two (parent, child) pairs.</summary>
    public static readonly (string Parent, string Child, string CreateSql)[] Pairs =
    {
        (TimescaleSupport.QueryStatsIntervalHourlyView, QueryStatsView, CreateQueryStatsSql),
        (TimescaleSupport.ProcedureStatsIntervalHourlyView, ProcedureStatsView, CreateProcedureStatsSql),
    };

    /// <summary>
    /// The rung's text. Each child is created only when its parent is a continuous aggregate in <c>collect</c>, read from
    /// <c>timescaledb_information.continuous_aggregates</c> through <c>EXECUTE</c> so the reference is parsed only on a store that has the
    /// extension. Anywhere else the rung does nothing. Idempotent.
    /// </summary>
    public static readonly string MigrationSql = BuildMigrationSql();

    private static string BuildMigrationSql()
    {
        var body = string.Empty;
        foreach (var (parent, _, createSql) in Pairs)
        {
            body += $@"
    v_parent := false;
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = ''collect'' AND view_name = ''{parent}'')'
        INTO v_parent;
    END IF;

    IF v_parent THEN
        EXECUTE '{createSql.Replace("'", "''", StringComparison.Ordinal)}';
    END IF;
";
        }

        return $@"
DO $$
DECLARE
    v_parent boolean := false;
BEGIN{body}END $$;";
    }

    /// <summary>
    /// The viewer probe's mark for V323: each child exists, or its parent rollup does not. A store without TimescaleDB has no parent and
    /// creates nothing at V323, so the mark holds there at any version and the viewer map reads it only together with V322's mark.
    /// </summary>
    public const string ProbeSentinelSql =
        "(to_regclass('collect.query_stats_interval_hourly') IS NULL OR to_regclass('collect.query_stats_interval_hour_counts') IS NOT NULL) AND " +
        "(to_regclass('collect.procedure_stats_interval_hourly') IS NULL OR to_regclass('collect.procedure_stats_interval_hour_counts') IS NOT NULL)";
}
