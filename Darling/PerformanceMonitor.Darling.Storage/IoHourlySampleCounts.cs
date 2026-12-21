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
/// V331 (#10226): the hourly sample-count hierarchical continuous aggregates over <c>collect.query_stats_io_hourly</c> and
/// <c>collect.procedure_stats_io_hourly</c>, the io siblings of <see cref="IntervalHourlySampleCounts"/>, with the same
/// columns and refresh. <see cref="IntervalRollupCountGuard"/> reads them when the middle hours read the io hourly. The io
/// hourly is a separate materialization from the interval hourly, so neither parent's child says anything about the other.
/// <para>Shaped like the interval children, with <c>timescaledb.materialized_only = true</c> and <c>WITH NO DATA</c>. The
/// rung creates each child only where its parent is a continuous aggregate. A fresh TimescaleDB store reaches the rung before
/// the service creates the parents, so the ensure sweep after the ladder creates the children
/// (<see cref="TimescaleSupport.OffGridAggregates"/>), and the refresh policy (<see cref="AddQueryStatsRefreshPolicySql"/>)
/// fills them.</para>
/// <para>Each child refreshes after its parent's run can end by the recorded ceiling
/// (<see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/>). The procedure child refreshes at :11, the
/// first minute after the grid's :05 to :10 that no grid refresh or compression policy takes, between the light band and the
/// heaviest refresh at :14 (the frozen interval children that held :13 and :14,
/// <see cref="TimescaleSupport.FrozenRollupAggregates"/>, refresh no more). The query child refreshes four minutes after its
/// parent's <see cref="TimescaleSupport.QueryStatsIoHourlyRefreshMinute"/> (#11477,
/// <see cref="QueryStatsRefreshMinute"/>), inside the window the compression grid already excludes. The two io children read
/// and write different relations, so the grid need not keep them apart.</para>
/// <para>The query child takes its parent's <see cref="TimescaleSupport.QueryStatsIoHourlyEndOffset"/> so an hour that lands
/// in the parent lands in the child on its next run, and the guard reads the child for it. The procedure child keeps the
/// one-hour offset. Retention is <see cref="TimescaleSupport.HourlyRetentionInterval"/>, its parent's, and each child is a
/// leaf read only by the guard.</para>
/// </summary>
public static class IoHourlySampleCounts
{
    /// <summary>The store schema version of the rung that creates the two children.</summary>
    public const int Version = 331;

    /// <summary>The query_stats child.</summary>
    public const string QueryStatsView = "query_stats_io_hour_counts";

    /// <summary>The procedure_stats child.</summary>
    public const string ProcedureStatsView = "procedure_stats_io_hour_counts";

    /// <summary>
    /// The minute the query_stats child's refresh starts on (#11477): the first minute after its parent's run can end by the
    /// recorded ceiling (<see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/>, rounded up to minutes) from
    /// <see cref="TimescaleSupport.QueryStatsIoHourlyRefreshMinute"/>. The child must refresh after the parent has materialized
    /// the hour, or it would materialize that hour from nothing and take it only on its next run.
    /// </summary>
    public static int QueryStatsRefreshMinute =>
        TimescaleSupport.QueryStatsIoHourlyRefreshMinute + (int)Math.Ceiling(TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds / 60.0);

    /// <summary>The minute of the hour the procedure_stats child's refresh starts on.</summary>
    public const int ProcedureStatsRefreshMinute = 11;

    /// <summary>The query_stats child's CREATE.</summary>
    public const string CreateQueryStatsSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_io_hour_counts
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    server_name,
    time_bucket('1 hour', bucket) AS bucket,
    sum(sample_count) AS n
FROM collect.query_stats_io_hourly
GROUP BY server_id, server_name, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The procedure_stats child's CREATE.</summary>
    public const string CreateProcedureStatsSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_io_hour_counts
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    server_name,
    time_bucket('1 hour', bucket) AS bucket,
    sum(sample_count) AS n
FROM collect.procedure_stats_io_hourly
GROUP BY server_id, server_name, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The query_stats child's refresh policy: its parent's window, cadence and end offset (<see cref="TimescaleSupport.QueryStatsIoHourlyEndOffset"/>), started on <see cref="QueryStatsRefreshMinute"/>.</summary>
    public static string AddQueryStatsRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            QueryStatsView,
            TimescaleSupport.HourlyRefreshStartOffset,
            TimescaleSupport.HourlyRefreshEndOffsetFor(QueryStatsView),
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

    /// <summary>The child of the io hourly <paramref name="parentView"/>, or null when the parent has none.</summary>
    public static string? ChildOf(string parentView) => parentView switch
    {
        TimescaleSupport.QueryStatsIoHourlyView => QueryStatsView,
        TimescaleSupport.ProcedureStatsIoHourlyView => ProcedureStatsView,
        _ => null,
    };

    /// <summary>The two (parent, child) pairs.</summary>
    public static readonly (string Parent, string Child, string CreateSql)[] Pairs =
    {
        (TimescaleSupport.QueryStatsIoHourlyView, QueryStatsView, CreateQueryStatsSql),
        (TimescaleSupport.ProcedureStatsIoHourlyView, ProcedureStatsView, CreateProcedureStatsSql),
    };

    /// <summary>
    /// The rung's text. Each child is created only when its parent is a continuous aggregate in <c>collect</c>, read through
    /// <c>EXECUTE</c> so the TimescaleDB catalog is parsed only on a store that has the extension. Idempotent. After the children
    /// it builds the query io hourly's covering hash index
    /// (<see cref="TimescaleSupport.CreateQueryStatsIoHourlyHashCoveringIndexSql"/>, V284's block and lock timeout).
    /// </summary>
    public static readonly string MigrationSql = BuildMigrationSql() + "\n" + TimescaleSupport.CreateQueryStatsIoHourlyHashCoveringIndexSql;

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
    /// The viewer probe's mark for V331: each child exists, or its parent rollup does not. A store without TimescaleDB has no parent and
    /// creates nothing at V331, so the mark holds there at any version and the viewer map reads it only together with the earlier rungs' marks.
    /// </summary>
    public const string ProbeSentinelSql =
        "(to_regclass('collect.query_stats_io_hourly') IS NULL OR to_regclass('collect.query_stats_io_hour_counts') IS NOT NULL) AND " +
        "(to_regclass('collect.procedure_stats_io_hourly') IS NULL OR to_regclass('collect.procedure_stats_io_hour_counts') IS NOT NULL)";
}
