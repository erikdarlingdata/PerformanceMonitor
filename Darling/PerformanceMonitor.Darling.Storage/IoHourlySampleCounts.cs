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
/// <c>collect.procedure_stats_io_hourly</c>, the io siblings of <see cref="IntervalHourlySampleCounts"/>. Each child holds one row per
/// (server_id, server_name, hour): the hour's <c>sum(sample_count)</c> over its parent's rows, the columns and the refresh of the interval
/// children. <see cref="IntervalRollupCountGuard"/> reads it when the compose raw edges route's middle hours read the io hourly, so the guard's
/// rollup half reads about one row per (server, hour) there instead of every io hourly row of the window.
///
/// <para><b>Shape.</b> Hierarchical from the io hourly: <c>WITH (timescaledb.continuous, timescaledb.materialized_only = true)</c> over the
/// parent, <c>WITH NO DATA</c>, TimescaleDB's own group indexes. The io hourly is a separate materialization from the interval hourly, so
/// neither parent's child says anything about the other.</para>
///
/// <para><b>Created empty, filled by its refresh.</b> The rung creates each child <c>WITH NO DATA</c>, which is catalog-only and reads no row,
/// and only where its parent is a continuous aggregate. A store without TimescaleDB has no io rollup and no guard, so the rung creates
/// nothing there. A fresh TimescaleDB store reaches the rung before the service creates the parents, so the rung creates nothing there either
/// and the ensure sweep that runs after the ladder creates the children after their parents (<see cref="TimescaleSupport.OffGridAggregates"/>).
/// The child's refresh policy (<see cref="AddQueryStatsRefreshPolicySql"/>) fills it over its parent's own refresh window.</para>
///
/// <para><b>Refresh slot.</b> Each child refreshes after its parent's run can end by the recorded ceiling
/// (<see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/>, four minutes). The procedure io hourly runs at :01, so its child
/// refreshes at :11, the first minute no grid refresh and no compression policy takes after :05 to :10, which are the grid's; :11 to :13 are
/// free between the light band (:00 to :10) and the heaviest refresh (:14), since the interval sample-count children that held :13 and
/// :14 are frozen (<see cref="TimescaleSupport.FrozenRollupAggregates"/>) and refresh no more. The query io hourly runs at
/// <see cref="TimescaleSupport.QueryStatsIoHourlyRefreshMinute"/> (#11477), so its child refreshes four minutes after it
/// (<see cref="QueryStatsRefreshMinute"/>), inside the heaviest refresh's window, which the compression grid already excludes whole, and before
/// the compression band. The grid keeps apart the policies that contend for one relation, and the two io children read and write different
/// relations.</para>
///
/// <para><b>End offset.</b> The query_stats child takes its parent's <see cref="TimescaleSupport.QueryStatsIoHourlyEndOffset"/>, so the
/// hour that lands in the parent also lands in the child on the child's next run, and the count guard reads the child for that hour. The
/// procedure_stats child keeps the one-hour offset of its parent.</para>
///
/// <para><b>Retention.</b> <see cref="TimescaleSupport.HourlyRetentionInterval"/>, its parent's. Each child is a leaf: nothing is built from it
/// and its one reader is the guard, whose window starts inside raw's retention.</para>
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
    /// The minute of the hour the query_stats child's refresh starts on (#11477): the first minute after its parent's run can end by the
    /// recorded ceiling of a non-heaviest refresh (<see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/>, rounded up to
    /// whole minutes), counted from <see cref="TimescaleSupport.QueryStatsIoHourlyRefreshMinute"/>. The child refreshes after the parent
    /// has materialized the hour, or it would materialize that hour from nothing and take it only on its next run.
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
    /// The rung's text. Each child is created only when its parent is a continuous aggregate in <c>collect</c>, read from
    /// <c>timescaledb_information.continuous_aggregates</c> through <c>EXECUTE</c> so the reference is parsed only on a store that has the
    /// extension. Anywhere else the rung does nothing. Idempotent. After the children it builds the query io hourly's covering hash index
    /// (<see cref="TimescaleSupport.CreateQueryStatsIoHourlyHashCoveringIndexSql"/>, V284's block and lock timeout), a catalog read when the index is there.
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
