/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V324 (#10007): the plan cache daily rollups, <c>collect.query_stats_interval_daily</c> and <c>collect.query_stats_daily</c>, compress ordered by
/// <c>query_hash, bucket DESC</c>, the order <see cref="TimescaleSupport.AggregateCompressionOrderByFor(string)"/> gives a fresh store. The <c>mid</c> arm of
/// <c>get_query_fleet_summary</c> reads one hash over every compressed daily chunk, and in the bucket order each passing batch decompresses about a thousand
/// rows to keep one. Either daily can be the one read (<c>DailyMidPlan.DailyRelation</c>), so both move.
///
/// <para>Same shape as V294: the ALTER runs only when TimescaleDB is installed and the rollup already compresses, and chunks already compressed keep
/// <c>bucket DESC</c> until recompressed. A refusal is recorded as <c>skipped</c> and the rollup keeps <c>bucket DESC</c>. <c>lock_not_available</c> is
/// re-raised for the runner's lock retry. Each outcome is a row in <c>collect.aggregate_compression_order_history</c>.</para>
///
/// <para>The sentinel is <see cref="SentinelIndex"/>, an index on that history table, which exists on every store since V279, so it marks that the rung ran
/// with or without TimescaleDB.</para>
/// </summary>
public static class PlanCacheDailyCompressionOrder
{
    /// <summary>The rung's version, the one place it is named.</summary>
    public const int Version = 324;

    /// <summary>The sentinel index on <c>collect.aggregate_compression_order_history</c>.</summary>
    public const string SentinelIndex = "ix_aggregate_compression_order_history_outcome";

    /// <summary>The order the rung gives both plan cache dailies.</summary>
    public const string OrderBy = "query_hash, bucket DESC";

    /// <summary>The viewer's catalog probe of the rung: the sentinel index exists.</summary>
    public const string ProbeSentinelSql = "to_regclass('collect." + SentinelIndex + "') IS NOT NULL";

    /// <summary>The rung: the sentinel index, then one guarded ALTER and one history row per plan cache daily.</summary>
    public static string MigrationSql(int lockTimeoutSeconds) =>
        "SET LOCAL lock_timeout = '" + lockTimeoutSeconds.ToString(CultureInfo.InvariantCulture) + "s';\n\n"
        + "CREATE INDEX IF NOT EXISTS " + SentinelIndex + "\n    ON collect.aggregate_compression_order_history (outcome, changed_at DESC);\n"
        + AlterSql(TimescaleSupport.QueryStatsIntervalDailyView)
        + AlterSql(TimescaleSupport.QueryStatsDailyView);

    private static string AlterSql(string view) => $@"
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        IF EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates
                   WHERE view_schema = 'collect' AND view_name = '{view}' AND compression_enabled) THEN
            BEGIN
                ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = '{OrderBy}');
                INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                VALUES (now() AT TIME ZONE 'UTC', '{view}', '{OrderBy}', 'applied');
            EXCEPTION
                WHEN lock_not_available THEN
                    RAISE;
                WHEN OTHERS THEN
                    INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                    VALUES (now() AT TIME ZONE 'UTC', '{view}', '{OrderBy}', 'skipped: ' || SQLERRM);
            END;
        END IF;
    END IF;
END
$$;
";
}
