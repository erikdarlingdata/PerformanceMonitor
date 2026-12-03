/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V330 (#10262): the statement hash (<c>query_hash</c>) on the PLAN_REGRESSION per-day totals (<c>collect.plan_regression_daily</c>) and on
/// their blocks (<c>collect.plan_regression_block</c>), so the daily read keys its compare by (database, query_id, query_hash, replica) as the
/// raw and interval table reads do. Query Store numbers its query ids from 1 again after a clear, a restore or a drop and recreate of a
/// same-named database, so one query_id can hold two statements in the window, and only the statement hash tells them apart.
///
/// <para><b>No rows move in the rung.</b> Each table gains one nullable text column with no default, which PostgreSQL records in the catalog
/// only, and the rung moves <c>late_seq</c> on the built days it hands back to the builder (<see cref="InvalidateSql"/>), one row per server
/// and day, so the rung costs the same on a store with years of days as on an empty one. The builder then builds those days again under its
/// own per-tick budget (<c>PlanRegressionDaily.MaxBuildsPerTick</c> and <c>MaxTickDuration</c>), newest first, and each build writes the
/// statement hash. Until the builder reaches a day it reads live, as any day with no valid build does.</para>
///
/// <para><b>Which days go back to the builder.</b> Only the days inside the read's window (<c>PlanRegressionDaily.WindowDays</c>) whose
/// source still holds every row the day's build reads: the build reads the interval rows whose first execution is at or after the day's
/// start less one day, so that instant must be at or after both the coverage claim's <c>filled_since</c> and the interval table's retention
/// horizon (<see cref="QueryStoreIntervalPartitions.Latest"/>). A day whose source is partly gone keeps its build: built again, it would
/// lose the rows the source no longer holds. A server with no coverage row keeps all its days. A day the rung leaves keeps a NULL
/// <c>query_hash</c>, and the daily read takes NULL as a key of its own: its rows are compared with each other only, never with a statement
/// whose hash is known, until the day leaves the window.</para>
///
/// <para><b>The unique keys do not change.</b> The hash is the statement of the row's (query_id, plan_id, plan hash). When one day holds that
/// key under two statement hashes, or a NULL one beside a hash, the build writes one row with a NULL <c>query_hash</c>, the statement unknown,
/// never the sums of two statements under one of them. The slice that tops up a partial day and the block keep that rule.</para>
/// </summary>
public static class PlanRegressionDailyQueryHash
{
    /// <summary>
    /// The store schema version that adds the columns. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 330;

    /// <summary>
    /// Hands the built days of the window whose source is whole back to the builder: moves <c>late_seq</c>, as a late row's trigger does,
    /// so neither the whole nor the partial stamp holds and the builder's first queue takes the day, and clears <c>built_at</c>, so that
    /// queue (a day with no <c>built_at</c> first, then the newest day) takes them newest first. The store's own clock (UTC) bounds the
    /// window and the retention horizon.
    /// </summary>
    public static readonly string InvalidateSql = $@"
        UPDATE collect.plan_regression_daily_built AS b
        SET late_seq = b.late_seq + 1,
            built_at = NULL
        FROM collect.query_store_interval_latest_coverage AS c
        WHERE c.server_id = b.server_id
        AND   b.day >= (now() AT TIME ZONE 'UTC')::date - {PlanRegressionDaily.WindowDays}
        AND   (b.day - 1)::timestamp >= c.filled_since
        AND   (b.day - 1)::timestamp >= (now() AT TIME ZONE 'UTC') - interval '{QueryStoreIntervalPartitions.Latest.HorizonDays} days';";

    /// <summary>The DDL of the rung: the two catalog-only <c>ADD COLUMN</c>s, each holding its lock for an instant, and the days handed back
    /// to the builder in the same step as the totals' column, so they run once, on the store that gains the column. Idempotent.</summary>
    public static readonly string MigrationSql = @"
DO $$
BEGIN
    IF NOT EXISTS
    (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'collect'
        AND   table_name = 'plan_regression_daily'
        AND   column_name = 'query_hash'
    )
    THEN
        ALTER TABLE collect.plan_regression_daily ADD COLUMN query_hash text;
" + InvalidateSql + @"
    END IF;
END
$$;

ALTER TABLE collect.plan_regression_block ADD COLUMN IF NOT EXISTS query_hash text;
";
}
