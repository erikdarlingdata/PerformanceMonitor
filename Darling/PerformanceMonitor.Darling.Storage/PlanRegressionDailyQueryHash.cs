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
/// <para><b>No rows move in the rung, and no read slows.</b> Each table gains one nullable text column with no default, and the builder's stamps
/// gain <c>rehash_due</c> (boolean, default false), which PostgreSQL records in the catalog only. The rung sets <c>rehash_due</c> on the
/// built days it hands back to the builder (<see cref="MarkRehashSql"/>), one row per server and day, so it costs the same on a store with
/// years of days as on an empty one. A marked day keeps its stamp, so it stays valid and the reads keep taking its totals as built: no read
/// re-aggregates a day live because of the rung. While any built day a read takes is marked, the daily reads of that server leave the
/// statement hash out of their grain (<c>statement_split</c> in <c>PgFactCollector.PlanRegressionDailySql</c> and in the drill-down's daily
/// read), so they answer as a build from before the rung did. The builder rebuilds the marked days after the days with no valid build
/// (<c>PlanRegressionDaily.PlanSql</c>'s third queue), inside the same per-tick cap and budget (<c>PlanRegressionDaily.MaxBuildsPerTick</c>
/// and <c>MaxTickDuration</c>), in turns across the servers, each server's newest day first. Each rebuild moves the day's <c>late_seq</c> at its stamp, inside its own transaction
/// (<c>PlanRegressionDaily.MarkBuiltSql</c>, the one statement of the build that locks the built row), so readers see the old build until it
/// commits, its new <c>built_seq</c> stales the blocks over the day, and it clears the mark. A tick cut off midway leaves the rest marked for the next. Once a server's last marked day is rebuilt, its
/// reads key by statement.</para>
///
/// <para><b>Which days go back to the builder.</b> Only the days inside the read's window (<c>PlanRegressionDaily.WindowDays</c>) whose
/// source still holds every row the day's build reads: the build reads the interval rows whose first execution is at or after the day's
/// start less one day, so that instant must be at or after both the coverage claim's <c>filled_since</c> and the interval table's retention
/// horizon (<see cref="QueryStoreIntervalPartitions.Latest"/>). A day whose source is partly gone keeps its build: built again, it would
/// lose the rows the source no longer holds. A server with no coverage row keeps all its days. A day the rung leaves is not marked and keeps a NULL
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
    /// Marks the built days of the window whose source is whole for a rebuild with the statement hash (<c>rehash_due</c>). Their stamps
    /// are left as they are, so each stays valid, and readable as built, until the builder rebuilds it. The store's own clock (UTC) bounds
    /// the window and the retention horizon.
    /// </summary>
    public static readonly string MarkRehashSql = $@"
        UPDATE collect.plan_regression_daily_built AS b
        SET rehash_due = true
        FROM collect.query_store_interval_latest_coverage AS c
        WHERE c.server_id = b.server_id
        AND   b.day >= (now() AT TIME ZONE 'UTC')::date - {PlanRegressionDaily.WindowDays}
        AND   (b.day - 1)::timestamp >= c.filled_since
        AND   (b.day - 1)::timestamp >= (now() AT TIME ZONE 'UTC') - interval '{QueryStoreIntervalPartitions.Latest.HorizonDays} days';";

    /// <summary>The DDL of the rung: the three catalog-only <c>ADD COLUMN</c>s, each holding its lock for an instant, and the days marked
    /// for the builder in the same step as the totals' column, so they are marked once, on the store that gains the column. Idempotent.</summary>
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
        ALTER TABLE collect.plan_regression_daily_built ADD COLUMN IF NOT EXISTS rehash_due boolean NOT NULL DEFAULT false;
" + MarkRehashSql + @"
    END IF;
END
$$;

ALTER TABLE collect.plan_regression_block ADD COLUMN IF NOT EXISTS query_hash text;
";
}
