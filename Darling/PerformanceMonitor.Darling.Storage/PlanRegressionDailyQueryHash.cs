/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V330 (#10262): the statement hash (<c>query_hash</c>) on the PLAN_REGRESSION per-day totals (<c>collect.plan_regression_daily</c>) and their blocks
/// (<c>collect.plan_regression_block</c>), so the daily read keys its compare by (database, query_id, query_hash, replica) as the raw and interval reads do.
/// Query Store restarts query ids from 1 after a clear, a restore or a drop and recreate of a same-named database, so one query_id can hold two statements
/// in the window and only the hash tells them apart.
///
/// <para><b>No rows move.</b> Each table gains one nullable text column with no default, and the builder's stamps gain <c>rehash_due</c> (boolean, default
/// false), catalog-only. The rung marks the in-window built days (<see cref="MarkRehashSql"/>), one row per server and day. A marked day keeps its stamp, so
/// it stays valid and reads keep taking its totals. While any built day a read takes is marked, that server's daily reads leave the hash out of their grain
/// (<c>statement_split</c> in <c>PgFactCollector.PlanRegressionDailySql</c> and the drill-down's daily read). The builder rebuilds marked days after days with
/// no valid build (<c>PlanRegressionDaily.PlanSql</c>'s third queue), inside the same per-tick cap and budget, in turns across servers, newest day first.
/// Each rebuild moves <c>late_seq</c> at its stamp (<c>PlanRegressionDaily.MarkBuiltSql</c>), so readers see the old build until commit, the new
/// <c>built_seq</c> stales the blocks over the day, and the mark clears. Once a server's last marked day is rebuilt its reads key by statement.</para>
///
/// <para><b>Which days are marked.</b> Only days inside the read's window (<c>PlanRegressionDaily.WindowDays</c>) whose source still holds every row the
/// build reads: the day's start less one day must be at or after both the coverage claim's <c>filled_since</c> and the interval table's retention horizon
/// (<see cref="QueryStoreIntervalPartitions.Latest"/>), because a rebuild would lose rows the source has dropped. A server with no coverage row keeps all
/// its days. An unmarked day keeps a NULL <c>query_hash</c>, which the daily read takes as an unknown statement: a query whose plan key has a NULL hash is
/// compared by (database, query_id, replica) alone (#11408) until the day leaves the window.</para>
///
/// <para><b>The unique keys do not change.</b> When one day holds a (query_id, plan_id, plan hash) key under two statement hashes, or a NULL beside a hash,
/// the build writes one row with a NULL <c>query_hash</c>, never the sums of two statements under one. The read takes that NULL as one statement whose hash
/// moves (#11408). The slice that tops up a partial day and the block keep that rule.</para>
/// </summary>
public static class PlanRegressionDailyQueryHash
{
    /// <summary>
    /// The store schema version that adds the columns. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 330;

    /// <summary>
    /// Marks the in-window built days whose source is whole for a rebuild with the statement hash (<c>rehash_due</c>). Their stamps stay as they are, so each stays
    /// valid and readable as built until the builder rebuilds it. The store's own clock (UTC) bounds the window and the retention horizon.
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
