/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V330 (#10262): adds <c>query_hash</c> to <c>collect.plan_regression_daily</c> and <c>plan_regression_block</c> so the
/// daily read keys by (database, query_id, query_hash, replica). Query Store restarts query ids after a clear, restore
/// or same-name recreate, so one query_id can hold two statements.
/// <para><b>No rows move</b> (catalog-only columns). The rung marks in-window built days <c>rehash_due</c>
/// (<see cref="MarkRehashSql"/>). A marked day stays valid. While any built day a read takes is marked, that server's
/// daily reads leave the hash out of their grain. The builder rebuilds marked days after days with no valid build,
/// under the same cap and budget, in turns across servers, newest first. Each rebuild moves <c>late_seq</c> so readers
/// see the old build until commit, stales the blocks over the day and clears the mark.</para>
/// <para><b>Only days whose source still holds every row</b> are marked (day start less one day at or after both
/// <c>filled_since</c> and the interval retention horizon), or a rebuild would lose dropped rows. A server with no
/// coverage row has none marked. An unmarked day keeps a NULL hash, and a query with a NULL hash is compared by
/// (database, query_id, replica) alone (#11408).</para>
/// <para><b>Unique keys are unchanged.</b> When a day holds one (query_id, plan_id, plan hash) under two statement
/// hashes, or a NULL beside a hash, the build writes one row with a NULL hash, so mixed sums never carry one
/// statement's hash. The read takes it as one statement whose hash moves (#11408). Slice top-ups and blocks do the
/// same.</para>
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
