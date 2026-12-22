/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V360 (#11220): <c>collect.plan_regression_daily</c> becomes partitioned by <c>day</c>, the existing table attached whole
/// as <c>plan_regression_daily_legacy</c> (<c>MINVALUE</c> to <c>MAXVALUE</c>), no row copied or scanned. Later steps are
/// <see cref="QueryStoreIntervalPartitions"/>'s (<see cref="QueryStoreIntervalPartitions.Daily"/>).
/// <para><b>The rung.</b> Renames the table and indexes to <c>_legacy</c>, creates the parent <c>LIKE</c> the live table
/// (keeps the attnum order positional readers use) and attaches it. Parent indexes are <c>ON ONLY</c> then attached, as a
/// plain create would build a child on the whole heap. The range constraint is proven by <c>day NOT NULL</c>, so ATTACH
/// scans nothing. An already partitioned table is left alone. Lock timeout: migration command timeout less 20 s, as V171.</para>
/// <para><b>An older build</b> still reads and writes the parent. A day with no partition lands in DEFAULT, and the newer
/// build moves those rows when it creates the partition. Two things fail, losing nothing: its slice's
/// <c>RETURNING (t.xmax = 0)</c> is refused on a partitioned table (0A000), so the slice rolls back and the read takes raw
/// rows, and its PgTableTuning <c>SET (autovacuum_...)</c> on the parent is refused and logged each pass. No Lite twin.</para>
/// </summary>
public static class PlanRegressionDailyPartitions
{
    /// <summary>The ladder number of the rung.</summary>
    public const int Version = 360;

    /// <summary>The rung's text, plain DDL after the lock timeout (not dynamic SQL), so the data-moving census can read it.</summary>
    public static readonly string MigrationSql = @"
SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';
DO $rung$
BEGIN
    IF (SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('collect.plan_regression_daily')) = 'p' THEN
        RETURN;
    END IF;

    ALTER TABLE collect.plan_regression_daily RENAME TO plan_regression_daily_legacy;
    IF to_regclass('collect.ux_plan_regression_daily') IS NOT NULL THEN
        ALTER INDEX collect.ux_plan_regression_daily RENAME TO ux_plan_regression_daily_legacy;
    END IF;
    IF to_regclass('collect.ix_plan_regression_daily_server_day') IS NOT NULL THEN
        ALTER INDEX collect.ix_plan_regression_daily_server_day RENAME TO ix_plan_regression_daily_server_day_legacy;
    END IF;

    CREATE TABLE collect.plan_regression_daily (LIKE collect.plan_regression_daily_legacy INCLUDING DEFAULTS INCLUDING STORAGE)
        PARTITION BY RANGE (day);
    ALTER TABLE collect.plan_regression_daily ATTACH PARTITION collect.plan_regression_daily_legacy FOR VALUES FROM (MINVALUE) TO (MAXVALUE);

    CREATE UNIQUE INDEX ux_plan_regression_daily ON ONLY collect.plan_regression_daily
        (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) NULLS NOT DISTINCT;
    ALTER INDEX collect.ux_plan_regression_daily ATTACH PARTITION collect.ux_plan_regression_daily_legacy;

    IF to_regclass('collect.ix_plan_regression_daily_server_day_legacy') IS NOT NULL THEN
        IF (SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass('collect.ix_plan_regression_daily_server_day_legacy')) THEN
            CREATE INDEX ix_plan_regression_daily_server_day ON ONLY collect.plan_regression_daily (server_id, day);
            ALTER INDEX collect.ix_plan_regression_daily_server_day ATTACH PARTITION collect.ix_plan_regression_daily_server_day_legacy;
        ELSE
            DROP INDEX collect.ix_plan_regression_daily_server_day_legacy;
        END IF;
    END IF;
END
$rung$;";
}
