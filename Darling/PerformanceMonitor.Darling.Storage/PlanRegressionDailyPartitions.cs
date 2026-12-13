/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V360 (#11220): <c>collect.plan_regression_daily</c> becomes a table partitioned by <c>day</c>, and the table that holds every row
/// today is attached to it, whole, as <c>plan_regression_daily_legacy</c> (<c>MINVALUE</c> to <c>MAXVALUE</c>). <b>No row is copied,
/// moved or scanned</b>: the rung is the catalog-only first step of the conversion the interval tables went through in V171 and V172, and
/// the later steps (the NOT VALID CHECK on the legacy table, its VALIDATE, the re-attach bounded below S, the day partitions and the
/// DEFAULT, the ANALYZE, the drop of expired days) are <see cref="QueryStoreIntervalPartitions"/>'s, which registers this table as
/// <see cref="QueryStoreIntervalPartitions.Daily"/>. The reasons the table is partitioned (a closed day's rows in their own pages, and
/// retention as a DROP) are on #11220.
///
/// <para><b>What the rung does.</b> It renames the table and both its indexes to <c>_legacy</c>, creates the empty partitioned parent
/// <c>LIKE</c> the live table (so the column order is the live attnum order the positional readers use), and attaches the legacy table.
/// The parent's indexes are made with <c>CREATE INDEX ... ON ONLY</c> and then <c>ALTER INDEX ... ATTACH PARTITION</c>, never as a plain
/// <c>CREATE INDEX</c> on the parent, which would BUILD a child on the whole heap when no valid equivalent exists. The partition
/// constraint of <c>MINVALUE</c> to <c>MAXVALUE</c> is <c>day IS NOT NULL</c>, which the column's <c>NOT NULL</c> proves, so the ATTACH
/// scans nothing. A table that is already partitioned is left alone, so a re-run does nothing. The lock timeout is
/// <see cref="PgMigrations.MigrationCommandTimeoutSeconds"/> less 20 s, as V171's. No collector writes during a rung.</para>
///
/// <para><b>An older build</b> reads and writes the partitioned parent as it did the table: its whole-day builds, ON CONFLICT upsert,
/// per-key deletes and reads run on the parent, a day with no partition lands in DEFAULT, and the newer build moves DEFAULT's rows
/// into their own partition when it creates it. Two statements fail. The older BuildSliceSql, which adds an open day's new hours,
/// ends in <c>RETURNING (t.xmax = 0)</c>, and PostgreSQL refuses a system column in the RETURNING of a partitioned table (0A000).
/// So the older build's slice of an open day rolls back and the day keeps its last watermark, the tick logs one warning per open
/// day, and the regressions read takes the rest of that day from raw rows. Whole-day builds and the closing build still work, so
/// nothing is lost. The older PgTableTuning also runs <c>ALTER TABLE collect.plan_regression_daily SET (autovacuum_...)</c> on the
/// parent: its reloptions read has no <c>relkind &lt;&gt; 'p'</c> filter, so the parent never looks converged, PostgreSQL refuses
/// storage parameters on a partitioned table, and each tuning pass logs "Composer performance-tuning statement failed". The
/// partitions keep the settings this build gave them, so nothing is lost. No Lite twin: Lite has no table of this name.</para>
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
