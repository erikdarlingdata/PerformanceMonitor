/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

public static partial class PgMigrations
{
    /// <summary>
    /// V152 (#4503) drops the auto-created per-column GROUP BY indexes TimescaleDB builds on the materialization
    /// hypertables of six Query Store rollups (<see cref="TimescaleSupport.QueryStoreStatsHourlyView"/>, its corrected,
    /// daily, corrected-daily, interval-daily and day-grain-daily siblings), as #3597 did for
    /// <see cref="TimescaleSupport.QueryStoreStatsIntervalHourlyView"/>. The dropped ones have lifetime <c>idx_scan</c> of
    /// zero. <c>server_id</c> is kept everywhere and <c>server_name</c> on the two hourly views.
    ///
    /// <para>The index is found by view and indexed COLUMN, never by a built name. PostgreSQL truncates identifiers at
    /// 63 bytes with no hash, so a name such as <c>_materialized_hypertable_112_runtime_stats_interval_id_bucket_idx</c>
    /// (68 characters) exists on disk truncated and a string-built <c>DROP INDEX IF EXISTS</c> would silently no-op. The
    /// <c>DO</c> block reads <c>pg_index</c>/<c>pg_attribute</c> for a two-key btree whose first key is a drop-list column
    /// and second is <c>bucket</c>, and drops it by its real name via <c>::regclass</c>. It returns early on a store
    /// without <c>timescaledb_information</c>, skips a missing CAGG, and re-running finds nothing to drop.</para>
    ///
    /// <para><c>SET LOCAL lock_timeout</c> is <see cref="MigrationCommandTimeoutSeconds"/> minus 20 s. <c>DROP INDEX</c> takes
    /// <c>AccessExclusiveLock</c> on each hypertable and its chunks, and a background refresh can hold that lock for minutes,
    /// so a flat 5 s would fail the rung. The margin makes the server's retryable <c>55P03</c> fire before the client-side
    /// command timeout cancels the statement, and the next start retries the rung. This is a per-statement wait, shorter
    /// than the whole-session <see cref="MigrationLockWaitTimeoutSeconds"/>.</para>
    /// </summary>
    private static readonly string V152Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
DECLARE
    v_view text;
    v_drop_cols text[];
    v_mat_schema text;
    v_mat_table text;
    v_mat_oid regclass;
    r record;
BEGIN
    /* timescaledb_information only exists once the extension has been created, and this runs on stores
       where it never was -- reaching it unconditionally raises 42P01. Probed with to_regclass (NULL rather
       than an error when absent); no extension means there are no continuous aggregates and so no rollup
       group indexes to drop, which makes this rung a no-op there. The per-view read below goes through
       EXECUTE so the timescaledb_information reference is parsed only when it runs. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NULL THEN
        RETURN;
    END IF;

    FOR v_view, v_drop_cols IN VALUES
        ('query_store_stats_hourly',          ARRAY['database_name', 'module_name', 'query_hash']),
        ('query_store_stats_corrected_hourly', ARRAY['database_name', 'module_name', 'query_hash']),
        ('query_store_stats_daily',           ARRAY['database_name', 'module_name', 'query_hash', 'server_name']),
        ('query_store_stats_corrected_daily',  ARRAY['database_name', 'module_name', 'query_hash', 'server_name']),
        ('query_store_stats_interval_daily',   ARRAY['database_name', 'execution_type_desc', 'first_execution_time', 'module_name', 'plan_id', 'query_hash', 'query_id', 'replica_role', 'runtime_stats_interval_id', 'server_name']),
        ('query_store_stats_daygrain_daily',   ARRAY['database_name', 'module_name', 'query_hash', 'server_name'])
    LOOP
        EXECUTE 'SELECT materialization_hypertable_schema, materialization_hypertable_name
                 FROM timescaledb_information.continuous_aggregates
                 WHERE view_schema = ''collect'' AND view_name = $1'
        INTO v_mat_schema, v_mat_table
        USING v_view;

        IF v_mat_table IS NULL THEN
            CONTINUE;
        END IF;

        v_mat_oid := format('%I.%I', v_mat_schema, v_mat_table)::regclass;

        FOR r IN
            SELECT i.indexrelid::regclass AS idx
            FROM pg_index i
            JOIN pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[0]
            JOIN pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[1]
            WHERE i.indrelid = v_mat_oid
            AND   i.indnkeyatts = 2
            AND   NOT i.indisunique
            AND   a1.attname = ANY (v_drop_cols)
            AND   a2.attname = 'bucket'
        LOOP
            EXECUTE format('DROP INDEX IF EXISTS %s', r.idx);
        END LOOP;
    END LOOP;
END $$;";

    /// <summary>
    /// V153 (#4608, split #4615) adds a plain btree on <c>first_execution_time</c> for
    /// <see cref="PerformanceMonitor.Darling.Storage.QueryStoreIntervalLatest"/>'s <c>query_store_interval_latest</c> (V143),
    /// the column the retention sweep's <see cref="PerformanceMonitor.Darling.Service.DarlingRetention.TimeSlicedDeleteSql"/>
    /// filters on and the read gate's per-server floor (<c>PlainTableFloorSql</c>) reads. V154 is the twin for
    /// <c>query_store_interval_wide</c> (V145), a separate rung so each build gets its own
    /// <see cref="MigrationCommandTimeoutSeconds"/> window. The measurements are on #4608 and #4615.
    ///
    /// <para>Plain index, not <c>CONCURRENTLY</c>: <c>MigrateAsync</c> wraps each rung in one transaction and
    /// PostgreSQL rejects <c>CREATE INDEX CONCURRENTLY</c> there (25001). The build blocks writers but not readers.</para>
    ///
    /// <para>Not <see cref="UnorderedRowCappedDeleteSql"/>: that exists for the tables whose V149 dropped their
    /// <c>last_seen</c> btree. Here the read gate needs the index anyway, and without it the capped delete still walks the
    /// unique index.</para>
    ///
    /// <para><c>max_parallel_maintenance_workers = 2</c> (#4615) cut the build about 2.3x on 20 M rows. It is a plain GUC,
    /// harmless on a bring-your-own store. <c>SET LOCAL</c> holds because the rung's whole SQL is one command in one
    /// transaction (<see cref="MigrateLockedAsync"/>).</para>
    /// </summary>
    private static readonly string V153Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
SET LOCAL max_parallel_maintenance_workers = 2;
CREATE INDEX IF NOT EXISTS idx_query_store_interval_latest_first_exec
ON collect.query_store_interval_latest (first_execution_time);";

    /// <summary>
    /// V154 (#4608, #4615) is <c>query_store_interval_wide</c>'s (V145) twin of V153's index, in its own rung. V153Sql's
    /// doc holds the reasoning.
    /// </summary>
    private static readonly string V154Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
SET LOCAL max_parallel_maintenance_workers = 2;
CREATE INDEX IF NOT EXISTS idx_query_store_interval_wide_first_exec
ON collect.query_store_interval_wide (first_execution_time);";

    /// <summary>
    /// V171 (#5571) makes <c>collect.query_store_interval_wide</c> a table partitioned by day on <c>first_execution_time</c>
    /// and attaches the existing table whole, as <c>query_store_interval_wide_legacy</c>. No row is copied, moved or scanned.
    /// V172 does the same for <c>query_store_interval_latest</c> (<see cref="BuildQueryStoreIntervalPartitionRungSql"/>).
    ///
    /// <para>Catalog-only: rename the table and its indexes, create an empty partitioned parent, and attach the renamed table
    /// with bounds <c>(MINVALUE) TO (MAXVALUE)</c>. That constraint is only <c>first_execution_time IS NOT NULL</c>, which the
    /// column's <c>NOT NULL</c> already proves, so <c>ATTACH PARTITION</c> skips its validation scan (the live test checks
    /// PostgreSQL's DEBUG1 "is implied by existing constraints" line and <c>seq_scan</c>). Parent indexes are made with
    /// <c>CREATE INDEX ... ON ONLY</c> then <c>ALTER INDEX ... ATTACH PARTITION</c>, never a plain <c>CREATE INDEX</c> on the
    /// parent: that BUILDS a child when no valid equivalent exists, which on a large table would blow the startup timeout,
    /// while <c>ATTACH</c> fails at once. An INVALID leftover (the #5507 shape) is dropped here and the background step rebuilds
    /// it.</para>
    ///
    /// <para>The rename takes ACCESS EXCLUSIVE, so a long reader delays it. <c>lock_timeout</c> is
    /// <see cref="MigrationCommandTimeoutSeconds"/> less 20 s (V153's precedent), so the rung fails with a lock error and the
    /// next start retries. No collector writes during a rung.</para>
    ///
    /// <para>A relkind <c>p</c> table is skipped, so a re-run is a no-op. The parent is built <c>LIKE</c> the live table to keep
    /// the attnum order the positional writers use (V155). No <c>WITH</c> clause because PostgreSQL refuses storage parameters
    /// on a partitioned table, and the legacy table keeps fillfactor 50. No GRANT: default privileges cover the new parent
    /// (DarlingManagedRoles section 4), which a live test reads as the viewer. Names are fixed (<c>X_legacy</c>, each index
    /// name plus <c>_legacy</c>). The daily partitions, default partition and NOT VALID CHECK are made by the background step.
    /// No Lite twin.</para>
    /// </summary>
    private static readonly string V171Sql = BuildQueryStoreIntervalPartitionRungSql(wide: true);

    /// <summary>
    /// V172 (#5571) is V171's rung for <c>collect.query_store_interval_latest</c>, in its own migration for its own
    /// <see cref="MigrationCommandTimeoutSeconds"/> window (<see cref="V171Sql"/>). The rung drops the legacy table's
    /// <c>trg_plan_regression_daily_late</c> copy (V168) and recreates it on the parent, which clones it onto the legacy table.
    /// </summary>
    private static readonly string V172Sql = BuildQueryStoreIntervalPartitionRungSql(wide: false);

    /// <summary>
    /// V173 (#5582) adds the exact stamp-grain rollup of <c>collect.query_store_interval_wide</c>:
    /// <c>collect.query_store_compose_stamp</c>, its per-(server, hour) validity table <c>_built</c>, the fleet-level
    /// <c>_hours</c> table, and two row triggers (INSERT, UPDATE) on the partitioned parent that mark a (server, hour) stale
    /// when a row lands in or leaves an hour the builder may have done. See <see cref="QueryStoreComposeStamp"/>, which the rung
    /// embeds. Catalog-only: tables are created empty and <c>CREATE TRIGGER</c> on a partitioned table clones onto each leaf
    /// without scanning. The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s (as V171) because the trigger
    /// needs SHARE ROW EXCLUSIVE on the parent and each leaf. The hourly tick fills the rollup. No GRANT, no Lite twin.
    /// </summary>
    private static readonly string V173Sql = "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.CreateSql;

    /* V258 (#7988): the Viewer-managed web access groups. The rung puts a trigger on config.server_tags and marks it ENABLE ALWAYS, which take
       strong locks on a table the Viewer edits, so it opens with the ladder's lock_timeout, V173's shape: a held lock fails the rung cleanly
       and the retry loop reports who holds it. */
    private static readonly string V261Sql = "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + WebAccessGroupSchema.CreateSql;

    /// <summary>
    /// V174 (#5655) adds <c>config.service_version</c>: one row per service host with the version it reported at start, its
    /// process start time and the write time, so Manage Servers can show the service's version once. It is a separate table
    /// keyed by service host, like <c>config.password_key_service</c>, because <c>config.config_service</c>'s self-bump trigger
    /// would make every service reload on each start. See <see cref="ServiceVersionTable"/>. Created empty, no GRANT, no Lite twin.
    /// </summary>
    private static readonly string V174Sql = ServiceVersionTable.CreateSql;

    /// <summary>
    /// V175 (#5631) adds <c>collect.plan_regression_daily.rowcount_sum</c>, the day's sum of <c>avg_rowcount * execution_count</c>,
    /// so PLAN_REGRESSION can tell a plan whose cost followed a bigger output from a real regression on the daily path. NULL when
    /// any interval of the day had no <c>avg_rowcount</c>, so a missing count never reads as a small one. The same step bumps
    /// <c>late_seq</c> on every built day so reads fall back to the interval table until the hourly builder refills the column.
    /// Both happen only when the column is added, so a second run changes nothing.
    ///
    /// <para>The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s (as V173) because the new column needs
    /// ACCESS EXCLUSIVE. The migration also adds <c>collect.query_store_interval_latest.avg_rowcount</c> (<c>bigint</c>, as
    /// <c>query_store_stats.avg_rowcount</c>) for the rows-per-call reads. It is not backfilled, so older interval rows read NULL
    /// and the output-size rule skips them. On a day-partitioned store the partitions inherit the column from the parent. No
    /// GRANT (blanket SELECT covers a column), no Lite twin.</para>
    /// </summary>
    private static readonly string V175Sql = "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
BEGIN
    IF NOT EXISTS
    (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'collect'
        AND   table_name = 'plan_regression_daily'
        AND   column_name = 'rowcount_sum'
    )
    THEN
        ALTER TABLE collect.plan_regression_daily ADD COLUMN rowcount_sum numeric;
        UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS
    (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'collect'
        AND   table_name = 'query_store_interval_latest'
        AND   column_name = 'avg_rowcount'
    )
    THEN
        ALTER TABLE collect.query_store_interval_latest ADD COLUMN avg_rowcount bigint;
    END IF;
END
$$;";

    /// <summary>
    /// V180 (#5654) adds the tables for alerts another service raises through Darling's channels, routes and mute rules:
    /// <c>config.external_alert_source</c> (maps a login role to a source name), <c>config.external_alert_pending</c> (the queue
    /// the provisioned function appends to and the service drains) and <c>config.external_alert_state</c> (which keys are firing),
    /// plus the nullable <c>config.config_mute_rules.external_source</c> (NULL names no source). See
    /// <see cref="ExternalAlertTables"/>. No GRANT: the <c>config</c> blanket SELECT covers the tables, and owner-only writes and
    /// each source role's one EXECUTE are provisioning's. No Lite twin.
    /// </summary>
    private static readonly string V180Sql = ExternalAlertTables.CreateSql;

    /// <summary>
    /// V184 (#5632 Phase A) adds the tables for Level 1 investigations an alert hands to the operator's own agent, and the agent
    /// columns on <c>config.config_notification_routes</c> (nullable or constant default, so stored routes keep their effect and a
    /// NULL agent level names no agent). See <see cref="InvestigationTables"/>. No GRANT: the <c>config</c> blanket SELECT covers the
    /// tables and the narrow writes are provisioning's (<c>DarlingManagedRoles</c>, <c>Darling/tools/provision-roles.sql</c>). No
    /// Lite twin yet.
    /// </summary>
    private static readonly string V184Sql = InvestigationTables.CreateSql;

    /// <summary>
    /// V185 (#5812) builds the open days of <c>collect.plan_regression_daily</c> as partial days.
    /// <c>collect.plan_regression_daily_built</c> gains <c>built_through</c>, the exclusive <c>first_execution_time</c> a partial
    /// build covered: a day's totals are its rows (by <c>last_execution_time</c>) whose first execution is below it. A partial build
    /// is valid while <c>partial_seq = late_seq</c> and leaves <c>built_seq</c> NULL, and a whole build stamps <c>built_seq</c> and
    /// clears both. Code that reads a day as built only while <c>built_seq = late_seq</c> reads a partial day live, and a whole
    /// build still reads as whole whatever <c>built_through</c> holds, so no built day is invalidated. The watermark is on
    /// <c>first_execution_time</c> because it never moves when an interval row updates (<c>last_execution_time</c> does) and the
    /// interval table is partitioned and indexed on it, so the live half touches only rows after the watermark.
    ///
    /// <para>The trigger marks the open days: its upper bound is two hours before the current hour
    /// (<see cref="PlanRegressionDaily.LateTriggerLagHours"/>), so a row whose first execution is below it moves <c>late_seq</c>
    /// and invalidates a whole or partial build (#5631). The builder's watermark is three hours before the current hour by the
    /// store's clock, one hour under the trigger's, so a write whose transaction began up to an hour before a build still marks
    /// its day. Steady collection stays quiet because running and just-ended intervals start at or after the bound. That depends
    /// on the clocks agreeing (<c>first_execution_time</c> is the monitored server's, <c>now()</c> the store's): the bound sits an
    /// hour below a just-ended 60-minute interval's start, so a store clock up to an hour ahead stays quiet. A bigger skew, or
    /// intervals over an hour, fires it on every apply and the open days read live: slower, never a wrong number.</para>
    /// </summary>
    private static readonly string V185Sql = $@"
ALTER TABLE collect.plan_regression_daily_built
    ADD COLUMN IF NOT EXISTS built_through timestamp,
    ADD COLUMN IF NOT EXISTS partial_seq bigint;

DROP TRIGGER IF EXISTS trg_plan_regression_daily_late ON collect.query_store_interval_latest;
CREATE TRIGGER trg_plan_regression_daily_late
    AFTER INSERT OR UPDATE ON collect.query_store_interval_latest
    FOR EACH ROW
    WHEN (NEW.first_execution_time < date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '{PlanRegressionDaily.LateTriggerLagHours} hour'
          AND NEW.first_execution_time >= date_trunc('day', now() AT TIME ZONE 'UTC') - interval '17 days')
    EXECUTE FUNCTION collect.plan_regression_daily_mark_late();";

    /// <summary>
    /// V192 (#5977, wave 1 of #5971) is the store for query tags: the tag set (<c>config.query_tags</c>), hand assignments by
    /// <c>query_hash</c> or object, rules, the per-pass sightings of query keys and caller fields (<c>collect.query_tag_sightings</c>),
    /// the materialised tag map the reads join (one tag per key) and the one-row version state. It is the only migration of #5971.
    ///
    /// <para>Deleting a tag cascades to its assignments, rules and map rows, while deleting a rule leaves its map rows until the next
    /// rebuild. A statement-level trigger bumps <c>config.query_tag_state.rules_version</c> on a write to tags, assignments or rules.
    /// Its function is <c>SECURITY DEFINER</c> with a pinned search_path, unlike V117's invoker-rights beacon, because the mcp role writes
    /// the three tables and the viewer role deletes server-scoped rows on server removal, and neither holds anything on the state row.</para>
    ///
    /// <para>Grants are provisioning's (<c>DarlingManagedRoles</c>, <c>Darling/tools/provision-roles.sql</c>). The service writes
    /// sightings, the map and the state row as owner. All tables are created empty. Lite twin: the DuckDB tables come in #5989.</para>
    /// </summary>
    private static readonly string V192Sql = QueryTagSchema.CreateSql;

    /// <summary>
    /// V219 (#6750 part 3): <c>collect.query_store_self_keys</c> and its one-row <c>query_store_self_keys_state</c> backfill record
    /// (<see cref="QueryStoreSelfKeys"/>), plus two row triggers on <c>collect.query_store_text</c> that key every writer's text
    /// (<see cref="QueryStoreSelfKeys.TriggerSql"/>). The keys of earlier text are backfilled after start: one scan of the TOAST-heavy
    /// table could pass the migration silence limit. The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as
    /// V173's, because <c>CREATE TRIGGER</c> takes a SHARE ROW EXCLUSIVE lock an older instance may be contending. No GRANT, as V168
    /// notes. <b>No Lite twin:</b> Lite keeps the text inline.
    /// </summary>
    private static readonly string V219Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreSelfKeys.CreateSql + "\n" + QueryStoreSelfKeys.MarkerOnlyTriggerSql;

    /// <summary>
    /// V220 (#6798): <c>idx_job_history_job_success</c> on <c>collect.job_history (server_id, job_id, run_datetime DESC) INCLUDE
    /// (run_duration_seconds, collection_time) WHERE step_id = 0 AND run_status = 1</c>, for the per-job statistics in
    /// <see cref="DarlingJobHistoryReader.BuildJobHistorySql"/>. Through V150's <c>idx_job_history_server_run</c> the read fetches the
    /// server's whole range from scattered heap pages and drops step rows and other jobs. This partial index seeks the listed jobs
    /// without the heap. A compressed chunk keeps no rows in it, so the read takes those chunks through the compressed batches'
    /// <c>server_id</c> segment-by index.
    ///
    /// Plain <c>CREATE INDEX IF NOT EXISTS</c>: <c>MigrateAsync</c> runs the rung in one transaction, where
    /// <c>timescaledb.transaction_per_chunk</c> cannot run. The build holds a SHARE lock that blocks collector inserts, so the lock
    /// timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as V173's.
    /// </summary>
    private static readonly string V220Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
CREATE INDEX IF NOT EXISTS idx_job_history_job_success
    ON collect.job_history (server_id, job_id, run_datetime DESC)
    INCLUDE (run_duration_seconds, collection_time)
    WHERE step_id = 0 AND run_status = 1;";

    /// <summary>
    /// V302 (#8570): <c>idx_job_history_job_failed</c> on <c>collect.job_history (server_id, run_datetime DESC, instance_id DESC)</c>
    /// <c>WHERE step_id = 0 AND run_status = 0</c>, the failed-outcome twin of V220's index, for the Daily Health Report's 48 hour
    /// failed-jobs read. Failures are rare, so it has no INCLUDE columns. Plain <c>CREATE INDEX</c> and the lock timeout are V220's.
    /// </summary>
    private static readonly string V302Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
CREATE INDEX IF NOT EXISTS idx_job_history_job_failed
    ON collect.job_history (server_id, run_datetime DESC, instance_id DESC)
    WHERE step_id = 0 AND run_status = 0;";

    /// <summary>
    /// V221 (#6800): <c>collect.query_store_hash_hourly</c>, the narrow hourly source of the fleet tag roll-up, and
    /// <c>hash_built_seq</c> on <c>collect.query_store_compose_stamp_built</c>. The text and reasoning are on
    /// <see cref="QueryStoreComposeStamp.HashHourlyCreateSql"/>. The same text creates the day table <c>query_store_hash_daily</c>,
    /// built by <see cref="QueryStoreHashDaily"/>. The hourly tick backfills: every hour whose <c>hash_built_seq</c> (NULL) differs from
    /// <c>late_seq</c> is rebuilt. The rung scans nothing. The new column needs an ACCESS EXCLUSIVE lock on a ledger the wide table's
    /// late-row triggers row-lock, so the lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as V173's.
    /// </summary>
    private static readonly string V221Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.HashHourlyCreateSql;

    /// <summary>
    /// V239 (#7146, part 3 of #5506): <c>collect.query_store_compose_fleet</c>, the fleet rollup of the Query Store compose stamp, and
    /// <c>fleet_built_seq</c> on <c>collect.query_store_compose_stamp_built</c>. The text and reasoning are on
    /// <see cref="QueryStoreComposeStamp.FleetCreateSql"/>. The hourly tick backfills every hour whose <c>fleet_built_seq</c> (NULL)
    /// differs from <c>late_seq</c>. The rung scans nothing. The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less
    /// 20 s, as V221's, because the ALTER takes ACCESS EXCLUSIVE on a ledger that late-row triggers row-lock. <b>No Lite twin:</b> Lite
    /// has no compose stamp.
    /// </summary>
    private static readonly string V239Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.FleetCreateSql;

    /// <summary>
    /// V240 (#7169): six nullable <c>numeric</c> <c>_wsum</c> columns on <c>collect.query_store_top_daily</c>, one per averaged column
    /// V161 summarizes, each <c>sum(avg_x * execution_count)</c>, so the long-window <c>get_query_store_top</c> weights Query Store
    /// intervals by executions. V161's unweighted <c>_sum</c> and <c>_n</c> are still written but no reader uses them.
    ///
    /// A day built before the rung has NULL sums. The reader treats it as not built (<see cref="QueryStoreTopDaily.DayIsWeightedSql"/>),
    /// reads it from the wide table, and the tick rebuilds it, <see cref="QueryStoreTopDaily.MaxBuildsPerTick"/> a tick, newest first.
    /// The same test covers rollback and an older instance writing the same store. The ALTER needs an ACCESS EXCLUSIVE lock the
    /// builder's transaction also holds, so the lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as V239's.
    /// </summary>
    private static readonly string V240Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + @"
ALTER TABLE collect.query_store_top_daily
    ADD COLUMN IF NOT EXISTS avg_duration_us_wsum numeric,
    ADD COLUMN IF NOT EXISTS avg_cpu_time_us_wsum numeric,
    ADD COLUMN IF NOT EXISTS avg_logical_io_reads_wsum numeric,
    ADD COLUMN IF NOT EXISTS avg_logical_io_writes_wsum numeric,
    ADD COLUMN IF NOT EXISTS avg_physical_io_reads_wsum numeric,
    ADD COLUMN IF NOT EXISTS avg_rowcount_wsum numeric;";

    /// <summary>
    /// V246 (#7609): <c>(query_hash, bucket DESC)</c> on <c>query_store_stats_corrected_hourly</c>'s materialization, for
    /// <c>get_query_fleet_summary</c>'s hash-only filter (<see cref="TimescaleSupport.CreateQueryStoreCorrectedHourlyHashIndexSql"/>).
    /// Non-concurrent because the rung runs in one transaction. A no-op without TimescaleDB or the view.
    /// </summary>
    private static readonly string V246Sql = TimescaleSupport.CreateQueryStoreCorrectedHourlyHashIndexSql;

    /// <summary>
    /// V248 (#7730): the key trigger of <c>collect.query_store_text</c> also keys the statements that builds before #7463 sent with no
    /// marker (<see cref="SqlServerOwnStatement"/>). The state row is deleted (<see cref="QueryStoreSelfKeys.ReopenBackfillSql"/>) so
    /// <c>RunDelayedAsync</c> backfills the earlier rows after start, and reads use the text probe until it has. No full-table scan
    /// here. Recreating the triggers takes a SHARE ROW EXCLUSIVE lock, so the lock timeout is V219's. No Lite twin: Lite has no key table.
    /// </summary>
    private static readonly string V248Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreSelfKeys.TriggerSql + "\n" + QueryStoreSelfKeys.ReopenBackfillSql;

    /// <summary>
    /// V251 (#7762): the compose rollup's row trigger marks a row late from the next hour on, one hour sooner than V173's, so the
    /// builder reads an hour at 90 minutes instead of three hours. Replaces the trigger function and recreates both triggers
    /// (<see cref="QueryStoreComposeStamp.LateMarkOffsetZeroSql"/>), catalog-only, with V173's lock timeout. <b>No Lite twin.</b> An
    /// older build marks and builds under the old rule, the safe side.
    /// </summary>
    private static readonly string V251Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.LateMarkOffsetZeroSql;

    /// <summary>
    /// V255 (#8106): <c>collect.wait_stats_cadence_baseline</c>, the cadence wait baseline supply. When <c>wait_stats</c> is already a
    /// hypertable it is the continuous aggregate <c>WITH NO DATA</c> (catalog-only, transaction-safe), and the ensure sweep on the same
    /// start gives it its policies and backfills it. Otherwise (no TimescaleDB, or a fresh store whose table converts after the
    /// ladder) it is the plain view over <c>collect.wait_stats</c>, which the sweep replaces once the table is a hypertable.
    /// <c>wait_stats_interval_baseline</c> is untouched and retires through <c>TimescaleSupport.SupersededBaselineRelations</c> once
    /// the successor covers it. <b>No Lite twin:</b> Lite has no rollup tier.
    /// </summary>
    private static readonly string V255Sql = @"
DO $$
DECLARE
    v_hypertable boolean := false;
BEGIN
    /* timescaledb_information only exists once the extension has been created; to_regclass probes it without raising, and
       the hypertable read goes through EXECUTE so the reference is parsed only when it runs. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''wait_stats'')'
        INTO v_hypertable;
    END IF;

    /* The continuous aggregate where wait_stats is a hypertable; everywhere else the plain view over the same body, which the
       ensure sweep drops for the aggregate once the table is a hypertable, as it does on a store that gained the extension. The
       relation exists from this rung on, whatever shape the store is in, so the viewer's probe reads the rung. */
    IF v_hypertable THEN
        EXECUTE '" + TimescaleSupport.CreateWaitStatsCadenceBaselineSql.Replace("'", "''") + @"';
    ELSE
        EXECUTE '" + TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.WaitStatsCadenceBaselineView, TimescaleSupport.CreateWaitStatsCadenceBaselineSql).Replace("'", "''") + @"';
    END IF;
END $$;";

    /// <summary>
    /// V259 (#8549): <c>collect.wait_stats_daily</c>, the Daily Summary's closed-day source: per server, UTC day and wait type, the
    /// summed positive <c>delta_wait_time_ms</c> (its <c>wait_per_spelling</c> grain). Created as V255's: the continuous aggregate on a
    /// hypertable store (<c>WITH NO DATA</c>), else the plain view (<c>date_trunc('day')</c> for <c>time_bucket</c>) that the sweep
    /// replaces. The start-up backfill fills closed days, not this rung, because it reads every server's rows. An older build reads raw
    /// <c>wait_stats</c>. <b>No Lite twin:</b> Lite has no rollup tier.
    /// </summary>
    /* Declared before the Scripts array on purpose: a static readonly is null until its initializer runs, and the array reads it. */
    private static readonly string V259Sql = @"
DO $$
DECLARE
    v_hypertable boolean := false;
BEGIN
    /* timescaledb_information only exists once the extension has been created; to_regclass probes it without raising, and
       the hypertable read goes through EXECUTE so the reference is parsed only when it runs. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''wait_stats'')'
        INTO v_hypertable;
    END IF;

    /* The relation exists from this rung on, whatever shape the store is in, so the viewer's probe reads the rung. A store that
       already holds the relation (a rerun) keeps it: the aggregate's own IF NOT EXISTS, and CREATE OR REPLACE VIEW only on a name
       that is not already a relation of another kind. */
    IF v_hypertable THEN
        EXECUTE '" + TimescaleSupport.CreateWaitStatsDailySql.Replace("'", "''") + @"';
    ELSIF to_regclass('collect.wait_stats_daily') IS NULL THEN
        EXECUTE '" + TimescaleSupport.CreateWaitStatsDailyFallbackViewSql.Replace("'", "''") + @"';
    END IF;
END $$;";

    /// <summary>
    /// V273 (#8824): <c>collect.wait_stats_hourly</c>, V259's shape at hour grain, so the Daily Summary reads an open day's hours without
    /// summing raw <c>wait_stats</c>. Created as V255's. The refresh policy's first run fills it, so there is no backfill step. An
    /// older build reads raw <c>wait_stats</c>.
    /// </summary>
    private static readonly string V273Sql = @"
DO $$
DECLARE
    v_hypertable boolean := false;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''wait_stats'')'
        INTO v_hypertable;
    END IF;

    IF v_hypertable THEN
        EXECUTE '" + TimescaleSupport.CreateWaitStatsHourlySql.Replace("'", "''") + @"';
    ELSIF to_regclass('collect.wait_stats_hourly') IS NULL THEN
        EXECUTE '" + TimescaleSupport.CreateWaitStatsHourlyFallbackViewSql.Replace("'", "''") + @"';
    END IF;
END $$;";

    /// <summary>
    /// V263 (#8549): <c>collect.job_history_oldest_daily</c>, the smallest <c>run_datetime</c> per server and UTC collection day, so the
    /// Job History picker's "Data starts" note reads one small row per server per day instead of sorting every compressed chunk.
    /// V259's shape, created as V255's. The start-up backfill fills closed days, not this rung, because it reads every row of the table.
    /// An older build reads raw <c>job_history</c>. <b>No Lite twin:</b> Lite reads its oldest run from a columnar table.
    /// </summary>
    /* Declared before the Scripts array on purpose: a static readonly is null until its initializer runs, and the array reads it. */
    private static readonly string V263Sql = @"
DO $$
DECLARE
    v_hypertable boolean := false;
BEGIN
    /* timescaledb_information only exists once the extension has been created; to_regclass probes it without raising, and
       the hypertable read goes through EXECUTE so the reference is parsed only when it runs. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''job_history'')'
        INTO v_hypertable;
    END IF;

    /* The relation exists from this rung on, whatever shape the store is in, so the viewer's probe reads the rung. A store that
       already holds the relation (a rerun) keeps it. */
    IF v_hypertable THEN
        EXECUTE '" + TimescaleSupport.CreateJobHistoryOldestDailySql.Replace("'", "''") + @"';
    ELSIF to_regclass('collect.job_history_oldest_daily') IS NULL THEN
        EXECUTE '" + TimescaleSupport.CreateJobHistoryOldestDailyFallbackViewSql.Replace("'", "''") + @"';
    END IF;
END $$;";

    /// <summary>
    /// The text of V171 and V172 (#5571). Plain literal DDL after token substitution, not dynamic SQL, so the data-moving
    /// census can read the shipped text. Every statement is catalog-only; see <see cref="V171Sql"/>.
    /// </summary>
    private static string BuildQueryStoreIntervalPartitionRungSql(bool wide)
    {
        var table = wide ? "query_store_interval_wide" : "query_store_interval_latest";
        var uniqueColumns = wide
            ? "server_id, database_name, runtime_stats_interval_id, plan_id, query_id, replica_role, first_execution_time, execution_type_desc"
            : "server_id, database_name, runtime_stats_interval_id, plan_id, query_id, replica_role, first_execution_time";

        const string optionalIndex = @"

    IF to_regclass('collect.__NAME___legacy') IS NOT NULL THEN
        IF (SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass('collect.__NAME___legacy')) THEN
            CREATE INDEX __NAME__ ON ONLY collect.__TABLE__ __DEFINITION__;
            ALTER INDEX collect.__NAME__ ATTACH PARTITION collect.__NAME___legacy;
        ELSE
            DROP INDEX collect.__NAME___legacy;
        END IF;
    END IF;";

        var sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
DO $rung$
BEGIN
    IF (SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('collect.__TABLE__')) = 'p' THEN
        RETURN;
    END IF;

    ALTER TABLE collect.__TABLE__ RENAME TO __TABLE___legacy;
    IF to_regclass('collect.ux___TABLE__') IS NOT NULL THEN
        ALTER INDEX collect.ux___TABLE__ RENAME TO ux___TABLE___legacy;
    END IF;
    IF to_regclass('collect.idx___TABLE___first_exec') IS NOT NULL THEN
        ALTER INDEX collect.idx___TABLE___first_exec RENAME TO idx___TABLE___first_exec_legacy;
    END IF;
    IF to_regclass('collect.ix___TABLE___server_first_exec') IS NOT NULL THEN
        ALTER INDEX collect.ix___TABLE___server_first_exec RENAME TO ix___TABLE___server_first_exec_legacy;
    END IF;" + (wide ? @"
    IF to_regclass('collect.ix___TABLE___collection_time_brin') IS NOT NULL THEN
        ALTER INDEX collect.ix___TABLE___collection_time_brin RENAME TO ix___TABLE___collection_time_brin_legacy;
    END IF;" : @"
    DROP TRIGGER IF EXISTS trg_plan_regression_daily_late ON collect.__TABLE___legacy;") + @"

    CREATE TABLE collect.__TABLE__ (LIKE collect.__TABLE___legacy INCLUDING DEFAULTS INCLUDING STORAGE)
        PARTITION BY RANGE (first_execution_time);
    ALTER TABLE collect.__TABLE__ ATTACH PARTITION collect.__TABLE___legacy FOR VALUES FROM (MINVALUE) TO (MAXVALUE);

    CREATE UNIQUE INDEX ux___TABLE__ ON ONLY collect.__TABLE__ (__UNIQUECOLUMNS__) NULLS NOT DISTINCT;
    ALTER INDEX collect.ux___TABLE__ ATTACH PARTITION collect.ux___TABLE___legacy;
    CREATE INDEX idx___TABLE___first_exec ON ONLY collect.__TABLE__ (first_execution_time);
    ALTER INDEX collect.idx___TABLE___first_exec ATTACH PARTITION collect.idx___TABLE___first_exec_legacy;"
            + optionalIndex.Replace("__NAME__", "ix___TABLE___server_first_exec", StringComparison.Ordinal)
                .Replace("__DEFINITION__", "(server_id, first_execution_time)", StringComparison.Ordinal)
            + (wide
                ? optionalIndex.Replace("__NAME__", "ix___TABLE___collection_time_brin", StringComparison.Ordinal)
                    .Replace("__DEFINITION__", "USING brin (collection_time) WITH (autosummarize = off)", StringComparison.Ordinal)
                : @"

    CREATE TRIGGER trg_plan_regression_daily_late
        AFTER INSERT OR UPDATE ON collect.__TABLE__
        FOR EACH ROW
        WHEN (NEW.first_execution_time < date_trunc('day', now() AT TIME ZONE 'UTC') - interval '1 day'
              AND NEW.first_execution_time >= date_trunc('day', now() AT TIME ZONE 'UTC') - interval '17 days')
        EXECUTE FUNCTION collect.plan_regression_daily_mark_late();") + @"
END
$rung$;";

        return sql
            .Replace("__UNIQUECOLUMNS__", uniqueColumns, StringComparison.Ordinal)
            .Replace("__TABLE__", table, StringComparison.Ordinal);
    }

    /// <summary>
    /// V277 (#8967): <c>collect.attention_events</c> becomes a TimescaleDB hypertable by SWAP, not <c>migrate_data</c>, whose rewrite
    /// holds ACCESS EXCLUSIVE past <see cref="MigrationCommandTimeoutSeconds"/> on a big store and would fail this startup-critical
    /// rung on every start. The rung only renames (catalog-only): the populated table and index become
    /// <c>attention_events_legacy</c> and <c>idx_attention_events_time_legacy</c>, and an EMPTY table with the same columns and index
    /// replaces them, which <c>TimescaleSupport.ConvertToHypertablesAsync</c> then converts. Nothing copies the legacy rows here.
    /// <see cref="AttentionSwapSql"/> holds the text and that step runs it too, so a store that gains the extension later swaps the
    /// same way.
    ///
    /// The rename runs only when the extension exists, the table is plain, no <c>_legacy</c> table exists and the table holds a row,
    /// so every other case and a re-run do nothing. The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, V171's.
    ///
    /// <c>collect.attention_events_legacy_copy</c> is the progress row of the copy that moves the legacy rows. It is the probe's
    /// sentinel (created last, empty on every store), nothing here writes it, and it is never dropped, because the probe reads it and
    /// a finished store must still read as this rung. The copy deletes its row.
    ///
    /// No GRANT: the managed-roles sweep re-asserts the default privileges at every start. An older build ignores the legacy table,
    /// so until the copy ends its readers show only the rows written since the swap.
    /// </summary>
    private static readonly string V277Sql = AttentionSwapSql((MigrationCommandTimeoutSeconds - 20) + "s") + @"

CREATE TABLE IF NOT EXISTS collect.attention_events_legacy_copy (
    next_page bigint NOT NULL,
    last_page bigint NOT NULL,
    cutoff timestamp NOT NULL
);";

    /// <summary>
    /// The swap of <c>collect.attention_events</c> to a table a hypertable can replace (#8967), shared by V277 and
    /// <c>TimescaleSupport.ConvertToHypertablesAsync</c>. It runs in a transaction because the lock timeout is <c>SET LOCAL</c>. See
    /// <see cref="V277Sql"/> for when it does nothing. The hypertable check goes through <c>EXECUTE</c> so
    /// <c>timescaledb_information</c> is parsed only on a store that has it.
    /// </summary>
    internal static string AttentionSwapSql(string lockTimeout) => "SET LOCAL lock_timeout = '" + lockTimeout + @"';
DO $swap$
DECLARE
    v_hypertable boolean := false;
BEGIN
    IF to_regclass('timescaledb_information.hypertables') IS NULL
       OR to_regclass('collect.attention_events') IS NULL
       OR to_regclass('collect.attention_events_legacy') IS NOT NULL THEN
        RETURN;
    END IF;

    IF (SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('collect.attention_events')) <> 'r' THEN
        RETURN;
    END IF;

    EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''attention_events'')'
    INTO v_hypertable;
    IF v_hypertable THEN
        RETURN;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM collect.attention_events LIMIT 1) THEN
        RETURN;
    END IF;

    ALTER TABLE collect.attention_events RENAME TO attention_events_legacy;
    IF to_regclass('collect.idx_attention_events_time') IS NOT NULL THEN
        ALTER INDEX collect.idx_attention_events_time RENAME TO idx_attention_events_time_legacy;
    END IF;

    CREATE TABLE collect.attention_events (LIKE collect.attention_events_legacy INCLUDING DEFAULTS INCLUDING STORAGE);
    CREATE INDEX idx_attention_events_time ON collect.attention_events(server_id, collection_time);
END
$swap$;";

    /// <summary>
    /// V279 (#8570): <c>collect.query_store_stats_corrected_hourly</c> compresses ordered by <c>query_hash, bucket DESC</c>, the order
    /// <see cref="TimescaleSupport.EnableAggregateCompressionSql(string)"/> gives a fresh store, so the Query Store fleet summary and
    /// top list read one query's hours from one batch through the <c>query_hash</c> min/max metadata.
    ///
    /// <c>collect.aggregate_compression_order_history</c> records each change with its outcome and is the rung's sentinel (plain
    /// table, never purged, naive UTC). The ALTER runs only when TimescaleDB is installed and the aggregate already compresses, and
    /// only chunks compressed afterwards take the new order. A release before TimescaleDB 2.14 refuses it while compressed chunks
    /// exist: the rung records <c>skipped</c> with the message and the aggregate keeps <c>bucket DESC</c>, with correct reads.
    /// <c>lock_not_available</c> is re-raised so the runner's lock retry handles a busy materialization.
    ///
    /// Declared above <see cref="Scripts"/> because static fields initialize in textual order and the ladder reads this one when built.
    /// </summary>
    private static readonly string V279Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';

CREATE TABLE IF NOT EXISTS collect.aggregate_compression_order_history
(
    changed_at timestamp NOT NULL,
    view_name text NOT NULL,
    compress_orderby text NOT NULL,
    outcome text NOT NULL
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        IF EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates
                   WHERE view_schema = 'collect' AND view_name = 'query_store_stats_corrected_hourly' AND compression_enabled) THEN
            BEGIN
                ALTER MATERIALIZED VIEW collect.query_store_stats_corrected_hourly SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'query_hash, bucket DESC');
                INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                VALUES (now() AT TIME ZONE 'UTC', 'query_store_stats_corrected_hourly', 'query_hash, bucket DESC', 'applied');
            EXCEPTION
                WHEN lock_not_available THEN
                    RAISE;
                WHEN OTHERS THEN
                    INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                    VALUES (now() AT TIME ZONE 'UTC', 'query_store_stats_corrected_hourly', 'query_hash, bucket DESC', 'skipped: ' || SQLERRM);
            END;
        END IF;
    END IF;
END
$$;";

    /// <summary>
    /// V280 (#8570): <c>idx_plan_correction_server_db_query_time</c> on <c>collect.plan_correction (server_id, database_name, query_id,
    /// collection_time DESC) WHERE recommendation_name IS NOT NULL</c>, for the recommendation half of the force-plan target read
    /// (<c>DarlingForcePlanTargetStateReader.SqlTemplate</c>'s <c>apc_latest</c>). V46's <c>idx_plan_correction_time</c> reads the
    /// server's whole 24 hours and drops other queries' rows afterwards, because no index leads on the database and query. The
    /// statement's own <c>recommendation_name IS NOT NULL</c> implies the partial predicate, so the planner seeks each target query
    /// newest first.
    ///
    /// Plain <c>CREATE INDEX IF NOT EXISTS</c>, V220's shape: neither <c>CONCURRENTLY</c> nor <c>timescaledb.transaction_per_chunk</c>
    /// can run in the rung's one transaction. The build holds a SHARE lock on the uncompressed chunks that blocks collector inserts, so
    /// the lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as V173's and V220's. Valid on a plain table and a
    /// hypertable.
    /// </summary>
    private static readonly string V280Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
CREATE INDEX IF NOT EXISTS idx_plan_correction_server_db_query_time
    ON collect.plan_correction (server_id, database_name, query_id, collection_time DESC)
    WHERE recommendation_name IS NOT NULL;";

    /// <summary>
    /// V291 (#9215): the covering <c>(server_id, bucket DESC)</c> index on <c>query_store_stats_corrected_hourly</c>'s materialization,
    /// replacing the plain <c>(server_id, bucket)</c> group index. See
    /// <see cref="TimescaleSupport.CreateQueryStoreCorrectedHourlyServerCoveringIndexSql"/>: a no-op on a store without TimescaleDB or
    /// the view, and a fresh store gets the index when the view is created.
    /// </summary>
    private static readonly string V291Sql = TimescaleSupport.CreateQueryStoreCorrectedHourlyServerCoveringIndexSql;

    /// <summary>
    /// V292 (#9223): <c>ix_qs_corrected_daily_hash_bucket</c>, a covering <c>(query_hash, bucket DESC)</c> index on the corrected daily
    /// Query Store rollup's materialization, for the hash-only filter of the <c>mid</c> arm of <c>get_query_fleet_summary</c>'s
    /// statement. Its newest chunks are still uncompressed and had no index on the hash. The hourly rollup got the same index in V246
    /// and V284.
    ///
    /// One build per chunk under a SHARE lock (blocks the refresh's writes, not reads) with V246's lock timeout
    /// (<see cref="MigrationCommandTimeoutSeconds"/> less 20 s). No narrow index of this name exists, so unlike V284 nothing is dropped.
    /// A catalog read when the index exists, and a no-op without TimescaleDB or the view.
    /// </summary>
    private static readonly string V292Sql = TimescaleSupport.CreateQueryStoreCorrectedDailyHashCoveringIndexSql;

    /// <summary>The name of the partial index the Client Timeouts counter rows are read through (#9277, V293).</summary>
    internal const string AttentionCountIndexName = "idx_attention_events_count_time";

    /// <summary>
    /// V293 (#9277): <c>idx_attention_events_count_time</c>, a partial index on the <c>event_kind = 'count'</c> rows of
    /// <c>collect.attention_events</c> with <c>attention_count</c> included. <c>get_client_timeouts</c> sums those one-per-run rows, and
    /// without the index reads the whole <c>(server_id, collection_time)</c> range and drops the sampled events after the heap fetch.
    /// With it the read is an index-only scan.
    ///
    /// One build under a SHARE lock (blocks the collector's writes, not reads) with V246's lock timeout
    /// (<see cref="MigrationCommandTimeoutSeconds"/> less 20 s). The rung runs under <see cref="V293CommandTimeoutSeconds"/>: on a store
    /// without TimescaleDB, or one whose start-path swap to a hypertable has not yet taken its lock, the table is one plain heap read
    /// in one statement, and service start waits up to that bound for the rung before collectors start. A catalog read when the index
    /// exists.
    /// </summary>
    private static readonly string V293Sql = "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + TimescaleSupport.CreateAttentionCountIndexSql;

    /// <summary>
    /// V294 (#9284): <c>collect.query_store_stats_corrected_daily</c> compresses ordered by <c>query_hash, bucket DESC</c>, the order
    /// <see cref="TimescaleSupport.EnableAggregateCompressionSql(string)"/> gives a fresh store and V279 gave the hourly rollup.
    /// Without min/max metadata on <c>query_hash</c>, a compressed daily chunk decompresses every batch for a one-hash read (the
    /// <c>mid</c> arm of <c>get_query_fleet_summary</c>'s statement) unless it has a bloom filter, which only a chunk compressed after
    /// V292's index gets.
    ///
    /// Same shape as <see cref="V279Sql"/>: the ALTER is catalog-only and runs only when TimescaleDB is installed and the rollup
    /// already compresses, chunks compressed earlier keep <c>bucket DESC</c>, a refusal is recorded as <c>skipped</c> while reads stay
    /// correct, and <c>lock_not_available</c> is re-raised for the runner's lock retry. Each outcome is a row in
    /// <c>collect.aggregate_compression_order_history</c>.
    ///
    /// The rung's sentinel is <c>ix_aggregate_compression_order_history_view</c> on that history table, which exists on every store
    /// since V279, so the mark is found by catalog with or without TimescaleDB. It also serves a read of one aggregate's latest outcome.
    /// </summary>
    private static readonly string V294Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';

CREATE INDEX IF NOT EXISTS ix_aggregate_compression_order_history_view
    ON collect.aggregate_compression_order_history (view_name, changed_at DESC);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        IF EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates
                   WHERE view_schema = 'collect' AND view_name = 'query_store_stats_corrected_daily' AND compression_enabled) THEN
            BEGIN
                ALTER MATERIALIZED VIEW collect.query_store_stats_corrected_daily SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'query_hash, bucket DESC');
                INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                VALUES (now() AT TIME ZONE 'UTC', 'query_store_stats_corrected_daily', 'query_hash, bucket DESC', 'applied');
            EXCEPTION
                WHEN lock_not_available THEN
                    RAISE;
                WHEN OTHERS THEN
                    INSERT INTO collect.aggregate_compression_order_history (changed_at, view_name, compress_orderby, outcome)
                    VALUES (now() AT TIME ZONE 'UTC', 'query_store_stats_corrected_daily', 'query_hash, bucket DESC', 'skipped: ' || SQLERRM);
            END;
        END IF;
    END IF;
END
$$;";

    /// <summary>
    /// V296 (#9280): <c>collect.query_store_top_hourly</c>, the hourly summary the Query Store statement list's daily read serves its
    /// edge hours from, and <c>top_built_seq</c> on <c>collect.query_store_compose_stamp_built</c>. The text and reasoning are on
    /// <see cref="QueryStoreComposeStamp.TopHourlyCreateSql"/>. The hourly tick backfills every hour whose <c>top_built_seq</c> (NULL)
    /// differs from <c>late_seq</c>. The rung scans nothing. The lock timeout is <see cref="MigrationCommandTimeoutSeconds"/> less
    /// 20 s, as V173's, V221's and V239's, because the ALTER takes ACCESS EXCLUSIVE on a ledger that late-row triggers row-lock.
    /// <b>No Lite twin:</b> Lite has no compose stamp.
    /// </summary>
    private static readonly string V296Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.TopHourlyCreateSql;

    /// <summary>
    /// V284 (#9149): covering hash indexes for the fleet summary's hourly reads. <c>get_query_fleet_summary</c> sums three columns per
    /// (server, database) of one query hash over the newest days of the hourly rollups, which the daily rollup cannot serve without
    /// changing the answer, and read one heap page per row through a plain (query_hash, bucket) index. The rung gives
    /// <c>query_stats_interval_hourly</c> and <c>query_stats_hourly</c> a covering <c>(query_hash, bucket DESC)</c> index and replaces
    /// V246's index on <c>query_store_stats_corrected_hourly</c> with a covering one of the same name, built under a temporary name and
    /// renamed after the old one is dropped, so readers keep an index. The plan cache materializations keep their group indexes.
    ///
    /// One build per materialization under a SHARE lock (blocks the refresh's writes, not reads) with V246's lock timeout
    /// (<see cref="MigrationCommandTimeoutSeconds"/> less 20 s). The non-concurrent <c>DROP INDEX</c> of V246's index takes ACCESS
    /// EXCLUSIVE until commit, so reads wait for that tail and the rung must get past open readers inside the lock timeout. A catalog
    /// read when the indexes exist, and a no-op without TimescaleDB or the views.
    /// </summary>
    private static readonly string V284Sql =
        TimescaleSupport.CreateQueryStoreCorrectedHourlyHashCoveringIndexSql + "\n" + TimescaleSupport.CreateQueryStatsHourlyHashCoveringIndexesSql;

    /// <summary>
    /// V281 (#9043): <c>collect.query_store_text_seen</c>, the narrow table that holds the Query Store text liveness stamp
    /// (<see cref="QueryStoreTextSeen"/>), so the per-collection touch writes a small row instead of a new copy of a text row and its
    /// trigrams.
    ///
    /// Order in the rung's one transaction: the table with no key, the statement trigger on <c>collect.query_store_text</c> that writes
    /// the seen row of every inserted text row, the backfill, the primary key, then the foreign key (<c>ON DELETE CASCADE</c>). The
    /// constraints come last because loading into a keyed table is far slower. <c>CREATE TRIGGER</c> takes a SHARE ROW EXCLUSIVE lock
    /// held to the commit, so no insert falls between the trigger and the backfill. The lock timeout is
    /// <see cref="MigrationCommandTimeoutSeconds"/> less 20 s, as V173's and V219's. The time follows the text table's main heap, so
    /// this is one of the floor-setting rungs of <see cref="MigrationLockWaitTimeoutSeconds"/>.
    ///
    /// An older build keeps stamping and pruning on <c>query_store_text.last_seen</c> and never reads the seen table. The trigger stays
    /// and the cascade removes the seen rows of text rows it prunes. See <see cref="QueryStoreTextSeen.TextRowRefreshHours"/> for what
    /// keeps its first prune from retiring live text.
    /// </summary>
    private static readonly string V281Sql =
        "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n"
        + QueryStoreTextSeen.CreateTableSql + "\n"
        + QueryStoreTextSeen.TriggerSql + "\n"
        + QueryStoreTextSeen.BackfillSql + "\n"
        + QueryStoreTextSeen.PrimaryKeySql + "\n"
        + QueryStoreTextSeen.ForeignKeySql;

    /// <summary>
    /// V288 (#9151): <c>idx_collection_log_watermark</c> (V150) gains <c>INCLUDE (rows_collected)</c>, so the Fleet Custom View panels'
    /// collector-estimate read, which counts the rows each collector last wrote, stops taking one heap page per log row. The
    /// newest-row lookups that end in <c>LIMIT 1</c> read the same leading keys and keep their plan.
    ///
    /// The rung builds the covering index under <c>idx_collection_log_watermark_new</c>, drops the narrow one and renames, so readers
    /// always have an index (the viewer's V150 sentinel holds). The build holds a SHARE lock on <c>collect.collection_log</c> under
    /// V152's lock timeout (<see cref="MigrationCommandTimeoutSeconds"/> less 20 s). The non-concurrent <c>DROP INDEX</c> takes ACCESS
    /// EXCLUSIVE until commit, so reads wait for that tail and the rung must get past open readers inside the lock timeout. A store that
    /// already has the covering index (the name with more attributes than keys) gets a catalog read.
    /// </summary>
    private static readonly string V288Sql = @"
SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
DECLARE
    v_table regclass := to_regclass('collect.collection_log');
BEGIN
    IF v_table IS NULL THEN
        RETURN;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = v_table
        AND   c.relname = 'idx_collection_log_watermark'
        AND   i.indnatts > i.indnkeyatts
    ) THEN
        RETURN;
    END IF;

    CREATE INDEX IF NOT EXISTS idx_collection_log_watermark_new
        ON collect.collection_log (server_id, collector_name, collection_time DESC) INCLUDE (rows_collected);
    DROP INDEX IF EXISTS collect.idx_collection_log_watermark;
    ALTER INDEX collect.idx_collection_log_watermark_new RENAME TO idx_collection_log_watermark;
END $$;";

    /// <summary>
    /// V298 (#9304): <c>collect.query_text_dim_seen</c> and <c>collect.query_plan_dim_seen</c>, the narrow tables that hold the payload
    /// dimension tables' liveness stamp (<see cref="PayloadDimensionSeen"/>), V281's rung (<see cref="V281Sql"/>) applied to the two
    /// dimensions.
    ///
    /// Order in the one transaction: the lock timeout, then per dimension the stamp table with no key, the statement trigger, the
    /// backfill, the primary key, the foreign key (<c>ON DELETE CASCADE</c>) and the index on the stamp's <c>last_seen</c>. Last, each
    /// dimension's own <c>idx_{dim}_last_seen</c> is dropped, because the GC (<see cref="PayloadDimensions.CursoredDeleteSql"/>) orders
    /// by the stamp table's index. The dimension's <c>last_seen</c> column stays for an older build. The trigger's SHARE ROW EXCLUSIVE
    /// lock and the lock timeout are V281's.
    ///
    /// An older build stamps and prunes on the dimension row's own <c>last_seen</c> and never reads the stamp tables, so its prune scans
    /// the dimension. The triggers stay. The foreign key removes the stamp rows of rows it prunes until V326 drops it
    /// (<see cref="PayloadDimensionSeenForeignKeyDrop"/>), after which this build's GC deletes a stamp with no dimension row. See
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/> for what keeps its first prune from retiring live content.
    /// </summary>
    private static readonly string V298Sql = PayloadDimensionSeen.RungSql(MigrationCommandTimeoutSeconds - 20);

    public static IReadOnlyList<Migration> Scripts { get; } = new[]
    {
        new Migration(1, "collector-tables", PgSchemaGenerator.GenerateFullSchema()),
        new Migration(2, "server-registry-and-collection-log", V2Sql),
        new Migration(3, "alerting-stores", V3Sql),
        new Migration(4, "analysis-tables", V4Sql),
        new Migration(5, "viewer-passthrough-views", V5Sql),
        new Migration(6, "memory-tab-passthrough-views", V6Sql),
        new Migration(7, "viewer-plan-capture-columns", V7Sql),
        new Migration(8, "schema-split-collect-config", PgSchemaGenerator.GenerateV8Move()),
        new Migration(9, "server-inventory-cost-fields", V9Sql),
        new Migration(10, "latch-spinlock-collectors", PgSchemaGenerator.GenerateV10AddLatchSpinlock()),
        new Migration(11, "cpu-scheduler-plan-cache-collectors", PgSchemaGenerator.GenerateV11AddCpuSchedulerPlanCache()),
        new Migration(12, "session-summary-collector", PgSchemaGenerator.GenerateV12AddSessionSummary()),
        new Migration(13, "system-health-events-collector", PgSchemaGenerator.GenerateV13AddSystemHealthEvents()),
        new Migration(14, "refresh-passthrough-views", PgSchemaGenerator.GenerateV14RefreshViews()),
        new Migration(15, "index-metadata-columns", V15Sql),
        new Migration(16, "server-utc-offset", V16Sql),
        new Migration(17, "config-control-plane", V17Sql),
        new Migration(18, "alert-delivery-mode", V18Sql),
        new Migration(19, "analysis-state-marker", V19Sql),
        new Migration(20, "alert-tuning-knobs", V20Sql),
        new Migration(21, "default-trace-events-collector", V21Sql),
        new Migration(22, "index-object-stats-latest-index", V22Sql),
        new Migration(23, "collection-log-hypertable", V23Sql),
        new Migration(24, "job-history-collector", V24Sql),
        new Migration(25, "agent-status-collector", V25Sql),
        new Migration(26, "generic-webhook-channel", V26Sql),
        new Migration(27, "deadlocks-database-name", V27Sql),
        new Migration(28, "query-store-replica-role", V28Sql),
        new Migration(29, "long-query-completions-collector", V29Sql),
        new Migration(30, "web-dashboard-config", V30Sql),
        new Migration(31, "custom-views-table", V31Sql),
        new Migration(32, "server-tags", V32Sql),
        new Migration(33, "connection-alert-refire", V33Sql),
        new Migration(34, "availability-group-collectors", V34Sql),
        new Migration(35, "availability-group-alerts", V35Sql),
        new Migration(36, "ag-latency-columns", V36Sql),
        new Migration(37, "ag-local-replica-and-disconnect-refire", V37Sql),
        new Migration(38, "query-payload-dimensions", PgSchemaGenerator.GenerateV38PayloadDimensions()),
        new Migration(39, "dim-feeding-fact-floor-indexes", V39Sql),
        new Migration(40, "blocking-wait-threshold", V40Sql),
        new Migration(41, "query-store-interval-identity", V41Sql),
        new Migration(42, "pagerduty-webhook", V42Sql),
        new Migration(43, "pagerduty-proxy", V43Sql),
        new Migration(44, "collector-state", V44Sql),
        /* 45 is permanently absent. It was reserved for the #1951 lane while that lane was still
           unmerged, but #1952 landed first and took 46, and the runner applies only versions ABOVE
           the store's MAX(version) — so a store already stamped 46 would have skipped a late-arriving
           45 forever, leaving upgraded stores without a table fresh stores get from V1. #1951 was
           renumbered to 47 rather than shipped into that hole. Version numbers only have to be unique
           and ascending: a gap costs nothing and a collision would cost a store. */
        new Migration(46, "plan-correction-collector", V46Sql),
        new Migration(47, "pvs-stats", V47Sql),
        new Migration(48, "pvs-pressure-alert", V48Sql),
        new Migration(49, "database-state-alert", V49Sql),
        new Migration(50, "server-tag-colour", V50Sql),
        /* #2119: V54Sql is PREPENDED ahead of the generated view. This rung's view SQL comes from the
           LIVE generator, which since #2069 emits the V54 gz column — a ≤V50 store replaying this rung
           on current code referenced a column three rungs before the ALTER that adds it (42703, the
           ladder halts, every 3.3.0→3.4.0 upgrade failed). V54's ALTERs are idempotent, so pre-adding
           here costs a fresh-through-this-rung store nothing and rung 54's own copy no-ops. This is
           the standing hazard of generator-built rungs: any LATER column the generator learns must be
           pre-added in EVERY earlier rung that re-emits generated SQL over existing tables — pinned by
           MigrationLadderPins so the next collision fails in CI, not on an operator's store. */
        /* The pre-adds ride along for the same reason V54Sql already does: the generated resolving view is
           compiled from TODAY's payload column list, so this rung's re-emission names every payload column
           the current build knows — including ones a LATER rung adds. A store climbing from an older release
           reaches this rung first, so without those columns the view references one that does not exist yet
           and the ladder stops at 42703.

           Generated from the collector definition rather than by threading a specific later rung's SQL in
           here: one column was the symptom, and the next payload column would need this edited again. Every
           statement is ADD COLUMN IF NOT EXISTS, so a store that already has them is unaffected. */
        new Migration(51, "query-stats-host-object",
            V51Sql + "\n" + V54Sql + "\n" + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds()
            + "\n" + PgSchemaGenerator.GenerateQueryStatsResolvingView()),
        new Migration(52, "finding-drilldown-json", V52Sql),
        new Migration(53, "store-self-metrics", V53Sql),
        new Migration(54, "plan-dim-gzip",
            V54Sql + "\n" + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds()
            + "\n" + PgSchemaGenerator.GenerateQueryStatsResolvingView()),
        new Migration(55, "self-alert-knobs", V55Sql),
        new Migration(56, "store-metrics-background-jobs", V56Sql),
        new Migration(57, "store-job-cadence-knob", V57Sql),
        new Migration(58, "qs-backfill-switch", V58Sql),
        new Migration(59, "collector-memory-knobs", V59Sql),
        new Migration(60, "database-state-edge-memory", V60Sql),
        new Migration(61, "incident-occurrence-counters", V61Sql),
        new Migration(62, "plan-xml-compression-knob", V62Sql),
        new Migration(63, "pg-wait-stats", V63Sql),
        new Migration(64, "pg-statement-stats", V64Sql),
        new Migration(65, "pg-wraparound-stats", V65Sql),
        new Migration(66, "pg-xmin-horizon", V66Sql),
        new Migration(67, "pg-replication-slots", V67Sql),
        new Migration(68, "pg-autovacuum-stats", V68Sql),
        new Migration(69, "pg-io-stats", V69Sql),
        new Migration(70, "monitored-server-engine", V70Sql),
        new Migration(71, "pg-blocking-edges", V71Sql),
        new Migration(72, "query-store-plan-map", V72Sql),
        new Migration(73, "pg-statement-text", V73Sql),
        new Migration(74, "query-store-text", V74Sql),
        new Migration(75, "plan-content-retention-knob", V75Sql),
        new Migration(76, "query-store-health", V76Sql),
        new Migration(77, "activity-driven-plan-fetch", V77Sql),
        new Migration(78, "compose-statement-timeout", V78Sql),
        new Migration(79, "file-growth-alert", V79Sql),
        new Migration(80, "collection-log-fanout-rollup", V80Sql),
        new Migration(81, "tempdb-max-size", V81Sql),
        new Migration(82, "server-engine-kind", V82Sql),
        new Migration(83, "pg-database-stats", V83Sql),
        new Migration(84, "pg-index-usage-stats", V84Sql),
        new Migration(85, "pg-table-bloat-stats", V85Sql),
        new Migration(86, "pg-session-states", V86Sql),
        new Migration(87, "pg-plan-capture-readiness", V87Sql),
        new Migration(88, "pg-write-stats", V88Sql),
        new Migration(89, "pg-extension-availability", V89Sql),
        new Migration(90, "pg-lock-stats", V90Sql),
        new Migration(91, "pg-column-stats", V91Sql),
        new Migration(92, "pg-replication-stats", V92Sql),
        new Migration(93, "pg-buffer-usage", V93Sql),
        new Migration(94, "pg-index-bloat", V94Sql),
        new Migration(95, "pg-per-database-attribution", V95Sql),
        new Migration(96, "pg-wait-sampling", V96Sql),
        new Migration(97, "pg-kernel-stats", V97Sql),
        new Migration(98, "pg-predicate-stats", V98Sql),
        new Migration(99, "pg-plan-capture", V99Sql),
        new Migration(100, "pg-major-version", V100Sql),
        new Migration(101, "pg18-io-bytes", V101Sql),
        new Migration(102, "pg-server-config", V102Sql),
        new Migration(103, "pg-deadlocks", V103Sql),
        new Migration(104, "pg-deadlock-identity-index", V104Sql),
        new Migration(105, "collector-cost", V105Sql),
        new Migration(106, "pg-cpu-utilization", V106Sql),
        new Migration(107, "plan-force-actions", V107Sql),
        new Migration(108, "collection-log-phase-split", V108Sql),
        new Migration(109, "collection-log-drain-forensics", V109Sql),
        new Migration(110, "collection-log-fetch-phase-sums", V110Sql),
        new Migration(111, "store-log-self-monitoring", V111Sql),
        new Migration(112, "collector-stall-wait-probes", V112Sql),
        new Migration(113, "remediation-credential-and-actor", V113Sql),
        new Migration(114, "pg-index-bloat-estimate-columns", V114Sql),
        new Migration(115, "pg-cpu-capacity-headroom", V115Sql),
        new Migration(116, "custom-alert-core", V116Sql),
        new Migration(117, "mute-rules-reload-beacon", V117Sql),
        new Migration(118, "builtin-alert-persistence", V118Sql),
        new Migration(119, "retention-hold-ratio-knobs", V119Sql),
        new Migration(120, "deadlock-rate-band-knobs", V120Sql),
        new Migration(121, "oversized-plan-backlog",
            V121Sql + "\n" + OversizedPlanBacklog.CreateTableSql + "\n" + V54Sql + "\n"
            + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds() + "\n"
            + PgSchemaGenerator.GenerateQueryStatsResolvingView()),
        new Migration(122, "pg-deadlock-blocking-count-knobs", V122Sql),
        new Migration(123, "fleet-sweep-state", V123Sql),
        new Migration(124, "fleet-sweep-cadence-knobs", V124Sql),
        new Migration(125, "collector-database-scope", V125Sql),
        new Migration(126, "self-disk-warn-gb-floor", V126Sql),
        new Migration(127, "delta-family-interval-columns", V127Sql),
        /* V128 re-emits the payload-resolving v_query_stats (its two new query_stats columns land mid-list,
           ahead of the digests, which CREATE OR REPLACE VIEW refuses), so it rides the V121 idiom: V54's
           gz pre-add, then every payload column's pre-add, then the regenerated view. MigrationLadderPins
           holds the ordering. */
        new Migration(128, "delta-family-interval-completion",
            V128Sql + "\n" + V54Sql + "\n"
            + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds() + "\n"
            + PgSchemaGenerator.GenerateQueryStatsResolvingView()),
        new Migration(129, "pg-log-events", V129Sql),
        new Migration(130, "pg-log-event-metrics", V130Sql),
        new Migration(131, "notification-routes", V131Sql),
        new Migration(132, "perfmon-counter-type", V132Sql),
        new Migration(133, "pg-numbackends-and-sampled-ms", V133Sql),
        new Migration(134, "time-honesty", V134Sql),
        new Migration(135, "lrq-exclusion-knob", V135Sql),
        new Migration(136, "pg-database-size-and-host-memory", V136Sql),
        new Migration(137, "qs-capture-mode-route-knob-toast-utilisation", V137Sql),
        new Migration(138, "pg-server-config-database-role-overrides", V138Sql),
        new Migration(139, "postmaster-start-time", V139Sql),
        new Migration(140, "checkpointer-timed-count", V140Sql),
        new Migration(141, "collection-caveats", V141Sql),
        new Migration(142, "index-object-stats-server-time", V142Sql),
        new Migration(143, "query-store-interval-latest", V143Sql),
        new Migration(144, "raw-chunk-interval-rung-history", V144Sql),
        new Migration(145, "query-store-interval-wide", V145Sql),
        new Migration(146, "managed-conf-verdicts", V146Sql),
        new Migration(147, "compose-statement-timeout-sixty", V147Sql),
        new Migration(148, "read-latency", V148Sql),
        new Migration(149, "query-store-liveness-hot-touch", V149Sql),
        new Migration(150, "collection-log-watermark-and-job-history-indexes", V150Sql),
        new Migration(151, "ag-group-id", V151Sql),
        new Migration(152, "drop-unread-cagg-group-indexes", V152Sql),
        new Migration(153, "interval-tables-first-exec-index", V153Sql),
        new Migration(154, "interval-tables-wide-first-exec-index", V154Sql),
        new Migration(155, "query-store-interval-end", V155Sql),
        new Migration(156, "checkpoint-longest-sync", V156Sql),
        new Migration(157, "mute-rule-server-id", V157Sql),
        new Migration(158, "install-id", V158Sql),
        new Migration(159, "install-id-table-oid", V159Sql),
        new Migration(160, "collector-run-time", V160Sql),
        new Migration(161, "query-store-top-daily", V161Sql),
        new Migration(162, "slow-reads", V162Sql),
        new Migration(163, "store-statement-history", V163Sql),
        new Migration(164, "query-stats-hour-ledger", V164Sql),
        new Migration(165, "password-key", V165Sql),
        new Migration(166, "pagerduty-auto-resolve", V166Sql),
        new Migration(167, "legacy-pin-candidates", V167Sql),
        new Migration(168, "plan-regression-daily", V168Sql),
        new Migration(169, "aws-per-server-role", V169Sql),
        new Migration(170, "pg-io-stats-hourly", V170Sql),
        new Migration(171, "query-store-interval-wide-partitioned", V171Sql),
        new Migration(172, "query-store-interval-latest-partitioned", V172Sql),
        new Migration(173, "query-store-compose-stamp", V173Sql),
        new Migration(174, "service-version", V174Sql),
        new Migration(175, "plan-regression-daily-rowcount", V175Sql),
        new Migration(176, "procedure-stats-totals", V176Sql),
        new Migration(177, "runnable-queue-alert-settings", V177Sql),
        new Migration(178, "query-store-watermarks", V178Sql),
        new Migration(179, "client-timeouts-alert", V179Sql),
        new Migration(180, "external-alerts", V180Sql),
        new Migration(181, "notification-route-scope", V181Sql),
        new Migration(182, "read-latency-capacity-fields", V182Sql),
        new Migration(183, "read-caller", V183Sql),
        new Migration(184, "agent-investigations", V184Sql),
        new Migration(185, "plan-regression-partial-days", V185Sql),
        new Migration(186, "collection-log-hourly", V186Sql),
        new Migration(187, "alert-resolution-delivery", V187Sql),
        new Migration(188, "investigation-alert-facts", V188Sql),
        new Migration(189, "query-store-compose-failures", V189Sql),
        new Migration(190, "store-metrics-size-estimated", V190Sql),
        new Migration(191, "agent-level-2-store", V191Sql),
        new Migration(192, "query-tags-store", V192Sql),
        new Migration(193, "phase-c-store", V193Sql),
        new Migration(194, "query-tag-sightings-database", V194Sql),
        new Migration(195, "query-store-forced-plans", V195Sql),
        new Migration(196, "level-3-server-action-switches", V196Sql),
        new Migration(197, "plan-force-checks", V197Sql),
        new Migration(198, "pseudonym-key", V198Sql),
        new Migration(199, "blocking-head-evidence", V199Sql),
        new Migration(200, "excluded-volumes", V200Sql),
        new Migration(201, "forced-plan-variants-and-guides", V201Sql),
        new Migration(202, "ag-primary-replica", V202Sql),
        new Migration(203, "hypothetical-index-login", V203Sql),
        new Migration(204, "custom-view-folders", V204Sql),
        new Migration(205, "custom-alert-rule-expiry", V205Sql),
        new Migration(206, "collector-enabled-inherit", V206Sql),
        new Migration(207, "change-watches", ChangeWatchStore.V207Sql),
        new Migration(208, "mute-rule-starts-at", V208Sql),
        new Migration(209, "query-store-fetch-top-n", V209Sql),
        new Migration(210, "mcp-agent-route-tag-guard", V210Sql),
        new Migration(211, "client-timeouts-relative-bars", V211Sql),
        new Migration(212, "server-machine-identity", V212Sql),
        new Migration(213, "query-store-replica", V213Sql),
        new Migration(214, "known-patterns", V214Sql),
        new Migration(215, "agent-table-indexes", V215Sql),
        new Migration(216, "client-timeouts-on-by-default", V216Sql),
        new Migration(217, "query-store-hints", V217Sql),
        new Migration(218, "server-action-recompile-module", V218Sql),
        new Migration(219, "query-store-self-keys", V219Sql),
        new Migration(220, "job-history-success-index", V220Sql),
        new Migration(221, "query-store-hash-hourly", V221Sql),
        new Migration(222, "agent-alerts", V222Sql),
        new Migration(223, "database-protection", V223Sql),
        new Migration(224, "identity-capacity", V224Sql),
        new Migration(225, "server-aws-rds", V225Sql),
        new Migration(226, "server-aws-rds-web-or-express", V226Sql),
        new Migration(227, "threshold-override-tag-scope", V227Sql),
        new Migration(228, "blocking-band-tiers", V228Sql),
        new Migration(229, "notification-route-severities", V229Sql),
        new Migration(230, "blocking-band-snapshot-wait-tiers", V230Sql),
        new Migration(231, "mute-rule-recurrence", V231Sql),
        new Migration(232, "daily-health-report", V232Sql),
        new Migration(233, "notification-route-report-notice", V233Sql),
        new Migration(234, "alert-log-alert-key", V234Sql),
        new Migration(235, "blocking-pages-on-wait-time-defaults", V235Sql),
        new Migration(236, "mute-rule-action", V236Sql),
        new Migration(237, "people-identities-grants", V237Sql),
        new Migration(238, "action-approval-proposals", V238Sql),
        new Migration(239, "compose-fleet-rollup", V239Sql),
        new Migration(240, "query-store-top-daily-weighted", V240Sql),
        new Migration(241, "blocked-process-report-open-tran-count", V241Sql),
        new Migration(242, "pg-statement-text-own-entries", V242Sql),
        new Migration(243, "waiting-tasks-program-name", V243Sql),
        new Migration(244, "server-connect-down-state", V244Sql),
        new Migration(245, "database-protection-thresholds", V245Sql),
        new Migration(246, "query-store-corrected-hourly-hash-index", V246Sql),
        new Migration(247, "xe-session-databases", V247Sql),
        new Migration(248, "query-store-self-keys-old-statements", V248Sql),
        new Migration(249, "pg-statement-stats-database-name", V249Sql),
        new Migration(250, "memory-pressure-node", V250Sql),
        new Migration(251, "compose-stamp-late-mark-offset-zero", V251Sql),
        new Migration(252, "slack-bot-threads", V252Sql),
        new Migration(253, "slack-cards", V253Sql),
        new Migration(254, "slack-chat-requests", V254Sql),
        new Migration(255, "wait-stats-cadence-baseline", V255Sql),
        new Migration(256, "schema-tracking", V256Sql),
        new Migration(257, "collection-log-status-time", V257Sql),
        new Migration(258, "oversized-plan-backlog-dropped-index", V258Sql),
        new Migration(259, "wait-stats-daily-rollup", V259Sql),
        new Migration(260, "oversized-plan-backlog-median-indexes", V260Sql),
        new Migration(WebAccessGroupSchema.Version, "viewer-managed-web-access-groups", V261Sql),
        new Migration(WebAccessAdvancedSchema.Version, "advanced-web-access-opt-in", WebAccessAdvancedSchema.CreateSql),
        new Migration(263, "job-history-oldest-daily-rollup", V263Sql),
        /* V264 (#8691): the per-hour counts of oversized-plan backlog rows the trim deletes. A new table only: no existing row moves. */
        new Migration(264, "oversized-plan-backlog-dropped-counts", OversizedPlanBacklog.CreateDropCountsTableSql),
        /* V265 (#8549): the hourly summary of job_history's categories and its one-row coverage table. Two new tables, created empty: no existing row
           moves and nothing is backfilled here, so the upgrade stays fast and the service's hourly pass fills them. */
        new Migration(265, "job-history-category-hourly", JobHistoryCategoryHourly.CreateSql),
        /* V266 (#8716): fillfactor 80 on the query-tag sightings table, so a re-sighting's new row version has room on its own page and the
           update can be HOT. It applies to pages written from now on: an existing page keeps its fill until the table is rewritten, and this rung
           rewrites nothing. A metadata-only change, so the upgrade stays fast. Re-running it is a no-op. */
        new Migration(266, "query-tag-sightings-fillfactor", "ALTER TABLE collect.query_tag_sightings SET (fillfactor = 80);"),
        /* V267 (#8570): the (server_id, day) index on the per-day plan totals. One read of the table builds it: no row moves. */
        new Migration(267, "plan-regression-daily-server-day-index", V267Sql),
        /* V268 (#8784): object usage over a long window. The answering instance on index_object_stats, and the per-day module execution
           summary with its build record. A catalog-only column and new tables created empty: nothing is backfilled here, so the upgrade stays
           fast and the housekeeping tick fills the summary from the daily Query Store summary the store already holds. */
        new Migration(268, "object-usage", V268Sql),
        /* V269 (#8881): the tempdb log on tempdb_stats, and what holds it. Eleven nullable columns, no DEFAULT, no backfill, plus the alert's switch and bar on config_alert_settings (NOT NULL with a DEFAULT). */
        new Migration(269, "tempdb-log-space", V269Sql),
        /* V270 (#8882): tempdb's 'autogrow all files' flag on the database size rows. One nullable boolean column, then the SELECT * view over the table is
           expanded again. Nothing is backfilled: a row stored before this rung never read the flag, so NULL is the honest value, and the next hourly pass
           writes it. The same rung adds the TempDB Growth Fit switch column to the alert settings row (default on). */
        new Migration(270, "database-size-autogrow-all-files", V270Sql),
        /* V271 (#8884): the Instance Restarted and Memory Dumps alert switches on the alert settings. Two catalog-only boolean columns that default on. */
        new Migration(271, "instance-event-alert-switches", V271Sql),
        /* V272 (#8798): column selectivity. The current column statistics rows, their per-database cursor and the run log of the column_stats
           collector. Three new tables created empty: no data moves, so the upgrade stays fast. */
        new Migration(272, "column-stats", V272Sql),
        /* V273 (#8824): the hourly wait totals, the open day's read under the Daily Summary. Catalog-only: no existing row moves. */
        new Migration(273, "wait-stats-hourly-rollup", V273Sql),
        /* V274 (#8978): the store's trigram text index options on the service row. Two catalog-only nullable boolean columns, no default. */
        new Migration(274, "trigram-index-store-options", V274Sql),
        /* V275 (#8737): the personal MCP token store. A new table created empty, owner-only: nothing is backfilled and no existing row moves. */
        new Migration(PersonalTokenSchema.Version, "mcp-personal-tokens", PersonalTokenSchema.CreateSql),
        /* V276 (#9000): the Store Growth alert's switch and its two size floors on the alert settings. Three catalog-only columns with defaults, no backfill. */
        new Migration(276, "store-growth-alert-settings", V276Sql),
        /* V277 (#8967): attention_events becomes a hypertable by swap: a catalog-only rename of the populated plain table to _legacy, an empty table in its place, and the copy-progress table. */
        new Migration(277, "attention-events-hypertable-swap", V277Sql),
        /* V278 (#8865): ten raw-fact columns on collect.database_protection for the per-replica CHECKDB read from the SQL Server error log.
           Catalog-only ALTERs on a plain table, nothing is backfilled, so the upgrade stays fast. */
        new Migration(278, "database-protection-error-log", V278Sql),
        /* V279 (#8570): the corrected Query Store hourly aggregate's compression order becomes query_hash then bucket, so one query's
           hours sit together in a compressed batch. A catalog-only ALTER: compressed chunks keep their order, new ones take the new one. */
        new Migration(279, "qs-corrected-hourly-compress-orderby", V279Sql),
        /* V280 (#8570): the plan_correction recommendation index, so the force-plan target read seeks each target query's newest recommendation
           instead of reading a day of captures. Built on the uncompressed chunks only. */
        new Migration(280, "plan-correction-recommendation-index", V280Sql),
        /* V281 (#9043): the Query Store text liveness stamp moves to collect.query_store_text_seen, so the touch no longer rewrites a
           text row and its trigrams. Creates the table, the insert trigger on the text table, the backfill and the two constraints. */
        new Migration(281, "query-store-text-seen", V281Sql),
        /* V282 (#9110): the daily rollup of job_history's successful job outcomes, read by the Job History read's per-job average and last success.
           Three new plain tables created empty: no data moves, so the upgrade stays fast. An older build ignores them. */
        new Migration(JobOutcomeDaily.Version, "job-outcome-daily", JobOutcomeDaily.CreateSql),
        /* V283 (#9111): the closed-day rollups the Query Store grid and its slicer read whole UTC days from, and the table that says which days
           are built. Three new plain tables created empty: no data moves, so the upgrade stays fast. An older build ignores them. */
        new Migration(QueryStoreClosedDayRollup.Version, "query-store-closed-day-rollups", QueryStoreClosedDayRollup.CreateSql),
        /* V284 (#9149): covering hash indexes on the hourly rollups the fleet summary reads (plan cache and Query Store), so the read answers from the index
           instead of one heap page per row. Catalog-only for the data: no row moves. An older build ignores the indexes. */
        new Migration(284, "fleet-summary-covering-indexes", V284Sql),
        /* V285 (#9148): the Query Store clutter rollups get_query_store_clutter's plan-churn arm reads whole UTC days from, built by the V283
           pass, and the built table's clutter_built_at column. Two new plain tables created empty and a nullable column: no data moves, so the
           upgrade stays fast. The next ticks build the clutter rows of the days already built. An older build ignores them. */
        new Migration(QueryStoreClosedDayRollup.ClutterVersion, "query-store-clutter-daily", QueryStoreClosedDayRollup.ClutterCreateSql),
        /* V286 (#9147): the per-collection summary of query_stats that the duration trend reads in place of the rows. One plain table created empty:
           no data moves and nothing backfills, so the upgrade stays fast and the read stays on raw until the summary covers a window. An older
           build ignores the table and keeps writing raw rows, which the next V286 batch notices (QueryStatsCollectionSummary.FloorMoveSql). */
        new Migration(QueryStatsCollectionSummary.RungVersion, "query-stats-collection-summary", QueryStatsCollectionSummary.CreateSql),
        /* V287 (#9164): the hourly host rollup the top-queries read ranks whole hours from, and the table that says which hours are built.
           Two new plain tables created empty: no data moves, so the upgrade stays fast. An older build ignores them. */
        new Migration(QueryStatsHostHourly.Version, "query-stats-host-hourly", QueryStatsHostHourly.CreateSql),
        /* V288 (#9151): idx_collection_log_watermark gains INCLUDE (rows_collected), so the collector estimate over the log answers from the index.
           The index is replaced in place under its own name, built under a temporary name first. An older build ignores the change. */
        new Migration(288, "collection-log-watermark-covering-index", V288Sql),
        /* V289 (#9173): the hourly Query Store clutter rollups a 24-hour read takes whole hours from, their built table, and the hour heartbeat column.
           Three new plain tables created empty and a nullable column: no data moves, so the upgrade stays fast. The next ticks build the closed hours
           inside raw's retention. An older build ignores them. */
        new Migration(QueryStoreClutterHourly.Version, "query-store-clutter-hourly", QueryStoreClutterHourly.CreateSql),
        /* V290 (#9193): the per-server floor of the query_stats summary (V286). One plain table created empty: no data moves, so the upgrade
           stays fast, and a server with no floor row has no floor. The floor move writes one row here instead of deleting summary rows inside
           the batch. An older build ignores the table, so after a rollback with a hole it can read the summary across the hole. */
        new Migration(QueryStatsCollectionSummary.FloorRungVersion, "query-stats-collection-floor", QueryStatsCollectionSummary.FloorCreateSql),
        /* V291 (#9215): the corrected hourly Query Store rollup's one server index becomes the covering (server_id, bucket DESC) INCLUDE (database_name,
           execution_count_sum, duration_us_weighted_sum) index under its own name, built before the plain (server_id, bucket) index is dropped. Catalog work
           plus one index build over the uncompressed chunks of the materialization; no row moves. An older build ignores the covering index, and its
           next convergence pass builds the plain index again beside it, which does no harm. */
        new Migration(291, "qs-corrected-hourly-server-covering-index", V291Sql),
        /* V292 (#9223): a covering (query_hash, bucket DESC) index on the corrected daily Query Store rollup's materialization, so the mid arm of
           get_query_fleet_summary's Query Store statement reads the newest uncompressed daily chunks through it instead of scanning them whole.
           Catalog-only for the data: no row moves. An older build ignores the index. */
        new Migration(292, "query-store-corrected-daily-hash-index", V292Sql),
        /* V293 (#9277): a partial covering index on the Client Timeouts counter rows, so get_client_timeouts' per-run counts read the newest uncompressed chunks
           through an index-only scan instead of fetching every sampled event of the range and dropping it. No row moves. An older build ignores the index. */
        new Migration(293, "attention-events-count-index", V293Sql),
        /* V294 (#9284): the corrected daily Query Store rollup's compression order becomes query_hash then bucket, as V279 did for the hourly rollup, so one
           query's days sit together in a compressed batch. A catalog-only ALTER: compressed chunks keep their order, new ones take the new one. */
        new Migration(294, "qs-corrected-daily-compress-orderby", V294Sql),
        /* V295 (#9225): the plan regression block tables, the pre-aggregate of collect.plan_regression_daily the PLAN_REGRESSION read will take whole blocks of days
           from. Two plain tables and one unique index, created empty: no data moves, and the builder fills the blocks from the daily rows as it runs. An older
           build ignores them. */
        new Migration(PlanRegressionBlock.Version, "plan-regression-block", PlanRegressionBlock.CreateSql),
        /* V296 (#9280): the hourly summary of the Query Store statement list (collect.query_store_top_hourly), its index and the ledger column
           top_built_seq. An empty table and a nullable column with no default: no row moves. V295 is #9225's plan regression block. */
        new Migration(296, "query-store-top-hourly", V296Sql),
        /* V297 (#8784 part 2): view usage. The object_dependencies collector's table, and the per-day summary of the names Query Store
           statements referenced with its build record and per-database counts. Four new plain tables created empty: no data moves, so the
           upgrade stays fast and the housekeeping tick fills the summary from the days the daily Query Store summary still holds. An older
           build ignores them. */
        new Migration(ObjectReferencesDaily.Version, "object-references", V297Sql),
        /* V298 (#9304): the payload dimension tables' liveness stamp moves to collect.query_text_dim_seen and collect.query_plan_dim_seen, so the
           refresh no longer rewrites a text or plan row. Per dimension: the table, the insert trigger, the backfill, the two constraints and the
           index, then the drop of the dimension's own last_seen index. */
        new Migration(298, "payload-dimension-seen", V298Sql),
        /* V299 (#9349): the persisted object usage chain, three tables created empty (snapshots, deltas, runs). The two per-snapshot tables become compressed
           hypertables on a TimescaleDB store at service start, and are purged with index_object_stats. */
        new Migration(ObjectUsageChain.Version, "object-usage-chain", V299Sql),
        /* V300 (#9357): the procedure_stats hour ledger and its state row, V164's pair for the procedure rollup's count guard. An older build
           ignores both tables. */
        new Migration(ProcedureStatsHourLedger.RungVersion, "procedure-stats-hour-ledger", V300Sql),
        /* V301 (#9374): the newest measured size of every relation the Store Health reads size (collect.store_relation_sizes_latest) and the one-row
           time they were measured (collect.store_relation_sizes_measured), so the Viewer's first open shows the last sizes at once. Two plain tables
           created empty: no data moves, and the service fills them from a size pass. An older build ignores them. */
        new Migration(StoreRelationSizesStore.Version, "store-relation-sizes-latest", StoreRelationSizesStore.CreateSql),
        /* V302 (#8570): the partial index of failed Agent job outcomes on collect.job_history, for the Daily Health Report's failed-jobs read. An older build
           never reads it. */
        new Migration(302, "job-history-failed-index", V302Sql),
        /* V303 (#9384): the clutter-day stamp (collect.query_store_clutter_day_built), so a Query Store clutter day can be built from its 24 hourly rows soon
           after midnight and not wait for the grid's close. One plain table created empty: no data moves. An older build ignores it and serves a clutter day
           only from the grid's own stamp, so a day built from its hours is read from the hourly or raw rows there. */
        new Migration(QueryStoreClutterDayFold.Version, "query-store-clutter-day-built", QueryStoreClutterDayFold.CreateSql),
        /* V304 (#9410): the dirtied blocks, written blocks, WAL bytes and full-page images of each statement in the store's own statement history, on the history
           table and its baseline. Four nullable columns on each, no default, no rewrite. A row from before the rung reads NULL. An older build never names them. */
        new Migration(StoreStatementHistory.WriteCountersVersion, "store-statement-history-write-counters", V304Sql),
        /* V305 (#9419): the store's own WAL figures, eleven nullable columns on collect.store_metrics filled on the object_kind = 'wal' row only. No data moves
           and existing rows keep NULL. An older build ignores the columns and the row: its store reads list only the kinds it knows. */
        new Migration(StoreWalFigures.Version, "store-wal-figures", StoreWalFigures.AddColumnsSql),
        /* V306 (#9411): the background pass step history (collect.store_pass_steps), one row per step of the hourly store-maintenance tick, the Query Store compose
           rollup and the store self-metrics tick. One plain table and its newest-first index created empty: no data moves. An older build ignores it and records
           nothing there. */
        new Migration(StorePassSteps.Version, "store-pass-steps", StorePassSteps.CreateSql),
        /* V307 (#9415): the service start history (collect.service_starts and collect.service_start_rungs): a row per service start with its build, schema
           change, ERROR and WARN counts, and a row per migration rung the start tried. Two plain tables created empty: no data moves. An older build ignores
           them and writes no start rows. */
        new Migration(ServiceStartHistory.Version, "service-start-history", ServiceStartHistory.CreateSql),
        /* V308 (#9413): what each store table did every hour (collect.store_table_activity) and the last capture's per-relation counters those differences are taken
           from (collect.store_table_activity_baseline). Two plain tables created empty: no data moves, and the service fills them from the hourly self-metrics sweep.
           An older build ignores them. */
        new Migration(StoreTableActivity.Version, "store-table-activity", StoreTableActivity.CreateSql),
        /* V309 (#9414): one row per checkpoint of the store's own PostgreSQL server (collect.store_checkpoints), read from its log. One plain table created
           empty: no data moves. An older build never reads it. */
        new Migration(StoreCheckpoints.Version, "store-checkpoints", StoreCheckpoints.CreateSql),
        /* V310 (#9452): the partial index of the oversized-plan backlog's pending rows, on (server_id), for the sightings statement's per-cycle pending count.
           An older build never reads it, and keeps writing rows that the index follows. */
        new Migration(OversizedPlanBacklog.PendingIndexVersion, "oversized-plan-backlog-pending-index", OversizedPlanBacklog.CreatePendingIndexSql),
        /* V311 (#9438): what each migration rung created, changed or dropped (collect.service_start_rung_objects): one row per object, a child of the rung
           row V307 made. One plain table and its by-rung index created empty: no data moves. An older build ignores it and records no object rows. */
        new Migration(ServiceStartRungObjects.Version, "service-start-rung-objects", ServiceStartRungObjects.CreateSql),
        /* V312 (#9432): the record of each upgrade run, one new table keyed on the run id. No existing table changes and no data moves. An older build never names it. */
        new Migration(UpgradeRuns.Version, "upgrade-runs", UpgradeRuns.CreateSql),
        /* V313 (#9427): the last captured state of the store's settings and a row for each change between starts (old and new value, source, source file and line,
           pending_restart, when seen, and when the server last loaded its configuration). Two plain tables created empty: no data moves, and the first capture on a
           store writes only the baseline. An older build ignores both. */
        new Migration(StoreSettingChanges.Version, "store-setting-changes", StoreSettingChanges.CreateSql),
        /* V314 (#9437): the store's own connection pressure, once a minute. Two plain tables created empty: the backends by role, application, state and wait type,
           and the slot headroom with the host load. No data moves. An older build ignores both. */
        new Migration(StoreConnectionSamples.Version, "store-connection-samples", StoreConnectionSamples.CreateSql),
        /* V315 (#9434): the service process's start instant on each collect.read_latency bucket, and the bucket key now names it, so a restart within an hour
           writes a second row for that hour instead of adding into the first. One nullable column, and the primary key becomes a unique index built with
           NULLS NOT DISTINCT. The table is a plain table that holds at most 90 days of hourly rows, so the index build is a short, bounded step. An older
           build ignores the column, but its flush still names the old five-column conflict key, which no unique index matches any more, so it fails
           (42P10) until the rollback statement in docs/darling/admin.md restores the primary key. */
        new Migration(ReadLatencyProcessStart.Version, "read-latency-process-start", ReadLatencyProcessStart.Sql),
        /* V316 (#9439): collect.store_lock_waits, one empty plain table and two indexes, filled by the hourly store log sweep from the lock waits the log records. No data
           moves. An older build never reads or names it. */
        new Migration(StoreLockWaits.Version, "store-lock-waits", StoreLockWaits.CreateSql),
        /* V317 (#9433): the reply size in bytes on the slow read record and the read latency histogram, two nullable columns. No data moves and old rows keep NULL. An older build ignores the columns. */
        new Migration(ReadReplyBytes.Version, "read-reply-bytes", V317Sql),
        /* V318 (#9485): planned change windows. config.investigation_change_windows (a declared window over one server, a list or every server) and two nullable
           columns on config.investigation_requests that say which window held a request and when a late join released the hold. One new table and two catalog-only
           columns: no data moves. An older build ignores them, so it hands a request that opened in a window to the request runner as it always did. */
        new Migration(InvestigationChangeWindows.Version, "investigation-change-windows", InvestigationChangeWindows.CreateSql),
        /* V319 (#9662): the advanced web access setter that names its caller and decides the confirm under its row lock. One new three argument function, a
           replaced one argument function with the same signature and result, and a replaced hardening function. No table, column or row changes. An older build
           still calls the one argument function, which behaves as it did, so it ignores the new form. */
        new Migration(WebAccessAdvancedActor.Version, "web-access-advanced-actor", WebAccessAdvancedActor.CreateSql),
        /* V320 (#9705): the slim query-tag sightings table (collect.query_tag_sightings_slim), which keeps a sighting's key and short match fields after the
           sighting ages out, so the tag map rebuild still tags usage rows kept longer than the sightings. One plain table created empty: no data moves, and the
           retention purge fills it. An older build ignores it. */
        new Migration(QueryTagSlimSightings.Version, "query-tag-sightings-slim", QueryTagSlimSightings.CreateSql),
        /* V321 (#9923): collect.slow_reads gains the nullable connection_opens and connection_open_ms, the physical connection opens a read waited on and their
           total milliseconds, counted beside statement_count and no longer inside it. Two nullable integer columns, no default, no rewrite: old rows keep NULL.
           An older build ignores them. */
        new Migration(SlowReadConnectionOpens.Version, "slow-read-connection-opens", SlowReadConnectionOpens.AddColumnsSql),
        /* V322 (#9863): drops idx_query_stats_host_hourly_hash on the hourly host rollup. The wide row joins the materialized units, so the only read by query_hash is the
           query-tag filter, which also carries server_id and the bucket range, so ux_query_stats_host_hourly serves it and it reads a wider range of that index, slower
           on a long window. The index's upkeep is most of the hourly build's block reads. V287's
           text is unchanged, so a fresh store makes the empty index at V287 and drops it here. A plain DROP INDEX takes a short exclusive lock on the rollup while the
           rung runs, and a build in flight makes the rung wait. No rows move. The service drops the index again on each start, after the ladder, when a store at V322 or
           later holds it again (HostHourlyHashIndexDrop.ReassertAsync). An older build never names the index. */
        new Migration(HostHourlyHashIndexDrop.Version, "host-hourly-hash-index-drop", HostHourlyHashIndexDrop.DropSql),
        /* V323 (#9960): the hourly sample-count hierarchical continuous aggregates over query_stats_interval_hourly and procedure_stats_interval_hourly,
           collect.query_stats_interval_hour_counts and collect.procedure_stats_interval_hour_counts, one row per server and hour, read by the hour ledger
           guard. Each is created WITH NO DATA, catalog-only, and only where its parent is a continuous aggregate: a store without TimescaleDB, or a fresh
           store whose parents the service creates after the ladder, gets nothing here, and the ensure sweep creates them after their parents. No rows move.
           The refresh policy fills them. An older build never reads them, and its ensure sweep leaves them with the policy and retention this build gave them. */
        new Migration(IntervalHourlySampleCounts.Version, "interval-hourly-sample-counts", IntervalHourlySampleCounts.MigrationSql),
        /* V324 (#10007): the plan cache daily rollups' compression order becomes query_hash then bucket, as V294 did for the corrected daily Query Store rollup, so one
           query's days sit together in a compressed batch and the fleet summary's mid arm skips the batches of other hashes. A catalog-only ALTER per daily: compressed
           chunks keep their order, new ones take the new one. An older build ignores the order and the sentinel index. */
        new Migration(PlanCacheDailyCompressionOrder.Version, "plan-cache-daily-compress-orderby", PlanCacheDailyCompressionOrder.MigrationSql(MigrationCommandTimeoutSeconds - 20)),
        /* V325 (#9993): the Query Heatmap's hourly cells, collect.query_heatmap_hourly and collect.query_heatmap_hourly_built, created empty. The service's hourly tick
           fills them from raw query_stats and prunes them with it. No rows move. An older build ignores both tables and neither builds nor prunes them. */
        new Migration(QueryHeatmapHourly.Version, "query-heatmap-hourly", QueryHeatmapHourly.CreateSql),
        /* V326 (#10025): drops the foreign key from each payload dimension's stamp table to its dimension. The key costs one lookup of the stamp table's primary key per
           deleted dimension row, and the dimension GC deletes the stamps of the rows it deleted by heap position in the same statement. V298's text is unchanged, so a fresh
           store makes the key at V298 and drops it here. Each DROP CONSTRAINT takes a short exclusive lock on the stamp table and the dimension under a 5 s lock timeout, so
           a rung that meets a held lock gives way and the start's retry runs it again. No rows move. The service drops the key again on each start, after the ladder, when a
           store at V326 or later holds it again (PayloadDimensionSeenForeignKeyDrop.ReassertAsync). An older build from V298 on relies on the key: see the rollback list. */
        new Migration(PayloadDimensionSeenForeignKeyDrop.Version, "payload-dimension-seen-fk-drop", PayloadDimensionSeenForeignKeyDrop.MigrationSql),
        /* V327 (#10099): the stamp table of the query-tag sightings (collect.query_tag_sighting_stamps), where the last-seen stamp of a key that is seen again moves
           instead of on its wide sighting row. One plain table created empty and its unique index. No rows move. An older build ignores the table and reads last_seen
           off the sighting row alone: see the rollback list. */
        new Migration(QueryTagSightingStamps.Version, "query-tag-sighting-stamps", QueryTagSightingStamps.CreateSql),
        /* V328 (#8890): the Severe Error alert's switch on the alert settings. One catalog-only column that defaults off, no backfill. */
        new Migration(SevereErrorAlertSwitch.Version, "severe-error-alert-switch", SevereErrorAlertSwitch.MigrationSql),
        /* V329 (#10163): the Availability Group database identity on the database protection rows (collect.database_protection.group_database_id), a nullable uuid. No
           rows move and existing rows keep NULL. An older build ignores the column and reads the same as before, so the rollback list has no line for it. */
        new Migration(DatabaseProtectionGroupDatabaseId.Version, "database-protection-group-database-id", DatabaseProtectionGroupDatabaseId.AddColumnSql),
        /* V330 (#10262): the statement hash on the PLAN_REGRESSION per-day totals and their blocks (PlanRegressionDailyQueryHash), two nullable text columns, and the
           rehash_due flag on the builder's stamps, false by default. No totals move: the rung marks rehash_due on the built days of the window whose source is whole,
           one row per server and day, and leaves their stamps valid, so readers keep the stored days until the builder builds them again with the hash under its own
           budget. A day it leaves keeps a NULL query_hash, which the daily read takes as a key of its own. An older build writes the days it builds without the hash:
           see the rollback list. */
        new Migration(PlanRegressionDailyQueryHash.Version, "plan-regression-daily-query-hash", PlanRegressionDailyQueryHash.MigrationSql),
        /* V331 (#10226): the hourly sample-count hierarchical continuous aggregates over query_stats_io_hourly and procedure_stats_io_hourly,
           collect.query_stats_io_hour_counts and collect.procedure_stats_io_hour_counts, one row per server and hour, read by the hour ledger guard when the
           compose raw edges route's middle hours read the io hourly (V323's children are the interval hourlies'). Each is created WITH NO DATA, catalog-only,
           and only where its parent is a continuous aggregate: a store without TimescaleDB, or a fresh store whose parents the service creates after the ladder,
           gets nothing here, and the ensure sweep creates them after their parents. No rows move. The refresh policy fills them. An older build never reads
           them, and its ensure sweep leaves them with the policy and retention this build gave them. The rung also builds the covering hash index
           (query_hash, bucket DESC) INCLUDE (server_id, database_name, execution_count_sum, worker_time_sum, elapsed_time_sum) on query_stats_io_hourly the way V284 builds
           the interval hourly's, under the same SET LOCAL lock_timeout; an older build ignores the index. */
        new Migration(IoHourlySampleCounts.Version, "io-hourly-sample-counts", IoHourlySampleCounts.MigrationSql),
        /* V332 (#10245): config.investigation_report_corrections, the append-only dated corrections the agent that submitted a report adds to it after its request
           closes. A new table with a cascading key to the report, so no row moves and a correction lives as long as its report. An older build neither reads nor writes
           it: see the rollback list. */
        new Migration(InvestigationReportCorrections.Version, "investigation-report-corrections", InvestigationReportCorrections.CreateSql),
        /* V333 (#10354): collect.database_states gains log_reuse_wait_desc (sys.databases.log_reuse_wait_desc), captured every minute alongside state_desc
           with zero extra DMV scans. Nullable text with no default (metadata-only ADD COLUMN); rows before this rung read NULL and an older build ignores it. */
        new Migration(DatabaseStateLogReuseWait.Version, "database-state-log-reuse-wait", DatabaseStateLogReuseWait.AddColumnSql),
        /* V334 (#10435): collect.overview_baseline_entries, the Overview baseline table. A new plain table keyed (server_id, metric_name, key_day), so no row
           moves. The service writes the CPU and I/O Overview baselines into it once a day and the Viewer reads today's row before it computes. An older build
           neither reads nor writes it. */
        new Migration(OverviewBaselineEntries.Version, "overview-baseline-entries", OverviewBaselineEntries.CreateSql),
        /* V335 (#10442): collect.procedure_plan_locator, one row per (server, sql_handle) naming the newest procedure_stats row with a plan, and its
           one-row state table with a NULL mark. Two new plain tables, so no row moves. The plan read by sql_handle walks procedure_stats while the mark
           is NULL, and the start path's catch-up fills the locator and sets the mark (ProcedurePlanLocator). An older build neither reads nor writes
           them: see the rollback list. */
        new Migration(ProcedurePlanLocator.RungVersion, "procedure-plan-locator", ProcedurePlanLocator.CreateSql),
        /* V336 (#10154): config.identity_capacity_exclusions, the identity columns an operator excludes from Identity Capacity (one server or every
           server, the database by LIKE). A new empty table, so no row moves. An older build never reads it: see the rollback list. */
        new Migration(IdentityCapacityExclusionStore.Version, "identity-capacity-exclusions", IdentityCapacityExclusionStore.MigrationSql),
        /* V337 (#10530): the hourly CPU rollups kept 13 months, collect.cpu_utilization_hourly over cpu_utilization_stats and
           collect.pg_cpu_utilization_hourly over pg_cpu_utilization, keyed (server_id, bucket, sample_hour). V273's shape per rollup: the
           continuous aggregate WITH NO DATA where the raw table is a hypertable (catalog-only), else the plain view, which the ensure sweep
           replaces once the table is a hypertable. The sweep adds the refresh policy and the retention. It moves the server_properties
           schedule row from 365 to 396 days where it held 365, and writes a #10320 refill marker for each rollup it creates over a raw table
           that holds rows (milliseconds, see the census). An older build never reads the rollups, and its ensure sweep leaves them with the
           policy and retention this build gave them. */
        new Migration(CpuHourlyRollup.Version, "cpu-hourly-rollup", CpuHourlyRollup.MigrationSql),
        /* V338 (#10531): the saved PerfCast projections (inputs, hourly band, per-hour consumers, per-limit headroom) and the marks of resolved.
           New empty tables, so no row moves. An older build never reads them. */
        new Migration(PerfCastSavedProjectionStore.Version, "perfcast-saved-projections", PerfCastSavedProjectionStore.MigrationSql),
        /* V339 (#10527): config.perfcast_maintenance_jobs, the Agent jobs a user tags as maintenance for PerfCast, with each job's kind and the
           server-local time it must finish by. A new empty table, so no row moves. An older build never reads it: see the rollback list. */
        new Migration(PerfCastMaintenanceJobStore.Version, "perfcast-maintenance-jobs", PerfCastMaintenanceJobStore.MigrationSql),
        /* V340 (#10531): saved PerfCast projections checked against what happened. A new empty table of checks and two nullable outcome
           columns on config.perfcast_saved_projections, so no row moves. An older build never reads them. */
        new Migration(PerfCastProjectionCheckStore.Version, "perfcast-projection-checks", PerfCastProjectionCheckStore.MigrationSql),
        /* V341 (#10573): collect.server_properties.virtual_machine_type and database_name, the host type and connected database the PerfCast
           edition limits read. Nullable, no DEFAULT, no backfill. The COPY names its columns, so an older build writes NULL there and reads
           nothing different. */
        new Migration(ServerPropertiesHostFacts.Version, "server-properties-host-facts", ServerPropertiesHostFacts.MigrationSql),
        /* V342 (#10153): the Wait Pile-up alert's switch, two bars and window on the alert settings. Catalog-only columns with defaults (the switch off),
           no backfill. An older build ignores them. */
        new Migration(WaitPileupAlertSettings.Version, "wait-pileup-alert-settings", WaitPileupAlertSettings.MigrationSql),
        /* V343 (#10597): collect.database_size_stats.service_objective and max_size_bytes, an Azure SQL Database's own objective and max size on
           its file rows. Nullable, no DEFAULT, no backfill. An older build writes NULL there and reads nothing different, so no rollback line. */
        new Migration(DatabaseSizeStatsObjective.Version, "database-size-stats-objective", DatabaseSizeStatsObjective.MigrationSql),
        /* V344 (#10539): collect.resource_governor_stats, the Resource Governor workload group and pool counters. A new raw table, so no row
           moves. An older build never reads or writes it, so no rollback line. */
        new Migration(ResourceGovernorStatsTable.Version, "resource-governor-stats", ResourceGovernorStatsTable.MigrationSql),
        /* V345 (#10929): collect.query_store_top_hourly.start_hour and collect.query_store_compose_stamp_built.top_start_built_seq, the interval-start
           hour as a finer grain of the hourly summary and the sequence that says which hours hold it. Nullable, no DEFAULT, no backfill in the rung:
           every pair reads stale for the new sequence and the ordinary tick rebuilds it, newest first. An older build reads the summary as before and
           leaves the new sequence as it was, which trails for every pair it rewrites (see TopStartHourSql), so rolling forward again rebuilds those hours. */
        new Migration(QueryStoreComposeStamp.TopStartHourRungVersion, "query-store-top-start-hour",
            "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComposeStamp.TopStartHourSql),
        /* V346 (#10536): config.perfcast_applied_changes, one row per applied change a user records, measured by the hourly applied-change pass.
           A new table an older build never reads, so rolling back past it loses only the records and needs no rollback line. */
        new Migration(PerfCastAppliedChangeStore.Version, "perfcast-applied-changes", PerfCastAppliedChangeStore.MigrationSql),
        /* V347 (#10935): collect.server_properties.database_guid and collect.database_size_stats.database_guid, an Azure SQL Database's
           logical_database_guid on the objective read and on its file rows. Nullable, no DEFAULT, no backfill. An older build writes NULL there
           and reads nothing different, so no rollback line. */
        new Migration(DatabaseGuidFacts.Version, "database-guid-facts", DatabaseGuidFacts.MigrationSql),
        /* V348 (#11050): idx_query_stats_spills, the partial covering index on collect.query_stats that holds only the rows that spilled, for the
           plan_risk spills read. Additive: an older build never reads it, so no rollback line. Runs under V348CommandTimeoutSeconds for a store
           without TimescaleDB, where the build reads the whole heap. */
        new Migration(QueryStatsSpillsIndex.Version, "query-stats-spills-index", QueryStatsSpillsIndex.MigrationSql),
        /* V349 (#11042): collect.resource_governor_stats.request_max_memory_grant_percent, the workload group's per-request memory grant cap. Nullable,
           no DEFAULT, no backfill, on a plain table. An older build writes NULL there and reads nothing different, so no rollback line. */
        new Migration(ResourceGovernorGrantPercent.Version, "resource-governor-grant-percent", ResourceGovernorGrantPercent.MigrationSql),
        /* V350 (#10165): collect.query_snapshots.command, the request's sys.dm_exec_requests.command. Nullable, no DEFAULT, no backfill. An older build
           writes NULL there and reads nothing different, so no rollback line. */
        new Migration(QuerySnapshotCommand.Version, "query-snapshot-command", QuerySnapshotCommand.MigrationSql),
        /* V351 (#11061): the slicer's per-hour rollup and its stamp on the built table, created empty. The service's tick fills them. An older
           build ignores both: it reads query_store_slicer_hourly as it always did. */
        new Migration(QueryStoreSlicerHourRollup.Version, "query-store-slicer-hour-rollup", QueryStoreSlicerHourRollup.MigrationSql),
        /* V352 (#10165): config.config_alert_settings.long_running_job_max_minutes, the Long-Running Job alert's absolute limit, NOT NULL DEFAULT 0 (off).
           An older build never names the column, so rolling back past it changes nothing it reads and needs no rollback line. */
        new Migration(LongRunningJobMaxMinutesSetting.Version, "long-running-job-max-minutes", LongRunningJobMaxMinutesSetting.MigrationSql),
        /* V353 (#11206): the covering index (server_id, query_hash, bucket DESC) INCLUDE (database_name, worker_time_sum) on the io hourly's and io daily's
           materializations, for the plan_risk rank. V284's block and lock timeout. Additive: an older build reads nothing through it, so no rollback line. */
        new Migration(IoHashBucketCoveringIndexes.Version, "io-hash-bucket-covering-indexes", IoHashBucketCoveringIndexes.MigrationSql),
        /* V354 (#11213): collect.query_stats_grant_hourly, a grant-only hourly continuous aggregate over query_stats (the newest row's grant pick per server, hash and hour), created
           WITH NO DATA where query_stats is a hypertable and nothing elsewhere. The ensure sweep adds its refresh policy and retention. An older build never reads it, so no rollback line. */
        new Migration(GrantHourlyRollup.Version, "grant-hourly-rollup", GrantHourlyRollup.MigrationSql),
        /* V355 (#11275): ux_query_stats_collection on the per-collection summary gains INCLUDE (n, sum_elapsed, sum_exec, max_interval), so the duration trend's week and day reads are
           index-only. The new index is built under another name, the old one dropped and the new one renamed, in this rung's transaction, so a unique index with the same key exists at every
           moment and the collector's ON CONFLICT on the key columns keeps working. V348's lock timeout. Same rows through the same key: no rollback line. */
        new Migration(QueryStatsCollectionCoveringIndex.Version, "query-stats-collection-covering-index", QueryStatsCollectionCoveringIndex.MigrationSql),
        /* V356 (#11334): the Query Store plan fetch's pending set on collect.collection_log (pending, the oldest one's age, the plans the fetch rule leaves out), nullable integers with no
           default and no backfill, then the passthrough view refresh. An older build never names the columns, so no rollback line. */
        new Migration(PlanFetchPending.Version, "plan-fetch-pending", PlanFetchPending.MigrationSql),
        /* V357 (#11213): collect.query_stats_pick_hourly, a continuous aggregate over query_stats (each hash's best text pick and best plan pick per server and hour, as sortable strings), created
           WITH NO DATA where query_stats is a hypertable and nothing elsewhere. The ensure sweep adds its refresh policy and retention. An older build never reads it, so no rollback line. */
        new Migration(PickHourlyRollup.Version, "pick-hourly-rollup", PickHourlyRollup.MigrationSql),
        /* V358 (#11247): collect.query_stats_io_daily_cnt, a plain table of the stored count of distinct query hashes of each closed io daily day, created empty on every store. The hourly
           store-maintenance pass fills it. An older build never reads it, so a rollback reads nothing differently. A manual refresh run on the older build can leave a stale count the newer build's
           verify sweep corrects: docs/darling/admin.md#rolling-back-to-an-older-build has the line. */
        new Migration(QueryStatsIoDailyCount.Version, "query-stats-io-daily-count", QueryStatsIoDailyCount.MigrationSql),
        /* V359 (#11247): collect.collection_log_daily, a plain table of the stored run and error counts of each closed day of collect.collection_log, created empty on every store. The housekeeping
           pass fills it after the hourly rollup. An older build never reads it, so a rollback reads nothing differently. */
        new Migration(CollectionLogDaily.Version, "collection-log-daily", CollectionLogDaily.MigrationSql),
        /* V360 (#11220): collect.plan_regression_daily becomes a table partitioned by day, and the table that holds every row is attached to it whole as plan_regression_daily_legacy. Catalog-only:
           two renames, an empty parent, an ATTACH the column's NOT NULL lets skip its scan, and the parent's two indexes attached to the legacy table's. The background steps (QueryStoreIntervalPartitions,
           Daily) bound and promote the legacy table and make the day partitions. An older build keeps writing the parent (a day with no partition lands in DEFAULT): docs/darling/admin.md#rolling-back-to-an-older-build has the line. */
        new Migration(PlanRegressionDailyPartitions.Version, "plan-regression-daily-partitioned", PlanRegressionDailyPartitions.MigrationSql),
        /* V361 (#11493): collect.query_store_comparison_hourly, the per-id hourly rollup of the Query Store wide table, its (hour, server_id) index, and cmp_built_seq, cmp_fe_min and cmp_fe_max on
           collect.query_store_compose_stamp_built. One new empty table, one index on it, and three nullable columns with no default on the small ledger: nothing scans, and the ledger ALTER runs under V296's
           lock timeout. NULL on every pair built before the rung, so the ordinary tick rebuilds the comparison rows of every retained hour (comparison-only, newest first, inside the extra-backlog budget).
           An older build never reads the table or the columns and leaves cmp_built_seq as it was, which trails for every pair it rewrites, so rolling forward again rebuilds those hours:
           docs/darling/admin.md#rolling-back-to-an-older-build has the line. */
        new Migration(QueryStoreComparisonHourly.Version, "query-store-comparison-hourly",
            "SET LOCAL lock_timeout = '" + (MigrationCommandTimeoutSeconds - 20) + "s';\n" + QueryStoreComparisonHourly.MigrationSql),
        /* V362 (#11516): the routed plan content. Catalog-only: a nullable content_day on collect.query_plan_dim_seen, the empty collect.plan_content partitioned by day with its digest index, a DEFAULT partition
           and the day partitions around today, and v_query_stats re-emitted with the routed read. Every stamp keeps a NULL content_day, so every read still finds its content in collect.query_plan_dim. An older
           build reads and writes collect.query_plan_dim only: docs/darling/admin.md#rolling-back-to-an-older-build has the line. */
        new Migration(PlanContentPartitions.Version, "plan-content-routing", PlanContentPartitions.MigrationSql),
        /* V363 (#1119): collect.ssrs_execution_log, the report server executions, a new plain table, and config.config_alert_settings.report_failure_enabled
           (NOT NULL DEFAULT FALSE) and report_failure_lookback_minutes (NOT NULL DEFAULT 60), the Report Failure alert's settings. An older build never names
           any of them, so no rollback line. */
        new Migration(SsrsExecutionLogTable.Version, "ssrs-execution-log", SsrsExecutionLogTable.MigrationSql),
        /* V364 (#11583): collect.procedure_name_catalog (one row per server, database, schema and procedure name the collector has written, with its first and last sighting) and
           collect.procedure_name_catalog_coverage (one row per server: the span of collection times whose rows all have a catalog row). Two new empty tables and nothing scanned. The collector's procedure_stats
           batch fills both on the COPY's transaction. An older build never reads or writes either table, so rows it writes after a rollback have no catalog row, and the next batch of this build moves the
           server's covered_from past them: docs/darling/admin.md#rolling-back-to-an-older-build has the line. */
        new Migration(ProcedureNameCatalog.Version, "procedure-name-catalog", ProcedureNameCatalog.MigrationSql),
        /* V365 (#11493): collect.query_store_comparison_daily (the whole-UTC-day sum of the comparison rollup's hourly rows), its (day, server_id) index, its ledger and its failure record. Three new empty tables and an
           index on an empty table: nothing is scanned and no existing table is altered. An older build never reads or writes any of them, so a rollback reads nothing differently: the days a newer build leaves
           stay valid or go invalid by the ledger's fingerprint, never by a build's version. */
        new Migration(QueryStoreComparisonDaily.Version, "query-store-comparison-daily", QueryStoreComparisonDaily.MigrationSql),
        /* V366 (#12021): collect.servers.is_in_recovery, one nullable column, no default and no backfill. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(ServersIsInRecovery.Version, "servers-is-in-recovery", ServersIsInRecovery.MigrationSql),
        /* V367 (#12051, #12053): nullable counter columns, no default and no backfill, on collect.pg_database_stats (the tuple counters, conflicts, checksum failures and the session time and drop counters) and collect.pg_table_bloat_stats (the table access counters). No new table. An older build never names them and its COPY lists the older columns, so a rollback reads nothing differently. */
        new Migration(PgStatCounters.Version, "pg-stat-counters", PgStatCounters.MigrationSql),
        /* V368 (#12052): collect.pg_sequence_capacity, a new empty table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgSequenceCapacityTable.Version, "pg-sequence-capacity", PgSequenceCapacityTable.MigrationSql),
        /* V369 (#12054): the JIT counters and the stddev of execution time on collect.pg_statement_stats, three nullable columns, a catalog change only. An older build writes its own column list and leaves them NULL. */
        new Migration(StatementStatsJit.Version, "pg-statement-stats-jit", StatementStatsJit.MigrationSql),
        /* V370 (#12056): three new plain tables for an Aurora or RDS PostgreSQL instance, each with its own (server_id, collection_time) index, created empty on every store:
           collect.pg_instance_events (the control-plane events, idx_pg_instance_events_time), collect.pg_instance_metrics (the newest CloudWatch datapoint of each signal,
           idx_pg_instance_metrics_time) and collect.pg_instance_cluster (the cluster members and queued maintenance, idx_pg_instance_cluster_time). An older build never reads
           or writes any of them, so a rollback reads nothing differently. */
        new Migration(PgInstanceEventsTable.Version, "pg-instance-events", PgInstanceEventsTable.MigrationSql),
        /* V371 (#12050): collect.pg_statement_text.statement_fingerprint, one nullable column with no default and no backfill (the hourly text fetch fills it), and a partial index on an empty column, then collect.pg_statement_fingerprint_hourly (the hourly rollup keyed by the fingerprint) and its state table, two new empty tables with an index on each. Nothing is scanned. An older build never reads or writes any of them, so a rollback reads nothing differently. */
        new Migration(PgStatementFingerprint.Version, "pg-statement-fingerprint", PgStatementFingerprint.MigrationSql),
        /* V372 (#12101): collect.pg_subscription_stats, a new empty table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgSubscriptionStatsTable.Version, "pg-subscription-stats", PgSubscriptionStatsTable.MigrationSql),
        /* V373 (#12096, #12097): collect.pg_disk_usage, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgDiskUsageTable.Version, "pg-disk-usage", PgDiskUsageTable.MigrationSql),
        /* V374 (#12103): collect.pg_cron_job_runs, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgCronJobRunsTable.Version, "pg-cron-job-runs", PgCronJobRunsTable.MigrationSql),
        /* V375 (#12099): collect.pg_standby_stats, a new empty table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgStandbyStatsTable.Version, "pg-standby-stats", PgStandbyStatsTable.MigrationSql),
        /* V376 (#12100): collect.pg_host_stats, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgHostStatsTable.Version, "pg-host-stats", PgHostStatsTable.MigrationSql),
        /* V377 (#12106): collect.pg_write_stats.timeline_id and in_recovery, two nullable columns with no default and no backfill, a catalog change only. An older build writes its own column list and leaves them NULL, so a rollback reads nothing differently. */
        new Migration(PgWriteStatsTimeline.Version, "pg-write-stats-timeline", PgWriteStatsTimeline.MigrationSql),
        /* V378 (#12133): collect.pg_wraparound_tables, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgWraparoundTablesTable.Version, "pg-wraparound-tables", PgWraparoundTablesTable.MigrationSql),
        /* V379 (#12132): collect.pg_autovacuum_workers, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgAutovacuumWorkersTable.Version, "pg-autovacuum-workers", PgAutovacuumWorkersTable.MigrationSql),
        /* V380 (#12137): collect.pg_index_gaps, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgIndexGapsTable.Version, "pg-index-gaps", PgIndexGapsTable.MigrationSql),
        /* V381 (#12135): three nullable columns on collect.pg_autovacuum_stats for partitioned parent rows (is_partitioned_parent, parent_reltuples, partition_live_tuples), no default and no backfill, a catalog change only. An older build never names them and reads a parent row as an ordinary table with no pending work. */
        new Migration(PgAutovacuumPartitionedParent.Version, "pg-autovacuum-partitioned-parent", PgAutovacuumPartitionedParent.MigrationSql),
        /* V382 (#12134): four nullable gauge columns, no default and no backfill, on collect.pg_database_stats (lock table entries, background worker slots, prepared transactions and the age of the oldest). No new table. V376 to V381 belong to open pull requests and this number renumbers when they merge. An older build never names the columns and its COPY lists the older ones, so a rollback reads nothing differently. */
        new Migration(PgCapacityGaugeColumns.Version, "pg-capacity-gauge-columns", PgCapacityGaugeColumns.MigrationSql),
        /* V383 (#12136): collect.pg_slru_stats, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgSlruStatsTable.Version, "pg-slru-stats", PgSlruStatsTable.MigrationSql),
        /* V384 (#12055): collect.pg_wait_insights, a new empty plain table with its (server, time) index. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. V376 to V383 are open pull requests, so this renumbers when they merge. */
        new Migration(PgWaitInsightsTable.Version, "pg-wait-insights", PgWaitInsightsTable.MigrationSql),
        /* V385 (#12180): collect.darling_store_versions(), the applied rung ids for the Viewer's connect gate. The first rung of the order-free ladder: ids above V375 are unique, ascend in this list and may leave gaps (V377 to V384 belong to open rung PRs). Nothing is scanned and no table is altered. */
        new Migration(PgStoreVersionsFunction.Version, "store-versions-function", PgStoreVersionsFunction.MigrationSql),
        /* V386 (#12134): collect.pg_database_stats.parallel_workers_to_launch and parallel_workers_launched, two nullable bigint columns with no default and no backfill, a catalog change only. V386 is a reserved number (Erik 12-19 reservation rule). An older build never names the columns, so a rollback reads nothing differently. */
        new Migration(PgParallelWorkerCounters.Version, "pg-parallel-worker-counters", PgParallelWorkerCounters.MigrationSql),
        /* V387 (#12189): config.pg_server_certificate, a new empty table with one row per server. Nothing is scanned and no existing table is altered. An older build never reads or writes it, so a rollback reads nothing differently. */
        new Migration(PgServerCertificateTable.Version, "pg-server-certificate", PgServerCertificateTable.MigrationSql),
        /* V388 (#12055): collect.pg_wait_insights.sql_db_id, one nullable text column with no default and no backfill, a catalog change only. An older build never names the column, so a rollback reads nothing differently. */
        new Migration(PgWaitInsightsDbId.Version, "pg-wait-insights-db-id", PgWaitInsightsDbId.MigrationSql),
        /* V389 (#12284): collect.pg_subscription_stats.sync_seq_error_count, one nullable bigint column with no default and no backfill, a catalog change only. An older build never names the column, so a rollback reads nothing differently. */
        new Migration(PgSubscriptionSeqErrorCount.Version, "pg-subscription-seq-error-count", PgSubscriptionSeqErrorCount.MigrationSql),
        /* V390 (#12299): config.config_monitored_servers.azure_resource_id and collect.pg_cpu_utilization.memory_percent, two nullable columns with no default and no backfill, a catalog change only, plus a guarded shape CHECK on the id. An older build never names either column, so a rollback reads nothing differently. */
        new Migration(PgAzureResourceId.Version, "pg-azure-resource-id", PgAzureResourceId.MigrationSql),
        /* V391 (#12276): collect.pg_blocking_edges gains the lock the blocked backend waits for, four nullable columns with no default and no backfill, a catalog change only. V391 is a reserved number. An older build never names the columns, so a rollback reads nothing differently, and the rows it stores leave them NULL, which the blocking tree read shows as not captured. */
        new Migration(PgBlockingEdgeLocks.Version, "pg-blocking-edge-locks", PgBlockingEdgeLocks.MigrationSql),
        /* V392 (#12342): collect.dag_link_states and collect.dag_link_db_states, two new empty tables with their (server, time) indexes for the distributed availability group link. Nothing is scanned and no existing table is altered. An older build never reads or writes them, so a rollback reads nothing differently. */
        new Migration(PgDagLinkTables.Version, "dag-link-tables", PgDagLinkTables.MigrationSql),
        /* V393 (#12361): collect.pg_plan_capture.plan_source, auto_explain or generic, one NOT NULL column with a constant default and a CHECK, no backfill. An older build never names the column, so a rollback keeps working but shows a generic row as if auto_explain captured it. */
        new Migration(PgPlanCaptureSource.Version, "pg-plan-capture-source", PgPlanCaptureSource.MigrationSql),
        /* V394 (#12363): collect.pg_session_states.comment_tags (jsonb) and comment_maybe_cut, two nullable columns with no default and no backfill, a catalog change only, plus the rule field comment in ck_query_tag_rules_field. An older build never names the columns, so a rollback reads nothing differently. */
        new Migration(PgSessionCommentTags.Version, "pg-session-comment-tags", PgSessionCommentTags.MigrationSql),
        /* V395 (#12640): collect.pg_index_usage_stats.is_attached, one nullable boolean column with no default and no backfill, a catalog change only. An older build never names the column, so a rollback reads nothing differently. */
        new Migration(PgIndexUsageAttached.Version, "pg-index-usage-attached", PgIndexUsageAttached.MigrationSql),
        /* V396 (#12692): collect.pg_blocking_edges.blocked_wait_ms, one nullable bigint column with no default and no backfill, a catalog change only. An older build never names the column, so a rollback reads nothing differently. */
        new Migration(PgBlockingEdgeWait.Version, "pg-blocking-edge-wait", PgBlockingEdgeWait.MigrationSql),
    };
}
