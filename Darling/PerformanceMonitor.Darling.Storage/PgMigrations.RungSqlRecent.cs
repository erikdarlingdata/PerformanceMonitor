/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

public static partial class PgMigrations
{
    /// <summary>
    /// V155 (#4765) adds <c>interval_end_time_utc</c> (<c>sys.query_store_runtime_stats_interval.end_time</c> in UTC) to
    /// <c>collect.query_store_stats</c> and <c>collect.query_store_interval_wide</c> (V145), the twin of V41's
    /// <c>interval_start_time_utc</c>. End minus start is an interval's own length: Query Store stores no row for an empty
    /// interval, so the gap to the previous stored row overstates the length and reads a rate too low.
    ///
    /// <para>Nullable, no DEFAULT, no backfill (the V41 shape). Rows collected earlier never carried the end, so NULL
    /// means a reader falls back to the previous-interval gap. The <c>ADD COLUMN</c> is catalog-only and TimescaleDB accepts
    /// it on a compressed hypertable.</para>
    ///
    /// <para>Appended last because both bulk writers are positional (binary COPY into <c>query_store_stats</c>, the
    /// <c>INSERT ... SELECT</c> composing <c>query_store_interval_wide</c>), so fresh and upgraded stores need one column
    /// order. A fresh <c>query_store_stats</c> gets the column from V1 and the ALTER no-ops. The trailing
    /// <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_query_store_stats</c>' frozen <c>SELECT *</c> (V41 idiom). It stays
    /// unqualified like V41's so the drift guard that scans for that form still sees it.</para>
    /// </summary>
    private const string V155Sql = @"
ALTER TABLE collect.query_store_stats ADD COLUMN IF NOT EXISTS interval_end_time_utc timestamp;
ALTER TABLE collect.query_store_interval_wide ADD COLUMN IF NOT EXISTS interval_end_time_utc timestamp;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;";

    /// <summary>
    /// V156 (#4834) adds the hour's longest single checkpoint sync to the store's own checkpointer row: nullable
    /// <c>checkpoint_longest_sync_ms</c> (<c>bigint</c>) and <c>checkpoint_longest_sync_at</c> (<c>timestamp</c>, naive UTC)
    /// on <c>collect.store_metrics</c>. No new hypertable, DEFAULT, backfill or passthrough refresh, and no Lite twin
    /// (Lite stores no <c>store_metrics</c>).
    ///
    /// <para>The pressure rule (<c>CheckpointerReading.IsPressure</c>, shared by <c>get_store_metrics</c> and the Store
    /// Checkpointer Pressure alert) averages sync time over the interval's checkpoints (V140, #4037), which hides one long
    /// sync among short ones. The worker samples cumulative sync time each minute (#4823) and this rung stores the largest
    /// difference seen in the hour.</para>
    ///
    /// <para>Filled on the <c>object_kind = 'checkpointer'</c> row only, NULL on other kinds (V137, V139, V140). NULL there
    /// too when the sampler took no difference in the hour, which the reader judges as no evidence, never zero.
    /// <c>store_metrics</c> is a plain table (the sweep's retention DELETE assumes it) with no <c>v_</c> passthrough (V53),
    /// so the V14 frozen-column problem cannot arise and no generator walks it. The stamp is written from a naive-UTC
    /// parameter, never a bare cast that renders in the session zone.</para>
    /// </summary>
    private const string V156Sql = @"
/* store_metrics is a plain table with no v_ passthrough (V53). Filled on the object_kind = 'checkpointer' row only,
   NULL on every other kind by the table's per-kind convention, and NULL there too when the sampler took no
   difference in the hour. Nullable, no DEFAULT, no backfill: a pre-rung row cannot know what the sampler saw, and
   NULL is what the reader judges as no evidence. The stamp is naive UTC. */
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS checkpoint_longest_sync_ms bigint,
    ADD COLUMN IF NOT EXISTS checkpoint_longest_sync_at timestamp;";

    /// <summary>
    /// V157 adds <c>config.config_mute_rules.server_id</c> so a mute rule can name a server by store id.
    ///
    /// <para>A display name is not an identity: a blank one falls back to the host, so two registrations on one logical
    /// server (two Azure SQL Database databases) shared a whole-server silence key. A rule with the id matches only that
    /// server and its <c>server_name</c> becomes a label.</para>
    ///
    /// <para>NULL is a legacy name-keyed rule, matched by <c>server_name</c>, with no backfill (a name cannot resolve to one
    /// id when the name is the ambiguity). Catalog-only <c>ADD COLUMN</c>, no GRANT (table-level grants cover it), no trigger
    /// (V117's reload beacon fires on any change). The id is not a foreign key: a rule outlives a removed server.</para>
    /// </summary>
    private const string V157Sql = @"ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS server_id integer;";

    /// <summary>
    /// V158 (#4961) adds <c>config.config_install_id</c>, one row. The install id is the eight characters that tell this
    /// install's Extended Events sessions from another install's on a shared server. It lives in the store because it must
    /// survive restarts and be the same for every part of the install. The row is pinned to <c>id = 1</c> like
    /// <c>config_alert_settings</c>, with a CHECK for eight lowercase hex digits (an id read back in another case would name a
    /// different session on a case-sensitive collation).
    ///
    /// <para>The binding is the cluster's <c>system_identifier</c> and the store database's OID, which a physical copy keeps
    /// and a different store does not. A row whose binding does not match the store makes the service create a new id and log
    /// one Warning naming both. The old id's sessions are left alone because that install may still run. Neither value is a
    /// host name (a recreated container is still the same store). The OID is NOT NULL because every login can read it. The
    /// cluster id is nullable because a managed or hardened server can revoke <c>pg_control_system()</c> (default-granted,
    /// checked on PostgreSQL 18). The OID always counts in the comparison, the cluster id only when both sides have one.</para>
    ///
    /// <para>DDL only. The service inserts the row at start, after migrations and before any worker
    /// (<c>INSERT ... ON CONFLICT DO NOTHING</c>, then a read), so two simultaneous starts make one row. No GRANT
    /// (provisioning's blanket config-schema grants re-run each start), no trigger (the id only changes at start), no read
    /// carve (neither value is a secret).</para>
    /// </summary>
    private const string V158Sql = @"
/* V158: the install id (#4961), one row, made by the service at start. Schema-qualified config.* like every rung. */
CREATE TABLE IF NOT EXISTS config.config_install_id (
    id smallint NOT NULL PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    install_id text NOT NULL CONSTRAINT ck_config_install_id_format CHECK (install_id ~ '^[0-9a-f]{8}$'),
    system_identifier bigint,
    database_oid bigint NOT NULL,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);";

    /// <summary>
    /// V159 adds <c>table_oid</c> and <c>server_major</c> to <c>config.config_install_id</c>, two more bindings (#4961).
    ///
    /// <para>A managed major upgrade runs <c>pg_upgrade</c>, which makes a new <c>system_identifier</c>, so V158's binding
    /// made a new id on every upgrade. <c>pg_upgrade</c> keeps the database OID and each table OID
    /// (<see cref="StoreInstallId.IsSameStore"/> cites the sources) and raises the major, while dump and restore gets new
    /// OIDs. OIDs restart at the same number after every <c>initdb</c>, so a row copied into a fresh install of the same
    /// version can match both. The major tells that copy from an upgrade. The service keeps the id through a changed cluster
    /// id only when both OIDs match and the major rose, then rebinds the row.</para>
    ///
    /// <para>Nullable, DDL only, one statement so the two columns arrive together. They are not backfilled because both are
    /// cluster facts the service reads at start. Until then a row without a table OID is compared by the old rule. No GRANT
    /// (table-level grants cover new columns), no trigger.</para>
    /// </summary>
    private const string V159Sql = @"
ALTER TABLE config.config_install_id
    ADD COLUMN IF NOT EXISTS table_oid bigint,
    ADD COLUMN IF NOT EXISTS server_major integer;";

    /// <summary>
    /// V160 (#4938) adds <c>config.config_collector_run_times</c>: an optional run time for a collector that runs daily or
    /// less often, so a heavy one runs in a quiet hour.
    ///
    /// <para>It is its own table because released viewers rewrite the schedules table: a schedule Save deletes a scope's
    /// <c>config_collector_schedules</c> rows and reinserts them with a fixed column list, and every released viewer
    /// connects to a newer store. A column there would reset to NULL on each Save. No row means no run time.</para>
    ///
    /// <para>The value is minutes after midnight on the monitored server's clock, 0 to 1439. The table mirrors the schedules
    /// table: <c>server_id</c> NULL is fleet-wide, one fleet row and one server row per collector (two partial unique
    /// indexes, since a primary key cannot span a nullable column), server row over fleet row. -1 is allowed on a server row
    /// only: it means no fixed time on this server and stops a fleet-wide time, the way an empty array stops a fleet-wide
    /// database scope. The service judges whether a time applies (the effective interval must be whole days) at resolve time,
    /// not the CHECK.</para>
    ///
    /// <para>DDL only and idempotent. No GRANT (blanket config grants re-run each start). It carries V17's reload beacon
    /// trigger. No foreign key to the server registry, as the schedules table has none, so a removed server's run time
    /// stays harmlessly. No Lite twin: Lite keeps schedules in a JSON file.</para>
    /// </summary>
    private const string V160Sql = @"
/* V160 (#4938): a collector's optional run time, in its own table. Schema-qualified config.* like every rung. */
CREATE TABLE IF NOT EXISTS config.config_collector_run_times (
    server_id integer,
    collector_name text NOT NULL,
    run_at_minute smallint NOT NULL,
    CONSTRAINT ck_config_collector_run_times_range CHECK (run_at_minute BETWEEN 0 AND 1439 OR (run_at_minute = -1 AND server_id IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_config_collector_run_times_fleet
    ON config.config_collector_run_times (collector_name) WHERE server_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_config_collector_run_times_server
    ON config.config_collector_run_times (server_id, collector_name) WHERE server_id IS NOT NULL;

DROP TRIGGER IF EXISTS trg_bump_collector_run_times ON config.config_collector_run_times;
CREATE TRIGGER trg_bump_collector_run_times
    AFTER INSERT OR UPDATE OR DELETE ON config.config_collector_run_times
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V161 (#5094) adds <c>collect.query_store_top_daily</c> and <c>collect.query_store_top_daily_built</c>, a per-day summary
    /// of <c>collect.query_store_interval_wide</c> that <c>get_query_store_top</c>'s long windows read for whole UTC days.
    ///
    /// <para>Approximate by design: a day is built once after it ends (and once more a day later), so a later change to a
    /// summarized row is missed and a row whose collection time moves into the next day can count in both days for about a
    /// day. Each averaged column keeps a sum and a non-NULL count (<c>_sum</c>, <c>_n</c>) so a reader recombines the
    /// unweighted mean as <c>SUM(_sum) / NULLIF(SUM(_n), 0)</c> and says so in its answer. The service owns every write.</para>
    ///
    /// <para>Plain tables, not hypertables: the builder deletes and re-inserts a whole day, which a compressed chunk would not
    /// allow. The unique index is <c>NULLS NOT DISTINCT</c> because <c>replica_role</c>, <c>module_name</c> and others are NULL
    /// for most rows. The built table records which days are built, at which pass, and how many rows the build read. No GRANT
    /// (the <c>collect</c> blanket SELECT covers it) and every statement is <c>IF NOT EXISTS</c>.</para>
    /// </summary>
    private const string V161Sql = @"
/* V161 (#5094): the daily summary for get_query_store_top's long windows. APPROXIMATE by design: a day is summarized
   after it ends, so a late change to a summarized day is missed. The builder owns every write. Schema-qualified
   collect.* like every rung; plain tables; timestamps are naive UTC. */
CREATE TABLE IF NOT EXISTS collect.query_store_top_daily
(
    server_id integer NOT NULL,
    day date NOT NULL,
    database_name text,
    query_id bigint,
    plan_id bigint,
    query_hash text,
    execution_type_desc text,
    replica_role text,
    module_name text,
    interval_rows bigint NOT NULL,
    execution_count_sum numeric,
    avg_duration_us_sum numeric,
    avg_duration_us_n bigint NOT NULL,
    avg_cpu_time_us_sum numeric,
    avg_cpu_time_us_n bigint NOT NULL,
    avg_logical_io_reads_sum numeric,
    avg_logical_io_reads_n bigint NOT NULL,
    avg_logical_io_writes_sum numeric,
    avg_logical_io_writes_n bigint NOT NULL,
    avg_physical_io_reads_sum numeric,
    avg_physical_io_reads_n bigint NOT NULL,
    avg_rowcount_sum numeric,
    avg_rowcount_n bigint NOT NULL,
    last_execution_time_max timestamp,
    query_plan_hash_max text,
    first_execution_time_min timestamp
);

/* NULLS NOT DISTINCT: replica_role, module_name and the other key columns are NULL for most rows, and two NULLs must
   be the same group. */
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_store_top_daily
ON collect.query_store_top_daily
(
    server_id,
    day,
    database_name,
    query_id,
    plan_id,
    query_hash,
    execution_type_desc,
    replica_role,
    module_name
)
NULLS NOT DISTINCT;

/* Which days are built, at which pass (1 = early, 2 = final), when, and how many wide-table rows the build read. */
CREATE TABLE IF NOT EXISTS collect.query_store_top_daily_built
(
    server_id integer NOT NULL,
    day date NOT NULL,
    pass smallint NOT NULL,
    built_at timestamp NOT NULL,
    source_rows bigint NOT NULL,
    CONSTRAINT pk_query_store_top_daily_built PRIMARY KEY (server_id, day)
);";

    /// <summary>
    /// V162 (#5097) adds <c>collect.slow_reads</c>: one row per read that ran long or ended in a timeout, error or limit.
    /// Internal self-telemetry like <c>collect.read_latency</c> (V148) and <c>collect.collector_stall_probes</c> (V112), absent
    /// from <c>CollectorCatalog.All</c>. The writer pays for retention and the row cap itself, so no outcome CHECK and no
    /// sweep entry.
    /// </summary>
    private const string V162Sql = @"
CREATE TABLE IF NOT EXISTS collect.slow_reads
(
    slow_read_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    read_time timestamp NOT NULL,
    surface text NOT NULL,
    route text NOT NULL,
    outcome text NOT NULL,
    total_ms integer NOT NULL,
    server_id integer,
    window_start timestamp,
    window_end timestamp,
    arguments jsonb NOT NULL,
    arguments_truncated boolean NOT NULL,
    source text,
    source_reason text,
    statements jsonb NOT NULL,
    statement_count integer NOT NULL,
    statements_truncated boolean NOT NULL,
    error_class text,
    row_count bigint
);

/* Newest-first read and the retention sweep are both by time; the id breaks ties in the read's total order. */
CREATE INDEX IF NOT EXISTS idx_slow_reads_time
    ON collect.slow_reads(read_time, slow_read_id);";

    /// <summary>
    /// V163 (#5097) adds the store's own statement history: an hourly per-statement delta record of its
    /// <c>pg_stat_statements</c>, readable across a store restart, a service restart, <c>pg_stat_statements_reset()</c> and the
    /// nightly upgrade.
    ///
    /// <para>Not a collector: the store has no <c>servers</c> row or <c>server_id</c>, and self-telemetry stays out of
    /// <c>CollectorCatalog.All</c> (V111), which also keeps hypertable conversion and the catalog purge off these plain tables.
    /// The hourly store self-metrics tick writes them and the writer keeps 90 days (statement ids change with a major upgrade).</para>
    ///
    /// <para>The baseline table exists because a top-N history cannot re-seed from stored rows after a restart: a statement
    /// outside last hour's top N has no stored previous row. So the previous cumulative counters live in
    /// <c>config.store_statement_baseline</c> and the delta is computed in SQL. It is state, so it sits in <c>config</c> where
    /// no purge ages it out (like <c>config.store_log_read_marker</c>), and provisioning re-grants it.</para>
    ///
    /// <para>No statement text is stored, only the role and query id, so a row never holds text the reader function would
    /// withhold. Reading the columns: <c>max_exec_ms</c> is cumulative since the entry started, so it cannot be differenced.
    /// <c>first_seen</c> can be an upper bound (an entry missing from the baseline is credited its whole lifetime). An entry
    /// evicted and re-added undercounts with no flag, and <c>dealloc_delta</c> is the hint. <c>statements_seen</c> is 0 on a
    /// <c>rebaselined</c> capture. No Lite twin (DuckDB has no <c>pg_stat_statements</c>).</para>
    /// </summary>
    private const string V163Sql = @"
CREATE TABLE IF NOT EXISTS collect.store_statement_captures
(
    capture_time timestamp NOT NULL,
    interval_seconds integer,
    stats_reset timestamp,
    dealloc bigint,
    dealloc_delta bigint,
    statements_seen integer NOT NULL,
    statements_kept integer NOT NULL,
    hidden_statements integer NOT NULL,
    outcome text NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_store_statement_captures_time
    ON collect.store_statement_captures(capture_time);

CREATE TABLE IF NOT EXISTS collect.store_statement_history
(
    capture_time timestamp NOT NULL,
    interval_seconds integer NOT NULL,
    role_name text NOT NULL,
    queryid bigint NOT NULL,
    delta_calls bigint NOT NULL,
    delta_total_exec_ms double precision NOT NULL,
    delta_rows bigint NOT NULL,
    delta_shared_blks_hit bigint NOT NULL,
    delta_shared_blks_read bigint NOT NULL,
    delta_temp_blks_written bigint NOT NULL,
    max_exec_ms double precision,
    first_seen boolean NOT NULL,
    entry_restarted boolean NOT NULL,
    reset_in_interval boolean NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_store_statement_history_time
    ON collect.store_statement_history(capture_time);

CREATE INDEX IF NOT EXISTS idx_store_statement_history_query
    ON collect.store_statement_history(queryid, capture_time);

CREATE TABLE IF NOT EXISTS config.store_statement_baseline
(
    role_name text NOT NULL,
    queryid bigint NOT NULL,
    calls bigint NOT NULL,
    total_exec_ms double precision NOT NULL,
    rows_returned bigint NOT NULL,
    shared_blks_hit bigint NOT NULL,
    shared_blks_read bigint NOT NULL,
    temp_blks_written bigint NOT NULL,
    captured_at timestamp NOT NULL,
    CONSTRAINT pk_store_statement_baseline PRIMARY KEY (role_name, queryid)
);";

    /// <summary>
    /// V164 (#4605) adds the hourly row-count ledger of <c>collect.query_stats</c> and its one-row state table, so the
    /// hourly-edges read's count guard reads a few thousand ledger rows instead of scanning millions to compare counts. The
    /// reasoning is on <see cref="QueryStatsHourLedger"/>, which the rung embeds.
    ///
    /// <para>Both tables are empty when created. The rung inserts only the state row: <c>counted_since</c>, the next whole hour,
    /// below which a reader stays on raw. Plain tables, not collectors, no GRANT (blanket SELECT plus owner-scoped default
    /// privileges, re-asserted each start by <c>DarlingManagedRoles</c> and by <c>tools/provision-roles.sql</c>). No Lite twin
    /// (DuckDB has no continuous aggregates).</para>
    /// </summary>
    private const string V164Sql = QueryStatsHourLedger.CreateSql;

    /// <summary>
    /// V300 (#9357) is V164's ledger for <c>collect.procedure_stats</c>: <c>collect.procedure_stats_hour_ledger</c> and its
    /// state table, compared by the hourly-plus-raw-edges read against <c>collect.procedure_stats_interval_hourly</c>. See
    /// <see cref="ProcedureStatsHourLedger"/>, which the rung embeds. Numbered V300 because #9350 took V299.
    /// </summary>
    private const string V300Sql = ProcedureStatsHourLedger.CreateSql;

    /// <summary>
    /// V165 (#5366) adds the tables for the service's published password key: <c>config.password_key</c>,
    /// <c>config.password_key_service</c>, <c>config.legacy_secret_pin</c> and the one-row
    /// <c>config.legacy_secret_pin_marker</c> (seeded <c>pending</c>). See <see cref="PasswordKeyTables"/>, which the rung embeds.
    ///
    /// <para>Only the store owner writes them: a row trigger and a TRUNCATE trigger refuse any other session. Provisioning
    /// revokes all privileges from PUBLIC, admin, viewer and mcp (so none can add a trigger or foreign key) and drops any
    /// already there. The pin tables have row security on with no policy. No Lite twin.</para>
    /// </summary>
    private const string V165Sql = PasswordKeyTables.CreateSql;

    /// <summary>
    /// V166 adds <c>pagerduty_auto_resolve</c> to <c>config.config_notification</c>, non-null FALSE so existing rows keep not
    /// auto-resolving. With it on, the closing edge of an edge-type pair becomes a <c>resolve</c> (see
    /// <c>WebhookAlertService.BuildPagerDutyPayload</c>, via <c>IAlertSettings.PagerDutyAutoResolve</c>). Non-secret, so unlike
    /// the routing key it stays in the read-only roles' SELECT grants
    /// (<c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>, <c>Darling/tools/provision-roles.sql</c>).
    /// </summary>
    private const string V166Sql = @"
ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS pagerduty_auto_resolve boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V167 (#5456) records which old-format saved passwords were in the store at the upgrade:
    /// <c>config.legacy_secret_pin_candidate</c>, with each stored value's hash and the connection columns it is saved for. See
    /// <see cref="LegacyPinCandidateTables"/>, which the rung embeds. The table and its two owner-only triggers come first and
    /// the values are recorded after them in the same transaction, only while the one-time pin step is open. It is a new rung
    /// because a store already at 165 does not rerun V165. No Lite twin.
    /// </summary>
    private const string V167Sql = LegacyPinCandidateTables.CreateSql + "\n\n" + LegacyPinCandidateTables.CaptureSql;

    /// <summary>
    /// V168 (#5448) adds <c>collect.plan_regression_daily</c> and <c>collect.plan_regression_daily_built</c>: per-day per-plan
    /// totals PLAN_REGRESSION reads for closed days instead of re-aggregating 14 days of
    /// <c>collect.query_store_interval_latest</c>, plus the trigger that marks a day stale when a late row lands in it.
    ///
    /// <para>Totals, not averages: a day holds the execution count and the SUMS of <c>avg_cpu_time_us * execution_count</c> and
    /// <c>avg_duration_us * execution_count</c>, so summing days then dividing equals the single 14-day aggregate. The row day is
    /// the day of <c>last_execution_time</c> (naive UTC), the column the read filters on. <c>query_plan_hash</c> is in the unique
    /// key, and the index is <c>NULLS NOT DISTINCT</c> because <c>database_name</c>, <c>replica_role</c> and others are NULL
    /// for some rows.</para>
    ///
    /// <para>The built table is the validity record. <c>late_seq</c> counts transactions that landed a late row on a day (the
    /// trigger bumps a (server, day) once per transaction because tens of thousands of bumps of one tuple in a transaction cost
    /// quadratic time). <c>built_seq</c> is the value read BEFORE aggregating, and a day is valid only while the two are equal,
    /// so a late row racing the build leaves it invalid. The trigger marks the day of <c>first_execution_time</c> and the next
    /// (<c>last_execution_time</c> can cross midnight), and fires only for rows at least a day old and no earlier than the start
    /// of the day 17 days back (today and yesterday are read live, older rows are never read). The <c>WHEN</c> reads <c>NEW</c>
    /// only because PostgreSQL forbids a subquery there.</para>
    ///
    /// <para>Plain tables because the builder deletes and re-inserts whole days, which a compressed chunk would not allow. The
    /// trigger function is SECURITY INVOKER, pins <c>search_path</c> to <c>pg_catalog, pg_temp</c> and schema-qualifies every
    /// name. No GRANT (the <c>collect</c> blanket SELECT covers it). V153's index on <c>first_execution_time</c> serves the
    /// retention purge but not the per-day builds, which bound <c>server_id</c> too. That <c>(server_id, first_execution_time)</c>
    /// btree is built in the background (#5507, <c>QueryStoreBackgroundIndexes.LatestServerFirstExec</c>) because a rung's build
    /// would run in the startup transaction and could pass the migration silence limit on a large store.</para>
    /// </summary>
    private const string V168Sql = @"
/* V168 (#5448): per-day per-plan totals for PLAN_REGRESSION's closed days, and the trigger that marks a day stale when
   a late row lands in it. Naive UTC throughout. The builder (the service) owns every write to the first table; the
   function writes only plan_regression_daily_built, the rung's own bookkeeping table. */
CREATE TABLE IF NOT EXISTS collect.plan_regression_daily
(
    server_id integer NOT NULL,
    day date NOT NULL,
    database_name text,
    query_id bigint,
    plan_id bigint,
    replica_role text,
    query_plan_hash text,
    execs numeric,
    cpu_us_sum numeric,
    dur_us_sum numeric,
    last_exec timestamp,
    is_forced_plan boolean,
    force_failure_count bigint
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_plan_regression_daily
ON collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash)
NULLS NOT DISTINCT;

CREATE TABLE IF NOT EXISTS collect.plan_regression_daily_built
(
    server_id integer NOT NULL,
    day date NOT NULL,
    late_seq bigint NOT NULL DEFAULT 0,
    built_seq bigint,
    built_at timestamp,
    source_rows bigint,
    CONSTRAINT pk_plan_regression_daily_built PRIMARY KEY (server_id, day)
);

CREATE OR REPLACE FUNCTION collect.plan_regression_daily_mark_late() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $f$
/* A (server, day) is bumped at most once per transaction. The apply is one statement, so tens of
   thousands of late rows would otherwise run ON CONFLICT DO UPDATE on the same one or two built rows, and each update
   leaves another version of that tuple inside the one transaction: every conflict check after it walks the whole chain
   (166 buffers at 30,000 versions against 4 on a fresh row), and the batch grows quadratically. One bump is enough:
   the builder reads late_seq before it aggregates, and the batch's rows commit together with the bump. The pairs
   already bumped are kept in a transaction-local setting (set_config(.., true)), which a rolled-back savepoint undoes
   together with the bump it recorded, and which the function's own SET search_path does not touch. Each key is
   server_id:day-number between commas, so one lookup is a substring test; the 17-day clamp keeps the list to at most
   17 pairs per server. After a commit the setting reads back as an empty string, not NULL. */
DECLARE
    d integer := NEW.first_execution_time::date - DATE '2000-01-01';
    marked text := coalesce(nullif(current_setting('darling.plan_regression_marked', true), ''), ',');
    k0 text := ',' || NEW.server_id || ':' || d || ',';
    k1 text := ',' || NEW.server_id || ':' || (d + 1) || ',';
    new0 boolean := position(k0 in marked) = 0;
    new1 boolean := position(k1 in marked) = 0;
BEGIN
    IF NOT (new0 OR new1) THEN
        RETURN NULL;
    END IF;

    INSERT INTO collect.plan_regression_daily_built AS b (server_id, day, late_seq)
    SELECT NEW.server_id, v.d, 1
    FROM (VALUES (NEW.first_execution_time::date, new0), (NEW.first_execution_time::date + 1, new1)) AS v (d, fresh)
    WHERE v.fresh
    ON CONFLICT (server_id, day) DO UPDATE SET late_seq = b.late_seq + 1;

    PERFORM set_config('darling.plan_regression_marked',
        marked || CASE WHEN new0 THEN substr(k0, 2) ELSE '' END || CASE WHEN new1 THEN substr(k1, 2) ELSE '' END, true);
    RETURN NULL;
END
$f$;

DROP TRIGGER IF EXISTS trg_plan_regression_daily_late ON collect.query_store_interval_latest;
CREATE TRIGGER trg_plan_regression_daily_late
    AFTER INSERT OR UPDATE ON collect.query_store_interval_latest
    FOR EACH ROW
    WHEN (NEW.first_execution_time < date_trunc('day', now() AT TIME ZONE 'UTC') - interval '1 day'
          AND NEW.first_execution_time >= date_trunc('day', now() AT TIME ZONE 'UTC') - interval '17 days')
    EXECUTE FUNCTION collect.plan_regression_daily_mark_late();";

    /// <summary>
    /// V169 (#5452) adds the per-server AWS role to <c>config.config_monitored_servers</c>: <c>aws_role_arn</c> (the IAM role
    /// assumed to reach an RDS or Aurora target), the optional <c>aws_external_id</c>, and <c>aws_external_id_set</c>, a stored
    /// generated flag the read-only roles can SELECT instead of the ID. NULL in all three means the process's own credentials.
    ///
    /// <para>The constraint is a coarse backstop: it refuses an external ID with no role (a NULL role makes the CHECK false,
    /// not unknown), a role that is not an IAM role ARN, and an ID outside AWS's character set and length. Lengths are separate
    /// <c>char_length</c> terms because PostgreSQL regular expressions refuse a repeat count above 255. The exact rules live in
    /// <c>AwsRoleSettings</c>. Added behind a <c>pg_constraint</c> guard as V62 does, so a re-run is a no-op.</para>
    ///
    /// <para>The columns are classified in <c>DarlingManagedRoles.ViewerRestrictedConfigTables</c> (role and flag readable,
    /// external ID not) and in <c>Darling/tools/provision-roles.sql</c>. No Lite twin (Lite makes no AWS call).</para>
    /// </summary>
    private const string V169Sql = @"
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS aws_role_arn text;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS aws_external_id text;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS aws_external_id_set boolean
    GENERATED ALWAYS AS (aws_external_id IS NOT NULL) STORED;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'config_monitored_servers_aws_role_check'
                     AND conrelid = 'config.config_monitored_servers'::regclass) THEN
        ALTER TABLE config.config_monitored_servers
            ADD CONSTRAINT config_monitored_servers_aws_role_check CHECK (
                (aws_external_id IS NULL OR aws_role_arn IS NOT NULL)
                AND (aws_role_arn IS NULL OR (aws_role_arn ~ '^arn:aws(-[a-z]+)*:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$'
                                              AND char_length(aws_role_arn) <= 2048))
                AND (aws_external_id IS NULL OR (aws_external_id ~ '^[A-Za-z0-9_+=,.@:/-]+$'
                                                 AND char_length(aws_external_id) BETWEEN 2 AND 1224)));
    END IF;
END $$;";

    /// <summary>
    /// V170 (#5495) adds <c>collect.pg_io_stats_hourly</c> and <c>collect.pg_io_stats_hourly_state</c>, the hourly rollup of
    /// differenced PostgreSQL I/O counters that <c>get_pg_io_stats</c> and the viewer's I/O tab read for long windows. See
    /// <see cref="PgIoStatsHourly"/>, which the rung embeds. Both tables are empty when created: the hourly tick fills them
    /// (<see cref="PgIoStatsHourlyBuilder"/>, at most <see cref="PgIoStatsHourlyBuilder.TickBudget"/> per tick) and a read stays
    /// on raw rows until its window is covered. No Lite twin (Lite has no PostgreSQL targets).
    /// </summary>
    private const string V170Sql = PgIoStatsHourly.CreateSql;

    /// <summary>
    /// V179 (#5640) is everything the Client Timeouts alert needs in the store. (1) <c>collect.attention_events</c>, the
    /// <c>AttentionCollector</c> table: a <c>count</c> row per run whose event_counter delta is above zero (event_time NULL)
    /// plus one <c>sample</c> row per kept ring-buffer event (attention_count 0). It stays a plain table on every store
    /// (<c>ICollectorSchemaInfo.StaysPlainTable</c>) because a 73rd hypertable is a grid decision (#3035, #3044, #3107) and the
    /// volume is low. A fresh store gets it from V1's catalog walk and the CREATE no-ops there. (2)
    /// <c>config.config_mute_rules.client_app_pattern</c>, the client-application match (nullable text, like V157's
    /// <c>server_id</c>). (3) Alert settings <c>client_timeouts_enabled</c> (<c>FALSE</c>: the alert ships off until its bars are
    /// checked against field captures), <c>client_timeouts_warning_per_minute</c> (10) and
    /// <c>client_timeouts_critical_per_minute</c> (60), attentions per minute averaged over three minutes. The defaults are a
    /// guess, not a measured rate, and are literals because a migration's text is frozen at the version it ships in. No CHECK
    /// on the bounds, no reload beacon (V17's trigger covers the settings row), no GRANT. Catalog-only and idempotent. Lite
    /// twin: the DuckDB bump to schema 68.
    /// </summary>
    private const string V179Sql = @"
CREATE TABLE IF NOT EXISTS collect.attention_events (
    attention_event_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    event_time timestamp,
    event_kind text,
    attention_count bigint,
    database_name text,
    client_app_name text,
    client_hostname text,
    session_id integer,
    request_id integer,
    interrupt_duration_us bigint,
    statement_fingerprint text,
    statement_text text
);

CREATE INDEX IF NOT EXISTS idx_attention_events_time ON collect.attention_events(server_id, collection_time);

ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS client_app_pattern text;

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS client_timeouts_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS client_timeouts_warning_per_minute integer NOT NULL DEFAULT 10,
    ADD COLUMN IF NOT EXISTS client_timeouts_critical_per_minute integer NOT NULL DEFAULT 60;";

    /// <summary>
    /// V176 (#5638) adds <c>collect.procedure_stats_totals</c>, the per-collection totals of <c>collect.procedure_stats</c> that
    /// the raw procedure duration trend reads instead of every row. The collector writes it in the COPY's own transaction
    /// (<c>ProcedureStatsTotalsWriter</c>). See <see cref="ProcedureStatsTotals"/>, which the rung embeds. Empty when created,
    /// no backfill: an earlier collection has no totals row and the read keeps reading its rows. Plain table, not a collector, no
    /// grant change, no Lite twin.
    /// </summary>
    private const string V176Sql = ProcedureStatsTotals.CreateSql;

    /// <summary>
    /// V177 (#5641) adds the Runnable Queue alert's settings to <c>config.config_alert_settings</c>:
    /// <c>runnable_queue_enabled</c> (<c>boolean NOT NULL DEFAULT TRUE</c>) and the bars
    /// <c>runnable_queue_warning_per_scheduler</c> (8) and <c>runnable_queue_critical_per_scheduler</c> (16). The defaults are
    /// <c>RunnableQueueEvaluator.DefaultWarningPerScheduler</c> / <c>DefaultCriticalPerScheduler</c>, written as literals because a
    /// migration's text is frozen at the version it ships in. The rung's defaults-pin test holds them equal.
    ///
    /// <para>No CHECK on the bounds, as V119/V120/V122/V124/V126: the floor (Warning at least 1, Critical never below Warning) is
    /// the <c>update_alert_settings</c> write bound and <c>DarlingAlertSettings</c>' read-side clamp. No reload beacon of its own
    /// (V17's <c>trg_bump_alert_settings</c> covers any write here). No GRANT (table-level grants, no column carve). No Lite twin
    /// (settings-file keys).</para>
    /// </summary>
    private const string V177Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS runnable_queue_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS runnable_queue_warning_per_scheduler integer NOT NULL DEFAULT 8,
    ADD COLUMN IF NOT EXISTS runnable_queue_critical_per_scheduler integer NOT NULL DEFAULT 16;";

    /// <summary>
    /// V178 (#5684) adds <c>collect.query_store_watermarks</c> and <c>collect.query_store_watermarks_coverage</c>: one row per
    /// (server, database, collection_time) with that key's <c>MAX(last_execution_time)</c>, so the Query Store per-database
    /// watermark seed read touches a few dozen rows instead of every <c>query_store_stats</c> row of the last three hours. The
    /// collector writes it in the COPY's own transaction behind a savepoint (<c>QueryStoreWatermarks.TryUpsertBatchAsync</c>).
    /// See <see cref="QueryStoreWatermarks"/>, which the rung embeds.
    ///
    /// <para>Empty when created, except one coverage row holding the store's clock when the rung ran (kept on a re-run), before
    /// which a reader treats the data as raw's. Plain table, not a collector, no Lite twin.</para>
    /// </summary>
    private const string V178Sql = QueryStoreWatermarks.CreateSql;

    /// <summary>
    /// V181 (#5750) lets a notification route be scoped to one server or a tag and its subtree.
    /// <c>config.config_notification_routes</c> gains the nullable <c>scope_server_id</c> and <c>scope_tag_id</c> (a
    /// <c>config.server_tags</c> id), a CHECK that at most one is set, and a CHECK that the match <c>*</c> (the lowest metric
    /// level, ruling 4) appears only on a scoped route. Stored rows keep both NULL and stay fleet-wide.
    ///
    /// <para>No foreign key and no ON DELETE action: a route whose server or tag is removed must stay as written and show as
    /// orphaned. A cascade would delete it and <c>ON DELETE SET NULL</c> would silently widen it to fleet-wide. The service marks
    /// it orphaned at load and the router matches it to nothing.</para>
    ///
    /// <para>The <c>*</c> CHECK is NOT VALID so a store holding an unscoped <c>*</c> row (a literal metric name that matched
    /// nothing) still migrates. The router never matches such a row.</para>
    ///
    /// <para>The reload beacon (<c>config.config_bump_version</c>) fires on the routes table and <c>config_monitored_servers</c>,
    /// but V32 gave the tag tables none. A scoped route depends on both, so this rung adds V117's trigger shape to
    /// <c>config.server_tags</c> and <c>config.server_tag_map</c>, and a tag edit bumps <c>config_service.config_version</c>.</para>
    ///
    /// <para>Catalog-only and idempotent. No GRANT: the read roles' column-level SELECT is provisioning's
    /// (<c>DarlingManagedRoles</c>, mirrored in <c>Darling/tools/provision-roles.sql</c>) and both columns are non-secret. Lite
    /// twin: the DuckDB step at schema 69.</para>
    /// </summary>
    private const string V181Sql = @"
ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS scope_server_id integer,
    ADD COLUMN IF NOT EXISTS scope_tag_id integer;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_config_notification_routes_one_scope'
                     AND conrelid = 'config.config_notification_routes'::regclass) THEN
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_one_scope
            CHECK (scope_server_id IS NULL OR scope_tag_id IS NULL);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_config_notification_routes_wildcard_scoped'
                     AND conrelid = 'config.config_notification_routes'::regclass) THEN
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_wildcard_scoped
            CHECK (btrim(metric_match) <> '*' OR scope_server_id IS NOT NULL OR scope_tag_id IS NOT NULL) NOT VALID;
    END IF;
END $$;

DROP TRIGGER IF EXISTS trg_bump_server_tags ON config.server_tags;
CREATE TRIGGER trg_bump_server_tags
    AFTER INSERT OR UPDATE OR DELETE ON config.server_tags
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

DROP TRIGGER IF EXISTS trg_bump_server_tag_map ON config.server_tag_map;
CREATE TRIGGER trg_bump_server_tag_map
    AFTER INSERT OR UPDATE OR DELETE ON config.server_tag_map
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V182 (#5506) gives <c>collect.read_latency</c> what a capacity question needs: <c>window_band</c> (<c>1h</c>, <c>24h</c>,
    /// <c>7d</c>, <c>7d+</c> or <c>none</c> for a read with no window), <c>max_in_flight</c> (most reads in progress when a read of
    /// the key started, in the hour) and <c>wait_total_ms</c> (time the key's reads waited for a store connection). The band joins
    /// the primary key so a 1-hour and a 7-day read of one route do not share a histogram. <c>collect.slow_reads</c> gains the
    /// nullable <c>in_flight</c> and <c>wait_ms</c>.
    ///
    /// <para>Existing rows get the column defaults (<c>none</c>, 0, 0) and stay unique under the new key. V148's
    /// <c>read_latency_pkey</c> is dropped and re-added only while it does not name <c>window_band</c>, so a second run does
    /// nothing. The table holds at most 90 days of hourly rows, so the index rebuild is small. No Lite twin.</para>
    /// </summary>
    private const string V182Sql = @"
ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS window_band text NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS max_in_flight integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS wait_total_ms bigint NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS
       (
           SELECT 1
           FROM pg_constraint AS c
           JOIN pg_attribute AS a
             ON a.attrelid = c.conrelid
            AND a.attnum = ANY (c.conkey)
           WHERE c.conrelid = 'collect.read_latency'::regclass
           AND   c.contype = 'p'
           AND   a.attname = 'window_band'
       )
    THEN
        ALTER TABLE collect.read_latency DROP CONSTRAINT IF EXISTS read_latency_pkey;
        ALTER TABLE collect.read_latency
            ADD CONSTRAINT read_latency_pkey PRIMARY KEY (metric_time, surface, route, outcome, window_band);
    END IF;
END $$;

ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS in_flight integer,
    ADD COLUMN IF NOT EXISTS wait_ms bigint;";

    /// <summary>
    /// V183 (#5793) records who made each read, with no personal data. <c>collect.slow_reads</c> gains the nullable <c>caller</c>
    /// (an MCP client's name and version, its User-Agent product token, or <c>web:</c> plus a salted hash of the web session key)
    /// and <c>collect.read_latency</c> gains <c>distinct_callers</c>. The caller stays out of the hourly key, which would multiply
    /// its rows by the number of clients. Existing rows get NULL and 0, and both <c>ADD COLUMN</c>s are idempotent and do not
    /// rewrite the table. No Lite twin.
    /// </summary>
    private const string V183Sql = @"
ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS caller text;

ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS distinct_callers integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V187 (#5825) lets alert resolutions go to the channels that got the fire, opt-in per channel.
    /// <c>config.config_notification</c> gains four fleet flags (<c>slack_send_resolutions</c>, <c>teams_send_resolutions</c>,
    /// <c>generic_send_resolutions</c>, <c>email_send_resolutions</c>), non-null FALSE. <c>config.config_notification_routes</c>
    /// gains the nullable <c>send_resolutions</c>: NULL follows the channel's flag, TRUE or FALSE overrides it for that route.
    /// <c>config.config_alert_log</c> gains <c>resolution_sent_at</c> (UTC), <c>resolution_channels</c> and
    /// <c>resolution_outcome</c>, NULL on every row no resolution was sent for.
    ///
    /// <para>Catalog-only and idempotent. No GRANT: the read roles' column-level SELECT is provisioning's
    /// (<c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>, <c>Darling/tools/provision-roles.sql</c>), all new columns are
    /// non-secret, and the alert log keeps its table-wide SELECT. No Lite twin (#5825 decision 4: Lite shows a tray
    /// notification).</para>
    /// </summary>
    private const string V187Sql = @"
ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS slack_send_resolutions boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS teams_send_resolutions boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS generic_send_resolutions boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS email_send_resolutions boolean NOT NULL DEFAULT FALSE;

ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS send_resolutions boolean;

ALTER TABLE config.config_alert_log
    ADD COLUMN IF NOT EXISTS resolution_sent_at timestamp,
    ADD COLUMN IF NOT EXISTS resolution_channels text,
    ADD COLUMN IF NOT EXISTS resolution_outcome text;";

    /// <summary>
    /// V186 (#5810) adds <c>collect.collection_log_hourly</c>, the hourly rollup of <c>collect.collection_log</c> that
    /// <c>get_collection_health</c> reads for the closed hours of its 7-day window. One row per (server, collector, closed hour)
    /// holds every decomposable aggregate the read computes plus <c>duration_histogram</c> (timed runs per slot of the shared
    /// duration bounds, for a bucketed p95). A plain table the service's hourly pass fills (its first pass backfills the window)
    /// and keeps about 7 days. The <c>hour_start</c> index serves that pass's newest-hour lookup and retention DELETE. A rewind
    /// is a DROP TABLE.
    /// </summary>
    private const string V186Sql = @"
CREATE TABLE IF NOT EXISTS collect.collection_log_hourly
(
    server_id integer NOT NULL,
    collector_name text NOT NULL,
    hour_start timestamp NOT NULL,
    total_runs integer NOT NULL,
    success_count integer NOT NULL,
    error_count integer NOT NULL,
    permission_denied_count integer NOT NULL,
    yield_count integer NOT NULL,
    abandoned_count integer NOT NULL,
    extension_missing_count integer NOT NULL,
    session_missing_count integer NOT NULL,
    note_count integer NOT NULL,
    runs_with_rows integer NOT NULL,
    rows_stored bigint NOT NULL,
    duration_sum bigint NOT NULL,
    duration_count integer NOT NULL,
    max_duration_ms integer,
    max_slowest_item_ms integer,
    last_success_time timestamp,
    last_run_time timestamp NOT NULL,
    last_error_time timestamp,
    last_failure_text_time timestamp,
    last_note_time timestamp,
    last_denied_time timestamp,
    last_non_skip_time timestamp,
    last_productive_time timestamp,
    last_streak_break_time timestamp,
    duration_histogram integer[] NOT NULL,
    CONSTRAINT pk_collection_log_hourly PRIMARY KEY (server_id, collector_name, hour_start)
);

CREATE INDEX IF NOT EXISTS idx_collection_log_hourly_hour ON collect.collection_log_hourly (hour_start);";

    /// <summary>
    /// V188 (#5821) adds <c>current_value</c>, <c>threshold_value</c>, <c>muted</c>, <c>detail_text</c> and <c>context_json</c>
    /// to <c>config.investigation_request_alerts</c>, the values the brief's alerts section reads. An alert with an agent route
    /// opens or joins its request before its page is sent, and its history row is written after the send, so an agent that claims
    /// mid-send would find no history row. The link rows carry the values instead. All nullable with no default (catalog-only), so
    /// older link rows keep NULLs. No GRANT, no Lite twin (Lite has no investigation store).
    /// </summary>
    private const string V188Sql = @"
ALTER TABLE config.investigation_request_alerts
    ADD COLUMN IF NOT EXISTS current_value double precision,
    ADD COLUMN IF NOT EXISTS threshold_value double precision,
    ADD COLUMN IF NOT EXISTS muted boolean,
    ADD COLUMN IF NOT EXISTS detail_text text,
    ADD COLUMN IF NOT EXISTS context_json text;";

    /// <summary>
    /// V190 (#5857) adds <c>collect.store_metrics.size_estimated</c>. The hourly self-metrics sweep sizes hypertables and
    /// continuous aggregates from the compression catalog, because exact sizes make a file call per chunk and their cost grew with
    /// the chunk count. One sweep a day (the first without an exact row in 23 hours) writes exact sizes. <c>true</c> marks an
    /// estimated row, <c>false</c> an exact one, NULL the earlier rows (exact). Nullable, no default, no backfill, no GRANT, no Lite
    /// twin (Lite sizes its own DuckDB file).
    /// </summary>
    private const string V190Sql = @"
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS size_estimated boolean;";

    /// <summary>
    /// V191 (#5909, Phase B of #5632) is the store for Level 2, where an agent may change alert settings. It is the only Phase B
    /// migration.
    ///
    /// <para>Levels: the route's <c>agent_level</c> CHECK widens from 0 to 1 to 0 to 2 and a request's <c>autonomy_level</c> from 1
    /// to 1 to 2. Both CHECKs are replaced in place under their own names only when the stored definition does not name level 2,
    /// and a stored row cannot violate a wider CHECK.</para>
    ///
    /// <para><c>config.config_service.agent_actions_enabled</c> defaults <c>true</c> (a constant default, so catalog-only). It is not
    /// a second opt-in, since a Level 2 route is the opt-in. It is the operator's switch to turn every agent change off.</para>
    ///
    /// <para><c>config.config_threshold_overrides</c> holds one value per server, database and threshold key, deleted with its
    /// server (foreign key, <c>ON DELETE CASCADE</c>). The unique index covers a NULL database through
    /// <c>coalesce(database_name, '')</c>. It joins the <c>config_version</c> reload beacon with V117's statement-level trigger
    /// shape. <c>request_id</c> has no foreign key because the override outlives the request. Overrides are configuration and never
    /// aged. <c>value</c> is <c>double precision</c>, the type of the store's own thresholds (<c>config_alert_log.threshold_value</c>
    /// and five <c>config_alert_settings</c> columns), so a fractional threshold fits and widening later would rewrite the table.
    /// Which keys Level 2 may touch is the engine registry's (#5910).</para>
    ///
    /// <para><c>config.investigation_feedback</c> holds a person's verdict on a report (right, partly or wrong), the corrected
    /// verdict, the step the agent missed, a comment and the author. It is one row per request per author, compared with
    /// <c>lower(author)</c>, the author held to <c>^[A-Za-z0-9._:-]{1,64}$</c> (as <c>claimed_by</c> and <c>agent_id</c>), the corrected
    /// verdict to the report verdicts and the text to 4000 characters. It is deleted with its request (<c>ON DELETE CASCADE</c>).</para>
    ///
    /// <para><c>config.investigation_requests.practice_of</c> is nullable with no foreign key: a practice request survives deletion
    /// of the request it replays. Grants are provisioning's (managed section 10e, provision-roles.sql step 3j) and default privileges
    /// cover new tables. No Lite twin.</para>
    /// </summary>
    private const string V191Sql = @"
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_config_notification_routes_agent'
                 AND conrelid = 'config.config_notification_routes'::regclass
                 AND pg_get_constraintdef(oid) !~ 'ARRAY\[0, 1, 2\]') THEN
        ALTER TABLE config.config_notification_routes DROP CONSTRAINT ck_config_notification_routes_agent;
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_agent CHECK (
                (agent_level IS NULL OR agent_level IN (0, 1, 2))
                AND agent_max_per_hour BETWEEN 1 AND 60
                AND agent_max_per_day BETWEEN 1 AND 500
                AND agent_lease_minutes BETWEEN 5 AND 120
                AND agent_expiry_minutes BETWEEN 15 AND 1440);
    END IF;

    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_investigation_requests_autonomy'
                 AND conrelid = 'config.investigation_requests'::regclass
                 AND pg_get_constraintdef(oid) !~ 'ARRAY\[1, 2\]') THEN
        ALTER TABLE config.investigation_requests DROP CONSTRAINT ck_investigation_requests_autonomy;
        ALTER TABLE config.investigation_requests
            ADD CONSTRAINT ck_investigation_requests_autonomy CHECK (autonomy_level IN (1, 2));
    END IF;
END $do$;

ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS agent_actions_enabled boolean NOT NULL DEFAULT true;

ALTER TABLE config.investigation_requests
    ADD COLUMN IF NOT EXISTS practice_of uuid;

CREATE TABLE IF NOT EXISTS config.config_threshold_overrides
(
    id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    database_name text,
    threshold_key text NOT NULL,
    value double precision NOT NULL,
    set_by text NOT NULL,
    request_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_config_threshold_overrides PRIMARY KEY (id),
    CONSTRAINT fk_config_threshold_overrides_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_config_threshold_overrides_key CHECK (btrim(threshold_key) <> ''),
    CONSTRAINT ck_config_threshold_overrides_set_by CHECK (btrim(set_by) <> '')
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_config_threshold_overrides_scope
    ON config.config_threshold_overrides (server_id, (coalesce(database_name, '')), threshold_key);

DROP TRIGGER IF EXISTS trg_bump_threshold_overrides ON config.config_threshold_overrides;
CREATE TRIGGER trg_bump_threshold_overrides
    AFTER INSERT OR UPDATE OR DELETE ON config.config_threshold_overrides
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

CREATE TABLE IF NOT EXISTS config.investigation_feedback
(
    id bigint GENERATED ALWAYS AS IDENTITY,
    request_id uuid NOT NULL,
    verdict text NOT NULL,
    corrected_verdict text,
    missed_step text,
    comment text,
    author text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_investigation_feedback PRIMARY KEY (id),
    CONSTRAINT fk_investigation_feedback_request FOREIGN KEY (request_id)
        REFERENCES config.investigation_requests (request_id) ON DELETE CASCADE,
    CONSTRAINT ck_investigation_feedback_verdict CHECK (verdict IN ('right', 'partly', 'wrong')),
    CONSTRAINT ck_investigation_feedback_corrected CHECK (corrected_verdict IS NULL OR corrected_verdict IN ('real', 'false_positive', 'needs_person')),
    CONSTRAINT ck_investigation_feedback_author CHECK (author ~ '^[A-Za-z0-9._:-]{1,64}$'),
    CONSTRAINT ck_investigation_feedback_missed_step CHECK (missed_step IS NULL OR length(missed_step) <= 4000),
    CONSTRAINT ck_investigation_feedback_comment CHECK (comment IS NULL OR length(comment) <= 4000)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_investigation_feedback_author
    ON config.investigation_feedback (request_id, lower(author));";

    /// <summary>
    /// V193 (#5997, Phase C of #5632) is the store for investigation evidence, follow-ups and signed webhooks. It is the only Phase C
    /// migration.
    ///
    /// <para>Journal: <c>config.investigation_journal.event_id</c>, a unique <c>uuid</c> per event row, sent as the webhook's
    /// <c>webhook-id</c> (D6). Existing rows get one when the column is added.</para>
    ///
    /// <para>Requests: <c>max_severity</c> (D6), <c>evidence_state</c> (D9) and <c>follow_up_of</c>, <c>follow_up_at</c>,
    /// <c>follow_up_condition</c> (D16), all nullable with no default. <c>follow_up_of</c> has no foreign key, like <c>practice_of</c>:
    /// a follow-up outlives the request it follows.</para>
    ///
    /// <para><c>config.investigation_evidence</c> (D10) is one row per evidence section of a request, unique on (request, section),
    /// <c>content</c> held to 32 KB, plans by hash and never XML. A section not yet collected is <c>pending</c>, never collected is
    /// <c>not_collected</c> (D9). It cascades with its request and is cleared with the brief at 90 days.</para>
    ///
    /// <para>Deadlock signatures: <c>config.investigation_signature_days</c> (D13) is the daily rollup (server, signature, day,
    /// count), purged at 30 days. <c>config.investigation_signature_merges</c> (D14) journals an undoable merge of one signature into
    /// another with its reason. Undoing sets <c>undone_at</c> and keeps the row. At most one live merge per (server, merged
    /// signature). Merges are never aged. Neither table has a server foreign key.</para>
    ///
    /// <para>Reports: <c>family_of</c> (D17) is the first report's request id, a foreign key with <c>ON DELETE SET NULL</c>.
    /// <c>queries_run</c> (D17) is an array of at most 20 items, none over 2,000 characters.</para>
    ///
    /// <para>Signing (D2, D3): <c>signing_key</c> (sealed by #5998, this rung only stores text), the previous key and when it stops
    /// being sent, on both the notification settings row and the routes (one key per generic channel and per route). The keys are
    /// secrets carved out of the read roles' column grants in <c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>.
    /// <c>fallback_route_id</c> (D8) names a route to use when the agent route cannot deliver. It is never the route itself (a CHECK)
    /// and has no foreign key, like V181's scope columns: an id naming no route reads as no fallback.</para>
    ///
    /// <para><c>collect.procedure_stats.module_modify_date</c> is the module's <c>modify_date</c> that D16's deploy condition compares,
    /// filled later by the collector (#6009). Grants are provisioning's (managed section 10f, provision-roles.sql step 3l). Lite's
    /// schema step is #6010.</para>
    /// </summary>
    private const string V193Sql = @"
ALTER TABLE config.investigation_journal
    ADD COLUMN IF NOT EXISTS event_id uuid NOT NULL DEFAULT gen_random_uuid();

CREATE UNIQUE INDEX IF NOT EXISTS uq_investigation_journal_event_id
    ON config.investigation_journal (event_id);

ALTER TABLE config.investigation_requests
    ADD COLUMN IF NOT EXISTS max_severity text,
    ADD COLUMN IF NOT EXISTS evidence_state text,
    ADD COLUMN IF NOT EXISTS follow_up_of uuid,
    ADD COLUMN IF NOT EXISTS follow_up_at timestamptz,
    ADD COLUMN IF NOT EXISTS follow_up_condition text;

ALTER TABLE config.investigation_reports
    ADD COLUMN IF NOT EXISTS family_of uuid,
    ADD COLUMN IF NOT EXISTS queries_run jsonb;

DO $do$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'fk_investigation_reports_family'
                     AND conrelid = 'config.investigation_reports'::regclass) THEN
        ALTER TABLE config.investigation_reports
            ADD CONSTRAINT fk_investigation_reports_family FOREIGN KEY (family_of)
                REFERENCES config.investigation_requests (request_id) ON DELETE SET NULL;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_investigation_reports_queries_run'
                     AND conrelid = 'config.investigation_reports'::regclass) THEN
        ALTER TABLE config.investigation_reports
            ADD CONSTRAINT ck_investigation_reports_queries_run CHECK (
                queries_run IS NULL OR (
                    jsonb_typeof(queries_run) = 'array'
                    AND jsonb_array_length(queries_run) <= 20
                    AND NOT jsonb_path_exists(queries_run, 'strict $.** ? (@.type() == ""string"" && @ like_regex ""^(?:.{200}){10}."" flag ""s"")')));
    END IF;
END $do$;

CREATE TABLE IF NOT EXISTS config.investigation_evidence
(
    evidence_id bigint GENERATED ALWAYS AS IDENTITY,
    request_id uuid NOT NULL,
    section text NOT NULL,
    state text NOT NULL DEFAULT 'pending',
    content jsonb,
    captured_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_investigation_evidence PRIMARY KEY (evidence_id),
    CONSTRAINT uq_investigation_evidence_section UNIQUE (request_id, section),
    CONSTRAINT fk_investigation_evidence_request FOREIGN KEY (request_id)
        REFERENCES config.investigation_requests (request_id) ON DELETE CASCADE,
    CONSTRAINT ck_investigation_evidence_section CHECK (section ~ '^[a-z][a-z0-9_]{1,40}$'),
    CONSTRAINT ck_investigation_evidence_state CHECK (state IN ('pending', 'ready', 'not_collected')),
    CONSTRAINT ck_investigation_evidence_content CHECK (content IS NULL OR octet_length(content::text) <= 32768)
);

CREATE TABLE IF NOT EXISTS config.investigation_signature_days
(
    server_id integer NOT NULL,
    signature text NOT NULL,
    day date NOT NULL,
    count integer NOT NULL DEFAULT 0,
    CONSTRAINT pk_investigation_signature_days PRIMARY KEY (server_id, signature, day),
    CONSTRAINT ck_investigation_signature_days_signature CHECK (btrim(signature) <> ''),
    CONSTRAINT ck_investigation_signature_days_count CHECK (count >= 0)
);

CREATE INDEX IF NOT EXISTS ix_investigation_signature_days_day
    ON config.investigation_signature_days (day);

CREATE TABLE IF NOT EXISTS config.investigation_signature_merges
(
    merge_id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer NOT NULL,
    signature text NOT NULL,
    merged_into text NOT NULL,
    reason text NOT NULL,
    merged_by text NOT NULL,
    merged_at timestamptz NOT NULL DEFAULT now(),
    undone_at timestamptz,
    undone_by text,
    CONSTRAINT pk_investigation_signature_merges PRIMARY KEY (merge_id),
    CONSTRAINT ck_investigation_signature_merges_signature CHECK (btrim(signature) <> '' AND btrim(merged_into) <> '' AND signature <> merged_into),
    CONSTRAINT ck_investigation_signature_merges_reason CHECK (btrim(reason) <> '' AND length(reason) <= 2000),
    CONSTRAINT ck_investigation_signature_merges_merged_by CHECK (merged_by ~ '^[A-Za-z0-9._:-]{1,64}$'),
    CONSTRAINT ck_investigation_signature_merges_undone CHECK ((undone_at IS NULL) = (undone_by IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_investigation_signature_merges_live
    ON config.investigation_signature_merges (server_id, signature) WHERE undone_at IS NULL;

ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS signing_key text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS previous_signing_key text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS previous_signing_key_until timestamptz;

ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS signing_key text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS previous_signing_key text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS previous_signing_key_until timestamptz,
    ADD COLUMN IF NOT EXISTS fallback_route_id integer;

DO $do$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_config_notification_routes_fallback'
                     AND conrelid = 'config.config_notification_routes'::regclass) THEN
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_fallback CHECK (fallback_route_id IS NULL OR fallback_route_id <> route_id);
    END IF;
END $do$;

ALTER TABLE collect.procedure_stats
    ADD COLUMN IF NOT EXISTS module_modify_date timestamp;";

    /// <summary>
    /// V194 (#5985, part of #5971) adds <c>database_name</c> to the identity of a query-tag sighting. V192's unique key kept the first
    /// non-NULL <c>database_name</c>, so one hash seen in two databases by one caller collapsed into one row and a database rule saw only
    /// the first. The new unique index adds <c>COALESCE(database_name, '')</c> after application, login and host (the same
    /// NULL-is-empty fold), so each database has its own row. The new index is created before the old is dropped, both guarded. Existing
    /// rows stay unique under the finer key. Only an index changes.
    /// </summary>
    private const string V194Sql = @"
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_tag_sightings_key_db
    ON collect.query_tag_sightings (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''));
DROP INDEX IF EXISTS collect.ux_query_tag_sightings_key;";

    /// <summary>
    /// V195 (#5632) adds <c>collect.query_store_forced_plans</c>: the plans Query Store has forced, read from
    /// <c>sys.query_store_plan</c> by <c>QueryStoreForcedPlansCollector</c> every five minutes. It writes one row per forced plan plus
    /// one all-NULL marker row per captured database per pass, so a force that left a captured database reads as REMOVED, not as not
    /// captured. It is a plain table on every store (<c>StaysPlainTable</c>: a few rows per pass, the grid stays at 72 hypertables) with
    /// 30-day time-sliced DELETE retention. Columns and the one (server_id, collection_time) index match <c>PgSchemaGenerator</c>'s
    /// output so fresh (V1 catalog walk) and upgraded stores agree. No GRANT, idempotent.
    /// </summary>
    private const string V195Sql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_forced_plans (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    plan_id bigint,
    query_id bigint,
    query_plan_hash text,
    plan_forcing_type text,
    force_failure_count bigint,
    last_force_failure_reason text,
    last_execution_time timestamp,
    last_compile_start_time timestamp
);

CREATE INDEX IF NOT EXISTS idx_query_store_forced_plans_time ON collect.query_store_forced_plans(server_id, collection_time);";

    /// <summary>
    /// V197 (#5632, step 8) adds the link a plan-force check carries. <c>config.investigation_requests.force_check_of</c> is the
    /// <c>action_called</c> journal id of the force the check is about and <c>force_check_no</c> its number (1 to 26). Both are null or
    /// both set (a CHECK), and the pair is unique where set, so a force has at most one request per check number however the sweep is
    /// replayed. It is not <c>follow_up_of</c>: a request has one follow-up child and a check must not take the one the agent's own
    /// <c>follow_up_at</c> needs. No foreign key (the journal id is a plain number).
    /// </summary>
    private const string V197Sql = @"
ALTER TABLE config.investigation_requests
    ADD COLUMN IF NOT EXISTS force_check_of bigint,
    ADD COLUMN IF NOT EXISTS force_check_no smallint;

DO $do$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_investigation_requests_force_check'
                     AND conrelid = 'config.investigation_requests'::regclass) THEN
        ALTER TABLE config.investigation_requests
            ADD CONSTRAINT ck_investigation_requests_force_check CHECK (
                (force_check_of IS NULL AND force_check_no IS NULL)
                OR (force_check_of IS NOT NULL AND force_check_no BETWEEN 1 AND 26));
    END IF;
END $do$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_investigation_requests_force_check
    ON config.investigation_requests (force_check_of, force_check_no)
    WHERE force_check_of IS NOT NULL;";

    /// <summary>
    /// V198 (#6066) adds the store's pseudonym key. <c>config.pseudonym_key</c> is a one-row table (<c>id = 1</c>, a CHECK) of 32 bytes
    /// that turn a login or host name into the same <c>login#3fa9c2d1</c> text in every <c>metadataOnly</c> MCP answer, brief and webhook
    /// (<c>PerformanceMonitor.Common.PseudonymKey</c>). The row is seeded here with <c>sha256</c> of two <c>gen_random_uuid()</c> values
    /// (no extension), so no two services race to make one. <c>ON CONFLICT DO NOTHING</c> keeps a re-run, restored or copied store on its
    /// key. A fresh install runs this rung too (the generated schema is V1 only). The key is never rotated.
    ///
    /// <para>Only the store owner reads it: the table is revoked from <c>PUBLIC</c>, <c>admin</c>, <c>viewer</c> and <c>mcp</c> in the same
    /// transaction so no default grant outlives the migration, and provisioning (<c>provision-roles.sql</c> step 2d and 3g, managed section
    /// 10a) revokes it again. It carries the password key tables' owner-only write triggers (<c>config.password_key_owner_only()</c>,
    /// V165), <c>ENABLE ALWAYS</c>.</para>
    /// </summary>
    private const string V198Sql = @"
CREATE TABLE IF NOT EXISTS config.pseudonym_key
(
    id smallint NOT NULL,
    key bytea NOT NULL,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    CONSTRAINT pk_pseudonym_key PRIMARY KEY (id),
    CONSTRAINT ck_pseudonym_key_single_row CHECK (id = 1),
    CONSTRAINT ck_pseudonym_key_length CHECK (octet_length(key) = 32)
);

REVOKE ALL ON config.pseudonym_key FROM PUBLIC;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE ALL ON config.pseudonym_key FROM admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE ALL ON config.pseudonym_key FROM viewer;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE ALL ON config.pseudonym_key FROM mcp;
    END IF;
END
$do$;

DROP TRIGGER IF EXISTS trg_pseudonym_key_owner_only_row ON config.pseudonym_key;
CREATE TRIGGER trg_pseudonym_key_owner_only_row
    BEFORE INSERT OR UPDATE OR DELETE ON config.pseudonym_key
    FOR EACH ROW EXECUTE FUNCTION config.password_key_owner_only();
DROP TRIGGER IF EXISTS trg_pseudonym_key_owner_only_truncate ON config.pseudonym_key;
CREATE TRIGGER trg_pseudonym_key_owner_only_truncate
    BEFORE TRUNCATE ON config.pseudonym_key
    FOR EACH STATEMENT EXECUTE FUNCTION config.password_key_owner_only();
ALTER TABLE config.pseudonym_key ENABLE ALWAYS TRIGGER trg_pseudonym_key_owner_only_row;
ALTER TABLE config.pseudonym_key ENABLE ALWAYS TRIGGER trg_pseudonym_key_owner_only_truncate;

INSERT INTO config.pseudonym_key (id, key)
VALUES (1, pg_catalog.sha256(pg_catalog.decode(
    pg_catalog.replace(pg_catalog.gen_random_uuid()::text || pg_catalog.gen_random_uuid()::text, '-', ''), 'hex')))
ON CONFLICT (id) DO NOTHING;";

    /// <summary>
    /// V199 (#5632, step 11) adds what a person needs to judge a head blocker: four nullable columns on the blocker side of
    /// <c>collect.dmv_blocking_snapshots</c>, from the blocker's own session: <c>blocking_login_time</c>,
    /// <c>blocking_last_request_end_time</c>, <c>blocking_open_transaction_count</c> and <c>blocking_tran_log_bytes_used</c> (SUM of
    /// <c>database_transaction_log_bytes_used</c> over the session's transactions, in bytes). The two times are the monitored server's
    /// clock, stored raw because a later kill step compares <c>login_time</c> with the server's own value. A reader converts with the
    /// server's offset.
    ///
    /// <para>Nullable, no DEFAULT, no backfill (V155 and V193 shape): earlier rows never asked the engine. The <c>ADD COLUMN</c> is
    /// catalog-only and TimescaleDB accepts it on a compressed hypertable.</para>
    ///
    /// <para>Appended last, after <c>blocking_client_app</c>, because the writer is a positional binary COPY and a fresh store (V1
    /// carries the columns, the ALTERs no-op) must match an upgraded one. The trailing <c>CREATE OR REPLACE VIEW</c> re-expands
    /// <c>v_dmv_blocking_snapshots</c>' frozen <c>SELECT *</c>, unqualified like V155's so it resolves through the migrate session's
    /// <c>search_path</c>.</para>
    /// </summary>
    private const string V199Sql = @"
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_login_time timestamp;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_last_request_end_time timestamp;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_open_transaction_count integer;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_tran_log_bytes_used bigint;
CREATE OR REPLACE VIEW v_dmv_blocking_snapshots AS SELECT * FROM dmv_blocking_snapshots;";

    /// <summary>
    /// V200 (#6098) adds the Volume Free Space alert's fleet-wide excluded-volumes list to the singleton
    /// <c>config_alert_settings</c> row: <c>text[] NOT NULL DEFAULT '{}'</c>, <c>excluded_databases</c>'s shape (V17). The empty default
    /// means no volume excluded.
    ///
    /// <para>The match rule (whole mount point, case-insensitive, a trailing <c>\</c> or <c>/</c> ignored, never a prefix) lives in
    /// <c>PerformanceMonitor.Alerting.VolumeExclusions</c> and the shared engine applies it before the breach test. The store holds the
    /// normalised list (trimmed, blanks dropped, de-duplicated). <c>StoreConfigProvider</c> seeds it from <c>alerts.excludedVolumes</c> in
    /// darling.json on first run. The Viewer's <c>ViewerDataService.AlertSettings</c>, <c>DarlingAlertReader.AlertSettingsSelectSql</c>,
    /// <c>update_alert_settings</c> and the web admin page read or write it. No reload beacon of its own (V17's
    /// <c>trg_bump_alert_settings</c> covers it), and no ACL change (table-level grants, no column carve).</para>
    /// </summary>
    private const string V200Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS excluded_volumes text[] NOT NULL DEFAULT '{}'::text[];";

    /// <summary>
    /// V201 (#6160) adds what the forced-plan collector learned about a force to <c>collect.query_store_forced_plans</c> (V195).
    /// <c>variant_plan_ids</c> is comma-separated text in ascending order with no spaces (<c>12,15</c>): the newer plan ids of the same
    /// query whose stored plan XML carries <c>UsePlan="1"</c> and no <c>PlanGuideName</c> (SQL Server recompiled the force under a new
    /// plan id). It is text because the collector writer has no array type. <c>plan_guide_name</c>, <c>plan_guide_enabled</c>
    /// (<c>boolean</c>) and <c>plan_guide_scope</c> (OBJECT, SQL or TEMPLATE) describe a plan guide covering the forced query. All are
    /// NULL when none was found.
    ///
    /// <para>Appended last, after <c>last_compile_start_time</c>, because the writer is a positional binary COPY and a fresh store (V1
    /// carries the columns, the ALTERs no-op) must match an upgraded one. Nullable, no default (catalog-only), stays a plain table
    /// (<c>StaysPlainTable</c>), no GRANT, idempotent.</para>
    /// </summary>
    private const string V201Sql = @"
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS variant_plan_ids text;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_name text;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_enabled boolean;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_scope text;";

    /// <summary>
    /// V202 (#6159) adds <c>collect.ag_replica_states.primary_replica</c>, the primary's name when the row was collected, read from
    /// <c>sys.dm_hadr_availability_group_states.primary_replica</c>. A secondary can read that DMV, so an Availability Groups card built
    /// from a secondary's view can say "Primary: NODE1" when its replica list has no PRIMARY row.
    ///
    /// <para>Nullable, no DEFAULT, no backfill (the V151 <c>group_id</c> shape): NULL reads as primary not known. Appended last, after
    /// <c>group_id</c>, because the writer is a positional binary COPY and a fresh store (V1 carries the column, the ALTER no-ops) must
    /// match an upgraded one. No passthrough view, so one ALTER.</para>
    /// </summary>
    private const string V202Sql = @"
ALTER TABLE collect.ag_replica_states ADD COLUMN IF NOT EXISTS primary_replica text;";

    /// <summary>
    /// V205 (#6235) adds an optional <c>expires_at_utc</c> (nullable naive-UTC <c>timestamp</c>, as <c>config_mute_rules.expires_at_utc</c>)
    /// to a custom alert rule. NULL never expires. Expiry is computed (<c>expires_at_utc &lt;= now</c>), never stored, so no job flips
    /// anything. An expired rule is not evaluated, its row stays, and moving or clearing the expiry turns it back on.
    /// </summary>
    private const string V205Sql = @"
ALTER TABLE config.custom_alert_rules ADD COLUMN IF NOT EXISTS expires_at_utc timestamp;";

    /// <summary>
    /// V203 (#6170) adds the per-server login the PostgreSQL hypothetical-index check runs under, a pair shaped like V113's remediation
    /// pair. <c>hypothetical_index_username</c> is a login name and <c>hypothetical_index_encrypted_password</c> holds an <c>env:</c> or
    /// <c>file:</c> reference, never the password. Both are nullable with no fallback: a server with neither has the check refused, and
    /// the check never runs under the monitoring login.
    /// </summary>
    private const string V203Sql = @"
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS hypothetical_index_username text;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS hypothetical_index_encrypted_password text;";

    /// <summary>
    /// V206 (#6227) lets <c>config.config_collector_schedules.enabled</c> be NULL, which reads "inherit": the fleet-wide row's value for a
    /// server's row, then the collector's shipped default. A row the schedule tools create to set only a frequency or retention then
    /// stores no enabled state, so a later fleet-wide disable still reaches that server. Dropping NOT NULL is catalog-only, DEFAULT TRUE
    /// stays, and existing rows keep their values. <c>ScheduleOverride.Enabled</c> is nullable and layers with <c>??</c>. An older build
    /// fails on a NULL, so before rolling back past this rung set every NULL to the value it inherits or delete those rows (the
    /// README's rollback list has the statement).
    ///
    /// <para>The table takes only what the schedule tools write: a collector name in the catalog's spelling (lower-case letters, digits,
    /// underscores) and values within <c>CollectorScheduleDefaults.MaxFrequencyMinutes</c> and <c>MaxRetentionDays</c>. The unique indexes
    /// compare names exactly, so a differently-cased name would be a second row the readers resolve in no fixed order. The rung first tidies
    /// stored rows: among same-name-different-case rows in one scope the lower-case one stays (else the first by name), a mixed-case name
    /// is lower-cased, a name that is still not a lower-case identifier of at most 64 characters goes, and a value over its cap is set to
    /// the cap. Then three CHECKs are added <c>NOT VALID</c> so they bind every later write whatever the role. The tidy comes first because
    /// the viewer's save deletes and reinserts a scope's rows, and a stored row the checks refuse would fail it.</para>
    ///
    /// <para>No foreign key to the registry: the viewer and the schedule tools list servers from the observed <c>servers</c> table, which
    /// keeps a server after its <c>config_monitored_servers</c> definition is removed, so a schedule row for an id with no definition is a
    /// normal write. Instead a row-level BEFORE INSERT trigger on <c>config_monitored_servers</c> clears schedule rows held under a server
    /// id the service has never seen (no definition and no <c>collect.servers</c> row), so a row written ahead of an unknown server never
    /// decides how it is collected. It does nothing when the id has a definition or an observed row, so a removed and re-added server
    /// keeps its operator-set schedule. The function is <c>SECURITY DEFINER</c> with a pinned search_path because the roles that register
    /// a server cannot delete schedule rows, and it deletes by the new row's server id only. Idempotent.</para>
    /// </summary>
    private const string V206Sql = @"
ALTER TABLE config.config_collector_schedules ALTER COLUMN enabled DROP NOT NULL;

DELETE FROM config.config_collector_schedules
WHERE ctid IN
(
    SELECT d.row_id
    FROM
    (
        SELECT
            s.ctid AS row_id,
            row_number() OVER (
                PARTITION BY s.server_id, lower(s.collector_name)
                ORDER BY (s.collector_name = lower(s.collector_name)) DESC, s.collector_name) AS keep_rank
        FROM config.config_collector_schedules AS s
    ) AS d
    WHERE d.keep_rank > 1
);
UPDATE config.config_collector_schedules SET collector_name = lower(collector_name) WHERE collector_name <> lower(collector_name);
DELETE FROM config.config_collector_schedules WHERE collector_name !~ '^[a-z0-9_]{1,64}$';
UPDATE config.config_collector_schedules SET frequency_minutes = 525600 WHERE frequency_minutes > 525600;
UPDATE config.config_collector_schedules SET retention_days = 3650 WHERE retention_days > 3650;

DO $limits$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'config.config_collector_schedules'::regclass AND conname = 'ck_config_collector_schedules_name') THEN
        ALTER TABLE config.config_collector_schedules
            ADD CONSTRAINT ck_config_collector_schedules_name CHECK (collector_name ~ '^[a-z0-9_]{1,64}$') NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'config.config_collector_schedules'::regclass AND conname = 'ck_config_collector_schedules_frequency_cap') THEN
        ALTER TABLE config.config_collector_schedules
            ADD CONSTRAINT ck_config_collector_schedules_frequency_cap CHECK (frequency_minutes <= 525600) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'config.config_collector_schedules'::regclass AND conname = 'ck_config_collector_schedules_retention_cap') THEN
        ALTER TABLE config.config_collector_schedules
            ADD CONSTRAINT ck_config_collector_schedules_retention_cap CHECK (retention_days <= 3650) NOT VALID;
    END IF;
END
$limits$;

CREATE OR REPLACE FUNCTION config.config_clear_unregistered_schedules() RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $clear$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM config.config_monitored_servers AS m WHERE m.server_id = NEW.server_id)
       AND NOT EXISTS (SELECT 1 FROM collect.servers AS o WHERE o.server_id = NEW.server_id) THEN
        DELETE FROM config.config_collector_schedules WHERE server_id = NEW.server_id;
    END IF;
    RETURN NEW;
END;
$clear$;
REVOKE ALL ON FUNCTION config.config_clear_unregistered_schedules() FROM PUBLIC;
DROP TRIGGER IF EXISTS trg_clear_unregistered_schedules ON config.config_monitored_servers;
CREATE TRIGGER trg_clear_unregistered_schedules
    BEFORE INSERT ON config.config_monitored_servers
    FOR EACH ROW EXECUTE FUNCTION config.config_clear_unregistered_schedules();";

    /// <summary>
    /// V204 (#6214) adds shared folders, personal views and an owner to the saved custom views and notebooks (both are
    /// <c>config.custom_views</c> rows): <c>folder</c> (NULL is top level, stored trimmed, at most 100 characters, no control characters,
    /// enforced by a check), <c>personal</c> (default false, so existing views stay shared), <c>created_by</c> and <c>owner_key</c> (both
    /// NULL for existing views and for views the shared token or MCP made). <c>updated_by</c> is not copied into <c>created_by</c>
    /// because it is who last saved, not who made it. <c>created_by</c> is a display name only: it can change and an identity provider can
    /// give the same name to somebody else. <c>owner_key</c> decides who may touch a personal view: the web host stamps
    /// base64url(SHA-256(issuer + newline + sub)) of the validated ID token. A check refuses a personal view with no owner key.
    ///
    /// <para>Uniqueness moves from the store to the scope: V31's <c>UNIQUE (name)</c> is dropped under whatever name it carries (looked up
    /// by column), and two partial unique indexes replace it: shared views on <c>(COALESCE(folder, ''), name)</c>, personal views on
    /// <c>(owner_key, name)</c>. Names still compare case-sensitively. Every step is guarded. An older build still writes top-level shared
    /// views, which the new indexes treat as before, and ignores the columns. Table-level grants cover new columns.</para>
    /// </summary>
    private const string V204Sql = @"
ALTER TABLE config.custom_views ADD COLUMN IF NOT EXISTS folder text;
ALTER TABLE config.custom_views ADD COLUMN IF NOT EXISTS personal boolean NOT NULL DEFAULT false;
ALTER TABLE config.custom_views ADD COLUMN IF NOT EXISTS created_by text;
ALTER TABLE config.custom_views ADD COLUMN IF NOT EXISTS owner_key text;

DO $$
DECLARE
    unique_name text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'config.custom_views'::regclass AND conname = 'ck_custom_views_folder')
    THEN
        ALTER TABLE config.custom_views ADD CONSTRAINT ck_custom_views_folder CHECK (
            folder IS NULL
            OR (folder = btrim(folder) AND folder <> '' AND char_length(folder) <= 100 AND folder !~ '[--]'));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'config.custom_views'::regclass AND conname = 'ck_custom_views_personal_owner')
    THEN
        ALTER TABLE config.custom_views ADD CONSTRAINT ck_custom_views_personal_owner CHECK (NOT personal OR owner_key IS NOT NULL);
    END IF;

    /* V31's UNIQUE (name), found by the one column it covers so a renamed constraint is dropped too. */
    FOR unique_name IN
        SELECT con.conname
        FROM pg_constraint con
        WHERE con.conrelid = 'config.custom_views'::regclass
          AND con.contype = 'u'
          AND con.conkey = ARRAY[(SELECT a.attnum FROM pg_attribute a
                                  WHERE a.attrelid = 'config.custom_views'::regclass AND a.attname = 'name')]
    LOOP
        EXECUTE format('ALTER TABLE config.custom_views DROP CONSTRAINT %I', unique_name);
    END LOOP;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS ux_custom_views_shared_name ON config.custom_views ((COALESCE(folder, '')), name) WHERE NOT personal;
CREATE UNIQUE INDEX IF NOT EXISTS ux_custom_views_personal_name ON config.custom_views (owner_key, name) WHERE personal;";

    /// <summary>
    /// V208 (#6231) adds <c>config.config_mute_rules.starts_at_utc</c>, when a mute rule begins to apply, so a quiet window for planned
    /// work can be set up ahead of its start.
    ///
    /// <para>NULL means the rule applies from creation, as every stored rule did, so no backfill. Catalog-only <c>ADD COLUMN</c>, no GRANT
    /// (table-level grants), no trigger (V117's reload beacon fires on any change). An older build ignores the column, so a window set
    /// ahead of its start mutes early on a rolled-back build.</para>
    /// </summary>
    private const string V208Sql = @"
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS starts_at_utc timestamp;";

    /// <summary>
    /// V209 (#6211) adds <c>config.config_service.query_store_fetch_top_n</c>, how many plans per database-hour and metric the Query Store
    /// collector fetches text and plan XML for. Default 100 (the knee measured on #6211). 0 or less fetches every new plan. Read live each
    /// cycle. The roles' table-level SELECT covers the column, and the Viewer's settings save writes it as the admin role (the viewer role
    /// holds only <c>UPDATE (config_version, updated_at)</c> here). No trigger needed, since the <c>config_version</c> trigger fires on any
    /// row update.
    /// </summary>
    private const string V209Sql = @"
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS query_store_fetch_top_n integer NOT NULL DEFAULT 100;";

    /// <summary>
    /// V213 (#6254) adds two nullable text columns. <c>config.config_monitored_servers.query_store_replica</c> is the host or listener Query
    /// Store is read from instead of the server itself (NULL keeps reading the server). <c>collect.collection_log.read_source</c> says which
    /// host a collection read came from. No default, no backfill. An older build ignores both.
    /// </summary>
    private const string V213Sql = @"
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS query_store_replica text;
ALTER TABLE collect.collection_log ADD COLUMN IF NOT EXISTS read_source text;

/* The log lives in the collect schema, and its passthrough view freezes its column list at CREATE (the V80 lesson), so every read
   of the log (the MCP tools, the web page, the Viewer) would never see read_source without this. Appending is the one alteration
   CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V210 (#6281, part of #5632) stops MCP tag writes from changing which servers an agent route covers. A tag-scoped route covers every
    /// registered server mapped to its tag or a descendant (<c>NotificationRouteScopeExpander</c>), and <c>update_notification_route</c>
    /// refuses over MCP to change an agent route's scope, so the tag tools that write <c>config.server_tags</c> and
    /// <c>config.server_tag_map</c> must not change the same set.
    ///
    /// <para>Held sessions: login <c>mcp</c>, or session setting <c>darling.surface</c> = <c>mcp</c>. The MCP host sets that
    /// transaction-locally inside each write's transaction, so a pooled connection never keeps it and an MCP connecting as the store
    /// owner or another login is held too. The Viewer, web dashboard and service carry neither. The login test uses <c>session_user</c>,
    /// which a non-superuser cannot change, because the function is SECURITY DEFINER (it reads the route table, which <c>mcp</c> may not).</para>
    ///
    /// <para>A row trigger on each table refuses with SQLSTATE <c>DL403</c>, naming the route, when any tag the write could reach is the
    /// scope tag of a route whose <c>agent_level</c> is set (0, Off, included: an Off route keeps servers away from a broader agent route).
    /// It does not work out which route wins. For a server assignment or removal that is the tag and every tag above it. For a tag delete
    /// or move, the tag, every tag under it, and every tag above its old and new parent. An unregistered or removed server counts too: its
    /// tag rows return when it is re-added (the id is a hash), so <c>remove_server</c> over MCP is refused for a server mapped under an
    /// agent route's tag. A rename, colour or sort-order change does not touch coverage. No new column, backfill or grant.</para>
    /// </summary>
    private const string V210Sql = @"
CREATE OR REPLACE FUNCTION config.agent_route_tag_guard()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $guard$
DECLARE
    v_route integer;
    v_up integer[];
    v_down integer[];
BEGIN
    IF session_user::text IS DISTINCT FROM 'mcp'
       AND COALESCE(pg_catalog.current_setting('darling.surface', true), '') <> 'mcp' THEN
        RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
    END IF;

    v_up := ARRAY[]::integer[];
    v_down := ARRAY[]::integer[];
    IF TG_TABLE_NAME = 'server_tag_map' THEN
        IF TG_OP IN ('INSERT', 'UPDATE') THEN
            v_up := v_up || NEW.tag_id;
        END IF;
        IF TG_OP IN ('DELETE', 'UPDATE') THEN
            v_up := v_up || OLD.tag_id;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        v_down := ARRAY[OLD.id];
        IF OLD.parent_id IS NOT NULL THEN
            v_up := ARRAY[OLD.parent_id];
        END IF;
    ELSIF NEW.parent_id IS DISTINCT FROM OLD.parent_id THEN
        v_down := ARRAY[OLD.id];
        IF OLD.parent_id IS NOT NULL THEN
            v_up := v_up || OLD.parent_id;
        END IF;
        IF NEW.parent_id IS NOT NULL THEN
            v_up := v_up || NEW.parent_id;
        END IF;
    END IF;

    IF cardinality(v_up) + cardinality(v_down) > 0 THEN
        WITH RECURSIVE above(id, parent_id) AS (
            SELECT t.id, t.parent_id FROM config.server_tags AS t WHERE t.id = ANY(v_up)
            UNION
            SELECT p.id, p.parent_id FROM config.server_tags AS p JOIN above AS a ON p.id = a.parent_id),
        below(id) AS (
            SELECT t.id FROM config.server_tags AS t WHERE t.id = ANY(v_down)
            UNION
            SELECT c.id FROM config.server_tags AS c JOIN below AS b ON c.parent_id = b.id)
        SELECT r.route_id INTO v_route
        FROM config.config_notification_routes AS r
        WHERE r.agent_level IS NOT NULL
          AND (r.scope_tag_id IN (SELECT a.id FROM above AS a) OR r.scope_tag_id IN (SELECT b.id FROM below AS b))
        ORDER BY r.route_id
        LIMIT 1;
        IF v_route IS NOT NULL THEN
            RAISE EXCEPTION 'Route % has an agent setting (Off included) and its tag is this tag, or is above or below it, so changes to which servers it covers are made in the Viewer or on the web dashboard, not over MCP.', v_route
                USING ERRCODE = 'DL403';
        END IF;
    END IF;

    RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END
$guard$;
REVOKE ALL ON FUNCTION config.agent_route_tag_guard() FROM PUBLIC;

DROP TRIGGER IF EXISTS trg_agent_route_tag_guard ON config.server_tag_map;
CREATE TRIGGER trg_agent_route_tag_guard
    BEFORE INSERT OR UPDATE OR DELETE ON config.server_tag_map
    FOR EACH ROW EXECUTE FUNCTION config.agent_route_tag_guard();
ALTER TABLE config.server_tag_map ENABLE ALWAYS TRIGGER trg_agent_route_tag_guard;

DROP TRIGGER IF EXISTS trg_agent_route_tag_guard ON config.server_tags;
CREATE TRIGGER trg_agent_route_tag_guard
    BEFORE UPDATE OR DELETE ON config.server_tags
    FOR EACH ROW EXECUTE FUNCTION config.agent_route_tag_guard();
ALTER TABLE config.server_tags ENABLE ALWAYS TRIGGER trg_agent_route_tag_guard;";

    /// <summary>
    /// V211 (#5736) adds the two multiples of the relative Client Timeouts bars on <c>config_alert_settings</c>. Warning is
    /// max(<c>client_timeouts_warning_per_minute</c>, <c>client_timeouts_warning_multiple</c> x the server's baseline) and Critical is the
    /// same with its pair, the baseline being the server's own p99.9 of its 3-minute average attention rate over 7 days. The two existing
    /// columns become the floors. Two <c>integer NOT NULL</c> columns with constant defaults (3 and 10), catalog-only. The baseline needs no
    /// storage: the service computes it from <c>collection_log</c> and <c>attention_events</c> and caches it a day. No GRANT, and no trigger
    /// (<c>trg_bump_alert_settings</c> covers it).
    /// </summary>
    private const string V211Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS client_timeouts_warning_multiple integer NOT NULL DEFAULT 3,
    ADD COLUMN IF NOT EXISTS client_timeouts_critical_multiple integer NOT NULL DEFAULT 10;";
    /// V212 (#6285, #6339) adds <c>collect.servers.machine_identity</c>, the name the monitored machine gives itself, written on every
    /// connect. For SQL Server it is <c>SERVERPROPERTY('ServerName')</c> lower-cased (NULL on an Azure SQL Database). For PostgreSQL it is the
    /// cluster's <c>system_identifier</c>, a colon and the port (NULL when the role may not call <c>pg_control_system()</c>).
    /// <c>add_servers</c> and <c>edit_server</c> over MCP compare a new connection's report with it, so a machine reached under a second
    /// name is recognised. It lives on the registry because no retention purge touches it and a removed registration's row stays. No
    /// backfill (a registration fills it on its next connect) and no view refresh (<c>collect.servers</c> is a registry, not a hypertable).
    private const string V212Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS machine_identity text;";
    /// <summary>
    /// V214 (#6334) adds <c>config.config_known_patterns</c>, the operator's known-pattern entries ("the backup job pushes High CPU every
    /// night at 02:00") shown beside matching alerts. Context only: an entry never mutes, pages or changes an alert.
    ///
    /// <para>Every scope column is nullable and NULL means any: <c>server_id</c>, <c>metric_name</c> (the name alert history holds) and
    /// <c>time_of_day</c>, a wall-clock time in <c>time_zone</c> (IANA id, NULL is UTC) that matches within <c>window_minutes</c> either
    /// side, wrapping past midnight. <c>KnownPatternMatcher</c> in PerformanceMonitor.Common holds that rule. <c>expires_at_utc</c> is naive
    /// UTC like the mute rules' (NULL never expires). <c>note</c> is held to 1-500 characters by a CHECK. Further CHECKs hold every column to
    /// what a reader can load, so a direct write cannot store a row that breaks the read of every entry: time of day below 24:00, a finite
    /// expiry before year 10000, a bounded IANA-shaped time zone (shape only, since PostgreSQL and .NET zone names differ at the edges), a
    /// metric name of at most 128 characters, an author of at most 256 and a note with non-blank text. <c>updated_by</c> and
    /// <c>updated_at_utc</c> are NULL until an edit and only <c>config.update_known_pattern</c> sets them.</para>
    ///
    /// <para>The table joins the <c>config_version</c> reload beacon (V117's statement-level trigger on V17's
    /// <c>config.config_bump_version()</c>) so a write from any path makes a caching service re-read. No GRANT: schema-wide SELECT covers
    /// it and writes go through owner-rights functions provisioning grants to the operator roles.</para>
    /// </summary>
    private const string V214Sql = @"
CREATE TABLE IF NOT EXISTS config.config_known_patterns
(
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    server_id integer,
    metric_name text,
    time_of_day time,
    time_zone text,
    window_minutes integer NOT NULL DEFAULT 30,
    note text NOT NULL,
    created_by text,
    created_at_utc timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    expires_at_utc timestamp,
    updated_by text,
    updated_at_utc timestamp,
    CONSTRAINT ck_known_patterns_note CHECK (char_length(note) BETWEEN 1 AND 500 AND btrim(note, E' 	
') <> ''),
    CONSTRAINT ck_known_patterns_window CHECK (window_minutes BETWEEN 0 AND 720),
    CONSTRAINT ck_known_patterns_time_of_day CHECK (time_of_day < '24:00'),
    CONSTRAINT ck_known_patterns_expires CHECK (expires_at_utc IS NULL OR (isfinite(expires_at_utc) AND expires_at_utc < '10000-01-01')),
    CONSTRAINT ck_known_patterns_time_zone CHECK (time_zone IS NULL OR (char_length(time_zone) <= 64 AND time_zone ~ '^[A-Za-z0-9_+-]+(/[A-Za-z0-9_+-]+)*$')),
    CONSTRAINT ck_known_patterns_metric CHECK (char_length(metric_name) <= 128),
    CONSTRAINT ck_known_patterns_created_by CHECK (char_length(created_by) <= 256),
    CONSTRAINT ck_known_patterns_updated_by CHECK (char_length(updated_by) <= 256)
);

DROP TRIGGER IF EXISTS trg_bump_known_patterns ON config.config_known_patterns;
CREATE TRIGGER trg_bump_known_patterns
    AFTER INSERT OR UPDATE OR DELETE ON config.config_known_patterns
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V215 adds six indexes on the investigation tables for the reads that ran over 1 ms on a store loaded with a synthetic year of
    /// requests: the follow-up module read (<c>ProcedureStatsModuleDates.WatchedSql</c>, called about 60,000 times a day), the due
    /// follow-ups, <c>PendingFollowUpsSql</c>, the MCP request list and reports 30-day read, the brief's earlier-report and prior-links
    /// lookups, the live-practice hider, and the requests retention delete (<c>fk_investigation_reports_family</c> scanned every report
    /// per deleted request).
    ///
    /// <para>Each partial predicate is implied by its read's WHERE clause: an equality on <c>follow_up_of</c>, <c>practice_of</c> or
    /// <c>family_of</c> implies NOT NULL, and the follow-up reads state <c>state = 'reported'</c> and the NOT NULL columns. Plain
    /// <c>CREATE INDEX IF NOT EXISTS</c>, not CONCURRENTLY, because the tables hold hundreds of rows. V184's text
    /// (<c>InvestigationTables.CreateSql</c>) is not edited, and a fresh store runs every rung.</para>
    /// </summary>
    private const string V215Sql = @"
CREATE INDEX IF NOT EXISTS ix_investigation_requests_reported_condition
    ON config.investigation_requests (server_id) WHERE state = 'reported' AND follow_up_condition IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_investigation_requests_follow_up_of
    ON config.investigation_requests (follow_up_of) WHERE follow_up_of IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_investigation_requests_follow_up_at
    ON config.investigation_requests (follow_up_at) WHERE state = 'reported' AND follow_up_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_investigation_requests_opened_at
    ON config.investigation_requests (opened_at);
CREATE INDEX IF NOT EXISTS ix_investigation_requests_practice_of
    ON config.investigation_requests (practice_of) WHERE practice_of IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_investigation_reports_family_of
    ON config.investigation_reports (family_of) WHERE family_of IS NOT NULL;";

    /// <summary>
    /// V216 (#5736) ships the Client Timeouts alert on. V179 added <c>client_timeouts_enabled</c> with <c>DEFAULT FALSE</c> until the bars
    /// could be checked, and #5736's relative bars replayed over 7 days (see that issue) rarely page. The
    /// column default becomes TRUE, and the one stored row moves from FALSE to TRUE.
    ///
    /// <para>Moving the row is right because the column has no provenance: a stored FALSE is V179's default or a Settings save that sent
    /// the whole row back, and cannot be told from an operator's choice. An operator who turned the alert off on purpose switches it off
    /// again once. The reason is recorded here, in the Darling README's V216 rollback note and in docs/alerts.md for both editions.</para>
    ///
    /// <para><c>config_alert_settings</c> is a one-row singleton (<c>id = 1</c>), so the UPDATE touches one row and SET DEFAULT is
    /// catalog-only. Neither gets a <c>lock_timeout</c> (the V147 and V211 shape): the ALTER can only wait on a transaction holding this
    /// table for a millisecond, and the command timeout backstops it. The UPDATE fires V17's statement trigger, so a running service reloads
    /// at once. Re-running changes nothing. Literals, because a migration's text is frozen at the version it ships in.</para>
    /// </summary>
    private const string V216Sql = @"
ALTER TABLE config.config_alert_settings ALTER COLUMN client_timeouts_enabled SET DEFAULT TRUE;
UPDATE config.config_alert_settings SET client_timeouts_enabled = TRUE WHERE client_timeouts_enabled = FALSE;";

    /// <summary>
    /// V217 (#6581) adds <c>collect.query_store_hints</c>: the Query Store hints in place, read from <c>sys.query_store_query_hints</c> by
    /// <c>QueryStoreHintsCollector</c> (SQL Server 2022 and later) every five minutes. It writes one row per hint plus one all-NULL marker
    /// row (<c>query_hint_id</c> NULL) per captured database per pass, so a hint that left a captured database reads as CLEARED, not as not
    /// captured. It follows the forced-plans table: a plain table (<c>StaysPlainTable</c>), 30-day time-sliced DELETE, columns and the
    /// (server_id, collection_time) index matching <c>PgSchemaGenerator</c>'s output. The marker index is the forced-plans one
    /// (<c>idx_query_store_forced_plans_markers</c>) and finds a database's previous complete capture by one seek. No GRANT, idempotent.
    /// </summary>
    private const string V217Sql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_hints (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    query_hint_id bigint,
    query_id bigint,
    query_hint_text text,
    last_query_hint_failure_reason text,
    query_hint_failure_count bigint,
    source_desc text
);

CREATE INDEX IF NOT EXISTS idx_query_store_hints_time ON collect.query_store_hints(server_id, collection_time);

CREATE INDEX IF NOT EXISTS idx_query_store_hints_markers
    ON collect.query_store_hints (server_id, database_name, collection_time) WHERE query_hint_id IS NULL;";

    /// <summary>
    /// V222 (#6874) - <c>collect.agent_alerts</c>: the SQL Server Agent alert definitions and their counters, read from
    /// <c>msdb.dbo.sysalerts</c> (with the operator count from <c>msdb.dbo.sysnotifications</c>) by <c>AgentAlertsCollector</c> every 15
    /// minutes. One row per alert per pass, so the change in <c>occurrence_count</c> between two passes says which alert fired in a window.
    /// An instance with no alerts writes ONE marker row whose <c>alert_id</c> is NULL, so "collected, none defined" differs from "never
    /// collected". A PLAIN table on every store (<c>StaysPlainTable</c>, tens of rows per pass), 30-day time-sliced DELETE. Columns and the
    /// (server_id, collection_time) index are exactly <c>PgSchemaGenerator</c>'s output, so a fresh store (V1's catalog walk) and an upgraded
    /// one agree. New table, no data moves, no grant (the <c>collect</c> schema carries blanket SELECT). Every statement is idempotent. An
    /// older build never reads the table and is unaffected.
    /// The same rung adds <c>config.config_alert_settings.agent_alert_gaps_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>, catalog-only): the "Agent Alert Gaps"
    /// alert ships OFF. An older build never reads the column.
    /// </summary>
    private const string V222Sql = @"
CREATE TABLE IF NOT EXISTS collect.agent_alerts (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    alert_id integer,
    alert_name text,
    enabled boolean,
    event_source text,
    message_id integer,
    severity integer,
    database_name text,
    event_description_keyword text,
    performance_condition text,
    delay_between_responses integer,
    last_occurrence timestamp,
    last_response timestamp,
    occurrence_count integer,
    count_reset timestamp,
    has_notification integer,
    operator_count integer,
    response_job_id text
);

CREATE INDEX IF NOT EXISTS idx_agent_alerts_time ON collect.agent_alerts(server_id, collection_time);

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS agent_alert_gaps_enabled boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V218 (#6569): <c>ck_config_server_actions_action</c> also allows <c>recompile_module</c> (the switch of the Level 3 action that
    /// runs <c>sys.sp_recompile</c> on a procedure, function or trigger), <c>create_plan_guide</c> and <c>drop_plan_guide</c> (the plan guide actions). The CHECK is replaced in place under its own name, only when
    /// the stored definition does not already name the newest action (V196's guard shape), so a second run replaces nothing. It inserts no row:
    /// the action starts off on every server. An older build never writes the new word and never reads it as anything else.
    /// </summary>
    private const string V218Sql = @"
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_config_server_actions_action'
                 AND conrelid = 'config.config_server_actions'::regclass
                 AND pg_get_constraintdef(oid) !~ 'drop_plan_guide') THEN
        ALTER TABLE config.config_server_actions DROP CONSTRAINT ck_config_server_actions_action;
        ALTER TABLE config.config_server_actions
            ADD CONSTRAINT ck_config_server_actions_action CHECK (action IN ('force_plan', 'evict_plan', 'kill_session', 'recompile_module', 'create_plan_guide', 'drop_plan_guide'));
    END IF;
END $do$;";

    /// <summary>
    /// V304 (#9410): the write-side counters on the store's own statement history: four <c>delta_*</c> columns on
    /// <c>collect.store_statement_history</c> and the four cumulative counters on <c>config.store_statement_baseline</c> they are
    /// differenced from. Nullable, no default: an older history row reads NULL, never 0, and a statement with a NULL baseline stores NULL
    /// deltas for its first hour. <c>delta_wal_bytes</c> and <c>wal_bytes</c> are <c>numeric</c> because <c>pg_stat_statements</c>
    /// types <c>wal_bytes</c> that way. An older build names its own column lists, so it ignores them.
    /// </summary>
    private const string V304Sql = @"
ALTER TABLE collect.store_statement_history
    ADD COLUMN IF NOT EXISTS delta_shared_blks_dirtied bigint,
    ADD COLUMN IF NOT EXISTS delta_shared_blks_written bigint,
    ADD COLUMN IF NOT EXISTS delta_wal_bytes numeric,
    ADD COLUMN IF NOT EXISTS delta_wal_fpi bigint;

ALTER TABLE config.store_statement_baseline
    ADD COLUMN IF NOT EXISTS shared_blks_dirtied bigint,
    ADD COLUMN IF NOT EXISTS shared_blks_written bigint,
    ADD COLUMN IF NOT EXISTS wal_bytes numeric,
    ADD COLUMN IF NOT EXISTS wal_fpi bigint;";

    /// <summary>
    /// V317 (#9433): <c>collect.slow_reads.reply_bytes</c>, and <c>reply_bytes_total</c> with <c>reply_bytes_count</c> on
    /// <c>collect.read_latency</c>. Nullable <c>bigint</c>, no default, so an older row says NULL where a 0 would claim an
    /// empty reply. A read whose size was never taken adds to neither column, so the average is over measured reads only. An older
    /// build names its own column lists, so it ignores them.
    /// </summary>
    private const string V317Sql = @"
ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS reply_bytes bigint;

ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS reply_bytes_total bigint,
    ADD COLUMN IF NOT EXISTS reply_bytes_count bigint;";

    /// <summary>
    /// V241 (#7497): <c>collect.blocked_process_reports.blocking_open_transaction_count</c>, the head blocker's <c>trancount</c> from the
    /// report XML. Nullable <c>integer</c>, no DEFAULT, no backfill (V199's shape): NULL for older rows and for a report with no
    /// <c>trancount</c>. <b>Appended LAST</b> because the writer is a positional binary COPY with an explicit column list, so a fresh
    /// store (the generated V1 table has the column, this ALTER no-ops) and an upgraded one share one column order. The trailing
    /// <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_blocked_process_reports</c>' pinned <c>SELECT *</c>.
    /// </summary>
    private const string V241Sql = @"
ALTER TABLE collect.blocked_process_reports ADD COLUMN IF NOT EXISTS blocking_open_transaction_count integer;
CREATE OR REPLACE VIEW v_blocked_process_reports AS SELECT * FROM blocked_process_reports;";

    /// <summary>
    /// V242 (#7567): <c>collect.pg_statement_text.own_entries</c>, a nullable <c>jsonb</c> array of <c>[user_id, database_id]</c> pairs
    /// of a <c>queryid</c> that are the service's own (their text ends with <c>PgOwnStatement.Marker</c>). Replaced on every hourly
    /// text upsert. NULL means no entry is known to be the service's, so the statement is shown.
    /// </summary>
    private const string V242Sql = PgStatementText.AddOwnEntriesColumnSql;

    /// <summary>
    /// V243 (#7573): <c>collect.waiting_tasks.program_name</c>, read from <c>sys.dm_exec_sessions</c> so a reader can leave the
    /// monitor's own waits out. Nullable <c>text</c>, no DEFAULT, no backfill (V241's shape): a reader never hides a NULL.
    /// <b>Appended LAST</b> for the positional binary COPY, as V241. There is no <c>v_waiting_tasks</c> view to re-expand.
    /// </summary>
    private const string V243Sql = @"
ALTER TABLE collect.waiting_tasks ADD COLUMN IF NOT EXISTS program_name text;";

    /// <summary>
    /// V244 (#7590): <c>collect.servers.connect_down_since</c>, <c>last_connect_error</c> and <c>next_connect_attempt</c>, the service's
    /// own answer to whether it can reach a server. A failed connect stamps the first failure's time (kept across restarts) and the
    /// exception message, a good connect clears both, so a failed server reads Offline at once instead of after the 30 minute
    /// collection age. <c>next_connect_attempt</c> is the backoff's next try. Nullable, no DEFAULT, no backfill: NULL makes no claim.
    /// </summary>
    private const string V244Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS connect_down_since timestamp,
    ADD COLUMN IF NOT EXISTS last_connect_error text,
    ADD COLUMN IF NOT EXISTS next_connect_attempt timestamp;";

    /// <summary>
    /// V245 (#7611): the three Database Protection overdue thresholds on <c>config.config_alert_settings</c>, each
    /// <c>integer NOT NULL DEFAULT</c> its built-in value so an existing store keeps its behavior.
    /// <c>checkdb_overdue_threshold_hours</c> is the probe's sentinel and is added LAST.
    /// </summary>
    private const string V245Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS backup_overdue_threshold_hours integer NOT NULL DEFAULT 168,
    ADD COLUMN IF NOT EXISTS log_backup_overdue_threshold_minutes integer NOT NULL DEFAULT 60,
    ADD COLUMN IF NOT EXISTS checkdb_overdue_threshold_hours integer NOT NULL DEFAULT 336;";

    /// <summary>
    /// V247 (#7639): <c>config.config_monitored_servers.xe_session_databases</c>, the databases that get Extended Events sessions on
    /// Azure SQL Database, <c>excluded_databases</c>' shape. Empty means every database. The column is the probe's sentinel.
    /// </summary>
    private const string V247Sql = @"
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS xe_session_databases text[] NOT NULL DEFAULT '{}'::text[];";

    /// <summary>
    /// V249 (#7731): <c>collect.pg_statement_stats.database_name</c>, from the <c>pg_database</c> join the kernel stats collector uses.
    /// The Top Query Shapes read groups by <c>(queryid, database_id)</c>, so a number alone does not say why one statement is two rows.
    /// Nullable <c>text</c>, no DEFAULT, no backfill (V243's shape): an older row reads NULL and the reply says
    /// <c>database &lt;id&gt;</c>. <b>Appended LAST</b> for the positional column order, as V128's identical <c>ALTER</c> on this table.
    /// No <c>v_</c> view or rollup reads the table.
    /// </summary>
    private const string V249Sql = @"
ALTER TABLE collect.pg_statement_stats ADD COLUMN IF NOT EXISTS database_name text;";
    /// <summary>
    /// V250 (#7691): <c>collect.memory_pressure_events.memory_node_id</c>. A server with several memory nodes writes one ring buffer
    /// record per node for the same event, so the grid listed the event once per node. Nullable <c>integer</c>, no DEFAULT, no backfill
    /// (V241's shape). <b>Appended LAST</b> for the positional binary COPY. The trailing <c>CREATE OR REPLACE VIEW</c> re-expands
    /// <c>v_memory_pressure_events</c>' pinned <c>SELECT *</c>.
    /// </summary>
    private const string V250Sql = @"
ALTER TABLE collect.memory_pressure_events ADD COLUMN IF NOT EXISTS memory_node_id integer;
CREATE OR REPLACE VIEW v_memory_pressure_events AS SELECT * FROM memory_pressure_events;";

    /* V252 (#7656): the Slack bot. A route's bot channel id and the time it was set, the sealed bot and app tokens on the notification
       settings row (opened like the webhook URLs), and one thread per investigation request: the channel the parent post went to and its
       ts. The stamp (slack_bot_channel_set_at, naive UTC) is written by a row trigger, so every path that writes the channel (the route
       writer, the store functions and the undo function) stamps it the same way: set or moved when the channel goes from blank to an
       id or to a different id, cleared when the channel is cleared, kept by a write that keeps the channel. The thread pass posts a
       request's parent only when the request opened at or after the stamp. The trigger function is REVOKEd from PUBLIC like the other
       trigger functions here (a trigger fires it without an EXECUTE check, so the table's writers lose nothing, and a login such as an
       alert source holds no EXECUTE on it). The thread table is owner-written, as config_server_actions
       is: REVOKE ALL ... CASCADE takes every privilege the default privileges gave from PUBLIC and each of the four roles that exists,
       and SELECT goes back to admin alone. Managed provisioning section 10e5 and provision-roles.sql step 3j5 do the same after their
       blanket grants. */
    private const string V252Sql = @"
ALTER TABLE config.config_notification_routes ADD COLUMN IF NOT EXISTS slack_bot_channel text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification_routes ADD COLUMN IF NOT EXISTS slack_bot_channel_set_at timestamp;

CREATE OR REPLACE FUNCTION config.notification_routes_stamp_slack_bot_channel()
RETURNS trigger
LANGUAGE plpgsql
AS $fn$
BEGIN
    IF TG_OP = 'INSERT' OR NEW.slack_bot_channel IS DISTINCT FROM OLD.slack_bot_channel THEN
        NEW.slack_bot_channel_set_at := CASE WHEN NEW.slack_bot_channel = '' THEN NULL ELSE (now() AT TIME ZONE 'UTC') END;
    END IF;
    RETURN NEW;
END
$fn$;
REVOKE ALL ON FUNCTION config.notification_routes_stamp_slack_bot_channel() FROM PUBLIC;

DROP TRIGGER IF EXISTS trg_notification_routes_slack_bot_channel_stamp ON config.config_notification_routes;
CREATE TRIGGER trg_notification_routes_slack_bot_channel_stamp
    BEFORE INSERT OR UPDATE OF slack_bot_channel ON config.config_notification_routes
    FOR EACH ROW EXECUTE FUNCTION config.notification_routes_stamp_slack_bot_channel();
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS slack_bot_token text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS slack_app_token text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS config.investigation_request_threads (
    request_id uuid PRIMARY KEY REFERENCES config.investigation_requests(request_id) ON DELETE CASCADE,
    channel_id text NOT NULL,
    thread_ts text NOT NULL,
    posted_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

REVOKE ALL ON config.investigation_request_threads FROM PUBLIC CASCADE;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE ALL ON config.investigation_request_threads FROM admin CASCADE;
        GRANT SELECT ON config.investigation_request_threads TO admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE ALL ON config.investigation_request_threads FROM viewer CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'web') THEN
        REVOKE ALL ON config.investigation_request_threads FROM web CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE ALL ON config.investigation_request_threads FROM mcp CASCADE;
    END IF;
END
$do$;";

    /* V253 (#7658): the Slack cards. One row per card the bot posted with buttons: the request and post key it was posted under, the channel
       and ts Slack gave it, the kind of record its buttons act on and that record's id, the request's server, and the card's state. A press
       names a card by channel and ts, and the service acts only on a card in this table; the row is decided once a press ends it. Owner-written
       like the thread table: REVOKE ALL ... CASCADE from PUBLIC and each of the four roles that exists, SELECT back to admin alone. Managed
       provisioning section 10e6 and provision-roles.sql step 3j6 do the same after their blanket grants. */
    private const string V253Sql = @"
CREATE TABLE IF NOT EXISTS config.investigation_slack_posts (
    request_id uuid NOT NULL REFERENCES config.investigation_requests(request_id) ON DELETE CASCADE,
    post_key text NOT NULL,
    channel_id text NOT NULL,
    message_ts text NOT NULL,
    kind text NOT NULL,
    record_id text NOT NULL DEFAULT '',
    server_id integer NOT NULL,
    state text NOT NULL DEFAULT 'live',
    decided_by text,
    decided_at timestamp,
    posted_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (request_id, post_key),
    UNIQUE (channel_id, message_ts)
);

REVOKE ALL ON config.investigation_slack_posts FROM PUBLIC CASCADE;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE ALL ON config.investigation_slack_posts FROM admin CASCADE;
        GRANT SELECT ON config.investigation_slack_posts TO admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE ALL ON config.investigation_slack_posts FROM viewer CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'web') THEN
        REVOKE ALL ON config.investigation_slack_posts FROM web CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE ALL ON config.investigation_slack_posts FROM mcp CASCADE;
    END IF;
END
$do$;";

    /* V254 (#7659): the chat requests. chat_thread_of links a chat request to the thread's first request (follow_up_of allows one follow-up per
       request, so a chat needs a column of its own). The asker table holds who asked in a chat request and the request level their grants gave,
       so the stamp and a follow-up's copy read one table. The message table is the audit row of each person's message: its natural key is the
       channel and ts, its text is the message with every mention of the bot removed, and its state says whether it waits, joined or opened a
       chat request. The reverse index on the thread table serves the lookup from a reply's channel and thread ts to the request. Both tables are
       owner-written: REVOKE ALL ... CASCADE from PUBLIC and each role that exists, SELECT back to admin alone; the mcp login reads neither, since a
       person's text is not data an agent reads except through the claim answer. Managed provisioning section 10e7 and provision-roles.sql step 3j7
       do the same after their blanket grants. */
    private const string V254Sql = @"
ALTER TABLE config.investigation_requests
    ADD COLUMN IF NOT EXISTS chat_thread_of uuid REFERENCES config.investigation_requests(request_id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS ix_investigation_requests_chat_thread_of
    ON config.investigation_requests (chat_thread_of) WHERE chat_thread_of IS NOT NULL;

CREATE TABLE IF NOT EXISTS config.investigation_request_askers (
    request_id uuid NOT NULL REFERENCES config.investigation_requests(request_id) ON DELETE CASCADE,
    person_id bigint NOT NULL REFERENCES config.person(person_id) ON DELETE CASCADE,
    identity text NOT NULL,
    request_level smallint NOT NULL,
    joined_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (request_id, person_id)
);

CREATE TABLE IF NOT EXISTS config.investigation_person_messages (
    channel_id text NOT NULL,
    ts text NOT NULL,
    thread_ts text NOT NULL,
    thread_request_id uuid NOT NULL REFERENCES config.investigation_requests(request_id) ON DELETE CASCADE,
    request_id uuid REFERENCES config.investigation_requests(request_id) ON DELETE SET NULL,
    person_id bigint REFERENCES config.person(person_id) ON DELETE SET NULL,
    identity text NOT NULL,
    message_text text NOT NULL,
    state text NOT NULL,
    received_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (channel_id, ts)
);

CREATE INDEX IF NOT EXISTS ix_investigation_person_messages_waiting
    ON config.investigation_person_messages (thread_request_id, received_at) WHERE state = 'waiting';

CREATE INDEX IF NOT EXISTS ix_investigation_person_messages_request
    ON config.investigation_person_messages (request_id) WHERE request_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_investigation_request_threads_channel_ts
    ON config.investigation_request_threads (channel_id, thread_ts);

REVOKE ALL ON config.investigation_request_askers FROM PUBLIC CASCADE;
REVOKE ALL ON config.investigation_person_messages FROM PUBLIC CASCADE;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE ALL ON config.investigation_request_askers FROM admin CASCADE;
        REVOKE ALL ON config.investigation_person_messages FROM admin CASCADE;
        GRANT SELECT ON config.investigation_request_askers TO admin;
        GRANT SELECT ON config.investigation_person_messages TO admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE ALL ON config.investigation_request_askers FROM viewer CASCADE;
        REVOKE ALL ON config.investigation_person_messages FROM viewer CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'web') THEN
        REVOKE ALL ON config.investigation_request_askers FROM web CASCADE;
        REVOKE ALL ON config.investigation_person_messages FROM web CASCADE;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE ALL ON config.investigation_request_askers FROM mcp CASCADE;
        REVOKE ALL ON config.investigation_person_messages FROM mcp CASCADE;
    END IF;
END
$do$;";

    /// <summary>
    /// V223 (#6873): <c>collect.database_protection</c>, per database the last good CHECKDB and the last full and log backup, read by
    /// <c>DatabaseProtectionCollector</c> (Darling only). A row carries raw UTC times, a platform label and a state word per fact
    /// (never, unknown, none_in_window, not_expected, unavailable), so "no backup in 60 days" reads apart from "the platform owns
    /// this". The overdue judgment is the reader's. A PLAIN table (<c>StaysPlainTable</c>) whose columns and index match
    /// <c>PgSchemaGenerator</c>'s output, so a fresh and an upgraded store agree. No grant: the <c>collect</c> schema carries blanket
    /// SELECT.
    /// The rung also adds three <c>config.config_alert_settings</c> columns, <c>boolean NOT NULL DEFAULT FALSE</c>, one per overdue
    /// alert. The alerts ship OFF.
    /// </summary>
    private const string V223Sql = @"
CREATE TABLE IF NOT EXISTS collect.database_protection (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    state_desc text,
    recovery_model_desc text,
    create_date timestamp,
    replica_role text,
    platform text,
    last_good_checkdb_time timestamp,
    checkdb_state text,
    last_full_backup_time timestamp,
    full_backup_state text,
    last_log_backup_time timestamp,
    log_backup_state text
);

CREATE INDEX IF NOT EXISTS idx_database_protection_time ON collect.database_protection(server_id, collection_time);

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS backup_overdue_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS log_backup_overdue_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS checkdb_overdue_enabled boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V224 (#6875): <c>collect.identity_capacity</c>, how full identity columns are, from <c>sys.identity_columns</c> via
    /// <c>IdentityCapacityCollector</c>: the top columns above 10 percent used per database plus one all-NULL marker row
    /// (<c>column_name</c> NULL) per scanned database, so a database with no high column reads as scanned and clean and an unscanned
    /// one has no marker. The marker index finds a database's newest scan by one seek. A PLAIN table (<c>StaysPlainTable</c>) whose
    /// columns and index match <c>PgSchemaGenerator</c>'s output. No grant, as V223.
    /// The rung also adds the "Identity Capacity" alert's <c>config.config_alert_settings</c> columns: <c>identity_capacity_enabled</c>
    /// (ships OFF) and the global warning and critical percents that a per-server or per-database override replaces.
    /// </summary>
    private const string V224Sql = @"
CREATE TABLE IF NOT EXISTS collect.identity_capacity (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    column_name text,
    data_type text,
    type_precision integer,
    last_value numeric(38,0),
    seed_value numeric(38,0),
    increment_value numeric(38,0),
    percent_used double precision,
    skip_reason text
);

CREATE INDEX IF NOT EXISTS idx_identity_capacity_time ON collect.identity_capacity(server_id, collection_time);

CREATE INDEX IF NOT EXISTS idx_identity_capacity_markers
    ON collect.identity_capacity (server_id, database_name, collection_time) WHERE column_name IS NULL;

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS identity_capacity_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS identity_capacity_warning_percent integer NOT NULL DEFAULT 70,
    ADD COLUMN IF NOT EXISTS identity_capacity_critical_percent integer NOT NULL DEFAULT 90;";

    /// <summary>
    /// V196 (#5632, step 5): Level 3 and the per-server action switches. <b>Nothing here turns an action on.</b>
    ///
    /// <c>ck_config_notification_routes_agent</c> allows <c>agent_level</c> NULL and 0 to 3, and
    /// <c>ck_investigation_requests_autonomy</c> allows <c>autonomy_level</c> 1 to 3, each replaced in place only when the stored
    /// definition does not name 3 (V191's guard). Level 3 still needs the four conditions of <c>ServerActionGate</c>.
    ///
    /// <c>config.config_server_actions</c>: one row per server and action, <c>enabled</c> defaulting to <c>false</c>. <b>No row means
    /// off, and the migration inserts none.</b> Deleted with its server (<c>ON DELETE CASCADE</c>) and joined to the
    /// <c>config_version</c> reload beacon as V191's overrides are. Grants are provisioning's (managed section 10e,
    /// provision-roles.sql step 3j): every role reads it and <b>only the owner writes it</b>, so no MCP tool, web route or
    /// <c>darling.json</c> key can turn a switch on. <b>No Lite twin:</b> Lite is advise-only.
    /// </summary>
    private const string V196Sql = @"
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_config_notification_routes_agent'
                 AND conrelid = 'config.config_notification_routes'::regclass
                 AND pg_get_constraintdef(oid) !~ 'ARRAY\[0, 1, 2, 3\]') THEN
        ALTER TABLE config.config_notification_routes DROP CONSTRAINT ck_config_notification_routes_agent;
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_agent CHECK (
                (agent_level IS NULL OR agent_level IN (0, 1, 2, 3))
                AND agent_max_per_hour BETWEEN 1 AND 60
                AND agent_max_per_day BETWEEN 1 AND 500
                AND agent_lease_minutes BETWEEN 5 AND 120
                AND agent_expiry_minutes BETWEEN 15 AND 1440);
    END IF;

    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_investigation_requests_autonomy'
                 AND conrelid = 'config.investigation_requests'::regclass
                 AND pg_get_constraintdef(oid) !~ 'ARRAY\[1, 2, 3\]') THEN
        ALTER TABLE config.investigation_requests DROP CONSTRAINT ck_investigation_requests_autonomy;
        ALTER TABLE config.investigation_requests
            ADD CONSTRAINT ck_investigation_requests_autonomy CHECK (autonomy_level IN (1, 2, 3));
    END IF;
END $do$;

CREATE TABLE IF NOT EXISTS config.config_server_actions
(
    server_id integer NOT NULL,
    action text NOT NULL,
    enabled boolean NOT NULL DEFAULT false,
    set_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_config_server_actions PRIMARY KEY (server_id, action),
    CONSTRAINT fk_config_server_actions_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_config_server_actions_action CHECK (action IN ('force_plan', 'evict_plan', 'kill_session')),
    CONSTRAINT ck_config_server_actions_set_by CHECK (btrim(set_by) <> '')
);

DROP TRIGGER IF EXISTS trg_bump_server_actions ON config.config_server_actions;
CREATE TRIGGER trg_bump_server_actions
    AFTER INSERT OR UPDATE OR DELETE ON config.config_server_actions
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V299 (#9349): the persisted object usage chain: <c>collect.object_usage_snapshots</c>, <c>object_usage_deltas</c> and
    /// <c>object_usage_runs</c> (<see cref="ObjectUsageChain.CreateSql"/>). Created empty, so the rung scans nothing. Plain tables here:
    /// the service turns the two per-snapshot tables into compressed hypertables on a TimescaleDB store
    /// (<see cref="TimescaleSupport.EnsureObjectUsageHypertablesAsync"/>), and the retention pass purges them at the horizon of
    /// <c>index_object_stats</c>. No GRANT: the <c>collect</c> schema's blanket SELECT covers them. An older build does not know them.
    /// </summary>
    private const string V299Sql = ObjectUsageChain.CreateSql;
}
