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
    /// V155 (#4765) adds the interval's UTC end to <c>query_store_stats</c> and <c>query_store_interval_wide</c>. Query
    /// Store stores no row for an empty interval, so the gap to the previous row overstates an interval's length.
    /// <para>NULL (no end stored) makes a reader use that gap. The column is appended last because both bulk writers are
    /// positional. The trailing view re-create re-expands its frozen <c>SELECT *</c>, unqualified for the drift guard.</para>
    /// </summary>
    private const string V155Sql = @"
ALTER TABLE collect.query_store_stats ADD COLUMN IF NOT EXISTS interval_end_time_utc timestamp;
ALTER TABLE collect.query_store_interval_wide ADD COLUMN IF NOT EXISTS interval_end_time_utc timestamp;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;";

    /// <summary>
    /// V156 (#4834) adds the hour's longest single checkpoint sync to <c>store_metrics</c>, because the pressure rule
    /// averages sync time and hides one long sync (#4037, #4823). NULL, never zero, when the sampler took no difference.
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
    /// V157 adds <c>config_mute_rules.server_id</c>, because a display name is not an identity (two databases on one
    /// logical server share it). NULL is a name-keyed rule. No foreign key: a rule outlives a removed server.
    /// </summary>
    private const string V157Sql = @"ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS server_id integer;";

    /// <summary>
    /// V158 (#4961) adds the one-row <c>config_install_id</c>, which tells this install's Extended Events sessions from
    /// another's. Lowercase hex, since session names can be case-sensitive. A binding to another store mints a new id.
    /// <para>The binding is <c>system_identifier</c> (nullable: <c>pg_control_system()</c> can be revoked) and the database
    /// OID. The service inserts the row with <c>ON CONFLICT DO NOTHING</c>, so two simultaneous starts make one row.</para>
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
    /// V159 adds the <c>table_oid</c> and <c>server_major</c> bindings (#4961). <c>pg_upgrade</c> makes a new
    /// <c>system_identifier</c> but keeps OIDs (<see cref="StoreInstallId.IsSameStore"/>), and the major tells that
    /// upgrade from a row copied into a fresh install, where OIDs can repeat.
    /// </summary>
    private const string V159Sql = @"
ALTER TABLE config.config_install_id
    ADD COLUMN IF NOT EXISTS table_oid bigint,
    ADD COLUMN IF NOT EXISTS server_major integer;";

    /// <summary>
    /// V160 (#4938) adds <c>config_collector_run_times</c>, in its own table because a released viewer's schedule Save
    /// deletes and reinserts schedule rows with a fixed column list, which would reset a new column.
    /// <para>The value is minutes after midnight on the monitored server's clock. <c>server_id</c> NULL is fleet-wide,
    /// a server row wins, and -1 (server rows only) means no fixed time there.</para>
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
    /// V161 (#5094) adds the per-day summary that <c>get_query_store_top</c> reads for long windows.
    /// <para>Approximate by design: a day is built after it ends and once more a day later, so later changes are missed.
    /// Plain tables because the builder rewrites whole days. <c>NULLS NOT DISTINCT</c> as key columns are often NULL.</para>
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
    /// V162 (#5097) adds <c>collect.slow_reads</c>, self-telemetry left out of <c>CollectorCatalog.All</c>. The writer
    /// does its own retention and row cap, so there is no sweep entry.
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
    /// V163 (#5097) adds an hourly per-statement history of the store's own <c>pg_stat_statements</c>. Not a collector
    /// (V111). The previous counters sit in <c>config.store_statement_baseline</c> so a restart can still take a delta.
    /// <para>No statement text is stored. <c>max_exec_ms</c> is cumulative. An entry evicted and re-added undercounts
    /// (<c>dealloc_delta</c> is the hint), and <c>first_seen</c> can be an upper bound.</para>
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
    /// V164 (#4605) adds the hourly row-count ledger of <c>query_stats</c>, so the count guard reads ledger rows instead
    /// of scanning raw. See <see cref="QueryStatsHourLedger"/>. No Lite twin.
    /// </summary>
    private const string V164Sql = QueryStatsHourLedger.CreateSql;

    /// <summary>
    /// V300 (#9357) is V164's ledger for <c>procedure_stats</c>. See <see cref="ProcedureStatsHourLedger"/>.
    /// </summary>
    private const string V300Sql = ProcedureStatsHourLedger.CreateSql;

    /// <summary>
    /// V165 (#5366) adds the published password key and legacy pin tables. See <see cref="PasswordKeyTables"/>.
    /// <para>Triggers refuse every writer but the store owner, and provisioning revokes all other privileges.</para>
    /// </summary>
    private const string V165Sql = PasswordKeyTables.CreateSql;

    /// <summary>
    /// V166 adds <c>pagerduty_auto_resolve</c> (default FALSE). Non-secret, so the read-only roles can SELECT it
    /// (<c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>, <c>Darling/tools/provision-roles.sql</c>).
    /// </summary>
    private const string V166Sql = @"
ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS pagerduty_auto_resolve boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V167 (#5456) records the old-format saved passwords in the store (<see cref="LegacyPinCandidateTables"/>). The
    /// triggers come before the capture, in one transaction. A new rung because a store at 165 does not rerun V165.
    /// </summary>
    private const string V167Sql = LegacyPinCandidateTables.CreateSql + "\n\n" + LegacyPinCandidateTables.CaptureSql;

    /// <summary>
    /// V168 (#5448) adds per-day per-plan totals for PLAN_REGRESSION's closed days, and a trigger that marks a day stale
    /// when a late row lands. Sums, not averages, so days add up to the single 14-day aggregate.
    /// <para>A day is valid while <c>late_seq</c> equals <c>built_seq</c>, read BEFORE aggregating, so a racing late row
    /// invalidates it. The trigger bumps once per transaction (repeated bumps of one tuple cost quadratic time).</para>
    /// <para>The <c>(server_id, first_execution_time)</c> index builds in the background (#5507), since a rung's build
    /// runs in the startup transaction.</para>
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
    /// V169 (#5452) adds the per-server AWS role, with a generated flag the read-only roles read instead of the
    /// external ID. The CHECK is a coarse backstop (<c>AwsRoleSettings</c> holds the rules) and uses <c>char_length</c>
    /// because PostgreSQL regexes refuse a repeat count above 255.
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
    /// V170 (#5495) adds the hourly rollup of PostgreSQL I/O counters for long windows. See <see cref="PgIoStatsHourly"/>.
    /// The hourly tick fills it, and a read stays on raw rows until its window is covered.
    /// </summary>
    private const string V170Sql = PgIoStatsHourly.CreateSql;

    /// <summary>
    /// V179 (#5640) holds the Client Timeouts alert's store objects: <c>attention_events</c>, the mute rules'
    /// <c>client_app_pattern</c> and the alert settings. The table stays plain (#3035, #3044, #3107).
    /// <para>The alert ships off, its default bars being unmeasured guesses. Defaults are literals because a migration's
    /// text is frozen.</para>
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
    /// V176 (#5638) adds per-collection totals of <c>procedure_stats</c> for the raw duration trend, written in the
    /// COPY's transaction. No backfill, so a collection without a totals row is read from its rows.
    /// </summary>
    private const string V176Sql = ProcedureStatsTotals.CreateSql;

    /// <summary>
    /// V177 (#5641) adds the Runnable Queue alert settings. Defaults are literals of <c>RunnableQueueEvaluator</c>'s,
    /// since a migration's text is frozen. The floors are enforced on write and read, not by CHECK.
    /// </summary>
    private const string V177Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS runnable_queue_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS runnable_queue_warning_per_scheduler integer NOT NULL DEFAULT 8,
    ADD COLUMN IF NOT EXISTS runnable_queue_critical_per_scheduler integer NOT NULL DEFAULT 16;";

    /// <summary>
    /// V178 (#5684) adds per-collection <c>last_execution_time</c> maxima for the Query Store watermark seed read
    /// (<see cref="QueryStoreWatermarks"/>). One coverage row holds when the rung ran, and before it raw is authoritative.
    /// </summary>
    private const string V178Sql = QueryStoreWatermarks.CreateSql;

    /// <summary>
    /// V181 (#5750) scopes a notification route to one server or a tag subtree. The match <c>*</c> needs a scope.
    /// <para>No foreign key or ON DELETE: an orphaned route must stay and match nothing, not widen to fleet-wide.
    /// The <c>*</c> CHECK is NOT VALID so an existing unscoped row still migrates.</para>
    /// <para>V32 gave the tag tables no reload beacon, so this rung adds one, since a scoped route depends on them.</para>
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
    /// V182 (#5506) adds window band, peak in-flight and connection wait to read latency. The band joins the primary key
    /// so short and long reads of a route keep separate histograms. The key is re-added only while it lacks the band.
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
    /// V183 (#5793) records who made each read, with no personal data (web sessions are a salted hash). The caller stays
    /// out of the hourly key, which would multiply rows by the number of clients.
    /// </summary>
    private const string V183Sql = @"
ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS caller text;

ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS distinct_callers integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V187 (#5825) adds opt-in resolution sends: a fleet flag per channel, a route override where NULL follows the flag,
    /// and the alert log's record of the send. Grants are provisioning's. No Lite twin (Lite shows a tray notification).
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
    /// V186 (#5810) adds <c>collect.collection_log_hourly</c>, the rollup <c>get_collection_health</c> reads for closed
    /// hours. The histogram gives a bucketed p95. A rewind is a DROP TABLE.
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
    /// V188 (#5821) stores the alert values on the request's link rows, because a request opens before the page is sent
    /// and the history row is written after it, so an agent claiming mid-send finds none.
    /// </summary>
    private const string V188Sql = @"
ALTER TABLE config.investigation_request_alerts
    ADD COLUMN IF NOT EXISTS current_value double precision,
    ADD COLUMN IF NOT EXISTS threshold_value double precision,
    ADD COLUMN IF NOT EXISTS muted boolean,
    ADD COLUMN IF NOT EXISTS detail_text text,
    ADD COLUMN IF NOT EXISTS context_json text;";

    /// <summary>
    /// V190 (#5857) adds <c>store_metrics.size_estimated</c>. Exact sizes make a file call per chunk, so most sweeps
    /// estimate from the compression catalog. NULL reads as exact.
    /// </summary>
    private const string V190Sql = @"
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS size_estimated boolean;";

    /// <summary>
    /// V191 (#5909, Phase B of #5632) is the store for Level 2, where an agent may change alert settings.
    /// <para><c>agent_actions_enabled</c> defaults true: a Level 2 route is the opt-in, this is the off switch.</para>
    /// <para>A threshold override's <c>request_id</c> has no foreign key because the override outlives the request, and it
    /// is never aged. <c>value</c> matches the store's own threshold type. The keys Level 2 may touch are #5910's.</para>
    /// <para><c>practice_of</c> has no foreign key, so a practice request survives deletion of the one it replays.</para>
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
    /// V193 (#5997, Phase C of #5632) is the store for investigation evidence, follow-ups and signed webhooks.
    /// <para><c>follow_up_of</c> has no foreign key, since a follow-up outlives its request. Signature merges are undone
    /// by stamping <c>undone_at</c> and are never aged.</para>
    /// <para>The signing keys are carved out of the read roles' grants. <c>fallback_route_id</c> has no foreign key: an id
    /// naming no route reads as no fallback. <c>module_modify_date</c> is filled by the collector (#6009).</para>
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
    /// V194 (#5985, #5971) adds <c>database_name</c> to a query-tag sighting's unique key, so one hash seen in two
    /// databases keeps a row for each. The new index is created before the old one is dropped.
    /// </summary>
    private const string V194Sql = @"
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_tag_sightings_key_db
    ON collect.query_tag_sightings (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''));
DROP INDEX IF EXISTS collect.ux_query_tag_sightings_key;";

    /// <summary>
    /// V195 (#5632) adds <c>query_store_forced_plans</c>. An all-NULL marker row per captured database lets a lifted force
    /// read as REMOVED rather than not captured. Columns and index must match <c>PgSchemaGenerator</c>'s output.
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
    /// V197 (#5632) links a plan-force check to its force and check number, unique so a replayed sweep makes one request.
    /// Not <c>follow_up_of</c>: a request has one follow-up child, which the agent's own <c>follow_up_at</c> needs.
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
    /// V198 (#6066) adds the store's pseudonym key (<c>PerformanceMonitor.Common.PseudonymKey</c>), seeded here so two
    /// services cannot race to make one. <c>ON CONFLICT DO NOTHING</c> keeps a restored store on its key.
    /// <para>Only the owner reads it. It is revoked in the same transaction so no default grant outlives the migration.</para>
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
    /// V199 (#5632) adds head-blocker session columns to <c>dmv_blocking_snapshots</c>. Times stay on the monitored
    /// server's clock because a kill step compares <c>login_time</c> with the server's own value.
    /// <para>Appended last because the writer is a positional binary COPY. The view re-create re-expands its frozen
    /// <c>SELECT *</c>.</para>
    /// </summary>
    private const string V199Sql = @"
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_login_time timestamp;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_last_request_end_time timestamp;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_open_transaction_count integer;
ALTER TABLE collect.dmv_blocking_snapshots ADD COLUMN IF NOT EXISTS blocking_tran_log_bytes_used bigint;
CREATE OR REPLACE VIEW v_dmv_blocking_snapshots AS SELECT * FROM dmv_blocking_snapshots;";

    /// <summary>
    /// V200 (#6098) adds the Volume Free Space alert's excluded volumes. The match rule lives in
    /// <c>PerformanceMonitor.Alerting.VolumeExclusions</c>.
    /// </summary>
    private const string V200Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS excluded_volumes text[] NOT NULL DEFAULT '{}'::text[];";

    /// <summary>
    /// V201 (#6160) adds what the collector learned about a force: newer plan ids carrying it (SQL Server can recompile a
    /// force under a new plan id), and any covering plan guide. Text because the writer has no array type.
    /// Appended last for the positional binary COPY.
    /// </summary>
    private const string V201Sql = @"
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS variant_plan_ids text;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_name text;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_enabled boolean;
ALTER TABLE collect.query_store_forced_plans ADD COLUMN IF NOT EXISTS plan_guide_scope text;";

    /// <summary>
    /// V202 (#6159) adds <c>primary_replica</c>, which a secondary can read when its replica list has no PRIMARY row.
    /// Appended last for the positional binary COPY.
    /// </summary>
    private const string V202Sql = @"
ALTER TABLE collect.ag_replica_states ADD COLUMN IF NOT EXISTS primary_replica text;";

    /// <summary>
    /// V205 (#6235) adds <c>expires_at_utc</c> to custom alert rules. Expiry is computed, never stored, so an expired rule
    /// comes back when the time is moved or cleared.
    /// </summary>
    private const string V205Sql = @"
ALTER TABLE config.custom_alert_rules ADD COLUMN IF NOT EXISTS expires_at_utc timestamp;";

    /// <summary>
    /// V203 (#6170) adds the login for the PostgreSQL hypothetical-index check, holding an <c>env:</c> or <c>file:</c>
    /// reference, never the password. The check never runs under the monitoring login.
    /// </summary>
    private const string V203Sql = @"
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS hypothetical_index_username text;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS hypothetical_index_encrypted_password text;";

    /// <summary>
    /// V206 (#6227) lets a schedule row's <c>enabled</c> be NULL (inherit), so a fleet-wide disable still reaches a server
    /// that only overrides frequency. An older build fails on a NULL (the README's rollback list has the statement).
    /// <para>The rung tidies stored rows before adding the CHECKs, since the viewer's save reinserts a scope's rows.</para>
    /// <para>No foreign key, as a removed server keeps its schedule. A trigger clears rows held under an id never seen.
    /// It is <c>SECURITY DEFINER</c> because the registering roles cannot delete schedule rows.</para>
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
    /// V204 (#6214) adds folders, personal views and owners to <c>config.custom_views</c>. <c>created_by</c> is only a
    /// display name. <c>owner_key</c> (a hash of the ID token's issuer and subject) decides access to a personal view.
    /// <para>Name uniqueness is per folder for shared views and per owner for personal ones.</para>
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
    /// V208 (#6231) adds a mute rule's start time, NULL from creation. An older build ignores it, so a rolled-back build
    /// mutes early.
    /// </summary>
    private const string V208Sql = @"
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS starts_at_utc timestamp;";

    /// <summary>
    /// V209 (#6211) sets how many plans per database-hour and metric the Query Store collector fetches text and XML for
    /// (0 or less fetches every new plan). The Viewer's save writes it as the admin role.
    /// </summary>
    private const string V209Sql = @"
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS query_store_fetch_top_n integer NOT NULL DEFAULT 100;";

    /// <summary>
    /// V213 (#6254) adds the Query Store read replica and the log's <c>read_source</c>. An older build ignores both.
    /// </summary>
    private const string V213Sql = @"
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS query_store_replica text;
ALTER TABLE collect.collection_log ADD COLUMN IF NOT EXISTS read_source text;

/* The log lives in the collect schema, and its passthrough view freezes its column list at CREATE (the V80 lesson), so every read
   of the log (the MCP tools, the web page, the Viewer) would never see read_source without this. Appending is the one alteration
   CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V210 (#6281, #5632) stops MCP tag writes from changing which servers an agent route covers, as
    /// <c>update_notification_route</c> refuses a scope change over MCP. Held: login <c>mcp</c> or <c>darling.surface</c>
    /// = <c>mcp</c> (set transaction-locally). It tests <c>session_user</c> because the function is SECURITY DEFINER.
    /// <para>A trigger raises <c>DL403</c> when a reachable tag scopes a route with <c>agent_level</c> set, Off included.
    /// Unregistered servers count, as their tag rows return on re-add, so <c>remove_server</c> is refused too.</para>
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
    /// V211 (#5736) adds the multiples of the relative Client Timeouts bars. Each bar is max(floor, multiple x the
    /// server's own p99.9 3-minute attention rate over 7 days), the older per-minute columns being the floors.
    /// </summary>
    private const string V211Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS client_timeouts_warning_multiple integer NOT NULL DEFAULT 3,
    ADD COLUMN IF NOT EXISTS client_timeouts_critical_multiple integer NOT NULL DEFAULT 10;";
    /// <summary>
    /// V212 (#6285, #6339) adds <c>collect.servers.machine_identity</c>, the machine's own name, so <c>add_servers</c> and
    /// <c>edit_server</c> recognise a machine reached under a second name. NULL where the server cannot report it.
    /// It lives on the registry because no retention purge touches it.
    /// </summary>
    private const string V212Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS machine_identity text;";
    /// <summary>
    /// V214 (#6334) adds <c>config_known_patterns</c>, operator notes shown beside matching alerts. Context only: an entry
    /// never mutes or changes an alert. NULL scope columns mean any (<c>KnownPatternMatcher</c> holds the time rule).
    /// <para>The CHECKs hold every column to what a reader can load, so a direct write cannot break the read of every
    /// entry. The time zone check is shape only, as PostgreSQL and .NET zone names differ.</para>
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
    /// V215 indexes the investigation tables for their follow-up, request list, report lookup and retention-delete
    /// reads. Each partial predicate is implied by its read's WHERE clause. Not CONCURRENTLY, as the tables are small.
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
    /// V216 (#5736) ships the Client Timeouts alert on: default TRUE, and the stored FALSE is moved too.
    /// <para>A stored FALSE cannot be told from V179's default or a Settings save of the whole row, so an operator who
    /// turned it off switches it off again (README rollback note, docs/alerts.md).</para>
    /// </summary>
    private const string V216Sql = @"
ALTER TABLE config.config_alert_settings ALTER COLUMN client_timeouts_enabled SET DEFAULT TRUE;
UPDATE config.config_alert_settings SET client_timeouts_enabled = TRUE WHERE client_timeouts_enabled = FALSE;";

    /// <summary>
    /// V217 (#6581) adds <c>collect.query_store_hints</c>. An all-NULL marker row per captured database lets a removed
    /// hint read as CLEARED rather than not captured. Columns and index must match <c>PgSchemaGenerator</c>'s output.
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
    /// V222 (#6874) adds <c>collect.agent_alerts</c> and the "Agent Alert Gaps" alert's switch (ships off). An instance
    /// with no alerts writes one NULL <c>alert_id</c> marker row, so "none defined" differs from "never collected".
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
    /// V218 (#6569) lets the server actions CHECK name <c>recompile_module</c> and the plan guide actions. It inserts no
    /// row, so each action starts off.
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
    /// V304 (#9410) adds write-side counters to the store's statement history and its baseline. A statement with no
    /// baseline stores NULL deltas. The WAL byte columns are <c>numeric</c>, as <c>pg_stat_statements</c> types them.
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
    /// V317 (#9433) records reply sizes. NULL, never 0, when a size was not taken, so averages cover measured reads only.
    /// </summary>
    private const string V317Sql = @"
ALTER TABLE collect.slow_reads
    ADD COLUMN IF NOT EXISTS reply_bytes bigint;

ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS reply_bytes_total bigint,
    ADD COLUMN IF NOT EXISTS reply_bytes_count bigint;";

    /// <summary>
    /// V241 (#7497) adds the head blocker's <c>trancount</c>. <b>Appended LAST</b> for the positional binary COPY, and the
    /// view re-create re-expands its pinned <c>SELECT *</c>.
    /// </summary>
    private const string V241Sql = @"
ALTER TABLE collect.blocked_process_reports ADD COLUMN IF NOT EXISTS blocking_open_transaction_count integer;
CREATE OR REPLACE VIEW v_blocked_process_reports AS SELECT * FROM blocked_process_reports;";

    /// <summary>
    /// V242 (#7567) adds <c>pg_statement_text.own_entries</c>, the <c>[user_id, database_id]</c> pairs that are the
    /// service's own statements (<c>PgOwnStatement.Marker</c>). NULL means none known, so the statement is shown.
    /// </summary>
    private const string V242Sql = PgStatementText.AddOwnEntriesColumnSql;

    /// <summary>
    /// V243 (#7573) adds <c>waiting_tasks.program_name</c> so a reader can leave the monitor's own waits out.
    /// A reader never hides a NULL. <b>Appended LAST</b> for the positional binary COPY.
    /// </summary>
    private const string V243Sql = @"
ALTER TABLE collect.waiting_tasks ADD COLUMN IF NOT EXISTS program_name text;";

    /// <summary>
    /// V244 (#7590) records the service's own connect state, so a failed server reads Offline at once rather than
    /// after the collection age. A good connect clears it, and NULL makes no claim.
    /// </summary>
    private const string V244Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS connect_down_since timestamp,
    ADD COLUMN IF NOT EXISTS last_connect_error text,
    ADD COLUMN IF NOT EXISTS next_connect_attempt timestamp;";

    /// <summary>
    /// V245 (#7611) adds the Database Protection overdue thresholds. <c>checkdb_overdue_threshold_hours</c> is the probe's
    /// sentinel and is added LAST.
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
    /// V249 (#7731) adds <c>pg_statement_stats.database_name</c>, because <c>(queryid, database_id)</c> grouping shows one
    /// statement as two rows that a number alone cannot explain. <b>Appended LAST</b> for the positional column order.
    /// </summary>
    private const string V249Sql = @"
ALTER TABLE collect.pg_statement_stats ADD COLUMN IF NOT EXISTS database_name text;";
    /// <summary>
    /// V250 (#7691) adds <c>memory_node_id</c>, since each memory node writes its own ring buffer record per event.
    /// <b>Appended LAST</b> for the positional binary COPY, and the view re-create re-expands its <c>SELECT *</c>.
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
    /// V223 (#6873) adds <c>collect.database_protection</c>, raw UTC times plus a state word per fact, so "no backup
    /// found" reads apart from "the platform owns this". The reader judges overdue. The alerts ship off.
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
    /// V224 (#6875) adds <c>collect.identity_capacity</c> and the alert's settings (ships off). A NULL
    /// <c>column_name</c> marker row per scanned database tells scanned-and-clean from unscanned.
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
    /// V196 (#5632): Level 3 and the per-server action switches. <b>Nothing here turns an action on:</b> no row means
    /// off. Level 3 still needs <c>ServerActionGate</c>'s conditions. <b>Only the owner writes the switches</b>, so no
    /// MCP tool, web route or <c>darling.json</c> key can turn one on. No Lite twin (advise-only).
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
    /// V299 (#9349) adds the object usage chain (<see cref="ObjectUsageChain.CreateSql"/>), plain tables that
    /// <see cref="TimescaleSupport.EnsureObjectUsageHypertablesAsync"/> converts and retention purges.
    /// </summary>
    private const string V299Sql = ObjectUsageChain.CreateSql;
}
