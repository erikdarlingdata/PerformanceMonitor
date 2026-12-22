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
    /// V2 — the servers registry and the per-run collection_log. Column names mirror Lite's DuckDB schema
    /// (duckdb_duration_ms records the Postgres storage phase here). Lite's auth columns are omitted because
    /// auth lives in darling.json.
    /// </summary>
    private const string V2Sql = @"
CREATE TABLE IF NOT EXISTS servers (
    server_id integer NOT NULL PRIMARY KEY,
    server_name text NOT NULL,
    display_name text,
    is_enabled boolean NOT NULL DEFAULT TRUE,
    sql_engine_edition integer,
    sql_major_version integer,
    created_date timestamp,
    modified_date timestamp
);

CREATE TABLE IF NOT EXISTS collection_log (
    log_id bigint NOT NULL,
    server_id integer NOT NULL,
    server_name text,
    collector_name text NOT NULL,
    collection_time timestamp NOT NULL,
    duration_ms integer,
    status text NOT NULL,
    error_message text,
    rows_collected integer,
    sql_duration_ms integer,
    duckdb_duration_ms integer
);

CREATE INDEX IF NOT EXISTS idx_collection_log_time ON collection_log(server_id, collection_time);";

    /// <summary>
    /// V3 — the alerting stores, each mirroring its Lite DuckDB twin column-for-column: <c>config_alert_log</c>,
    /// <c>config_edge_trigger_watermarks</c> (#1091, #1145, keyed on (server_id, metric_name) for the upserts) and
    /// <c>config_mute_rules</c>. The alert-log index serves the per-(server, metric) cooldown seeds.
    /// </summary>
    private const string V3Sql = @"
CREATE TABLE IF NOT EXISTS config_alert_log (
    alert_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    metric_name text NOT NULL,
    current_value double precision NOT NULL,
    threshold_value double precision NOT NULL,
    alert_sent boolean NOT NULL DEFAULT FALSE,
    notification_type text NOT NULL DEFAULT 'tray',
    send_error text,
    dismissed boolean NOT NULL DEFAULT FALSE,
    muted boolean NOT NULL DEFAULT FALSE,
    detail_text text,
    context_json text
);

CREATE INDEX IF NOT EXISTS idx_config_alert_log_time ON config_alert_log(server_id, metric_name, alert_time);

CREATE TABLE IF NOT EXISTS config_edge_trigger_watermarks (
    server_id integer NOT NULL,
    metric_name text NOT NULL,
    watermark integer NOT NULL,
    watermark_time timestamp,
    updated_at timestamp NOT NULL,
    PRIMARY KEY (server_id, metric_name)
);

CREATE TABLE IF NOT EXISTS config_mute_rules (
    id text NOT NULL PRIMARY KEY,
    enabled boolean NOT NULL DEFAULT TRUE,
    created_at_utc timestamp NOT NULL,
    expires_at_utc timestamp,
    reason text,
    server_name text,
    metric_name text,
    database_pattern text,
    query_text_pattern text,
    wait_type_pattern text,
    job_name_pattern text
);";

    /// <summary>
    /// V4 — <c>analysis_findings</c> (Lite's AnalysisSchema v3 plus <c>remediation_action_json</c>), the
    /// <c>analysis_muted</c> registry (keeps its primary key) and the <c>v_*</c> passthrough views the ported
    /// analysis SQL reads. Findings has no primary key (hypertable partition-column rule, bulk COPY).
    /// <c>muted_date</c> has no DEFAULT CURRENT_TIMESTAMP because that would stamp the PG server's local clock.
    /// Every view targets a V1 collector table, pinned by test.
    /// </summary>
    private const string V4Sql = @"
CREATE TABLE IF NOT EXISTS analysis_findings (
    finding_id bigint NOT NULL,
    analysis_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    time_range_start timestamp,
    time_range_end timestamp,
    severity double precision NOT NULL,
    confidence double precision NOT NULL,
    category text NOT NULL,
    story_path text NOT NULL,
    story_path_hash text NOT NULL,
    story_text text NOT NULL,
    root_fact_key text NOT NULL,
    root_fact_value double precision,
    leaf_fact_key text,
    leaf_fact_value double precision,
    fact_count integer NOT NULL,
    incident_id text,
    remediation_action_json text
);

CREATE INDEX IF NOT EXISTS idx_analysis_findings_time ON analysis_findings(server_id, analysis_time);
CREATE INDEX IF NOT EXISTS idx_analysis_findings_hash ON analysis_findings(story_path_hash);

CREATE TABLE IF NOT EXISTS analysis_muted (
    mute_id bigint NOT NULL PRIMARY KEY,
    server_id integer,
    database_name text,
    story_path_hash text NOT NULL,
    story_path text NOT NULL,
    muted_date timestamp NOT NULL,
    reason text
);

CREATE INDEX IF NOT EXISTS idx_analysis_muted_hash ON analysis_muted(story_path_hash);

CREATE OR REPLACE VIEW v_wait_stats AS SELECT * FROM wait_stats;
CREATE OR REPLACE VIEW v_query_stats AS SELECT * FROM query_stats;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;
CREATE OR REPLACE VIEW v_cpu_utilization_stats AS SELECT * FROM cpu_utilization_stats;
CREATE OR REPLACE VIEW v_memory_grant_stats AS SELECT * FROM memory_grant_stats;
CREATE OR REPLACE VIEW v_memory_stats AS SELECT * FROM memory_stats;
CREATE OR REPLACE VIEW v_perfmon_stats AS SELECT * FROM perfmon_stats;
CREATE OR REPLACE VIEW v_session_stats AS SELECT * FROM session_stats;
CREATE OR REPLACE VIEW v_file_io_stats AS SELECT * FROM file_io_stats;
CREATE OR REPLACE VIEW v_blocked_process_reports AS SELECT * FROM blocked_process_reports;
CREATE OR REPLACE VIEW v_deadlocks AS SELECT * FROM deadlocks;
CREATE OR REPLACE VIEW v_dmv_blocking_snapshots AS SELECT * FROM dmv_blocking_snapshots;
CREATE OR REPLACE VIEW v_index_object_stats AS SELECT * FROM index_object_stats;
CREATE OR REPLACE VIEW v_database_size_stats AS SELECT * FROM database_size_stats;
CREATE OR REPLACE VIEW v_tempdb_stats AS SELECT * FROM tempdb_stats;
CREATE OR REPLACE VIEW v_query_snapshots AS SELECT * FROM query_snapshots;
CREATE OR REPLACE VIEW v_database_config AS SELECT * FROM database_config;";

    /* V5 — the five passthrough views V4 left out, completing the v_* twin of Lite's DuckDB
       view layer so every ported viewer query stays byte-identical to Lite's (the copy-parity
       program's tail tabs read these: Running Jobs, Configuration ×3, Daily Summary /
       Collection Health). Tables all exist since V1/V2; views only. */
    private const string V5Sql = @"
CREATE OR REPLACE VIEW v_running_jobs AS SELECT * FROM running_jobs;
CREATE OR REPLACE VIEW v_server_config AS SELECT * FROM server_config;
CREATE OR REPLACE VIEW v_database_scoped_config AS SELECT * FROM database_scoped_config;
CREATE OR REPLACE VIEW v_trace_flags AS SELECT * FROM trace_flags;
CREATE OR REPLACE VIEW v_collection_log AS SELECT * FROM collection_log;";

    /* V6 — the two memory passthrough views V4/V5 left out, needed by the Memory tab port (W1j): the
       Memory Clerks + Memory Pressure Events sub-tabs read v_memory_clerks / v_memory_pressure_events,
       mirroring Lite, so their ported SQL stays byte-identical. Tables exist since V1; views only. */
    private const string V6Sql = @"
CREATE OR REPLACE VIEW v_memory_clerks AS SELECT * FROM memory_clerks;
CREATE OR REPLACE VIEW v_memory_pressure_events AS SELECT * FROM memory_pressure_events;";

    /* V7 — the deferred-plan-capture columns the viewer's blocked-process/deadlock/procedure "View
       Plan" surfaces read (PR #1262, extending the #1349 pattern to three more collectors). All are
       nullable text appended to existing collector tables, so a store already at V1's pre-plan shape
       comes up to shape with one ADD COLUMN each; a fresh install already has them (V1 is generated
       from the current collector definitions, which now include these columns), and ADD COLUMN IF NOT
       EXISTS makes that a harmless no-op. Darling captures the plans because DarlingConfig.CapturePlans
       defaults true (CollectorContext.CapturePlanXml) — no config change; Lite never sets the flag and
       always writes NULL here. Appended (not inserted) so a fresh V1 store and an upgraded V7 store keep
       an identical physical column order. */
    private const string V7Sql = @"
ALTER TABLE procedure_stats ADD COLUMN IF NOT EXISTS query_plan_xml text;
ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS blocked_query_plan_xml text;
ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS blocking_query_plan_xml text;
ALTER TABLE deadlocks ADD COLUMN IF NOT EXISTS victim_query_plan_xml text;";

    /* V27 — deadlocks.database_name: the victim process's currentdbname, keying the Azure SQL DB
       per-database watermark (#1535: capture is one database-scoped session per monitored database).
       Nullable text appended at the end (identical physical column order for the binary COPY whether
       fresh — V1 is generated from the current collector definition, which now includes it — or
       upgraded; ADD COLUMN IF NOT EXISTS no-ops on fresh). blocked_process_reports already had
       database_name. The trailing CREATE OR REPLACE VIEW re-expands v_deadlocks' pinned SELECT *
       (Postgres freezes it at CREATE; append-only ADDs keep the refresh legal), mirroring V15.
       Runs after V8, so the bare names resolve through search_path = collect, config, public. */
    private const string V27Sql = @"
ALTER TABLE deadlocks ADD COLUMN IF NOT EXISTS database_name text;
CREATE OR REPLACE VIEW v_deadlocks AS SELECT * FROM deadlocks;";

    /* V28 — query_store_stats.replica_role: the replica role SQL Server 2022+ attributed each
       runtime-stats row to (sys.query_store_replicas.replica_name, LEFT JOINed by replica_group_id).
       With "Query Store for secondary replicas" enabled an AG keeps ONE shared Query Store on the
       PRIMARY holding every replica's rows, so the primary's numbers silently blend in secondary
       workload unless split by this column. Nullable text appended at the end (identical physical
       column order for the binary COPY whether fresh — V1 is generated from the current collector
       definition, which now includes it — or upgraded; ADD COLUMN IF NOT EXISTS no-ops on fresh).
       The trailing CREATE OR REPLACE VIEW re-expands v_query_store_stats' pinned SELECT * (Postgres
       freezes it at CREATE; append-only ADDs keep the refresh legal), mirroring V15/V27. Runs after
       V8, so the bare names resolve through search_path = collect, config, public. */
    private const string V28Sql = @"
ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS replica_role text;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;";

    /// <summary>
    /// V46 — the <c>plan_correction</c> collector table (#1952), added additively like V29/V34: the CREATE
    /// no-ops on a fresh store. Column order and types match <see cref="PgSchemaGenerator.CreateTable"/>, which
    /// <c>DarlingPlanCorrectionMigrationTests</c> asserts. No <c>v_*</c> view.
    /// </summary>
    private const string V46Sql = @"
CREATE TABLE IF NOT EXISTS collect.plan_correction (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    force_last_good_plan_desired_state text,
    force_last_good_plan_actual_state text,
    force_last_good_plan_reason text,
    create_index_actual_state text,
    drop_index_actual_state text,
    recommendation_name text,
    recommendation_type text,
    recommendation_state text,
    recommendation_state_reason text,
    recommendation_reason text,
    valid_since timestamp,
    last_refresh timestamp,
    score integer,
    query_id bigint,
    query_text text,
    regressed_plan_id bigint,
    last_good_plan_id bigint,
    last_good_plan_forcing_type text,
    last_good_plan_is_forced boolean,
    last_good_plan_force_failure_reason text,
    regressed_plan_execution_count bigint,
    regressed_plan_cpu_time_average_ms double precision,
    regressed_plan_error_count bigint,
    last_good_plan_execution_count bigint,
    last_good_plan_cpu_time_average_ms double precision,
    last_good_plan_error_count bigint,
    estimated_gain_seconds double precision,
    is_executable_action boolean,
    is_revertable_action boolean,
    execute_action_initiated_by text,
    execute_action_initiated_time timestamp,
    execute_action_start_time timestamp,
    execute_action_duration_seconds double precision,
    revert_action_initiated_by text,
    revert_action_initiated_time timestamp,
    revert_action_start_time timestamp,
    revert_action_duration_seconds double precision,
    implementation_script text
);

CREATE INDEX IF NOT EXISTS idx_plan_correction_time ON collect.plan_correction(server_id, collection_time);";

    /// <summary>
    /// V29 — the <c>long_query_completions</c> collector table (#1496), fed by an opt-in XE session. Added
    /// additively like V21/V24/V25: the CREATE no-ops on a fresh store. Column order matches
    /// <see cref="PgSchemaGenerator.CreateTable"/>. No <c>v_*</c> view.
    /// </summary>
    private const string V29Sql = @"
CREATE TABLE IF NOT EXISTS collect.long_query_completions (
    long_query_completion_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    event_time timestamp,
    event_type text,
    database_id integer,
    database_name text,
    session_id integer,
    client_app_name text,
    client_pid integer,
    nt_username text,
    server_principal_name text,
    query_hash text,
    event_sequence bigint,
    duration_microseconds bigint,
    cpu_time_microseconds bigint,
    physical_reads bigint,
    logical_reads bigint,
    writes bigint,
    row_count bigint,
    result text,
    statement_text text,
    object_name text
);

CREATE INDEX IF NOT EXISTS idx_long_query_completions_time ON collect.long_query_completions(server_id, collection_time);";

    /// <summary>
    /// V30 — <c>web_enabled</c> and <c>web_port</c> on config_service (#1562), the twins of mcp_enabled/mcp_port.
    /// Schema-qualified <c>config.*</c> because the migrate session's search_path resolves a bare name to
    /// collect (wrong ACL). The table-wide role grants already cover the new columns.
    /// </summary>
    private const string V30Sql = @"
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS web_enabled boolean NOT NULL DEFAULT FALSE;
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS web_port integer NOT NULL DEFAULT 5153;";

    /// <summary>
    /// V31 — the web dashboard's CUSTOM VIEWS store (#1563), added like V17's control-plane tables. One row per
    /// named view, <c>definition</c> is the validated view JSON.
    /// <para>Created as <c>config.custom_views</c>, qualified: the migrate session's search_path puts
    /// <c>collect</c> first, so a bare name lands in the wrong schema and ACL. <c>id</c> is GENERATED ALWAYS AS
    /// IDENTITY (no sequence USAGE grant needed). <c>name</c> is UNIQUE (duplicate surfaces as a 409).
    /// Timestamps are naive-UTC (Npgsql rejects Kind=Utc against a bare <c>timestamp</c>).</para>
    /// <para>Versioned by an in-place <c>version</c> column with optimistic concurrency (a 0-rowcount UPDATE is a 409).</para>
    /// <para>No <c>config_bump_version</c> trigger: only the web renderer reads this table, so a bump would
    /// force a needless service reload per save. The viewer role's write grant is an explicit single-table
    /// grant in <see cref="!:DarlingManagedRoles.BuildProvisioningSql"/> (and BYO <c>tools/provision-roles.sql</c>).</para>
    /// </summary>
    private const string V31Sql = @"
CREATE TABLE IF NOT EXISTS config.custom_views (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    definition jsonb NOT NULL,
    description text,
    version integer NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    updated_by text
);";

    /// <summary>
    /// V32 — the Viewer's fleet TAGS, added like V31: <c>server_tags</c> is the tree and
    /// <c>server_tag_map</c> the many-to-many assignment.
    /// <para>A server may carry any number of tags, so the map's composite PK <c>(server_id, tag_id)</c> is the whole
    /// membership rule. Membership is a side table, not a column on <c>config_monitored_servers</c>: a column there
    /// needs an edit to the fail-closed <c>ViewerRestrictedConfigTables</c> column ACL (an unlisted column breaks
    /// the viewer's whole sidebar read), would silently widen the <c>mcp</c> role's table-level writes, and the
    /// STATEMENT-level <c>trg_bump_monitored_servers</c> would reload the service per tag write. It also survives
    /// the server_id move when host, database or intent is edited.</para>
    /// <para><c>parent_id</c> is a self-reference, NULL = root. Depth (4) and cycle-freedom are enforced app-side by
    /// <c>ServerTagRules</c>. <c>ON DELETE CASCADE</c> removes a subtree and its assignments but never reaches
    /// <c>config_monitored_servers</c> (no FK).</para>
    /// <para>Uniqueness is per-parent through a UNIQUE INDEX over <c>COALESCE(parent_id, 0)</c> and
    /// <c>lower(name)</c>, because Postgres treats NULLs as distinct (two root 'Prod' tags would pass a plain
    /// UNIQUE). Identity starts at 1, so 0 is never a real id.</para>
    /// <para>No <c>config_bump_version</c> trigger (as V31): the alert evaluator reads tags through its own cache
    /// refresh. No explicit grant: provisioning's blanket <c>GRANT ... ON ALL TABLES IN SCHEMA config</c> re-runs
    /// on every start, after the migration pass (ALTER DEFAULT PRIVILEGES would not cover it). If tag names ever
    /// carry customer identifiers, the REVOKE for the <c>mcp</c> role must run in provisioning after that blanket
    /// grant (and in BYO <c>tools/provision-roles.sql</c>).</para>
    /// </summary>
    private const string V32Sql = @"
CREATE TABLE IF NOT EXISTS config.server_tags (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL,
    parent_id integer REFERENCES config.server_tags(id) ON DELETE CASCADE,
    sort_order integer NOT NULL DEFAULT 0,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_server_tags_parent_name
    ON config.server_tags (COALESCE(parent_id, 0), lower(name));

CREATE TABLE IF NOT EXISTS config.server_tag_map (
    server_id integer NOT NULL,
    tag_id integer NOT NULL REFERENCES config.server_tags(id) ON DELETE CASCADE,
    PRIMARY KEY (server_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_server_tag_map_tag
    ON config.server_tag_map (tag_id);";

    /// <summary>
    /// V33 — the #1659 connection-alert opt-ins on config_alert_settings: announce a server already down at first
    /// sight, and re-announce a standing outage every N minutes (0 = off). Both default OFF. NOT NULL DEFAULT
    /// means old rows need no backfill, and the table-level grants need no change.
    /// </summary>
    private const string V33Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS notify_connection_down_at_startup boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS connection_refire_minutes integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V34 — the Availability Group collector tables <c>ag_replica_states</c> and <c>ag_database_replica_states</c>
    /// (#991), added additively like V29: the CREATE no-ops on a fresh store. Column order matches
    /// <see cref="PgSchemaGenerator.CreateTable"/>. No <c>v_*</c> views.
    /// </summary>
    private const string V34Sql = @"
CREATE TABLE IF NOT EXISTS collect.ag_replica_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    ag_name text,
    replica_server_name text,
    role_desc text,
    operational_state_desc text,
    connected_state_desc text,
    recovery_health_desc text,
    synchronization_health_desc text,
    availability_mode_desc text,
    failover_mode_desc text,
    endpoint_url text
);

CREATE INDEX IF NOT EXISTS idx_ag_replica_states_time ON collect.ag_replica_states(server_id, collection_time);

CREATE TABLE IF NOT EXISTS collect.ag_database_replica_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    ag_name text,
    database_name text,
    replica_server_name text,
    is_local boolean,
    synchronization_state_desc text,
    last_hardened_lsn text,
    last_commit_lsn text,
    log_send_queue_size bigint,
    redo_queue_size bigint,
    log_send_rate bigint,
    redo_rate bigint,
    is_suspended boolean,
    suspend_reason_desc text,
    availability_mode_desc text,
    secondary_lag_seconds bigint
);

CREATE INDEX IF NOT EXISTS idx_ag_database_replica_states_time ON collect.ag_database_replica_states(server_id, collection_time);";

    /// <summary>
    /// V35 — the #991 AG alert knobs on config_alert_settings: the family master switch plus two "AG Sync Fell
    /// Behind" triggers. The lag trigger ships ON, the redo-queue trigger OFF because a healthy queue size is
    /// workload-specific. Same shape as V33.
    /// </summary>
    private const string V35Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS notify_ag_health boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS ag_lag_alert_seconds integer NOT NULL DEFAULT 300,
    ADD COLUMN IF NOT EXISTS ag_redo_queue_alert_kb bigint NOT NULL DEFAULT 0;";

    /// <summary>
    /// V36 — the AG latency columns (#991): four commit/hardened/redone/received timestamps plus two
    /// server-computed drain-time estimates (queue / rate / 60, guarded against BIGINT integer division and a
    /// zero rate). A separate migration from V34 because V34's CREATE no-ops on an already-migrated store.
    /// <c>ADD COLUMN</c> appends in the order <see cref="PgSchemaGenerator.CreateTable"/> emits for a fresh
    /// store, pinned by PgSchemaGeneratorTests.
    /// </summary>
    private const string V36Sql = @"
ALTER TABLE collect.ag_database_replica_states
    ADD COLUMN IF NOT EXISTS last_commit_time timestamp,
    ADD COLUMN IF NOT EXISTS last_hardened_time timestamp,
    ADD COLUMN IF NOT EXISTS last_redone_time timestamp,
    ADD COLUMN IF NOT EXISTS last_received_time timestamp,
    ADD COLUMN IF NOT EXISTS est_redo_completion_time_min double precision,
    ADD COLUMN IF NOT EXISTS est_send_drain_time_min double precision;";

    /// <summary>
    /// V37 — two additive columns for #1696. <c>ag_replica_states.is_local</c> marks the replica the collector
    /// connected to, so the alert path counts one failover once, not once per monitored node. Nullable: old rows
    /// do not know, NULL reads as unknown, and a snapshot with no known-local row is kept whole, not de-duplicated.
    /// <c>config_alert_settings.ag_disconnect_refire_minutes</c> is the #1659 re-fire for "AG Replica
    /// Disconnected", NOT NULL DEFAULT 0 = off. <c>config.</c>-qualified.
    /// </summary>
    private const string V37Sql = @"
ALTER TABLE collect.ag_replica_states
    ADD COLUMN IF NOT EXISTS is_local boolean;

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS ag_disconnect_refire_minutes integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V39 — the partial indexes behind the dimension GC's measured bound (#1795): one per dim-feeding fact
    /// table, predicate = carries any digest (the OR of that table's digest columns from
    /// <c>PayloadDimensions.All</c>, pinned by test). The predicate must match the GC's
    /// <c>min(collection_time)</c> probe WHERE clause exactly for an index-edge read.
    /// </summary>
    private const string V39Sql = @"
CREATE INDEX IF NOT EXISTS ix_query_stats_digest_floor
    ON query_stats (collection_time)
    WHERE query_text_digest IS NOT NULL OR query_plan_digest IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_procedure_stats_digest_floor
    ON procedure_stats (collection_time)
    WHERE query_plan_digest IS NOT NULL;";

    /// <summary>
    /// V40 — <c>config_alert_settings.blocking_wait_seconds_threshold</c>, the #1839 total-blocked-wait gate
    /// beside the count threshold (a count cannot tell one session blocked an hour from one blocked a second).
    /// DEFAULT 0 = off.
    /// </summary>
    private const string V40Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_wait_seconds_threshold integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V41 — the real Query Store interval identity on <c>query_store_stats</c> (#1841 tier 2):
    /// <c>runtime_stats_interval_id</c> and <c>interval_start_time_utc</c>. Rows are cumulative per-interval
    /// snapshots and <c>collection_time</c> dates an interval to the cycle that last fetched it, so readers
    /// collapse to the latest snapshot and key on the real id. Nullable, appended, not backfilled: readers fall
    /// back to the <c>first_execution_time</c> proxy (#1845) when it is absent. The trailing
    /// <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_query_store_stats</c>' frozen <c>SELECT *</c> (as V15/V27/V28).
    /// </summary>
    private const string V41Sql = @"
ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS runtime_stats_interval_id bigint;
ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS interval_start_time_utc timestamp;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;";

    /// <summary>
    /// V42 — PagerDuty webhook channel (#1943): <c>pagerduty_routing_key</c> (secret, column-REVOKEd from the
    /// viewer role in <c>DarlingManagedRoles.ViewerRestrictedConfigTables</c> and
    /// <c>Darling/tools/provision-roles.sql</c>) and <c>pagerduty_use_eu_region</c> (non-secret). Both NOT NULL
    /// with defaults so existing rows need no data migration.
    /// </summary>
    private const string V42Sql = @"
ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS pagerduty_routing_key text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS pagerduty_use_eu_region boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V43 - PagerDuty proxy (#1945), so the channel can route through a proxy. Non-secret like the sibling
    /// proxy columns, so it stays in the viewer role's SELECT grant.
    /// </summary>
    private const string V43Sql = @"
ALTER TABLE config.config_notification
    ADD COLUMN IF NOT EXISTS pagerduty_proxy text NOT NULL DEFAULT '';";

    /// <summary>
    /// V44 — per-server collector state not derivable from the collected rows (#1962), so it cannot be a MAX()
    /// over the collector's own table. <c>default_trace_events</c> records the trace file it read to choose
    /// between the current file and a full re-read, and the payload cannot carry it because the cycles that
    /// need it most collect zero rows.
    /// <para><c>collect</c>-qualified (service-written, beside <c>analysis_state</c> in V19). A plain keyed
    /// registry, not a hypertable. No <c>v_*</c> view. Lite's twin is <c>Schema.CreateCollectorStateTable</c>.</para>
    /// </summary>
    private const string V44Sql = @"
CREATE TABLE IF NOT EXISTS collect.collector_state (
    server_id integer NOT NULL,
    collector_name text NOT NULL,
    state_key text NOT NULL,
    state_value text NOT NULL,
    updated_at timestamp NOT NULL,
    PRIMARY KEY (server_id, collector_name, state_key)
);";

    /// <summary>
    /// V47 — the #1951 persistent version store table for stores that already exist. A fresh store gets it from
    /// V1's <see cref="PgSchemaGenerator.GenerateFullSchema"/>, so this spells it out column-for-column in the
    /// generator's order (the fresh-vs-upgraded shape pin in PgSchemaGeneratorTests compares them).
    /// <para>The view statement is UNQUALIFIED while the table is <c>collect.</c>-qualified on purpose: the drift
    /// guard in DarlingObservabilityTests scans migrations for the bare
    /// <c>CREATE OR REPLACE VIEW v_x AS SELECT * FROM x</c> form, and a qualified view would escape it and drop out
    /// of <c>PgSchemaGenerator.AllPassthroughViews</c>.</para>
    /// <para><c>v_pvs_stats</c> keeps the viewer SQL byte-identical to Lite's <c>v_*</c> layer. Hypertable,
    /// compression and retention come from <see cref="!:TimescaleSupport"/> via <c>CollectorCatalog.All</c>.</para>
    /// </summary>
    private const string V47Sql = @"
CREATE TABLE IF NOT EXISTS collect.pvs_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    database_id integer,
    is_accelerated_database_recovery_on boolean,
    pvs_filegroup_id smallint,
    persistent_version_store_size_mb numeric(19,2),
    online_index_version_store_size_mb numeric(19,2),
    database_data_size_mb numeric(19,2),
    current_aborted_transaction_count bigint,
    oldest_active_transaction_id bigint,
    oldest_aborted_transaction_id bigint,
    min_transaction_timestamp bigint,
    online_index_min_transaction_timestamp bigint,
    secondary_low_water_mark bigint,
    offrow_version_cleaner_start_time timestamp,
    offrow_version_cleaner_end_time timestamp,
    aborted_version_cleaner_start_time timestamp,
    aborted_version_cleaner_end_time timestamp,
    pvs_off_row_page_skipped_low_water_mark bigint,
    pvs_off_row_page_skipped_transaction_not_cleaned bigint,
    pvs_off_row_page_skipped_oldest_active_xdesid bigint,
    pvs_off_row_page_skipped_min_useful_xts bigint,
    pvs_off_row_page_skipped_oldest_snapshot bigint,
    pvs_off_row_page_skipped_oldest_aborted_xdesid bigint
);

CREATE INDEX IF NOT EXISTS idx_pvs_stats_time ON collect.pvs_stats(server_id, collection_time);

CREATE OR REPLACE VIEW v_pvs_stats AS SELECT * FROM pvs_stats;";

    /// <summary>
    /// V48 — the #1984 PVS-pressure alert knobs on config_alert_settings: an enable, the percent-of-database
    /// trigger and the GB floor (AND semantics, see AlertsConfig). Defaults ON, matching darling.json's
    /// <c>AlertsConfig</c> defaults (the #754 shipped-on precedent for a new percent-based alert).
    /// </summary>
    private const string V48Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_enabled boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_threshold_percent integer NOT NULL DEFAULT 40;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_floor_gb integer NOT NULL DEFAULT 1;";

    /// <summary>
    /// V49 — the database-state alert: two tables plus a settings column.
    /// <para><c>collect.database_states</c> is the periodic per-database <c>state_desc</c> series, added
    /// additively like V34/V44 (the CREATE no-ops on a fresh store), column order matching
    /// <see cref="PgSchemaGenerator.CreateTable"/>. No <c>v_*</c> view.</para>
    /// <para><c>config.database_state_expected</c> is the per-(server, database) expected state the deviation
    /// alert compares against: auto-seeded from first observation (non-critical states only, a critical first
    /// observation stays pending and alerts) and user-editable, with the <c>(ignore)</c> sentinel opting a
    /// database out. Viewer SELECT is granted in <c>Darling/tools/provision-roles.sql</c> and
    /// <c>DarlingManagedRoles</c>.</para>
    /// <para><c>config_alert_settings.database_state_enabled</c> is the master toggle, NOT NULL DEFAULT true.</para>
    /// </summary>
    private const string V49Sql = @"
CREATE TABLE IF NOT EXISTS collect.database_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    database_id integer,
    state_desc text,
    is_in_standby boolean
);

CREATE INDEX IF NOT EXISTS idx_database_states_time ON collect.database_states(server_id, collection_time);

CREATE TABLE IF NOT EXISTS config.database_state_expected (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    expected_state text NOT NULL,
    is_user_override boolean NOT NULL DEFAULT false,
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (server_id, database_name)
);

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS database_state_enabled boolean NOT NULL DEFAULT true;";

    /// <summary>
    /// V50 — a nullable colour per server tag (#2008), stored as <c>#RRGGBB</c> text and validated by
    /// <c>ServerTagRules</c> (no CHECK here). No backfill: existing tags stay NULL and render as a neutral pill.
    /// A fresh store reaches the column by running V32 then V50.
    /// </summary>
    private const string V50Sql = @"
ALTER TABLE config.server_tags
    ADD COLUMN IF NOT EXISTS colour text;";

    /// <summary>
    /// V51 — the statement's HOST OBJECT on query_stats (#2012): <c>sys.dm_exec_sql_text.objectid</c> resolved to
    /// schema.name, NULL for ad-hoc text, so hash-grouped readers can split <c>INSERT...EXEC</c> callers that
    /// share a <c>query_hash</c>. Appended last, nullable, no backfill.
    /// <para><c>v_query_stats</c> is the #1767 payload-resolving view
    /// (<see cref="PgSchemaGenerator.GenerateQueryStatsResolvingView"/>), not a passthrough, so it is rebuilt from
    /// the generator (<c>SELECT *</c> would return NULL query_text for digest rows). The new column lands
    /// mid-list, which <c>CREATE OR REPLACE VIEW</c> refuses, hence a plain DROP then recreate. The migration
    /// entry concatenates the regenerated view after this constant (the V38 idiom).</para>
    /// </summary>
    private const string V51Sql = @"
ALTER TABLE query_stats
    ADD COLUMN IF NOT EXISTS host_object_name text;
DROP VIEW IF EXISTS v_query_stats;";

    /// <summary>
    /// V52 — the persisted finding drill-down (#2060): nullable <c>drill_down_json</c> holding the capped JSON
    /// (<c>DrillDownSerializer</c>) beside <c>remediation_action_json</c>. No backfill. A fresh store's V4
    /// creates the table without the column and this ALTER adds it later in the ladder (the V9 idiom).
    /// </summary>
    private const string V52Sql = @"
ALTER TABLE analysis_findings
    ADD COLUMN IF NOT EXISTS drill_down_json text;";

    /// <summary>
    /// V53 — the store self-metrics table (#2068), written by the hourly <see cref="StoreSelfMetrics"/> sweep:
    /// one row per hypertable, per payload dimension table, plus a whole-store summary.
    /// <para>A PLAIN table and not a collector (not in <c>CollectorCatalog.All</c>), so
    /// <see cref="TimescaleSupport"/>'s hypertable conversion and DarlingRetention's purge can never recurse onto
    /// the table that measures them (pinned by test). Retention is the sweep's own bounded DELETE
    /// (<see cref="StoreSelfMetrics.RetentionDays"/>). No <c>v_*</c> view. Fresh stores get it from this
    /// migration too. The (metric_time) index serves windowed reads and the retention DELETE.</para>
    /// </summary>

    private const string V53Sql = @"
CREATE TABLE IF NOT EXISTS collect.store_metrics (
    metric_time timestamp NOT NULL,
    object_name text NOT NULL,
    object_kind text NOT NULL,
    total_bytes bigint,
    compressed_before_bytes bigint,
    compressed_after_bytes bigint,
    chunk_count integer,
    row_count bigint,
    enabled_server_count integer
);

CREATE INDEX IF NOT EXISTS idx_store_metrics_time ON collect.store_metrics(metric_time);";

    /// <summary>
    /// V54 — gzip-compressed plan-dimension content (#2069): an additive bytea <c>query_plan_gz</c> column. New rows
    /// carry gzip bytes and NULL text, older rows keep text, readers take gz-else-text. PostgreSQL has no zstd TOAST
    /// to do it in-engine (measurements in #2069). <c>query_plan_xml</c> loses NOT NULL so gz-only rows insert.
    /// The resolving view is re-emitted from the generator with the gz column appended, and V38's generated body
    /// pre-adds the column for stores upgrading from below it.
    /// </summary>
    private const string V54Sql = @"
ALTER TABLE query_plan_dim
    ADD COLUMN IF NOT EXISTS query_plan_gz bytea;
ALTER TABLE query_plan_dim
    ALTER COLUMN query_plan_xml DROP NOT NULL;";

    /// <summary>
    /// V55 — the #2107 alert-threshold knobs that were compile-time constants: the store volume's self-alert warning
    /// percent, the Collection Stopped staleness window and consecutive-failure fast path, the low-disk CRITICAL
    /// tier's two floors (#1136, which grade the shared target-volume alert) and the analysis notification
    /// cooldown. Defaults are the constants they replace, NOT NULL so old rows read cleanly.
    /// </summary>
    private const string V55Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS self_disk_free_warn_percent integer NOT NULL DEFAULT 10;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS collection_stale_minutes integer NOT NULL DEFAULT 30;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS collection_failure_threshold integer NOT NULL DEFAULT 10;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS disk_critical_free_percent integer NOT NULL DEFAULT 3;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS disk_critical_free_gb integer NOT NULL DEFAULT 2;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS analysis_notify_cooldown_minutes integer NOT NULL DEFAULT 360;";

    /// <summary>
    /// V56 — background-job telemetry columns on the #2068 self-metrics series (#2136). The store's TimescaleDB
    /// background jobs are its heaviest recurring work and scale with raw volume. Job rows ride the hourly sweep
    /// under <c>object_kind = 'background_job'</c>. Nullable and appended, NULL on non-job rows.
    /// </summary>
    private const string V56Sql = @"
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS last_run_duration_ms bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS schedule_interval_ms bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS total_runs bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS total_failures bigint;";

    /// <summary>
    /// V57 — the Store Job Over Cadence warning knob (#2136): a job whose last run reaches this percent of its
    /// schedule interval fires the Warning tier. The Critical tier is fixed at 100, since a job outrunning its
    /// cadence compounds refresh lag. Store-backed like the V55 knobs (#2107): the column is the control plane
    /// and the C# default is only the seed.
    /// </summary>
    private const string V57Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS store_job_cadence_warn_percent integer NOT NULL DEFAULT 25;";

    /// <summary>
    /// V58 — the Query Store backfill off switch (#2167), read live by the backfill loop on store reload. Without
    /// it #2058's backfill could only be stopped by disabling plan capture fleet-wide. Default TRUE. Rides
    /// <c>config_service</c> so the config_version trigger surfaces a flip to the next reload poll.
    /// </summary>
    private const string V58Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_store_backfill_enabled boolean NOT NULL DEFAULT TRUE;";

    /// <summary>
    /// V59 — the collector memory knobs (#2164, #2170), in one rung because peak transient memory is about
    /// <c>max_concurrent_sweeps × query_store_text_budget_mb</c>, so changing one needs the other in view.
    /// Defaults match the former hardcoded values. Clamped on READ, not by CHECK constraints (like the sibling
    /// knobs), so a bad value degrades to a sane one instead of failing the config load.
    /// </summary>
    private const string V59Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_store_text_budget_mb integer NOT NULL DEFAULT 64;
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS max_concurrent_sweeps integer NOT NULL DEFAULT 4;";

    /// <summary>
    /// V60 — restart-surviving edge memory for the database-state alert (#2166): two nullable columns on
    /// <c>config.database_state_expected</c>, already keyed per (server, database). In-memory edge state would
    /// re-fire every database parked OFFLINE on each restart. NULL means never alerted, so the first evaluation
    /// after upgrade fires once per deviating database. Not <c>config_edge_trigger_watermarks</c>' metric_name,
    /// which feeds alert history and mute matching.
    /// </summary>
    private const string V60Sql = @"
ALTER TABLE config.database_state_expected
    ADD COLUMN IF NOT EXISTS last_alerted_state text;
ALTER TABLE config.database_state_expected
    ADD COLUMN IF NOT EXISTS last_alerted_at timestamp;";

    /// <summary>
    /// V61 — monotonic per-fingerprint occurrence counters (#2216). The rolling-window count on an alert incident
    /// is a gauge, so a consumer that sees only throttled deliveries (#1154 cooldown) cannot recover how many
    /// events happened between two. Keyed by the #1140 dedup fingerprint.
    /// <para>A new table, not columns on <c>config_edge_trigger_watermarks</c>: that key is per (server, metric)
    /// while occurrences are per (server, metric, fingerprint), and Lite writes the watermark row with
    /// <c>INSERT OR REPLACE</c> and a partial column list, so an added column would reset on every alert.</para>
    /// <para><c>config</c>-qualified (V17 rule: the migrate search_path resolves a bare name to <c>collect</c>). No
    /// per-table grant (provisioning re-runs the blanket GRANT) and no <c>ViewerRestrictedConfigTables</c> carve,
    /// since only the fingerprint HASH is stored. No <c>config_bump_version</c> trigger (V32 precedent).</para>
    /// <para><c>last_observed_at</c> makes staleness decidable: a host that dies mid-incident strands a row, and
    /// trusting it on the next incident would report a stale total, so the accumulator ignores rows older than its
    /// read window. Each delivery replaces the set for its (server, metric), so no separate GC.</para>
    /// </summary>
    private const string V61Sql = @"
CREATE TABLE IF NOT EXISTS config.incident_occurrences (
    server_id integer NOT NULL,
    metric_name text NOT NULL,
    dedup_key text NOT NULL,
    total_occurrences bigint NOT NULL,
    observed_window_count integer NOT NULL,
    incident_started_at timestamp NOT NULL,
    last_observed_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (server_id, metric_name, dedup_key)
);";

    /// <summary>
    /// V62 — the #2171 plan-XML codec knob for direct-SQL consumers. 'gzip' (default) keeps the write path, 'none'
    /// stores plain text in <c>query_plan_xml</c> so plain SQL can read plans (PostgreSQL has no inflate). Rides
    /// config_service like V58/V59. The CHECK mirrors the provider's normalization, and both fail toward 'gzip'.
    /// </summary>
    private const string V62Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS plan_xml_compression text NOT NULL DEFAULT 'gzip';
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'config_service_plan_xml_compression_check'
    ) THEN
        ALTER TABLE config.config_service
            ADD CONSTRAINT config_service_plan_xml_compression_check
            CHECK (plan_xml_compression IN ('gzip', 'none'));
    END IF;
END $$;";

    /// <summary>
    /// V63 — <c>pg_wait_stats</c>, the first PostgreSQL collector table: cumulative Aurora wait counters with deltas
    /// computed on write, the counterpart of <c>wait_stats</c>.
    /// <para>Columns are spelled out in the generator's emission order so fresh and upgraded stores share a physical
    /// column order for the binary COPY. No PRIMARY KEY, plus the <c>(server_id, collection_time)</c> index.</para>
    /// <para><c>wait_time_us</c> is MICROSECONDS. The AWS docs contradict themselves
    /// (<c>aurora_stat_system_waits</c> us, <c>aurora_stat_backend_waits</c> ms), so it was settled by measurement:
    /// read as ms, the totals imply more concurrent waiters than <c>max_connections</c> allows.</para>
    /// <para>Both the id and the decoded name are stored. The id is the stable key, since wait-event name casing
    /// differs between Aurora majors (<c>AutoVacuumMain</c> vs <c>AutovacuumMain</c>). Nullable because the
    /// lookups are LEFT JOINed.</para>
    /// </summary>
    private const string V63Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_wait_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    wait_type_id integer,
    wait_event_id bigint,
    wait_type text,
    wait_event text,
    waits bigint,
    wait_time_us bigint,
    delta_waits bigint,
    delta_wait_time_us bigint,
    sample_interval_seconds integer
);

CREATE INDEX IF NOT EXISTS idx_pg_wait_stats_time
    ON collect.pg_wait_stats(server_id, collection_time);";

    /// <summary>
    /// V64 — <c>pg_statement_stats</c> from <c>aurora_stat_statements()</c>, the counterpart of <c>query_stats</c>.
    /// <para>Two column groups have no SQL Server counterpart: the Aurora I/O source split
    /// (<c>storage_blks_read</c> vs <c>orcache_blks_hit</c>), which makes a community-style cache-hit ratio
    /// misleading on Aurora, and <c>total_exec_peakmem_bytes</c> / <c>max_exec_peakmem_bytes</c>, the nearest thing
    /// to memory-grant data.</para>
    /// <para>No query text column: registering a dim-feeding table this late makes the generated V38 emit an ALTER on a
    /// table an upgraded store has not created yet, which fails the whole migration. Retrofitting needs an
    /// existence-guarded V38 or a rung-aware dimension registry. Until then <c>queryid</c> is the identity.</para>
    /// </summary>
    private const string V64Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_statement_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    queryid bigint,
    database_id bigint,
    user_id bigint,
    toplevel boolean,
    calls bigint,
    total_exec_time_ms double precision,
    min_exec_time_ms double precision,
    max_exec_time_ms double precision,
    mean_exec_time_ms double precision,
    rows_returned bigint,
    shared_blks_hit bigint,
    shared_blks_read bigint,
    shared_blks_dirtied bigint,
    shared_blks_written bigint,
    temp_blks_read bigint,
    temp_blks_written bigint,
    blk_read_time_ms double precision,
    blk_write_time_ms double precision,
    storage_blks_read bigint,
    orcache_blks_hit bigint,
    storage_blk_read_time_ms double precision,
    orcache_blk_read_time_ms double precision,
    wal_records bigint,
    wal_fpi bigint,
    wal_bytes bigint,
    total_exec_peakmem_bytes bigint,
    max_exec_peakmem_bytes bigint,
    delta_calls bigint,
    delta_total_exec_time_ms bigint,
    delta_rows bigint,
    jit_functions bigint,
    jit_time_ms double precision,
    stddev_exec_time_ms double precision,
    sample_interval_seconds integer,
    database_name text
);

CREATE INDEX IF NOT EXISTS idx_pg_statement_stats_time
    ON collect.pg_statement_stats(server_id, collection_time);";

    /// <summary>
    /// V65 — <c>pg_wraparound_stats</c>: transaction id and MultiXact id freeze headroom per database. Both are
    /// stored because each is independently fatal, and MultiXact (burned faster by <c>SELECT FOR UPDATE</c> and
    /// foreign-key-heavy workloads) is the one almost nobody monitors.
    /// <para>Percentages are STORED, not derived, because their denominators are per-server settings
    /// (<c>autovacuum_freeze_max_age</c>) and recomputing would rewrite history after a tune. It reads only core
    /// catalogs, so it populates on any PostgreSQL target.</para>
    /// </summary>
    private const string V65Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_wraparound_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    frozen_xid_age bigint,
    min_multixid_age bigint,
    autovacuum_freeze_max_age bigint,
    autovacuum_multixact_freeze_max_age bigint,
    pct_toward_emergency_vacuum double precision,
    pct_toward_wraparound double precision,
    pct_toward_multixact_emergency double precision,
    pct_toward_multixact_wraparound double precision,
    xids_remaining bigint,
    multixids_remaining bigint,
    allows_connections boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_wraparound_stats_time
    ON collect.pg_wraparound_stats(server_id, collection_time);";

    /// <summary>
    /// V66 — <c>pg_xmin_horizon</c>: one row per xmin-horizon holder source (session, slot, standby feedback,
    /// prepared transaction) with the oldest holder, plus <c>is_winner</c>.
    /// <para><c>is_winner</c> is stamped at collection, so a filtered read cannot crown a holder that never held the horizon.</para>
    /// <para>Zero rows is the healthy state. <c>standby_feedback</c> is absent on Aurora, whose replicas share storage.</para>
    /// </summary>
    private const string V66Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_xmin_horizon (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    source text,
    xmin_age bigint,
    holder text,
    detail text,
    is_winner boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_xmin_horizon_time
    ON collect.pg_xmin_horizon(server_id, collection_time);";

    /// <summary>
    /// V67 — <c>collect.pg_replication_slot_stats</c>: slot state, including both ways an abandoned slot takes a server down.
    /// <para><c>retained_wal_bytes</c> is computed because <c>safe_wal_size</c> is NULL when
    /// <c>max_slot_wal_keep_size</c> is <c>-1</c> (the default). <c>-1</c> is stored as the not-applicable sentinel.</para>
    /// <para><c>inactive_since</c> and <c>invalidation_reason</c> are PostgreSQL 17+ and <c>conflicting</c> is 16+.
    /// Older majors get NULL/false so the table shape stays constant across a mixed fleet.</para>
    /// </summary>
    private const string V67Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_replication_slot_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    slot_name text,
    slot_type text,
    plugin text,
    database_name text,
    is_active boolean,
    active_pid bigint,
    is_temporary boolean,
    two_phase boolean,
    wal_status text,
    safe_wal_size_bytes bigint,
    retained_wal_bytes bigint,
    xmin_age bigint,
    catalog_xmin_age bigint,
    inactive_since timestamp,
    invalidation_reason text,
    conflicting boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_replication_slot_stats_time
    ON collect.pg_replication_slot_stats(server_id, collection_time);";

    /// <summary>
    /// V68 — <c>collect.pg_autovacuum_stats</c>, per-table autovacuum state.
    /// <para>The collector computes each table's own threshold (<c>autovacuum_vacuum_threshold + scale_factor * reltuples</c>),
    /// honouring per-table <c>reloptions</c>, because a raw dead-tuple count is not actionable on its own.</para>
    /// <para><c>inserts_since_vacuum</c> / <c>insert_vacuum_threshold</c> are PostgreSQL 13+ and carry <c>-1</c> on older majors.
    /// They cover append-only tables, which have no dead tuples.</para>
    /// <para><c>database_name</c> comes from the per-database loop's connection, since <c>pg_stat_user_tables</c> shows only that database.</para>
    /// </summary>
    private const string V68Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_autovacuum_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    live_tuples bigint,
    dead_tuples bigint,
    mods_since_analyze bigint,
    inserts_since_vacuum bigint,
    vacuum_threshold bigint,
    insert_vacuum_threshold bigint,
    analyze_threshold bigint,
    autovacuum_disabled boolean,
    total_bytes bigint,
    last_vacuum timestamp,
    last_autovacuum timestamp,
    last_analyze timestamp,
    last_autoanalyze timestamp,
    vacuum_count bigint,
    autovacuum_count bigint,
    analyze_count bigint,
    autoanalyze_count bigint,
    is_partitioned_parent boolean,
    parent_reltuples bigint,
    partition_live_tuples bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_autovacuum_stats_time
    ON collect.pg_autovacuum_stats(server_id, collection_time);";

    /// <summary>
    /// V69 — <c>collect.pg_io_stats</c>, I/O per (backend_type, object, context) from <c>pg_stat_io</c> (PostgreSQL 16+).
    /// <para>Counter columns are NULLABLE on purpose. PostgreSQL uses NULL for "does not apply" (and Aurora has no write side),
    /// so a 0 default would claim measurements that were never taken. Counters are stored raw and windowed at read time.</para>
    /// </summary>
    private const string V69Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_io_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    backend_type text,
    object_type text,
    context text,
    reads bigint,
    read_time_ms double precision,
    writes bigint,
    write_time_ms double precision,
    writebacks bigint,
    writeback_time_ms double precision,
    extends bigint,
    extend_time_ms double precision,
    op_bytes bigint,
    hits bigint,
    evictions bigint,
    reuses bigint,
    fsyncs bigint,
    fsync_time_ms double precision,
    stats_reset timestamp,
    read_bytes numeric(28,0),
    write_bytes numeric(28,0),
    extend_bytes numeric(28,0)
);

CREATE INDEX IF NOT EXISTS idx_pg_io_stats_time
    ON collect.pg_io_stats(server_id, collection_time);";

    /// <summary>
    /// V70 — <c>config.config_monitored_servers.engine</c> and <c>.port</c>. Without them a PostgreSQL target
    /// round-trips through the store as <c>"sqlserver"</c> on the default port and the service opens a <c>SqlConnection</c> to it.
    /// <para>The defaults are safe on an existing store: every existing row is a SQL Server target, and <c>port</c> is read only
    /// by the PostgreSQL connection builder, where <c>0</c> means the driver default.</para>
    /// </summary>
    private const string V70Sql = @"
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS engine text NOT NULL DEFAULT 'sqlserver';

ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS port integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V71 — <c>collect.pg_blocking_edges</c>: one row per (blocked, blocking) pair with each side's state.
    /// <para>Edges, not a rendered tree, so root blocker, depth and fan-out are ordinary SQL. Both sides carry state because
    /// the remedy differs (<c>idle in transaction</c> is an application defect, a long query is tuning).</para>
    /// <para>Sparse by design: PostgreSQL records nothing unless sampled, so a gap means "not sampled", not "not blocked".</para>
    /// </summary>
    private const string V71Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_blocking_edges (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    blocked_backend_id bigint,
    blocked_pid integer,
    blocking_backend_id bigint,
    blocking_pid integer,
    database_name text,
    blocked_username text,
    blocked_application_name text,
    blocked_client_addr text,
    blocked_state text,
    blocked_wait_event_type text,
    blocked_wait_event text,
    blocked_query text,
    blocked_xact_duration_ms bigint,
    blocked_query_duration_ms bigint,
    blocking_username text,
    blocking_application_name text,
    blocking_client_addr text,
    blocking_state text,
    blocking_wait_event_type text,
    blocking_wait_event text,
    blocking_query text,
    blocking_xact_duration_ms bigint,
    blocking_query_duration_ms bigint,
    blocked_pid_count integer,
    blocking_is_idle_in_transaction boolean,
    query_text_may_be_truncated boolean,
    blocked_lock_type text,
    blocked_lock_mode text,
    blocked_lock_relation_oid bigint,
    blocked_lock_relation_name text,
    blocked_wait_ms bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_blocking_edges_time
    ON collect.pg_blocking_edges(server_id, collection_time);";

    /// <summary>
    /// V73 — <c>collect.pg_statement_text</c>: statement text per <c>(server_id, queryid)</c> for <c>get_pg_top_queries</c> (#2219).
    /// <para><c>queryid</c> is not stable across a major upgrade, so keying text on it preserves the old ids' text.
    /// No live fetch can recover it later.</para>
    /// <para>Inline text rather than a <c>query_text_dim</c> digest: V38 is generated from <c>PayloadDimensions.All</c>,
    /// and the dimension needs the liveness interlock in <see cref="QueryStorePlanMap"/> (the GC sweeps on <c>last_seen</c>,
    /// so a dim row can vanish under live facts). Inline cannot dangle.</para>
    /// <para>Not a hypertable: pruned on <c>last_seen</c>, outside the generated-schema ladder diff like V72's <c>query_store_plan_map</c>.
    /// Numbered <c>max(dev) + 1</c> without a gap (see V72): a gap is skipped silently on upgraded stores.</para>
    /// </summary>
    private const string V73Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_statement_text (
    server_id integer NOT NULL,
    queryid bigint NOT NULL,
    query_text text NOT NULL,
    first_seen timestamp NOT NULL,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, queryid)
);
CREATE INDEX IF NOT EXISTS idx_pg_statement_text_last_seen
    ON collect.pg_statement_text(last_seen);";

    /// <summary>
    /// V82 — the target-engine discriminator on <c>collect.servers</c> (#2530). A PostgreSQL server otherwise lands with
    /// edition <c>0</c>, identical to a SQL Server that has never connected.
    /// <para>A token, not a boolean, to keep the Aurora distinction. The vocabulary lives in C# (<c>MonitoredEngineKind</c>),
    /// not a CHECK constraint, so a store written by a newer service still inserts.</para>
    /// <para>Nullable with no DEFAULT and no backfill, like V80 and V81. A <c>'sqlserver'</c> default would mislabel PostgreSQL
    /// targets until their next connect, and the registry upsert fills the column on every connect.</para>
    /// </summary>
    private const string V82Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS engine_kind text;";

    /// <summary>
    /// V83 — <c>collect.pg_database_stats</c>, the <c>pg_stat_database</c> counters (#2539): temp-file
    /// spills, buffer-cache hit ratio, deadlocks, and commit/rollback split.
    /// <para>Per-database rows because <c>stats_reset</c> is per database. See <c>PgDatabaseStatsCollector</c>.</para>
    /// <para>Counter columns are NULLABLE (see V69). <c>database_name</c> is NULL for shared relations and
    /// <c>stats_reset</c> is NULL until the first reset.</para>
    /// <para>The column after <c>stats_reset</c> is V133's (#3691), present for the V101 rule: <c>PgSchemaGeneratorTests</c>
    /// requires this rung to equal the generator's output, so this text carries <c>numbackends</c> for fresh stores and V133's ALTER
    /// carries it for existing ones.</para>
    /// </summary>
    private const string V83Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_database_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    xact_commit bigint,
    xact_rollback bigint,
    blks_read bigint,
    blks_hit bigint,
    temp_files bigint,
    temp_bytes bigint,
    deadlocks bigint,
    stats_reset timestamp,
    numbackends integer,
    conflicts bigint,
    checksum_failures bigint,
    tup_returned bigint,
    tup_fetched bigint,
    tup_inserted bigint,
    tup_updated bigint,
    tup_deleted bigint,
    session_time double precision,
    active_time double precision,
    idle_in_transaction_time double precision,
    sessions bigint,
    sessions_abandoned bigint,
    sessions_fatal bigint,
    sessions_killed bigint,
    lock_table_entries integer,
    background_worker_count integer,
    prepared_xact_count integer,
    oldest_prepared_xact_seconds bigint,
    parallel_workers_to_launch bigint,
    parallel_workers_launched bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_database_stats_time
    ON collect.pg_database_stats(server_id, collection_time);";

    /// <summary>
    /// V84 — <c>collect.pg_index_usage_stats</c> (#2541), per-index scan counts, sizes and droppability facts behind <c>get_pg_index_usage</c>.
    /// <para>The droppability columns (<c>is_unique</c>, <c>is_primary_key</c>, <c>supports_constraint</c>, ...) are stored because
    /// the MCP has no ad-hoc path back to a monitored server.</para>
    /// <para><c>last_scan</c> is NULL on PostgreSQL 15 and below, and on 16+ for an index never scanned since reset.
    /// <c>stats_reset</c> is NULL until the first reset.</para>
    /// </summary>
    private const string V84Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_index_usage_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    index_name text,
    index_scans bigint,
    tuples_read bigint,
    tuples_fetched bigint,
    blocks_read bigint,
    blocks_hit bigint,
    index_bytes bigint,
    table_bytes bigint,
    is_unique boolean,
    is_primary_key boolean,
    is_valid boolean,
    is_ready boolean,
    is_replica_identity boolean,
    is_partial boolean,
    is_expression boolean,
    supports_constraint boolean,
    index_method text,
    column_count integer,
    index_definition text,
    last_scan timestamp,
    stats_reset timestamp,
    is_attached boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_index_usage_stats_time
    ON collect.pg_index_usage_stats(server_id, collection_time);";

    /// <summary>
    /// V85 — <c>collect.pg_table_bloat_stats</c> (#2542), statistics-based per-table bloat estimate plus counter-based dead tuples.
    /// <para>Three tiers of certainty: <c>*_bytes</c> sizes are measured, <c>live_tuples</c> / <c>dead_tuples</c> are server counters,
    /// and the <c>_estimate</c> columns are arithmetic over width statistics.</para>
    /// <para><c>estimate_unavailable</c> is TRUE when the estimate has no basis, usually because the login lacks SELECT on the table
    /// and <c>pg_stats</c> filtered every row out. The estimator then reports a wrong percentage instead of failing.</para>
    /// <para><c>mods_since_analyze</c> and the other estimator inputs are stored so the number can be checked.
    /// Stale width statistics are the failure.</para>
    /// </summary>
    private const string V85Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_table_bloat_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    heap_bytes bigint,
    heap_pages bigint,
    toast_bytes bigint,
    index_bytes bigint,
    live_tuples bigint,
    dead_tuples bigint,
    mods_since_analyze bigint,
    last_analyzed timestamp,
    estimated_tuple_bytes double precision,
    estimated_heap_pages bigint,
    fillfactor integer,
    bloat_bytes_estimate bigint,
    bloat_pct_estimate numeric(5,2),
    estimate_unavailable boolean,
    alignment_bytes integer,
    pgstattuple_available boolean,
    seq_scan bigint,
    seq_tup_read bigint,
    idx_scan bigint,
    idx_tup_fetch bigint,
    n_tup_ins bigint,
    n_tup_upd bigint,
    n_tup_del bigint,
    n_tup_hot_upd bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_table_bloat_stats_time
    ON collect.pg_table_bloat_stats(server_id, collection_time);";

    /// <summary>
    /// V86 — <c>collect.pg_session_states</c> (#2540), the session side of the xmin horizon.
    /// <para><c>horizon_age</c> is <c>-1</c>, not <c>0</c>, for sessions that pin nothing (a READ COMMITTED transaction that only
    /// read, or an UPDATE matching zero rows, both report NULL <c>backend_xmin</c> and <c>backend_xid</c>). 0 would read as
    /// "holding the newest xid".</para>
    /// <para>No query text column: <c>pg_stat_activity.query</c> carries literal parameter values, and this table fills on a
    /// duration floor an ordinary application can cross. <c>query_id</c> joins to <c>pg_statement_stats</c>.
    /// It is NULL on PostgreSQL 13, with <c>compute_query_id</c> off, and on a redacted row.</para>
    /// <para><c>state_is_redacted</c>: without <c>pg_monitor</c> PostgreSQL returns every foreign backend with all but six columns
    /// NULL (<c>pid</c>, <c>application_name</c>, <c>datname</c>, <c>usename</c>, <c>backend_xid</c>, <c>backend_xmin</c>), so the horizon
    /// looks pinned with nothing to explain it. The flag is derived from the privilege literal, not a NULL state, because
    /// background workers legitimately report NULL state.</para>
    /// <para>The <c>*_sessions</c> totals repeat per row so a filtered read still has "out of how many". <c>reportable_sessions</c>
    /// above the stored row count means the collector's row cap truncated the capture.</para>
    /// </summary>
    private const string V86Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_session_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    backend_id bigint,
    pid integer,
    database_name text,
    username text,
    application_name text,
    client_addr text,
    backend_type text,
    state text,
    wait_event_type text,
    wait_event text,
    command_tag text,
    query_id bigint,
    state_duration_ms bigint,
    xact_duration_ms bigint,
    query_duration_ms bigint,
    backend_duration_ms bigint,
    xmin_age bigint,
    xid_age bigint,
    horizon_age bigint,
    is_idle_in_transaction boolean,
    is_horizon_holder boolean,
    state_is_redacted boolean,
    total_sessions integer,
    active_sessions integer,
    idle_in_transaction_sessions integer,
    reportable_sessions integer,
    comment_tags jsonb,
    comment_maybe_cut boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_session_states_time
    ON collect.pg_session_states(server_id, collection_time);";

    /// <summary>
    /// V87 — <c>collect.pg_plan_capture_readiness</c> (#2564): whether a PostgreSQL target can capture plans, and which step is missing.
    /// <para>One row per facet because each has a different remedy ("library never loaded" needs a parameter-group change and
    /// reboot, "threshold is -1" a single setting).</para>
    /// <para><c>observed</c> is TEXT, the server's answer verbatim, since GUC units differ by setting and major version.
    /// <c>detail</c> is stored because the remedy depends on the facet and platform.</para>
    /// </summary>
    private const string V87Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_plan_capture_readiness (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    facet text,
    is_satisfied boolean,
    observed text,
    detail text
);

CREATE INDEX IF NOT EXISTS idx_pg_plan_capture_readiness_time
    ON collect.pg_plan_capture_readiness(server_id, collection_time);";

    /// <summary>
    /// V88 — <c>collect.pg_write_stats</c> (#2544): checkpoints, background writing and WAL, from
    /// <c>pg_stat_checkpointer</c>, <c>pg_stat_bgwriter</c> and <c>pg_stat_wal</c>.
    /// <para>One wide row because all three source views are cluster-wide singletons.</para>
    /// <para>The column set is the union across majors (17 moved columns into <c>pg_stat_checkpointer</c> and <c>pg_stat_io</c>,
    /// 18 removed the WAL timing columns and added <c>num_done</c>/<c>slru_written</c>). Every column is NULLABLE.</para>
    /// <para><c>wal_bytes</c> is <c>numeric(38,0)</c> because upstream allows it to exceed 2^63.</para>
    /// <para>All three <c>stats_reset</c> stamps are stored because <c>pg_stat_reset_shared</c> resets them independently.</para>
    /// <para>The column after <c>wal_stats_reset</c> is V139's (#3955), present for the V101 rule:
    /// <c>PgSchemaGeneratorTests</c> requires this rung to equal the generator's output, so this text carries
    /// <c>postmaster_start_time</c> for fresh stores and V139's ALTER carries it for existing ones.</para>
    /// </summary>
    private const string V88Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_write_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    num_timed bigint,
    num_requested bigint,
    num_done bigint,
    restartpoints_timed bigint,
    restartpoints_req bigint,
    restartpoints_done bigint,
    checkpoint_write_time_ms double precision,
    checkpoint_sync_time_ms double precision,
    buffers_written_checkpoint bigint,
    slru_written bigint,
    checkpointer_stats_reset timestamp,
    buffers_clean bigint,
    maxwritten_clean bigint,
    buffers_alloc bigint,
    buffers_backend bigint,
    buffers_backend_fsync bigint,
    bgwriter_stats_reset timestamp,
    wal_records bigint,
    wal_fpi bigint,
    wal_bytes numeric(38,0),
    wal_buffers_full bigint,
    wal_write bigint,
    wal_sync bigint,
    wal_write_time_ms double precision,
    wal_sync_time_ms double precision,
    wal_stats_reset timestamp,
    postmaster_start_time timestamp,
    timeline_id integer,
    in_recovery boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_write_stats_time
    ON collect.pg_write_stats(server_id, collection_time);";

    /// <summary>
    /// V89 — <c>collect.pg_extension_availability</c> (#2545): which extensions the target has, could have, or cannot have.
    /// <para>Four states: <c>installed</c>, <c>outdated</c> (a newer <c>default_version</c> exists), <c>available</c> (one
    /// <c>CREATE EXTENSION</c> away), and <c>absent</c>.</para>
    /// <para><c>installed_version</c> covers the connected database only (<c>pg_extension</c> is per-database), while
    /// <c>default_version</c> is cluster-wide (<c>pg_available_extensions</c>).</para>
    /// <para>Both version columns are TEXT and compared for equality only, since extension versions are free-form.</para>
    /// </summary>
    private const string V89Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_extension_availability (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    extension_name text,
    state text,
    installed_version text,
    default_version text,
    is_monitoring_relevant boolean,
    comment text
);

CREATE INDEX IF NOT EXISTS idx_pg_extension_availability_time
    ON collect.pg_extension_availability(server_id, collection_time);";

    /// <summary>
    /// V90 — <c>collect.pg_lock_stats</c> (#2544, the locks slice): lock state by mode, type and relation.
    /// <para>Complements <c>pg_blocking_edges</c>, which has the pairs but not the lock mode and relation that decide the remedy
    /// (an ungranted <c>AccessExclusiveLock</c> is a DDL queue, <c>RowExclusiveLock</c> contention is ordinary writes).</para>
    /// <para>Aggregated by <c>(database, locktype, mode, granted, relation)</c> so rows scale with contention, not concurrency.</para>
    /// <para><c>pg_locks</c> is cluster-wide and <c>pg_class</c> is per-database, so a relation in another database keeps
    /// <c>relation_oid</c> with a NULL <c>relation_name</c>. <c>relation_oid</c> is <c>bigint</c> because OIDs are unsigned 32-bit.</para>
    /// <para><c>oldest_wait_ms</c> is NULL on granted rows, since 0 would read as "granted instantly".</para>
    /// </summary>
    private const string V90Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_lock_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    lock_type text,
    mode text,
    granted boolean,
    relation_oid bigint,
    relation_name text,
    backend_count bigint,
    oldest_wait_ms double precision
);

CREATE INDEX IF NOT EXISTS idx_pg_lock_stats_time
    ON collect.pg_lock_stats(server_id, collection_time);";

    /// <summary>
    /// V91 — <c>collect.pg_column_stats</c> (#2543): per-column planner statistics that explain why a plan was chosen.
    /// <para><c>most_common_vals</c> and <c>histogram_bounds</c> are absent on purpose: they hold raw column values (names, emails)
    /// and would copy customer data into the store (see #2538). Only <c>most_common_freqs[1]</c> is kept, as
    /// <c>top_value_frequency</c>, which carries the parameter-sensitivity signal without a value.</para>
    /// <para><c>n_distinct</c> is <c>double precision</c>: negatives are a ratio of the row count (<c>-1</c> means every row distinct).</para>
    /// <para>Per-database, and <c>pg_stats</c> is filtered by <c>has_column_privilege</c>, so zero rows has two causes
    /// and must not be read as "no problems".</para>
    /// </summary>
    private const string V91Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_column_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    column_name text,
    n_distinct double precision,
    null_frac double precision,
    avg_width integer,
    correlation double precision,
    top_value_frequency double precision,
    common_value_count integer
);

CREATE INDEX IF NOT EXISTS idx_pg_column_stats_time
    ON collect.pg_column_stats(server_id, collection_time);";

    /// <summary>
    /// V92 — <c>collect.pg_replication_stats</c> (#2544, the replication slice): connected standbys and their lag.
    /// <para>Distinct from <c>pg_replication_slots</c>, which is a promise to retain WAL whether or not anyone is attached.</para>
    /// <para>Four byte distances and three time lags because they answer differently. With replay paused, <c>sent</c>, <c>write</c>
    /// and <c>flush</c> read zero while <c>replay</c> was far behind and <c>state</c> still read <c>streaming</c>.
    /// Time lag times the last replayed record, not the backlog, so the byte distance is the one to alert on.</para>
    /// <para>Distances are measured from <c>pg_current_wal_lsn()</c>, not <c>sent_lsn</c>, so a lagging sender is visible.</para>
    /// </summary>
    private const string V92Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_replication_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    application_name text,
    client_addr text,
    state text,
    sync_state text,
    sync_priority integer,
    sent_bytes_behind bigint,
    write_bytes_behind bigint,
    flush_bytes_behind bigint,
    replay_bytes_behind bigint,
    write_lag_ms double precision,
    flush_lag_ms double precision,
    replay_lag_ms double precision,
    backend_start timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_replication_stats_time
    ON collect.pg_replication_stats(server_id, collection_time);";

    /// <summary>
    /// V93 — <c>collect.pg_buffer_usage</c> (#2544, the buffers slice): what is resident in shared buffers, by relation.
    /// <para>Needs the <c>pg_buffercache</c> extension. A server without it records <c>ObjectMissing</c> (see #2545).</para>
    /// <para><c>relation_name</c> is NULL for a buffer of another database (the pool is cluster-wide, <c>pg_class</c> is not, and
    /// a foreign filenode can collide with a local OID). Those rows are kept so the pool is not understated. Shared catalogs have
    /// no database, so both columns are NULL.</para>
    /// <para>The collector joins on <c>pg_relation_filenode(oid)</c>, never <c>oid</c> or <c>relfilenode</c>: after
    /// <c>VACUUM FULL</c> the OID join finds zero buffers, and mapped catalogs carry <c>relfilenode = 0</c>.</para>
    /// <para><c>pool_buffers_total</c> and <c>pool_buffers_used</c> repeat per row so a share is computable from one read.</para>
    /// </summary>
    private const string V93Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_buffer_usage (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    relation_name text,
    relation_kind text,
    buffers bigint,
    dirty_buffers bigint,
    avg_usage_count double precision,
    pool_buffers_total bigint,
    pool_buffers_used bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_buffer_usage_time
    ON collect.pg_buffer_usage(server_id, collection_time);";

    /// <summary>
    /// V107 — the auto force-plan bot's journal (#2138 phase 1) plus the per-server opt-in column.
    /// <para><c>collect.plan_force_actions</c> is the bot's append-only audit trail: every decision (dry-run force, blocked,
    /// live force, self-review, unforce) with its evidence. Reviews and outcomes are new rows pointing back via
    /// <c>related_action_id</c>, never UPDATEs. Not a collector (no <c>CollectorCatalog</c> entry, so no generator-parity pin).
    /// Retention is the longest in the store (<c>DarlingRetention.PlanForceLedgerRetentionDays</c>), by batched DELETE on
    /// <c>action_time</c>, because <c>TimescaleSupport</c> excludes tables with the identity PRIMARY KEY from <c>drop_chunks</c>.</para>
    /// <para><c>reasons</c> is comma-joined text, not <c>text[]</c>, so a Lite twin can share the shape. The identity PK is
    /// GENERATED ALWAYS so INSERTs need no sequence USAGE grant (see V64).</para>
    /// <para><c>config.config_monitored_servers.plan_force_bot_enabled</c> is write-gate 2 of #2138: a live write needs the global
    /// <c>forcePlanBot.enabled</c> + <c>dryRun</c> gates and this opt-in, which defaults FALSE. It has no darling.json counterpart
    /// because the registry is authoritative after seeding (#2254).</para>
    /// </summary>
    private const string V107Sql = @"
CREATE TABLE IF NOT EXISTS collect.plan_force_actions
(
    action_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    action_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text NOT NULL,
    query_id bigint NOT NULL,
    plan_id bigint NOT NULL,
    action text NOT NULL,
    mode text NOT NULL,
    decision text NOT NULL,
    reasons text NOT NULL DEFAULT '',
    regression_factor numeric(19,2) NOT NULL DEFAULT 0,
    latest_cpu_per_exec_us numeric(19,2) NOT NULL DEFAULT 0,
    best_cpu_per_exec_us numeric(19,2) NOT NULL DEFAULT 0,
    replica_role text,
    parameter_sensitivity_cofired boolean NOT NULL DEFAULT FALSE,
    outcome text NOT NULL,
    detail text,
    related_action_id bigint
);

CREATE INDEX IF NOT EXISTS idx_plan_force_actions_time
    ON collect.plan_force_actions(server_id, action_time);

CREATE INDEX IF NOT EXISTS idx_plan_force_actions_query
    ON collect.plan_force_actions(server_id, database_name, query_id, action_time);

ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS plan_force_bot_enabled boolean NOT NULL DEFAULT FALSE;";

    /// <summary>
    /// V108 - the server-scoped phase split on <c>collection_log</c> (#2851).
    /// <para>#2851 splits a collector's <c>sql_duration_ms</c> into <c>open:</c> (<c>ExecuteReaderAsync</c>) and <c>drain:</c>
    /// (the <c>ReadAsync</c> loop) and reports the watermark read beside them. These columns make the split queryable.
    /// Columns rather than jsonb: the phase set is fixed and <c>avg(sql_drain_ms)</c> aggregates cheaply.</para>
    /// <para><c>other:</c> is not stored. It is the residual <c>Math.Max(0, SqlMs - open - drain)</c>, derived by readers so it cannot drift.</para>
    /// <para><c>watermark_ms</c> has no <c>sql_</c> prefix because it runs before the <c>sql_duration_ms</c> stopwatch starts.</para>
    /// <para>No Lite twin: the open/drain split is stamped by <c>DarlingCollectorRunner</c>, which Lite's runner has no equivalent of,
    /// so a DuckDB twin would be forever NULL.</para>
    /// <para>Nullable with no DEFAULT and no backfill (see V80): catalog-only on a large compressed hypertable. NULL means
    /// "phases not recorded". All three are written together, gated on the MEASURED flag so an instant open records as 0.</para>
    /// </summary>
    private const string V108Sql = @"
ALTER TABLE collect.collection_log
    ADD COLUMN IF NOT EXISTS sql_open_ms integer,
    ADD COLUMN IF NOT EXISTS sql_drain_ms integer,
    ADD COLUMN IF NOT EXISTS watermark_ms integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so without this refresh the passthrough every
   read goes through would keep serving the pre-V108 column list forever and the new columns would be
   invisible to an UPGRADED store while working fine on a fresh one - the V14 lesson, and V80's too. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V109 - what an abandoned collection cycle was doing (#2864).
    /// <para>A cycle abandoned by the #2673 wall-clock budget records <c>rows_collected = 0</c>, which is rows stored. These columns
    /// separate a target that sent nothing from one that sent rows and then went silent.</para>
    /// <para><c>drain_last_read_ms</c> carries the diagnosis: <c>sql_drain_ms</c> minus it is the time the reader sat with nothing arriving.
    /// NULL means no row arrived, and 0 means row 1 arrived instantly.</para>
    /// <para>NULL means not recorded, nothing more. An abandon inside <c>ExecuteReaderAsync</c> never builds the counting reader, and
    /// per-database enumerated collectors (<c>query_store</c>, every <c>Pg*Stats</c>) never set the measured flag.</para>
    /// <para><c>drain_bytes_read</c> counts UTF-16 bytes from string and binary getters only. No <c>DbDataReader</c> exposes wire size.</para>
    /// <para><c>target_session_id</c> lets a stalled run join to <c>waiting_tasks</c>, <c>dmv_blocking_snapshot</c> and <c>query_snapshots</c>.
    /// It is read from the open connection, not <c>SELECT @@SPID</c>, to avoid a round trip per collector per cycle.</para>
    /// <para><c>sweep_peer_max_ms</c> is the slowest non-budgeted collector in the same sweep. Light peers at baseline mean a genuinely
    /// large query, while light peers far above baseline mean sweep-wide degradation. It is written on every row so the baseline comes
    /// from the same column.</para>
    /// <para>No Lite twin: the counting reader and peer mark come from <c>DarlingCollectorRunner</c> and <c>DarlingWorker</c> (see V108).
    /// Nullable, no DEFAULT, no backfill (see V80).</para>
    /// </summary>
    private const string V109Sql = @"
ALTER TABLE collect.collection_log
    ADD COLUMN IF NOT EXISTS drain_rows_read bigint,
    ADD COLUMN IF NOT EXISTS drain_bytes_read bigint,
    ADD COLUMN IF NOT EXISTS drain_last_read_ms integer,
    ADD COLUMN IF NOT EXISTS target_session_id integer,
    ADD COLUMN IF NOT EXISTS sweep_peer_max_ms integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so without this refresh the passthrough every
   read goes through would keep serving the pre-V109 column list forever - invisible on an UPGRADED store
   while working fine on a fresh one. The V14 lesson, V80's, and V108's. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V111 — the store's own server log as a self-monitoring source (#3021): a per-class census
    /// (<c>collect.store_log_events</c>), the capture denominator (<c>collect.store_log_captures</c>), and the per-file
    /// resume marker (<c>config.store_log_read_marker</c>).
    /// <para>Not a collector (the V53 / V105 shape): written by the worker's hourly self-metrics tick and absent from
    /// <c>CollectorCatalog.All</c>, which keeps catalog-driven hypertable conversion and retention off these tables.
    /// Retention is <see cref="StoreLogSweep.RetentionDays"/>'s own DELETEs.</para>
    /// <para>A census, not one row per line: <c>occurrences</c> per class per capture answers "did the rate move". Counted-only classes
    /// (see <see cref="StoreLogClassifier"/>) have NULL <c>message_text</c> and <c>sample_line</c>. Since #3944 a retained row's
    /// <c>message_text</c> is its grouping key (<see cref="StoreLogClassifier.GroupingKeyOf"/>) and <c>sample_line</c> is the entry with its SQL normalized.</para>
    /// <para><c>store_log_captures</c> is its own table because this source writes no <c>collection_log</c> row to borrow a
    /// denominator from. <c>offset_reset</c> and <c>groups_dropped</c> record coverage gaps.</para>
    /// <para>The marker is in <c>config</c> so the census retention DELETE does not age it out. It is keyed by file because rotation is by
    /// weekday name (<c>postgresql-%a.log</c>). <c>last_size</c> is separate from <c>byte_offset</c> because
    /// <c>log_truncate_on_rotation</c> shrinks the file (see <see cref="StoreLogSlab.ResolveResume"/>).</para>
    /// <para>No Lite twin: Lite's store is DuckDB, which has no server log.</para>
    /// <para>Timestamps are naive UTC from the sweep's clock, not the log's: <c>%m</c> renders in <c>log_timezone</c>, which
    /// <c>DarlingManagedPostgres</c> leaves to the host. The server's own rendering survives in <c>sample_line</c> (#3915, #3944).</para>
    /// </summary>
    private const string V111Sql = @"
CREATE TABLE IF NOT EXISTS collect.store_log_events
(
    capture_time timestamp NOT NULL,
    event_class text NOT NULL,
    severity text NOT NULL,
    occurrences integer NOT NULL,
    message_text text,
    sample_line text
);

CREATE INDEX IF NOT EXISTS idx_store_log_events_time
    ON collect.store_log_events(capture_time);

CREATE INDEX IF NOT EXISTS idx_store_log_events_class
    ON collect.store_log_events(event_class, capture_time);

CREATE TABLE IF NOT EXISTS collect.store_log_captures
(
    capture_time timestamp NOT NULL,
    log_file text NOT NULL,
    bytes_read bigint NOT NULL,
    bytes_pending bigint NOT NULL,
    lines_read integer NOT NULL,
    entries_read integer NOT NULL,
    offset_reset boolean NOT NULL,
    groups_dropped integer NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_store_log_captures_time
    ON collect.store_log_captures(capture_time);

CREATE TABLE IF NOT EXISTS config.store_log_read_marker
(
    log_file text NOT NULL PRIMARY KEY,
    byte_offset bigint NOT NULL,
    last_size bigint NOT NULL,
    updated_at timestamp NOT NULL
);";

    /// <summary>
    /// V110 — the per-database fetch split, summed across the fan-out and persisted on the run's row (#2860).
    /// Counterpart of V108 for the deferred plan/text fetch that only the enumerated path performs.
    /// <para>Sums, because the split is emitted once per database while <c>collection_log</c> holds one row per run (N:1).
    /// Which database is answered by V80's <c>fanout_item_count</c> / <c>slowest_item</c> / <c>slowest_item_ms</c>, which phase by the sums.
    /// A slowest-database rollup was declined because its errors lean toward blaming the monitored target when the store probe was the cost.
    /// Sums cannot show one pathological database among healthy siblings.</para>
    /// <para>The counters (ids attempted, probe ids) are kept per #2902: the fetch carryover has no eviction, and ids attempted versus
    /// probe ids per run is the only way to see a silently growing backlog. They also turn durations into per-id rates.</para>
    /// <para>No <c>other:</c> column. It is a residual and there is no stored <c>plan_fetch_ms</c> parent to derive it from.</para>
    /// <para>Not generalised to the Azure per-database split (#2855): that emits one row per database per cycle, and per-database
    /// <c>open_ms</c> / <c>drain_ms</c> would collide in meaning with V108's server-scoped columns.</para>
    /// <para>No Lite twin: Lite never sets <c>CollectorContext.CapturePlanXml</c> or <c>FetchQueryTextSeparately</c>, so neither fetch runs there.</para>
    /// <para>NULL means no fetch ran, per half (plan and text) independently. The gate is the same <c>PerItem*FetchMs &gt; 0</c>
    /// as the log line, so a sub-millisecond fetch also stores NULL.</para>
    /// <para>Nullable, no DEFAULT, no backfill (see V80). <c>integer</c> throughout (whole ms and id counts). Rates are computed by the reader.</para>
    /// </summary>
    private const string V110Sql = @"
ALTER TABLE collect.collection_log
    ADD COLUMN IF NOT EXISTS plan_fetch_probe_ms integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_target_ms integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_write_ms integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_ids_attempted integer,
    ADD COLUMN IF NOT EXISTS plan_fetch_probe_ids integer,
    ADD COLUMN IF NOT EXISTS text_fetch_probe_ms integer,
    ADD COLUMN IF NOT EXISTS text_fetch_target_ms integer,
    ADD COLUMN IF NOT EXISTS text_fetch_write_ms integer,
    ADD COLUMN IF NOT EXISTS text_fetch_ids_attempted integer,
    ADD COLUMN IF NOT EXISTS text_fetch_probe_ids integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so without this refresh the passthrough every
   read goes through would keep serving the pre-V110 column list forever - invisible on an UPGRADED store
   while working fine on a fresh one. The V14 lesson, V80's, V108's and V109's. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V112 — <c>collect.collector_stall_probes</c>: what the monitored instance was waiting on during a collector stall,
    /// sampled out of band because nothing inside the sweep can answer it (#2880).
    /// <para>Its own table, not columns on <c>collection_log</c> like V108 to V110: a folded probe would have to be awaited by the stalled
    /// run, putting the watchdog (up to <see cref="!:StallWaitProbePolicy.HardBudget"/>) on the collector's critical path. The join back is
    /// <c>(server_id, collector_name, probe_time)</c> against <c>v_collection_log</c>.</para>
    /// <para>Not a collector (the V53 / V105 / V111 shape): absent from <c>CollectorCatalog.All</c>. A plain table, since arrival is one row
    /// per stalled run, with <c>StallWaitProbeRunner</c>'s own retention DELETE.</para>
    /// <para>The <c>trigger_*</c> columns and <c>budget_ms</c> record what the client believed when it fired. <c>trigger_last_read_ms</c> is
    /// recorded but not part of the decision, because abandoned runs stream slowly with almost no terminal silence.</para>
    /// <para><c>outcome</c> is NOT NULL and includes <c>CONNECT_FAILED</c> / <c>CONNECT_TIMED_OUT</c>, since a mid-stall connection is
    /// not guaranteed. Values come from <c>StallWaitProbePolicy.Outcomes</c> with no CHECK constraint (as <c>collection_log.status</c>):
    /// reads bucket by explicit list, never by complement.</para>
    /// <para><c>scheduler_count</c> is the sample's denominator: a live SQL Server always has at least one <c>VISIBLE ONLINE</c>
    /// scheduler, so a positive count beside an empty wait list is a readable all-clear. A sample without one is stored as <c>NO_SAMPLE</c>.</para>
    /// <para>No Lite twin: the arm is installed by <c>DarlingCollectorRunner</c> beside the V108/V109 instrumentation.
    /// Timestamps are naive UTC from the probe's own clock.</para>
    /// </summary>
    private const string V112Sql = @"
CREATE TABLE IF NOT EXISTS collect.collector_stall_probes
(
    probe_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    collector_name text NOT NULL,
    outcome text NOT NULL,
    budget_ms integer NOT NULL,
    trigger_elapsed_ms integer NOT NULL,
    trigger_rows_read bigint,
    trigger_bytes_read bigint,
    trigger_last_read_ms integer,
    connect_ms integer,
    query_ms integer,
    waiting_task_count bigint,
    distinct_wait_types integer,
    top_wait_type text,
    top_wait_total_ms bigint,
    top_wait_max_ms bigint,
    wait_summary text,
    scheduler_count integer,
    runnable_tasks bigint,
    work_queue_length bigint,
    pending_disk_io bigint,
    max_runnable_tasks integer,
    error_message text
);

/* The read is newest-first per server, and the retention DELETE is by time alone, so one index serves both.
   Not UNIQUE: two collectors on one server can stall in the same millisecond, and a unique key would drop
   the second sample - the one that proves the degradation is not confined to a single collector. */
CREATE INDEX IF NOT EXISTS idx_collector_stall_probes_time
    ON collect.collector_stall_probes(server_id, probe_time);";

    /// <summary>
    /// V113 — the per-server remediation credential, and the journal's <c>actor</c> (#2138 phase 1).
    /// <para>The monitoring credential stays read-only, so writes to a monitored server use <c>remediation_username</c> /
    /// <c>remediation_encrypted_password</c>: a second opt-in credential shaped like <c>username</c> / <c>encrypted_password</c> (DPAPI blob,
    /// <c>env:</c>/<c>file:</c> references, <c>--encrypt-password</c>). Both are nullable with no default. A null credential means no phase-1
    /// surface, rather than an <c>enabled</c> flag that invites a disabled control. It is always SQL auth, so the username's presence is the auth mode.</para>
    /// <para><c>actor</c>: operators now write to <c>plan_force_actions</c> too, so <c>PgPlanForceActionStore.GetPendingReviewsAsync</c>
    /// filters <c>actor = 'bot'</c> to keep the bot from reviewing and unforcing an operator's force.</para>
    /// <para>The DEFAULT <c>'bot'</c> backfills existing rows (all written by the bot) and is then dropped, so an INSERT that omits
    /// <c>actor</c> fails instead of claiming to be the bot. <c>PlanForceActionRecord.Actor</c> is a required member.</para>
    /// </summary>
    private const string V113Sql = @"
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS remediation_username text;

ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS remediation_encrypted_password text;

ALTER TABLE collect.plan_force_actions
    ADD COLUMN IF NOT EXISTS actor text NOT NULL DEFAULT 'bot';

ALTER TABLE collect.plan_force_actions
    ALTER COLUMN actor DROP DEFAULT;

/* The review read is (server_id, actor, action) with an ordering on action_time, and it is the read the
   own-forces-only invariant rests on, so it gets its own index rather than riding
   idx_plan_force_actions_time - which leads with server_id but knows nothing about the actor and would
   make every pending-review scan read the operator's rows to discard them. */
CREATE INDEX IF NOT EXISTS idx_plan_force_actions_actor
    ON collect.plan_force_actions(server_id, actor, action, action_time);";

    /// <summary>
    /// V105 — <c>collect.collector_cost</c>, the tool's own per-collector cost on the monitored servers (#2674).
    /// Not a collector (like V53 <c>store_metrics</c>): written by the worker's hourly self-metrics sweep, absent from
    /// <c>CollectorCatalog.All</c>, so hand-written DDL and no generator-parity pin. A plain table of hourly aggregates per server and collector,
    /// kept small by its own retention DELETE. The max <c>sql_ms</c> is the load-bearing column. <c>database_name</c> is NULL for server-scoped collectors.
    /// </summary>
    private const string V105Sql = @"
CREATE TABLE IF NOT EXISTS collect.collector_cost
(
    metric_time timestamp NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    collector_name text NOT NULL,
    run_count integer NOT NULL,
    total_sql_ms bigint NOT NULL,
    max_sql_ms bigint NOT NULL,
    total_storage_ms bigint NOT NULL,
    total_rows bigint NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_collector_cost_time
    ON collect.collector_cost(metric_time);

CREATE INDEX IF NOT EXISTS idx_collector_cost_lookup
    ON collect.collector_cost(server_id, collector_name, metric_time);";

    /// <summary>
    /// V104 — the lookup index for <c>collect.pg_deadlocks</c> (#2661), a separate rung on purpose.
    /// <para><c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> allows exactly one generated index per collector rung,
    /// and a fresh store builds from the generated schema, so an extra index inside V103 would be missing there.</para>
    /// <para>The <c>pg_read_file</c> route re-reads an overlapping log tail every cycle, so one deadlock lands many times and reads group or
    /// filter on <c>deadlock_hash</c>. The consume-once RDS route repeats less (#3008, #3009).</para>
    /// <para>Not UNIQUE: two servers can produce identical graph text, and a partial write during a crash would block the next insert.
    /// Deduplication is a read concern.</para>
    /// </summary>
    private const string V104Sql = @"
CREATE INDEX IF NOT EXISTS idx_pg_deadlocks_identity
    ON collect.pg_deadlocks(server_id, deadlock_hash);";

    /// <summary>
    /// V103 — <c>collect.pg_deadlocks</c>, the deadlock reports PostgreSQL writes to its server log (#2661):
    /// which sessions, holding what, running what SQL (<c>pg_stat_database.deadlocks</c> is only a count).
    /// <para><c>deadlock_hash</c> is the identity. The <c>pg_read_file</c> transport reads an overlapping log tail, so without it the same
    /// deadlock is stored every cycle. The RDS log-API transport is consume-once: repeats come from a restart discarding the marker or from
    /// #3008, and a report cut at a chunk boundary is not whole in the next read (#3009). The hash is over the graph text, not
    /// (timestamp, victim_pid), since the graph is what distinguishes reports.</para>
    /// <para><c>graph_text</c> is stored whole beside the parsed columns, because the format varies with the lock type (<c>transaction N</c>,
    /// <c>relation N of database N</c>, <c>tuple (b,o) of relation N</c>, advisory) and an unrecognised shape stays readable.</para>
    /// <para>All value columns are nullable to match the generated schema (<c>PgSchemaGeneratorTests</c>). <c>occurred_at</c> comes from parsing a log line.</para>
    /// </summary>
    private const string V103Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_deadlocks (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    occurred_at timestamp,
    victim_pid integer,
    participant_count integer,
    deadlock_hash text,
    lock_modes text,
    resources text,
    victim_statement text,
    graph_text text
);

CREATE INDEX IF NOT EXISTS idx_pg_deadlocks_time
    ON collect.pg_deadlocks(server_id, collection_time);";

    /// <summary>
    /// V106 — <c>collect.pg_cpu_utilization</c>, instance-level CPU for a managed PostgreSQL/Aurora target (#2719).
    /// Identical to what <see cref="PgSchemaGenerator"/> generates from <see cref="PgCpuUtilizationCollector.PayloadColumns"/>
    /// (<c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c>). Rows arrive through the RDS/Performance Insights API
    /// only, see <see cref="PgCpuUtilizationCollector"/>.
    /// <para>The three capacity columns are V115's (#3281), written into this text so a fresh store matches the generated schema.</para>
    /// </summary>
    private const string V106Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_cpu_utilization (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    sample_time timestamp,
    cpu_percent double precision,
    acu_utilization_percent double precision,
    serverless_capacity_acu double precision,
    max_configured_acu double precision,
    memory_total_bytes bigint,
    memory_free_bytes bigint,
    memory_cached_bytes bigint,
    memory_buffers_bytes bigint,
    memory_active_bytes bigint,
    configured_memory_bytes bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_cpu_utilization_time
    ON collect.pg_cpu_utilization(server_id, collection_time);";

    /// <summary>
    /// V102 — <c>collect.pg_server_config</c>, the server's configuration from <c>pg_settings</c> (#2658).
    /// <para>Nothing is filtered at collection. <c>pg_settings</c> is per-backend, so <c>source</c> ranges from <c>default</c> to <c>client</c>
    /// (the collector's own session), and keeping <c>source</c> lets the read separate server configuration from the rest.</para>
    /// <para>A hypertable like every collector table: <c>TimescaleSupport.HypertableTables</c> is <c>CollectorCatalog.All</c>.
    /// <c>CiClusterWorkerSizingTests</c> derives CI worker counts from the catalog count, so adding a collector is also a workflow edit.</para>
    /// <para>All value columns (including <c>name</c>) are nullable to match <c>PgServerConfigCollector.PayloadColumns</c>, as
    /// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> requires.</para>
    /// </summary>
    private const string V102Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_server_config (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    name text,
    setting text,
    unit text,
    category text,
    context text,
    vartype text,
    source text,
    boot_val text,
    reset_val text,
    sourcefile text,
    sourceline integer,
    pending_restart boolean,
    short_desc text,
    database_name text,
    role_name text
);

CREATE INDEX IF NOT EXISTS idx_pg_server_config_time
    ON collect.pg_server_config(server_id, collection_time);";

    /// <summary>
    /// V101 — the measured I/O byte totals PostgreSQL 18 gave <c>pg_stat_io</c> (#2655).
    /// <para>18 removed <c>op_bytes</c> (the per-operation block size), which <see cref="PgIoStatsCollector"/> stored as NULL.
    /// The read derived volume from it as count times block size, and that undercounts on 18 because vectored reads cover several blocks.
    /// The new columns are measured totals, stored separately because they are a different quantity.</para>
    /// <para><c>numeric(28,0)</c> because PostgreSQL declares them <c>numeric</c>. It must equal the collector's <c>Decimal(28, 0)</c>
    /// (<c>PgSchemaGeneratorTests</c> renders the schema from <c>PayloadColumns</c>). Scale 0 for whole bytes. Width 28 because C#
    /// <c>decimal</c> carries about 29 digits.</para>
    /// <para>Nullable, no DEFAULT, no backfill (see V69): PostgreSQL uses NULL for "does not apply" (WAL rows have no <c>extend_bytes</c>),
    /// and below 18 they stay NULL.</para>
    /// <para>Added in two places, both required: the <c>pg_io_stats</c> CREATE (fresh stores build from the generated schema) and this ALTER
    /// (existing stores, where CREATE <c>IF NOT EXISTS</c> never re-runs).</para>
    /// </summary>
    private const string V101Sql = @"
ALTER TABLE collect.pg_io_stats
    ADD COLUMN IF NOT EXISTS read_bytes numeric(28,0),
    ADD COLUMN IF NOT EXISTS write_bytes numeric(28,0),
    ADD COLUMN IF NOT EXISTS extend_bytes numeric(28,0);";

    /// <summary>
    /// V100 — the PostgreSQL major version on <c>collect.servers</c> (#2653). V82 says which engine, this says which version.
    /// <para>Seven PostgreSQL collectors branch on <c>postgresMajorVersion</c> and emit <c>NULL::bigint</c> for columns the version lacks
    /// (<c>PgWriteStatsCollector</c> has nine). Reads have no connection, so a structurally absent column is otherwise indistinguishable
    /// from a missed measurement (#2511, #2623). Inferring the version from data (<c>buffers_backend IS NULL</c>) fails where absent and
    /// genuinely NULL are both possible.</para>
    /// <para>Integer major, since that is what the collector gates compare. A separate column from <c>sql_major_version</c> because 17 is a real
    /// major in both engines.</para>
    /// <para>Nullable, no DEFAULT, no backfill (see V82). It stays NULL on a SQL Server target.</para>
    /// </summary>
    private const string V100Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS postgres_major_version integer;";

    /// <summary>
    /// V99 — <c>collect.pg_plan_capture</c> (#2566, part of #2538): execution plans captured by <c>auto_explain</c>, read from the server log.
    /// <para>Its own table, not <c>query_plan_dim</c>: that holds SQL Server plan XML under a <c>plan_xml_compression = none</c> contract
    /// with direct-SQL consumers, and JSON rows would break them silently.</para>
    /// <para>No query text and no literals. <c>auto_explain</c> emits <c>Query Text</c> verbatim, <c>log_parameter_max_length = 0</c> covers
    /// bind parameters only (#2565), and literals also sit in plan nodes such as <c>Filter</c>. Statement identity is <c>query_id</c>
    /// (text lives in <c>pg_statement_stats</c>) and every remaining string is redacted before storage.</para>
    /// <para><c>plan_hash</c> is of the redacted plan, so one shape hashes the same whatever values it ran with.</para>
    /// <para>Self-hosted only: reading the log needs <c>pg_read_server_files</c> and an explicit <c>GRANT EXECUTE ON FUNCTION pg_read_file</c>.
    /// Aurora and RDS need the RDS API (#2538).</para>
    /// </summary>
    private const string V99Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_plan_capture (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    query_id bigint,
    plan_hash text,
    duration_ms double precision,
    node_count integer,
    top_node_type text,
    plan_json text
);

CREATE INDEX IF NOT EXISTS idx_pg_plan_capture_time
    ON collect.pg_plan_capture(server_id, collection_time);";

    /// <summary>
    /// V98 — <c>collect.pg_predicate_stats</c> (#2603): filtered columns, selectivity and planner estimate errors, from <c>pg_qualstats</c>.
    /// <para>Records predicates evaluated, including those with no index behind them (the index-candidate signal).</para>
    /// <para><c>sample_rate</c> is stored per row because the extension defaults to <c>1/max_connections</c>, and counts must not read as complete.</para>
    /// <para><c>worst_estimate_error_ratio</c> shows where the planner misunderstands a column. Selectivity only says an index might help.</para>
    /// <para>Per database: <c>lrelid</c>/<c>lattnum</c> are OIDs meaningful only inside their own database, so an unscoped join drops
    /// rows or resolves them to a wrong local object.</para>
    /// </summary>
    private const string V98Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_predicate_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    column_name text,
    operator text,
    query_id bigint,
    sample_count bigint,
    rows_evaluated bigint,
    rows_filtered bigint,
    worst_estimate_error_ratio double precision,
    sample_rate double precision
);

CREATE INDEX IF NOT EXISTS idx_pg_predicate_stats_time
    ON collect.pg_predicate_stats(server_id, collection_time);";

    /// <summary>
    /// V97 — <c>collect.pg_kernel_stats</c> (#2603): operating-system CPU and disk per query, from <c>pg_stat_kcache</c>.
    /// <para>Elapsed time cannot separate waiting from burning CPU, so these kernel numbers for the same <c>queryid</c> compose with it.</para>
    /// <para><c>exec_read_bytes = 0</c> does not mean nothing was read. The counters come from <c>getrusage</c> and count I/O that reached
    /// the device, so OS page cache hits are zero. They are not comparable to logical reads.</para>
    /// <para>Top-level statements only: with <c>pg_stat_statements.track = 'all'</c> a nested statement appears on its own row and inside its
    /// caller's, which would double-count.</para>
    /// <para>Cumulative, differenced by the read. <c>stats_since</c> records a reset.</para>
    /// </summary>
    private const string V97Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_kernel_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    query_id bigint,
    exec_user_time_ms double precision,
    exec_system_time_ms double precision,
    plan_cpu_time_ms double precision,
    exec_read_bytes bigint,
    exec_write_bytes bigint,
    minor_faults bigint,
    major_faults bigint,
    stats_since timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_kernel_stats_time
    ON collect.pg_kernel_stats(server_id, collection_time);";

    /// <summary>
    /// V96 — <c>collect.pg_wait_sampling</c> (#2603): wait events attributed to the query that waited. <c>PgWaitStatsCollector</c> reads
    /// <c>aurora_stat_system_waits()</c>, so this gives self-hosted and plain-RDS targets wait data.
    /// <para><c>sample_count</c> is a tally, not a duration, so <c>profile_period_ms</c> travels beside it.</para>
    /// <para>Cumulative: a decrease is a reset (<c>pg_wait_sampling_reset_profile()</c> or restart), and the read owns that subtraction.</para>
    /// <para>No <c>database_name</c>: the profile is cluster-wide and version 1.1 has no database column (see V95).</para>
    /// <para><c>event_type = 'Activity'</c> (idle background processes) is not stored. A backend not waiting is stored as <c>CPU</c>/<c>Running</c>.</para>
    /// <para>The column after <c>backend_count</c> is V133's (#3691), present for the V101 rule: this text carries <c>sampled_ms</c> for
    /// fresh stores, matching the generator (<c>PgSchemaGeneratorTests</c>), and V133's ALTER carries it for existing ones.</para>
    /// </summary>
    private const string V96Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_wait_sampling (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    event_type text,
    event text,
    query_id bigint,
    sample_count bigint,
    profile_period_ms integer,
    backend_count integer,
    sampled_ms integer
);

CREATE INDEX IF NOT EXISTS idx_pg_wait_sampling_time
    ON collect.pg_wait_sampling(server_id, collection_time);";

    /// <summary>
    /// V95 — <c>database_name</c> on the three per-database PostgreSQL tables (#2599).
    /// <para><c>pg_column_stats</c> and <c>pg_index_bloat</c> run per database without a database column, so rows collide on
    /// (server, schema, object) across databases. <c>pg_extension_availability</c> ran once, but <c>installed</c>/<c>outdated</c> are
    /// per-database facts from <c>pg_extension</c>.</para>
    /// <para>Nullable, no DEFAULT, no backfill: catalog-only, and older rows do not know their database.</para>
    /// <para>The column is also in the V89, V91 and V94 CREATE statements because those rungs must equal the generator's output
    /// (<c>EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c>). The ADD COLUMN here covers stores that already ran them, so no path
    /// references the column before it exists (#2119).</para>
    /// </summary>
    private const string V95Sql = @"
ALTER TABLE collect.pg_column_stats
    ADD COLUMN IF NOT EXISTS database_name text;

ALTER TABLE collect.pg_index_bloat
    ADD COLUMN IF NOT EXISTS database_name text;

ALTER TABLE collect.pg_extension_availability
    ADD COLUMN IF NOT EXISTS database_name text;";

    /// <summary>
    /// V94 — <c>collect.pg_index_bloat</c>: b-tree index bloat, measured via <c>pgstatindex</c> (#2561).
    /// <para>The column list carries V114's #3234 estimate columns as well. A creating rung must equal <c>PgSchemaGenerator.CreateTable</c>'s
    /// output (<c>EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c>), and V114's <c>ADD COLUMN IF NOT EXISTS</c> covers stores past V94.</para>
    /// <para>Not the ioguix estimator: <c>pg_stats</c> returns zero rows to a <c>pg_monitor</c>-only login (<c>has_column_privilege</c>, see #2542),
    /// while <c>pgstatindex</c> runs because pgstattuple grants EXECUTE to <c>pg_stat_scan_tables</c>.</para>
    /// <para><c>avg_leaf_density</c> is stored raw, not as a bloat percentage: healthy indexes sit near 87 to 91, so <c>100 - density</c>
    /// invents about ten points of bloat and no constant corrects it.</para>
    /// <para><c>skipped_reason</c> records indexes too large to read (NULL measurements) so a size cap never looks like no bloat.</para>
    /// <para>b-tree only: <c>pgstatindex</c> raises on GIN, BRIN and hash, which would fail the whole collection each cycle.</para>
    /// </summary>
    private const string V94Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_index_bloat (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    index_name text,
    index_bytes bigint,
    tree_level integer,
    internal_pages bigint,
    leaf_pages bigint,
    empty_pages bigint,
    deleted_pages bigint,
    avg_leaf_density double precision,
    leaf_fragmentation double precision,
    skipped_reason text,
    index_pages bigint,
    table_rows bigint,
    fillfactor integer,
    est_tuple_bytes bigint,
    est_leaf_pages bigint,
    est_bloat_pct double precision,
    est_reclaimable_bytes bigint,
    pgstattuple_available boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_index_bloat_time
    ON collect.pg_index_bloat(server_id, collection_time);";

    /// <summary>
    /// V81 — tempdb's growth ceiling on <c>tempdb_stats</c> (#2515). <c>dm_db_file_space_usage</c> describes files as currently allocated, so
    /// <c>total_reserved</c> ÷ (<c>total_reserved</c> + <c>unallocated</c>) is distance to the next autogrow, not real headroom.
    /// <para>A pre-sized on-prem tempdb hides this. On Azure (<c>max_size</c> of 65,536 MB against 62 MB allocated) a 57 MB temp table
    /// reads 95.7% against the allocation and 0.09% against the cap, so the <c>tempdb Space</c> alert at the 80% default would fire on every
    /// target (#2512).</para>
    /// <para>A column, not a derivation from <c>database_size_stats</c>: on Azure SQL Database that collector reads only the connected
    /// database's <c>sys.database_files</c>, so tempdb never appears.</para>
    /// <para>Nullable, no DEFAULT, no backfill (see V80). NULL reads as 0 in the adapter, meaning no ceiling measured, so history keeps
    /// its old percentage.</para>
    /// </summary>
    private const string V81Sql = @"
ALTER TABLE collect.tempdb_stats
    ADD COLUMN IF NOT EXISTS max_size_mb numeric(18,2);

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the V4 passthrough the analysis fact
   collector reads would keep serving the twelve columns it had forever — the V14 lesson, restated by V80.
   Appending is the one alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN
   produces. */
CREATE OR REPLACE VIEW collect.v_tempdb_stats AS SELECT * FROM collect.tempdb_stats;";

    /// <summary>
    /// V80 — the fan-out rollup on <c>collection_log</c> (#2472). A per-database collector writes one row whose
    /// <c>duration_ms</c> sums every database, so "eight at 10.1s each" and "one at 61.9s, seven at 2.7s" look
    /// alike. Three columns answer that without a per-item table: <c>slowest_item_ms * fanout_item_count /
    /// duration_ms</c> is the dominance ratio (1.0 is even), which the tail stats of #2460 cannot give.
    /// The on-prem enumeration and the Azure per-database connection loop feed the same accumulator.
    /// Nullable with no DEFAULT (catalog-only on a compressed hypertable), no backfill: old rows have no fan-out.
    /// </summary>
    private const string V80Sql = @"
ALTER TABLE collect.collection_log
    ADD COLUMN IF NOT EXISTS fanout_item_count integer,
    ADD COLUMN IF NOT EXISTS slowest_item text,
    ADD COLUMN IF NOT EXISTS slowest_item_ms integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough every read goes through
   would keep serving eleven columns forever — the V14 lesson, and the reason it exists. Appending is the
   one alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT * FROM collect.collection_log;";

    /// <summary>
    /// V79 — the database file-growth alert (#2349), for a file that grew large but has not filled its disk.
    /// Both gates are graded per server because <c>config_alert_settings</c> is one global row: the RISE gate
    /// (<c>file_growth_rise_mb</c> is megabytes per HOUR averaged over the lookback, #3631, and a level alone
    /// pages forever, #2157) and the LEVEL gate (file as a share of its volume). Ships OFF.
    /// </summary>
    private const string V79Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS file_growth_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS file_growth_rise_mb integer NOT NULL DEFAULT 10240,
    ADD COLUMN IF NOT EXISTS file_growth_volume_percent integer NOT NULL DEFAULT 60,
    ADD COLUMN IF NOT EXISTS file_growth_lookback_minutes integer NOT NULL DEFAULT 60;";

    /// <summary>
    /// V78 — the compose statement-timeout knob (#2357): the per-session <c>statement_timeout</c> on the
    /// viewer and mcp roles is the hard backstop for composed queries (default 15).
    /// Applied in the role provisioning DDL, which re-runs on every managed start, so existing installs
    /// pick it up on restart. Clamped on READ like the V59/V75 knobs, because a LIMIT bounds output
    /// while only the timeout bounds work.
    /// </summary>
    private const string V78Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS compose_statement_timeout_seconds integer NOT NULL DEFAULT 15;";

    /// <summary>
    /// V77 — the activity-driven plan/text fetch (#2312 Finding 2): the store itself is the watermark.
    /// <c>digest</c> goes nullable so a plan whose XML the engine cannot persist gets a map row with a NULL
    /// digest (a marker), else the missing-set probe re-selects it every cycle. Readers see a NULL digest as
    /// absent content. <c>query_store_text.query_hash</c> detects a Query Store reset that renumbers
    /// <c>query_id</c>, and is left unbackfilled so legacy rows adopt the live hash on first touch.
    /// The DELETEs drop the <c>planwm:</c>/<c>textwm:</c> state rows, which <c>collector_state</c> never prunes.
    /// </summary>
    private const string V77Sql = @"
ALTER TABLE collect.query_store_plan_map ALTER COLUMN digest DROP NOT NULL;

ALTER TABLE collect.query_store_text ADD COLUMN IF NOT EXISTS query_hash text;

DELETE FROM collector_state WHERE collector_name = 'query_store_plan_xml' AND state_key LIKE 'planwm:%';
DELETE FROM collector_state WHERE collector_name = 'query_store_text' AND state_key LIKE 'textwm:%';";

    /// <summary>
    /// V76 — the per-database Query Store health table (#2319). Body matches PgSchemaGenerator's emission
    /// plus the explicit collect. prefix, so fresh and upgraded stores agree byte for byte.
    ///
    /// <para>The two columns after <c>interval_length_minutes</c> are V137's (#3796), here for the V101 rule:
    /// <c>PgSchemaGeneratorTests</c> requires this rung to equal the generator's current output, so this text
    /// carries <c>query_capture_mode</c> and <c>wait_stats_capture_mode</c> for fresh stores and V137's ALTER
    /// carries them for existing ones.</para>
    /// </summary>
    private const string V76Sql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_health (
    config_id bigint NOT NULL,
    capture_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    actual_state text,
    desired_state text,
    readonly_reason integer,
    current_storage_size_mb bigint,
    max_storage_size_mb bigint,
    size_based_cleanup_mode text,
    stale_query_threshold_days bigint,
    max_plans_per_query bigint,
    interval_length_minutes bigint,
    query_capture_mode text,
    wait_stats_capture_mode text
);

CREATE INDEX IF NOT EXISTS idx_query_store_health_time ON collect.query_store_health(server_id, capture_time);

CREATE OR REPLACE VIEW v_query_store_health AS SELECT * FROM query_store_health;";

    /// <summary>
    /// V75 — the plan-content retention knob (#2316). The payload dimension's GC horizon follows the widest
    /// fact retention (90 days), which leaves the plan dimension unbounded on a young store. This knob ages
    /// out stored plan XML this many days after last sighting (readers render a missing plan) while facts
    /// keep full retention. Clamped on READ like the V59 knobs ([7,365], 0 = disabled).
    /// </summary>
    private const string V75Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS plan_content_retention_days integer NOT NULL DEFAULT 21;";

    /// <summary>
    /// V74 — where the query-text fetch lands statement text (#2150), keyed
    /// <c>(server_id, database_name, query_id)</c>.
    ///
    /// <para>A Top-N Sort carries every output column, so <c>query_sql_text</c> inside the runtime-stats
    /// <c>TOP ... ORDER BY last_execution_time</c> materialized text for the whole qualifying set.</para>
    ///
    /// <para>Keyed on <c>query_id</c> because the fact table already stores it. Text is INLINE, not a digest
    /// in the plan dimension, since Query Store already de-duplicates it and inline avoids the dimension GC
    /// liveness interlock. Not a hypertable (PRIMARY KEY, no time dimension), so it is pruned on
    /// <c>last_seen</c> like <c>query_store_plan_map</c>.</para>
    /// </summary>
    private const string V74Sql = @"CREATE TABLE IF NOT EXISTS collect.query_store_text (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    query_id bigint NOT NULL,
    query_sql_text text,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, database_name, query_id)
);
CREATE INDEX IF NOT EXISTS idx_query_store_text_last_seen
    ON collect.query_store_text(last_seen);";

    /// <summary>
    /// V72 — the Query Store plan map (#2210): <c>(server_id, database_name, plan_id) → digest</c>, so facts
    /// can reference plan XML now held in the shared <c>query_plan_dim</c>.
    ///
    /// <para><c>plan_hash</c> is nullable: rows without it re-verify once. <c>last_seen</c> is the liveness
    /// column the map prune and batch touch use, and the dimension GC collects from it rather than counting
    /// references.</para>
    ///
    /// <para>Numbered <c>max(dev) + 1</c> with NO gap: the runner skips any rung at or below the stamped
    /// version, so a gap another branch fills later is skipped silently on upgraded stores, while a collision
    /// shows loudly as a merge conflict.</para>
    /// </summary>
    private const string V72Sql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_plan_map (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    plan_id bigint NOT NULL,
    digest bytea NOT NULL,
    plan_hash text,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, database_name, plan_id)
);
CREATE INDEX IF NOT EXISTS idx_query_store_plan_map_last_seen
    ON collect.query_store_plan_map(last_seen);";

    /// <summary>
    /// V9 — the FinOps copy-parity fields: three inventory columns on <c>server_properties</c> (start time,
    /// host OS, AG replica role) and <c>monthly_cost_usd</c> on <c>servers</c> (user config, upserted from
    /// darling.json). Nullable and appended, so <c>ADD COLUMN IF NOT EXISTS</c> no-ops on a fresh store's
    /// generated V1 table and fresh and upgraded stores keep the same physical column order for binary COPY.
    /// Bare names resolve through the migrate session's <c>search_path = collect, config, public</c> (V8).
    /// </summary>
    private const string V9Sql = @"
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS sqlserver_start_time timestamp;
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS host_os_version text;
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS ag_replica_role text;
ALTER TABLE servers ADD COLUMN IF NOT EXISTS monthly_cost_usd numeric;";

    /// <summary>
    /// V15 — per-index DEFINITION metadata for UNUSED/DUPLICATE index analysis (FinOps Index Analysis,
    /// Stage 1), added to <c>index_object_stats</c>. Columns are nullable and appended, so a fresh store's
    /// generated V1 table no-ops the ADDs and column order matches for binary COPY. The trailing
    /// <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_index_object_stats</c>' pinned <c>SELECT *</c>
    /// (Postgres freezes it at CREATE, and append-only ADDs keep the refresh legal).
    /// </summary>
    private const string V15Sql = @"
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS key_columns text;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS included_columns text;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS filter_definition text;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_unique_constraint boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_foreign_key boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_foreign_key_reference boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_disabled boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS data_compression_desc text;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS optimize_for_sequential_key boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS fill_factor smallint;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_padded boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS allow_page_locks boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS allow_row_locks boolean;
ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_indexed_view boolean;

CREATE OR REPLACE VIEW v_index_object_stats AS SELECT * FROM index_object_stats;";

    /// <summary>
    /// V16 — the monitored server's UTC offset on <c>server_properties</c>, for the Server-time display mode
    /// (store is naive-UTC, Server-time = UTC + this offset). Nullable and appended, so a fresh store's
    /// generated V1 table no-ops the ADD. <c>server_properties</c> has no <c>v_*</c> view to refresh.
    /// </summary>
    private const string V16Sql = @"
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS utc_offset_minutes integer;";

    /// <summary>
    /// V17 — the store&lt;-&gt;service control plane (Phase A, Stage 1): the six operator-writable
    /// <c>config.*</c> tables the Viewer writes and the service reads on the <c>config_version</c> reload
    /// beacon, plus <c>config_command</c>, the imperative queue Stage 2 executes.
    ///
    /// <para><b>Every object is schema-qualified <c>config.&lt;name&gt;</c>.</b> The migrate session runs under
    /// <c>search_path = collect, config, public</c> (<see cref="PgSchemaGenerator.SearchPath"/>), so an
    /// unqualified CREATE lands in <c>collect</c> with the wrong ACL. The role provisioning
    /// (<c>DarlingManagedRoles</c>, <c>tools/provision-roles.sql</c>) grants on ALL TABLES IN SCHEMA config and
    /// sets <c>ALTER DEFAULT PRIVILEGES</c>, so new tables inherit grants. <c>config_command</c> uses
    /// <c>GENERATED ALWAYS AS IDENTITY</c> so INSERTs need no sequence USAGE.</para>
    ///
    /// <para>Statement-level triggers on the four desired-state tables bump
    /// <c>config_service.config_version</c> on any write, and a BEFORE-UPDATE trigger on <c>config_service</c>
    /// self-increments without recursing. Single-row tables are pinned to <c>id = 1</c>.
    /// <c>config_collector_schedules</c> is sparse (NULL = code default, NULL <c>server_id</c> = fleet-wide)
    /// with two partial-unique indexes, since a PRIMARY KEY cannot span a nullable column. Timestamps are
    /// naive-UTC (Npgsql rejects Kind=Utc against <c>timestamp</c>). Passwords are DPAPI blobs, never plaintext.</para>
    /// </summary>
    private const string V17Sql = @"
/* V17: store<->service control plane (Stage 1). EVERY object is schema-qualified config.* —
   the migrate session's search_path resolves bare names to collect (wrong schema/ACL). */

/* --- A. Config plane: the Viewer writes desired state, the service reads + honors it. --- */

/* 1. config_monitored_servers — the desired-state twin of the collect.servers observed registry.
      server_id is THIS ROW'S identity and this table owns it: the service reads it here rather than
      recomputing it, so a stored id keeps working when the fields below no longer produce it (#2218).
      It is minted from the storage identity host[:database][:RO] — the same value the collectors
      stamp, which is why it JOINs collected data and why no existing store needs migrating — but that
      is now the ALLOCATION rule, not a definition anything re-derives. is_enabled drives collection;
      the connection fields reconstruct a MonitoredServer for the service's connect path. */
CREATE TABLE IF NOT EXISTS config.config_monitored_servers (
    server_id integer NOT NULL PRIMARY KEY,
    name text NOT NULL,
    host text NOT NULL,
    database text,
    auth text NOT NULL DEFAULT 'integrated',
    username text,
    encrypted_password text,
    encrypt_mode text NOT NULL DEFAULT 'Mandatory',
    trust_server_certificate boolean NOT NULL DEFAULT FALSE,
    read_only_intent boolean NOT NULL DEFAULT FALSE,
    multi_subnet_failover boolean NOT NULL DEFAULT FALSE,
    excluded_databases text[] NOT NULL DEFAULT '{}'::text[],
    monthly_cost_usd numeric NOT NULL DEFAULT 0,
    capture_plans boolean,
    is_enabled boolean NOT NULL DEFAULT TRUE,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    modified_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

/* 2. config_alert_settings — single row (id=1), one column per AlertsConfig field + the analysis
      cadence knobs (analysis_enabled / interval / notifications_enabled / notify_severity). */
CREATE TABLE IF NOT EXISTS config.config_alert_settings (
    id smallint NOT NULL PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    enabled boolean NOT NULL DEFAULT TRUE,
    cpu_enabled boolean NOT NULL DEFAULT TRUE,
    cpu_threshold_percent integer NOT NULL DEFAULT 80,
    cpu_mode text NOT NULL DEFAULT 'total',
    blocking_enabled boolean NOT NULL DEFAULT TRUE,
    blocking_count_threshold integer NOT NULL DEFAULT 1,
    deadlock_enabled boolean NOT NULL DEFAULT TRUE,
    deadlock_count_threshold integer NOT NULL DEFAULT 1,
    poison_wait_enabled boolean NOT NULL DEFAULT TRUE,
    poison_wait_threshold_ms integer NOT NULL DEFAULT 500,
    long_running_query_enabled boolean NOT NULL DEFAULT TRUE,
    long_running_query_threshold_minutes integer NOT NULL DEFAULT 30,
    tempdb_space_enabled boolean NOT NULL DEFAULT TRUE,
    tempdb_space_threshold_percent integer NOT NULL DEFAULT 80,
    low_disk_enabled boolean NOT NULL DEFAULT TRUE,
    low_disk_threshold_percent integer NOT NULL DEFAULT 10,
    low_disk_threshold_gb integer NOT NULL DEFAULT 5,
    long_running_job_enabled boolean NOT NULL DEFAULT TRUE,
    long_running_job_multiplier integer NOT NULL DEFAULT 3,
    failed_job_enabled boolean NOT NULL DEFAULT TRUE,
    failed_job_lookback_minutes integer NOT NULL DEFAULT 60,
    cooldown_minutes integer NOT NULL DEFAULT 5,
    excluded_databases text[] NOT NULL DEFAULT '{}'::text[],
    analysis_enabled boolean NOT NULL DEFAULT TRUE,
    analysis_interval_minutes integer NOT NULL DEFAULT 30,
    analysis_notifications_enabled boolean NOT NULL DEFAULT TRUE,
    analysis_notify_severity double precision NOT NULL DEFAULT 1.5,
    modified_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

/* 3. config_notification — single row: SMTP + webhook delivery. Non-secret fields plus the SMTP
      DPAPI blob (smtp_encrypted_password); webhook URLs/proxies carry as darling.json holds them. */
CREATE TABLE IF NOT EXISTS config.config_notification (
    id smallint NOT NULL PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    smtp_host text NOT NULL DEFAULT '',
    smtp_port integer NOT NULL DEFAULT 587,
    smtp_use_ssl boolean NOT NULL DEFAULT TRUE,
    smtp_username text,
    smtp_encrypted_password text,
    smtp_from_address text NOT NULL DEFAULT '',
    smtp_recipients text NOT NULL DEFAULT '',
    email_cooldown_minutes integer NOT NULL DEFAULT 15,
    teams_url text NOT NULL DEFAULT '',
    teams_proxy text NOT NULL DEFAULT '',
    slack_url text NOT NULL DEFAULT '',
    slack_proxy text NOT NULL DEFAULT '',
    modified_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

/* 4. config_collector_schedules — SPARSE per-collector overrides layered on CollectorScheduleDefaults.
      Absent row / NULL column = code default; server_id NULL = fleet-wide. A PRIMARY KEY cannot span a
      nullable server_id, so two partial-unique indexes enforce one fleet-wide row + one per-server row
      per collector. */
CREATE TABLE IF NOT EXISTS config.config_collector_schedules (
    server_id integer,
    collector_name text NOT NULL,
    frequency_minutes integer CHECK (frequency_minutes >= 0),
    retention_days integer CHECK (retention_days >= 1),
    enabled boolean NOT NULL DEFAULT TRUE
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_config_collector_schedules_fleet
    ON config.config_collector_schedules (collector_name) WHERE server_id IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_config_collector_schedules_server
    ON config.config_collector_schedules (server_id, collector_name) WHERE server_id IS NOT NULL;

/* 5. config_service — single row: the service-wide flags + the config_version reload beacon. */
CREATE TABLE IF NOT EXISTS config.config_service (
    id smallint NOT NULL PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    paused boolean NOT NULL DEFAULT FALSE,
    capture_plans boolean NOT NULL DEFAULT TRUE,
    mcp_enabled boolean NOT NULL DEFAULT FALSE,
    mcp_port integer NOT NULL DEFAULT 5152,
    config_version bigint NOT NULL DEFAULT 0,
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    updated_by text
);

/* --- B. Command plane: the Viewer enqueues, the service (Stage 2) claims/executes/reports. --- */

/* 6. config_command — the imperative queue. GENERATED ALWAYS AS IDENTITY (a natural queue key that
      needs no sequence USAGE grant for admin INSERTs, unlike serial). */
CREATE TABLE IF NOT EXISTS config.config_command (
    command_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    requested_by text,
    command_type text NOT NULL,
    target_server_id integer,
    args_json jsonb,
    status text NOT NULL DEFAULT 'pending',
    claimed_at timestamp,
    completed_at timestamp,
    result_status text,
    result_json jsonb,
    service_instance text
);
CREATE INDEX IF NOT EXISTS idx_config_command_status ON config.config_command (status);

/* --- C. The config_version reload beacon (bump triggers). --- */

/* Statement-level bump on the four desired-state tables: any write increments the beacon so the
   Viewer can never forget to signal. Targets config_service by qualified name (SECURITY INVOKER —
   both writers, the owner during seed and admin via the Viewer, hold UPDATE on config_service). */
CREATE OR REPLACE FUNCTION config.config_bump_version() RETURNS trigger
LANGUAGE plpgsql AS $bump$
BEGIN
    UPDATE config.config_service
       SET config_version = config_version + 1,
           updated_at = (now() AT TIME ZONE 'UTC')
     WHERE id = 1;
    RETURN NULL;
END;
$bump$;

/* Direct writes to config_service (pause/capture/mcp) self-bump the beacon without recursion: the
   BEFORE-UPDATE trigger increments NEW.config_version only when the writer did not already change it
   (so the config_bump_version UPDATE above, which sets config_version explicitly, is not doubled). */
CREATE OR REPLACE FUNCTION config.config_service_bump() RETURNS trigger
LANGUAGE plpgsql AS $svc$
BEGIN
    IF NEW.config_version = OLD.config_version THEN
        NEW.config_version := OLD.config_version + 1;
    END IF;
    NEW.updated_at := (now() AT TIME ZONE 'UTC');
    RETURN NEW;
END;
$svc$;

DROP TRIGGER IF EXISTS trg_bump_monitored_servers ON config.config_monitored_servers;
CREATE TRIGGER trg_bump_monitored_servers
    AFTER INSERT OR UPDATE OR DELETE ON config.config_monitored_servers
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

DROP TRIGGER IF EXISTS trg_bump_alert_settings ON config.config_alert_settings;
CREATE TRIGGER trg_bump_alert_settings
    AFTER INSERT OR UPDATE OR DELETE ON config.config_alert_settings
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

DROP TRIGGER IF EXISTS trg_bump_notification ON config.config_notification;
CREATE TRIGGER trg_bump_notification
    AFTER INSERT OR UPDATE OR DELETE ON config.config_notification
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

DROP TRIGGER IF EXISTS trg_bump_collector_schedules ON config.config_collector_schedules;
CREATE TRIGGER trg_bump_collector_schedules
    AFTER INSERT OR UPDATE OR DELETE ON config.config_collector_schedules
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();

DROP TRIGGER IF EXISTS trg_service_self_bump ON config.config_service;
CREATE TRIGGER trg_service_self_bump
    BEFORE UPDATE ON config.config_service
    FOR EACH ROW EXECUTE FUNCTION config.config_service_bump();";

    /// <summary>
    /// V18 — the alert delivery mode (#1236 / #1141). The global default is on <c>config_alert_settings</c>
    /// (<c>delivery_mode</c>, <c>per_event_max</c> = the "+N more" cap), and <c>config_monitored_servers</c>
    /// holds a nullable per-server override resolved through <c>AlertDeliveryModeResolver</c>. The settings
    /// columns are NOT NULL with the shipped defaults so the seeded row comes up honoring Summary.
    /// Schema-qualified <c>config.*</c> like V17. Neither table has a <c>v_*</c> view.
    /// </summary>
    private const string V18Sql = @"
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS delivery_mode text NOT NULL DEFAULT 'Summary';
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS per_event_max integer NOT NULL DEFAULT 5;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS alert_delivery_mode_override text;";

    /// <summary>
    /// V19 — the per-server ANALYSIS-STATE marker. The Viewer makes no engine call, so without this persisted
    /// insufficient-data result (<c>DarlingAnalysisService.InsufficientDataMessage</c>, 24h data-span gate) a
    /// zero-finding read shows "All clear" on a young deployment. One row per server, upserted by the service
    /// after each pass.
    ///
    /// <para>In <c>collect</c>, not <c>config</c>: it is service-produced output the Viewer reads, and the
    /// managed roles inherit SELECT through <c>ALTER DEFAULT PRIVILEGES … IN SCHEMA collect</c>
    /// (<see cref="!:DarlingManagedRoles"/>). <c>message</c> is null when a real pass cleared the gate.
    /// No <c>v_*</c> view: no Lite SQL ports through it.</para>
    /// </summary>
    private const string V19Sql = @"
CREATE TABLE IF NOT EXISTS collect.analysis_state (
    server_id integer NOT NULL PRIMARY KEY,
    insufficient_data boolean NOT NULL DEFAULT FALSE,
    message text,
    analysis_time timestamp NOT NULL
);";

    /// <summary>
    /// V20 — alert-tuning knobs: the long-running-query read shape (<c>long_running_query_max_results</c> and
    /// the five noise-filter opt-outs the shared <c>AlertEngine</c> forwards to
    /// <c>GetLongRunningQueriesAsync</c>) and <c>notify_connection_changes</c> (the connect-edge gate in
    /// <see cref="!:DarlingSelfAlertEvaluator"/>). NOT NULL with Lite's App defaults (max 5, every filter on,
    /// notify on), so the seeded row keeps the default behavior. Schema-qualified <c>config.*</c> like V17/V18.
    /// </summary>
    private const string V20Sql = @"
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_max_results integer NOT NULL DEFAULT 5;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_exclude_sp_server_diagnostics boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_exclude_wait_for boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_exclude_backups boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_exclude_misc_waits boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS long_running_query_exclude_cdc boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS notify_connection_changes boolean NOT NULL DEFAULT TRUE;";

    /// <summary>
    /// V21 — the <c>default_trace_events</c> collector table (Default Trace read via
    /// <c>sys.fn_trace_gettable</c>), added for stores built before the collector existed. A fresh store
    /// already has it from V1's <see cref="PgSchemaGenerator.GenerateFullSchema"/>, so
    /// <c>CREATE TABLE IF NOT EXISTS</c> no-ops there. Column order and types match the generated V1 shape
    /// (NOT NULL prefix, no PRIMARY KEY) so the positional COPY aligns on both paths.
    ///
    /// <para>No <c>v_*</c> view: the <c>get_default_trace_events</c> MCP tool reads the base table. Hypertable
    /// conversion, compression and retention flow from <see cref="CollectorCatalog.All"/>.</para>
    /// </summary>
    private const string V21Sql = @"
CREATE TABLE IF NOT EXISTS collect.default_trace_events (
    default_trace_event_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    event_time timestamp,
    event_name text,
    event_class integer,
    spid integer,
    database_name text,
    database_id integer,
    login_name text,
    host_name text,
    application_name text,
    object_name text,
    filename text,
    integer_data bigint,
    integer_data_2 bigint,
    text_data text,
    session_login_name text,
    error_number integer,
    severity integer,
    state integer,
    event_sequence bigint,
    duration_us bigint,
    end_time timestamp
);

CREATE INDEX IF NOT EXISTS idx_default_trace_events_time ON collect.default_trace_events(server_id, collection_time);";

    /// <summary>
    /// V22 — the supporting index for the FinOps Index Analysis read: <c>DISTINCT ON (database_id, object_id,
    /// index_id) … WHERE server_id = $1 ORDER BY database_id, object_id, index_id, collection_time DESC</c>
    /// with no time bound. The V1 index <c>idx_index_object_stats_object</c> leads with database_NAME, so it
    /// cannot satisfy that ordering and Postgres sorts the whole server row set. This index matches the key
    /// and is additive, because the anomaly-detector self-joins in <c>PgAnomalyDetector</c> still key
    /// <c>database_name</c>.
    ///
    /// <para>On the TimescaleDB hypertable a plain <c>CREATE INDEX</c> applies to every chunk. It is
    /// non-unique and includes the partition column, so it is legal there. <c>IF NOT EXISTS</c> makes it
    /// idempotent for fresh stores, which run it after V1.</para>
    /// </summary>
    private const string V22Sql = @"
CREATE INDEX IF NOT EXISTS idx_index_object_stats_latest ON collect.index_object_stats (server_id, database_id, object_id, index_id, collection_time DESC);";

    /// <summary>
    /// V23 — converts <c>collect.collection_log</c> from a heap to a TimescaleDB hypertable with compression,
    /// so daily retention is O(1) <c>drop_chunks</c> (<see cref="!:DarlingRetention"/>) and the Overview's
    /// per-server <c>MAX(collection_time)</c> read touches only the newest chunk.
    ///
    /// <para><b>Engine-plain, guarded, NON-FATAL: a best-effort upgrade fast-path.</b> Migrations must run on
    /// plain PostgreSQL (<see cref="TimescaleSupport"/>), where <c>create_hypertable</c> does not exist. The
    /// body is a <c>DO</c> block gated on <c>pg_extension</c> (plpgsql parses lazily, so the missing function
    /// is never parsed) and wrapped in <c>EXCEPTION WHEN OTHERS</c> that only RAISEs a WARNING, because
    /// <c>MigrateAsync</c> is on the startup-critical path. It runs BEFORE the runtime <c>CREATE EXTENSION</c>
    /// (<see cref="TimescaleSupport.TryEnableAsync"/>), so on a fresh managed store it no-ops. The authoritative
    /// conversion is <see cref="TimescaleSupport.EnsureCollectionLogHypertableAsync"/> at runtime.
    /// <c>collection_log</c> is outside <see cref="CollectorCatalog.All"/>, so the catalog loops never reach it.</para>
    ///
    /// <para><c>migrate_data =&gt; true</c> moves existing rows (the long
    /// <see cref="MigrationCommandTimeoutSeconds"/> keeps a big backlog from being abandoned at 30s).
    /// <c>if_not_exists =&gt; true</c> makes a re-run a no-op. <c>collection_log</c> has no PRIMARY KEY or
    /// UNIQUE constraint (V2), so the unique-key-includes-partition-column rule cannot conflict. The naive
    /// <c>timestamp</c> makes <c>create_hypertable</c> emit the expected use-TIMESTAMPTZ WARNING.</para>
    ///
    /// <para>Compression segments by <c>server_id</c> with <see cref="TimescaleSupport.ChunkIntervalDays"/>
    /// interpolated so the two cannot drift. The compression policy is added at runtime by
    /// <see cref="TimescaleSupport.EnsureCollectionLogHypertableAsync"/>.</para>
    /// </summary>
    private static string V23Sql =>
        $@"
/* V23: best-effort UPGRADE fast-path that converts collect.collection_log to a TimescaleDB hypertable and enables
   compression, mirroring the collector hypertables; the runtime path (EnsureCollectionLogHypertableAsync) adds the
   phased compression policy. GUARDED on the extension (plain PostgreSQL skips it, keeping the table a
   heap with batched-DELETE retention) and wrapped in EXCEPTION WHEN OTHERS so it can NEVER abort the startup-critical
   migration. The AUTHORITATIVE conversion is TimescaleSupport.EnsureCollectionLogHypertableAsync at runtime (after
   CREATE EXTENSION), which is the proven-live path and self-heals a fresh store this guard skipped. collection_log is
   NOT in the collector catalog, so the runtime catalog loops never touch it. */
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        PERFORM create_hypertable('collect.collection_log', by_range('collection_time', INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'), if_not_exists => true, migrate_data => true);
        ALTER TABLE collect.collection_log SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id');
    END IF;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'V23: deferred collection_log hypertable conversion to the runtime path (%): %', SQLSTATE, SQLERRM;
END
$$;";

    /// <summary>
    /// V24 — the <c>job_history</c> collector table (SQL Agent job-run history from
    /// <c>msdb.dbo.sysjobhistory</c>, deduped on the instance_id high-water mark) for the Job History tab
    /// (#1433), added for stores built before the collector existed. Fresh stores get it from V1, so
    /// <c>CREATE TABLE IF NOT EXISTS</c> no-ops there. Columns match <see cref="PgSchemaGenerator.CreateTable"/>
    /// for <see cref="JobHistoryCollector"/>. No <c>v_*</c> view (a collector added after V14 cannot join the
    /// V14 refresh), so the viewer reads the base table. Hypertable, compression and retention flow from the catalog.
    /// </summary>
    private const string V24Sql = @"
CREATE TABLE IF NOT EXISTS collect.job_history (
    job_history_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    instance_id bigint,
    job_id text,
    job_name text,
    job_enabled boolean,
    category_name text,
    step_id integer,
    step_name text,
    run_status integer,
    run_status_desc text,
    run_datetime timestamp,
    run_duration_seconds bigint,
    retries_attempted integer,
    message text
);

CREATE INDEX IF NOT EXISTS idx_job_history_time ON collect.job_history(server_id, collection_time);";

    /// <summary>
    /// V25 — the <c>agent_status</c> collector table (SQL Agent service state from
    /// <c>sys.dm_server_services</c> plus next scheduled run), behind the Job History header and the
    /// "Agent Not Running" self-alert (#1433 Phase 2). Added like V21/V24: fresh stores get it from V1.
    /// Columns match <see cref="PgSchemaGenerator.CreateTable"/> for <see cref="AgentStatusCollector"/>.
    /// No <c>v_*</c> view (post-V14 collector).
    /// </summary>
    private const string V25Sql = @"
CREATE TABLE IF NOT EXISTS collect.agent_status (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    agent_running boolean,
    agent_status_desc text,
    agent_startup_desc text,
    next_scheduled_run timestamp
);

CREATE INDEX IF NOT EXISTS idx_agent_status_time ON collect.agent_status(server_id, collection_time);";

    /// <summary>
    /// V26 — the generic webhook channel (#1506): a delivery channel beside Teams/Slack that POSTs an
    /// operator-authored JSON body to any endpoint, an alternative to executing a script on alert with no
    /// process-execution surface. It is enabled by a non-empty <c>generic_url</c> like Teams/Slack, so the
    /// empty defaults leave the channel off.
    ///
    /// <para><b>Two columns are secrets.</b> <c>generic_url</c> is a bearer secret like
    /// <c>teams_url</c>/<c>slack_url</c>, and <c>generic_headers</c> holds the <c>Authorization</c> token. Both
    /// must be carved out of the viewer role's column grants in
    /// <c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>, and the build's live union-equals-the-table
    /// check fails if they are not.</para>
    /// </summary>
    private const string V26Sql = @"
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_url text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_headers text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_body_template text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_proxy text NOT NULL DEFAULT '';";
}
