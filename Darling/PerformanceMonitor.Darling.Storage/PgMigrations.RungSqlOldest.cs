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
    /// <summary>V2: the servers registry and <c>collection_log</c>. <c>duckdb_duration_ms</c> records the Postgres storage phase.</summary>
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

    /// <summary>V3: the alerting stores, mirroring Lite's (#1091, #1145). The alert-log index serves cooldown seeds.</summary>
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
    /// V4: <c>analysis_findings</c>, <c>analysis_muted</c> and the <c>v_*</c> views. Findings has no primary key
    /// (hypertable rule, bulk COPY). <c>muted_date</c> has no DEFAULT CURRENT_TIMESTAMP: that stamps the server's
    /// local clock.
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

    /// <summary>V46: <c>plan_correction</c> (#1952). No view.</summary>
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

    /// <summary>V29: <c>long_query_completions</c> (#1496), fed by an opt-in XE session. No view.</summary>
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
    /// V30: <c>web_enabled</c> and <c>web_port</c> on <c>config_service</c> (#1562). <c>config.</c>-qualified, or the
    /// migrate <c>search_path</c> resolves the bare name to <c>collect</c>.
    /// </summary>
    private const string V30Sql = @"
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS web_enabled boolean NOT NULL DEFAULT FALSE;
ALTER TABLE config.config_service ADD COLUMN IF NOT EXISTS web_port integer NOT NULL DEFAULT 5153;";

    /// <summary>
    /// V31: the web dashboard's custom views (#1563). <c>config.</c>-qualified because <c>search_path</c> puts
    /// <c>collect</c> first. <c>version</c> is optimistic concurrency. No <c>config_bump_version</c> trigger: a bump
    /// per save would reload the service. The viewer's write grant is an explicit single-table grant (provisioning and
    /// <c>provision-roles.sql</c>).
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
    /// V32: the fleet tags, <c>server_tags</c> (a tree) and <c>server_tag_map</c> (many-to-many). A side table because
    /// a column on <c>config_monitored_servers</c> would need a <c>ViewerRestrictedConfigTables</c> ACL edit, widen
    /// <c>mcp</c>'s writes and reload the service per tag write. Depth and cycles are enforced by
    /// <c>ServerTagRules</c>. The unique index uses <c>COALESCE(parent_id, 0)</c> because NULLs are distinct in
    /// Postgres. If tags ever hold customer identifiers, revoke from <c>mcp</c> in provisioning, after its blanket
    /// grant.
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

    /// <summary>V33: the connection-alert opt-ins (#1659), both off by default.</summary>
    private const string V33Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS notify_connection_down_at_startup boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS connection_refire_minutes integer NOT NULL DEFAULT 0;";

    /// <summary>V34: the Availability Group collector tables (#991). No views.</summary>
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
    /// V35: the AG alert knobs (#991). Lag ships on, redo queue off because a healthy queue size depends on the
    /// workload.
    /// </summary>
    private const string V35Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS notify_ag_health boolean NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS ag_lag_alert_seconds integer NOT NULL DEFAULT 300,
    ADD COLUMN IF NOT EXISTS ag_redo_queue_alert_kb bigint NOT NULL DEFAULT 0;";

    /// <summary>
    /// V36: AG latency columns (#991), a separate rung because V34's CREATE no-ops on a migrated store. Append order
    /// matches <see cref="PgSchemaGenerator.CreateTable"/>.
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
    /// V37: <c>is_local</c> lets the alert count one failover once, not once per monitored node (#1696). NULL is
    /// unknown, and a snapshot with no known-local row is kept whole. Also the AG disconnect re-fire knob (#1659).
    /// </summary>
    private const string V37Sql = @"
ALTER TABLE collect.ag_replica_states
    ADD COLUMN IF NOT EXISTS is_local boolean;

ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS ag_disconnect_refire_minutes integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V39: partial indexes for the dimension GC's bound (#1795). Each predicate must match the GC's
    /// <c>min(collection_time)</c> probe exactly for an index-edge read.
    /// </summary>
    private const string V39Sql = @"
CREATE INDEX IF NOT EXISTS ix_query_stats_digest_floor
    ON query_stats (collection_time)
    WHERE query_text_digest IS NOT NULL OR query_plan_digest IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_procedure_stats_digest_floor
    ON procedure_stats (collection_time)
    WHERE query_plan_digest IS NOT NULL;";

    /// <summary>
    /// V40: <c>blocking_wait_seconds_threshold</c> (#1839): a count cannot tell an hour of blocking from a second. 0
    /// is off.
    /// </summary>
    private const string V40Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_wait_seconds_threshold integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V41: the Query Store interval identity on <c>query_store_stats</c> (#1841). Not backfilled: readers fall back
    /// to <c>first_execution_time</c> (#1845). The view is re-created because <c>SELECT *</c> is frozen.
    /// </summary>
    private const string V41Sql = @"
ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS runtime_stats_interval_id bigint;
ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS interval_start_time_utc timestamp;
CREATE OR REPLACE VIEW v_query_store_stats AS SELECT * FROM query_store_stats;";

    /// <summary>
    /// V42: PagerDuty channel (#1943). <c>pagerduty_routing_key</c> is a secret, REVOKEd from the viewer role
    /// (<c>ViewerRestrictedConfigTables</c> and <c>provision-roles.sql</c>).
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
    /// V44: per-server collector state the rows cannot carry (#1962): <c>default_trace_events</c> needs the trace file
    /// read even on cycles with zero rows. Lite's twin is <c>Schema.CreateCollectorStateTable</c>.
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
    /// V47: <c>pvs_stats</c> (#1951) for existing stores, column order matching the generator's. The view statement
    /// stays UNQUALIFIED: the <c>DarlingObservabilityTests</c> drift guard only sees the bare
    /// <c>CREATE OR REPLACE VIEW v_x</c> form, which keeps it in <c>PgSchemaGenerator.AllPassthroughViews</c>.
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

    /// <summary>V48: the PVS-pressure alert knobs (#1984). Trigger and GB floor are ANDed. On by default (#754).</summary>
    private const string V48Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_enabled boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_threshold_percent integer NOT NULL DEFAULT 40;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pvs_floor_gb integer NOT NULL DEFAULT 1;";

    /// <summary>
    /// V49: the database-state alert. <c>config.database_state_expected</c> is seeded from the first non-critical
    /// observation (a critical first one stays pending and alerts). The <c>(ignore)</c> sentinel opts a database out.
    /// Viewer SELECT is granted in <c>provision-roles.sql</c> and <c>DarlingManagedRoles</c>.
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

    /// <summary>V50: a nullable <c>#RRGGBB</c> color per server tag (#2008), validated by <c>ServerTagRules</c>.</summary>
    private const string V50Sql = @"
ALTER TABLE config.server_tags
    ADD COLUMN IF NOT EXISTS colour text;";

    /// <summary>
    /// V51: <c>host_object_name</c> on <c>query_stats</c> (#2012), so hash-grouped readers can split
    /// <c>INSERT...EXEC</c> callers. <c>v_query_stats</c> resolves payloads (#1767) and the column lands mid-list, so
    /// it is DROPped and rebuilt from the generator.
    /// </summary>
    private const string V51Sql = @"
ALTER TABLE query_stats
    ADD COLUMN IF NOT EXISTS host_object_name text;
DROP VIEW IF EXISTS v_query_stats;";

    /// <summary>V52: the persisted finding drill-down, capped JSON (#2060). No backfill.</summary>
    private const string V52Sql = @"
ALTER TABLE analysis_findings
    ADD COLUMN IF NOT EXISTS drill_down_json text;";

    /// <summary>
    /// V53: the store self-metrics table (#2068). Kept out of <c>CollectorCatalog.All</c> so hypertable conversion and
    /// purge never run on the table that measures them. The sweep does its own retention.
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
    /// V54: gzip plan content in <c>query_plan_gz</c> (#2069), because PostgreSQL has no zstd TOAST. Readers take gz,
    /// else text. V38's generated body pre-adds the column for stores upgrading from below it.
    /// </summary>
    private const string V54Sql = @"
ALTER TABLE query_plan_dim
    ADD COLUMN IF NOT EXISTS query_plan_gz bytea;
ALTER TABLE query_plan_dim
    ALTER COLUMN query_plan_xml DROP NOT NULL;";

    /// <summary>V55: alert thresholds moved from constants to store knobs (#2107, #1136). Defaults are the constants.</summary>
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

    /// <summary>V56: background-job telemetry on the self-metrics series (#2136), NULL on non-job rows.</summary>
    private const string V56Sql = @"
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS last_run_duration_ms bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS schedule_interval_ms bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS total_runs bigint;
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS total_failures bigint;";

    /// <summary>V57: the Store Job Over Cadence warning percent (#2136). Critical is fixed at 100.</summary>
    private const string V57Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS store_job_cadence_warn_percent integer NOT NULL DEFAULT 25;";

    /// <summary>V58: the Query Store backfill off switch (#2167, #2058), read live on store reload.</summary>
    private const string V58Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_store_backfill_enabled boolean NOT NULL DEFAULT TRUE;";

    /// <summary>
    /// V59: the collector memory knobs (#2164, #2170). Peak memory is about <c>max_concurrent_sweeps</c> times
    /// <c>query_store_text_budget_mb</c>. Clamped on read, not by CHECK.
    /// </summary>
    private const string V59Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_store_text_budget_mb integer NOT NULL DEFAULT 64;
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS max_concurrent_sweeps integer NOT NULL DEFAULT 4;";

    /// <summary>
    /// V60: database-state alert edge memory (#2166), so a restart does not re-fire. Not
    /// <c>config_edge_trigger_watermarks</c>, whose <c>metric_name</c> feeds history and mute matching.
    /// </summary>
    private const string V60Sql = @"
ALTER TABLE config.database_state_expected
    ADD COLUMN IF NOT EXISTS last_alerted_state text;
ALTER TABLE config.database_state_expected
    ADD COLUMN IF NOT EXISTS last_alerted_at timestamp;";

    /// <summary>
    /// V61: monotonic per-fingerprint occurrence counters (#2216, keyed by the #1140 dedup fingerprint). Not columns
    /// on <c>config_edge_trigger_watermarks</c>: Lite's partial <c>INSERT OR REPLACE</c> would reset them on every
    /// alert. Readers ignore rows older than the read window (<c>last_observed_at</c>), since a dead host strands a
    /// row.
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
    /// V62: the plan-XML codec knob (#2171). <c>none</c> stores plain text, because PostgreSQL cannot inflate gzip.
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
    /// V63: <c>pg_wait_stats</c>, cumulative Aurora wait counters. Column order follows the generator for the binary
    /// COPY. <c>wait_time_us</c> is MICROSECONDS (the AWS docs disagree, and read as ms the totals are impossible).
    /// Both id and name are stored: the id is stable, event name casing differs between Aurora majors.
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
    /// V64: <c>pg_statement_stats</c> from <c>aurora_stat_statements()</c>. No query text column: a dim-feeding table
    /// added this late makes the generated V38 ALTER a table an upgraded store has not created, which fails the
    /// migration.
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
    /// V65: <c>pg_wraparound_stats</c>, XID and MultiXact freeze headroom per database, each fatal alone. Percentages
    /// are stored because their denominators are per-server settings.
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
    /// V66: <c>pg_xmin_horizon</c>. <c>is_winner</c> is stamped at collection, so a filtered read cannot crown the
    /// wrong holder. Zero rows is healthy, and <c>standby_feedback</c> is absent on Aurora.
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
    /// V67: <c>pg_replication_slot_stats</c>. <c>safe_wal_size</c> is NULL when <c>max_slot_wal_keep_size</c> is -1,
    /// so <c>retained_wal_bytes</c> is computed. Older majors store NULL or false for columns they lack.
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
    conflicting boolean,
    spill_txns bigint,
    spill_count bigint,
    spill_bytes bigint,
    stream_txns bigint,
    stream_count bigint,
    stream_bytes bigint,
    total_txns bigint,
    total_bytes bigint,
    stats_reset timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_replication_slot_stats_time
    ON collect.pg_replication_slot_stats(server_id, collection_time);";

    /// <summary>
    /// V68: <c>collect.pg_autovacuum_stats</c>. Thresholds honor per-table <c>reloptions</c>. The insert-vacuum
    /// columns are PostgreSQL 13+ and <c>-1</c> before.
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
    /// V69: <c>collect.pg_io_stats</c> (PostgreSQL 16+). Counters are NULLABLE because NULL means "does not apply".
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
    /// V70: <c>engine</c> and <c>port</c> on monitored servers, or a PostgreSQL target round-trips as
    /// <c>sqlserver</c>. <c>port</c> 0 means the driver default.
    /// </summary>
    private const string V70Sql = @"
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS engine text NOT NULL DEFAULT 'sqlserver';

ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS port integer NOT NULL DEFAULT 0;";

    /// <summary>
    /// V71: <c>collect.pg_blocking_edges</c>, one row per (blocked, blocking) pair. PostgreSQL records nothing unless
    /// sampled, so a gap means "not sampled".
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
    /// V73: <c>collect.pg_statement_text</c> (#2219). <c>queryid</c> changes across a major upgrade, and old ids' text
    /// cannot be fetched again. Inline text, since a dimension row can be swept from under live facts
    /// (<see cref="QueryStorePlanMap"/>).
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
    /// V82: the target engine on <c>collect.servers</c> (#2530). The vocabulary is <c>MonitoredEngineKind</c>, not a
    /// CHECK, so a newer service can still insert. No DEFAULT: it would mislabel PostgreSQL targets until they
    /// reconnect.
    /// </summary>
    private const string V82Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS engine_kind text;";

    /// <summary>
    /// V83: <c>collect.pg_database_stats</c> (#2539), per database because <c>stats_reset</c> is. <c>numbackends</c>
    /// is V133's (#3691), repeated here for fresh stores (V101 rule).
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
    /// V84: <c>pg_index_usage_stats</c> (#2541). Droppability facts are stored because MCP cannot query the server.
    /// <c>last_scan</c> is NULL before PostgreSQL 16 or if never scanned.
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
    /// V85: <c>collect.pg_table_bloat_stats</c> (#2542). <c>estimate_unavailable</c> marks a login without SELECT:
    /// <c>pg_stats</c> is then empty and the estimator returns a wrong percentage without failing. Stale width
    /// statistics skew it too.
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
    /// V86: <c>collect.pg_session_states</c> (#2540). <c>horizon_age</c> is -1, not 0, for a session that pins
    /// nothing. No query text, which carries literal values. <c>query_id</c> joins to <c>pg_statement_stats</c>.
    /// <c>state_is_redacted</c> marks backends hidden without <c>pg_monitor</c>. It is derived from the privilege,
    /// because background workers report NULL state too.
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
    /// V87: <c>pg_plan_capture_readiness</c> (#2564), one row per facet since each has its own remedy. <c>observed</c>
    /// is the server's answer verbatim because GUC units differ.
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
    /// V88: <c>collect.pg_write_stats</c> (#2544). The columns are the union across PostgreSQL majors, so all are
    /// NULLABLE. The three <c>stats_reset</c> stamps reset independently. <c>wal_bytes</c> can exceed 2^63.
    /// <c>postmaster_start_time</c> is V139's (#3955), repeated here for fresh stores (V101 rule).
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
    /// V89: <c>collect.pg_extension_availability</c> (#2545). <c>installed_version</c> covers the connected database
    /// only. Versions are free-form TEXT, compared for equality only.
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
    /// V90: <c>collect.pg_lock_stats</c> (#2544). A relation in another database has a NULL name (<c>pg_class</c> is
    /// per database). <c>relation_oid</c> is <c>bigint</c> because OIDs are unsigned. <c>oldest_wait_ms</c> is NULL
    /// when granted.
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
    /// V91: <c>collect.pg_column_stats</c> (#2543). No <c>most_common_vals</c> or <c>histogram_bounds</c>: they hold
    /// raw values (#2538). Negative <c>n_distinct</c> is a ratio. Zero rows can mean no column privilege, not no
    /// problems.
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
    /// V92: <c>collect.pg_replication_stats</c> (#2544). With replay paused, sent, write and flush lag read zero while
    /// <c>state</c> still says <c>streaming</c>, so alert on byte distance, measured from <c>pg_current_wal_lsn()</c>.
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
    /// V93: <c>collect.pg_buffer_usage</c> (#2544, #2545). Buffers of other databases keep a NULL <c>relation_name</c>
    /// (filenodes can collide). The join is on <c>pg_relation_filenode(oid)</c>: <c>oid</c> fails after
    /// <c>VACUUM FULL</c> and mapped catalogs have <c>relfilenode = 0</c>.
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
    /// V107: the force-plan bot's append-only journal and per-server opt-in (#2138). Reviews are new rows, never
    /// UPDATEs. Retention is a batched DELETE because the identity PK keeps <c>TimescaleSupport</c> off it.
    /// <c>reasons</c> is comma-joined text so a Lite twin can share the shape. <c>plan_force_bot_enabled</c> is
    /// write-gate 2 behind the global <c>forcePlanBot.enabled</c> and <c>dryRun</c> (#2254).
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
    /// V108: the <c>open:</c> and <c>drain:</c> split of <c>sql_duration_ms</c> on <c>collection_log</c> (#2851).
    /// Readers derive the residual. <c>watermark_ms</c> runs before that stopwatch starts. NULL means not recorded. No
    /// Lite twin.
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
    /// V109: what an abandoned collection cycle was doing (#2864, #2673). <c>sql_drain_ms - drain_last_read_ms</c> is
    /// the time with nothing arriving. NULL <c>drain_last_read_ms</c> means no row arrived, 0 means the first came at
    /// once. Elsewhere NULL means not recorded. <c>drain_bytes_read</c> counts UTF-16 string and binary bytes, not
    /// wire size. Read <c>sweep_peer_max_ms</c> against its own baseline. No Lite twin, no backfill (V80).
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
    /// V111: the store's own server log as a self-monitoring source (#3021). Not a collector, so catalog-driven
    /// hypertable conversion and retention skip it (<see cref="StoreLogSweep.RetentionDays"/>). One row per class per
    /// capture. The read marker is in <c>config</c> so retention does not age it out. It is keyed by file (weekday
    /// rotation), and <c>last_size</c> catches truncation (<see cref="StoreLogSlab.ResolveResume"/>). Timestamps are
    /// the sweep's naive UTC, because the log's <c>%m</c> follows <c>log_timezone</c> (#3915, #3944). No Lite twin.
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
    /// V110: the per-database plan and text fetch split, summed over the fan-out onto the run's row (#2860).
    /// <c>collection_log</c> is one row per run, so V80's <c>slowest_item</c> columns name the database. Ids attempted
    /// and probe ids show a growing carryover backlog, which has no eviction (#2902). Not extended to the Azure
    /// per-database split (#2855). NULL means no fetch ran, or one under 1 ms. No Lite twin.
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
    /// V112: <c>collect.collector_stall_probes</c>, what the monitored instance waited on during a collector stall
    /// (#2880). Its own table: a probe folded into <c>collection_log</c> would be awaited by the stalled run. Join on
    /// <c>(server_id, collector_name, probe_time)</c>. <c>outcome</c> has no CHECK, so reads bucket by explicit list.
    /// A positive <c>scheduler_count</c> makes an empty wait list an all-clear. No Lite twin.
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
    /// V113: the per-server remediation credential and the journal's <c>actor</c> (#2138). Monitoring stays read-only.
    /// NULL credential means no write surface. It is always SQL auth. <c>actor</c> keeps the bot from unforcing an
    /// operator's force. Its DEFAULT <c>'bot'</c> backfills old rows, then is dropped so an INSERT that omits it
    /// fails.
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
    /// V105: <c>collect.collector_cost</c>, the per-collector cost on monitored servers (#2674). Not a collector, so
    /// hand-written DDL with its own retention DELETE.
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
    /// V104: the <c>pg_deadlocks</c> lookup index (#2661), its own rung because the generator check allows one index
    /// per collector rung. Not UNIQUE: two servers can produce identical graph text. Reads dedupe (#3008, #3009).
    /// </summary>
    private const string V104Sql = @"
CREATE INDEX IF NOT EXISTS idx_pg_deadlocks_identity
    ON collect.pg_deadlocks(server_id, deadlock_hash);";

    /// <summary>
    /// V103: <c>collect.pg_deadlocks</c> (#2661). <c>deadlock_hash</c> is over the graph text and dedupes the
    /// overlapping <c>pg_read_file</c> tail (RDS repeats: #3008, #3009). <c>graph_text</c> is stored whole because the
    /// format varies with the lock type. Value columns are nullable to match the generated schema.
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
    /// V106: <c>collect.pg_cpu_utilization</c> (#2719), from the RDS and Performance Insights API only. Identical to
    /// the generator's output, including V115's capacity columns (#3281).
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
    /// V102: <c>collect.pg_server_config</c> (#2658). Nothing is filtered at collection. <c>pg_settings</c> is per
    /// backend, so <c>source</c> separates server settings from the collector's session. CI worker counts derive from
    /// the catalog count, so adding a collector is also a workflow edit.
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
    /// V101: PostgreSQL 18's measured <c>pg_stat_io</c> byte totals (#2655). 18 removed <c>op_bytes</c>, and count
    /// times block size undercounts vectored reads. <c>numeric(28,0)</c> must match the collector's
    /// <c>Decimal(28, 0)</c>. NULL means "does not apply". Added in two places: the CREATE for fresh stores and this
    /// ALTER, since <c>IF NOT EXISTS</c> never re-runs.
    /// </summary>
    private const string V101Sql = @"
ALTER TABLE collect.pg_io_stats
    ADD COLUMN IF NOT EXISTS read_bytes numeric(28,0),
    ADD COLUMN IF NOT EXISTS write_bytes numeric(28,0),
    ADD COLUMN IF NOT EXISTS extend_bytes numeric(28,0);";

    /// <summary>
    /// V100: the PostgreSQL major on <c>collect.servers</c> (#2653), so reads can tell a column this version lacks
    /// from a missed measurement (#2511, #2623). Separate from <c>sql_major_version</c> because 17 is a major in both
    /// engines.
    /// </summary>
    private const string V100Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS postgres_major_version integer;";

    /// <summary>
    /// V99: <c>collect.pg_plan_capture</c> (#2566, #2538), <c>auto_explain</c> plans from the log. Its own table
    /// because <c>query_plan_dim</c> holds XML. No query text or literals: <c>auto_explain</c> prints them, so every
    /// string is redacted (#2565). Self-hosted only: needs <c>pg_read_file</c>, while Aurora and RDS need the RDS API.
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
    /// V98: <c>collect.pg_predicate_stats</c> (#2603). <c>sample_rate</c> is per row because the default is
    /// <c>1/max_connections</c>. Per database: its OIDs mean nothing in another one.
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
    /// V97: <c>collect.pg_kernel_stats</c> from <c>pg_stat_kcache</c> (#2603). <c>exec_read_bytes = 0</c> can still
    /// mean reads: <c>getrusage</c> misses OS cache hits. Top-level statements only, or nested ones count twice.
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
    /// V96: <c>collect.pg_wait_sampling</c> (#2603). <c>sample_count</c> is a tally, so <c>profile_period_ms</c>
    /// travels beside it. It is cumulative, so a decrease is a reset. Idle <c>Activity</c> waits are not stored.
    /// <c>sampled_ms</c> is V133's (#3691), repeated here for fresh stores.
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
    /// V95: <c>database_name</c> on the three per-database PostgreSQL tables (#2599), or rows collide across
    /// databases. V89, V91 and V94's CREATE carry it too, and this ALTER covers stores that already ran them (#2119).
    /// </summary>
    private const string V95Sql = @"
ALTER TABLE collect.pg_column_stats
    ADD COLUMN IF NOT EXISTS database_name text;

ALTER TABLE collect.pg_index_bloat
    ADD COLUMN IF NOT EXISTS database_name text;

ALTER TABLE collect.pg_extension_availability
    ADD COLUMN IF NOT EXISTS database_name text;";

    /// <summary>
    /// V94: <c>collect.pg_index_bloat</c> via <c>pgstatindex</c> (#2561), not the ioguix estimate: <c>pg_stats</c> is
    /// empty for a <c>pg_monitor</c>-only login (#2542). <c>avg_leaf_density</c> stays raw: healthy indexes sit near
    /// 90, so <c>100 - density</c> invents bloat. b-tree only, since <c>pgstatindex</c> raises on GIN, BRIN and hash.
    /// Also carries V114's columns (#3234) to match the generator.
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
    /// V81: tempdb's growth ceiling on <c>tempdb_stats</c> (#2515). Without it, a small allocation on Azure reads
    /// nearly full against a far higher <c>max_size</c> (#2512). Stored because <c>database_size_stats</c> never sees
    /// tempdb on Azure SQL Database. NULL reads as 0, so history keeps its old percentage.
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
    /// V80: the fan-out columns on <c>collection_log</c> (#2472), so one slow database shows beside many even ones.
    /// Nullable, no DEFAULT (catalog-only on a compressed hypertable), no backfill: old rows have no fan-out.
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
    /// V79: the file-growth alert (#2349). <c>file_growth_rise_mb</c> is MB per hour averaged over the lookback
    /// (#3631). A level alone would page forever (#2157). Ships off.
    /// </summary>
    private const string V79Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS file_growth_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS file_growth_rise_mb integer NOT NULL DEFAULT 10240,
    ADD COLUMN IF NOT EXISTS file_growth_volume_percent integer NOT NULL DEFAULT 60,
    ADD COLUMN IF NOT EXISTS file_growth_lookback_minutes integer NOT NULL DEFAULT 60;";

    /// <summary>
    /// V78: the compose <c>statement_timeout</c> knob (#2357), applied by role provisioning on each managed start and
    /// clamped on read. A LIMIT bounds output, only the timeout bounds work.
    /// </summary>
    private const string V78Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS compose_statement_timeout_seconds integer NOT NULL DEFAULT 15;";

    /// <summary>
    /// V77: the plan and text fetch keyed on the store itself (#2312). <c>digest</c> goes nullable so a plan with no
    /// XML gets a NULL marker row and is not re-selected every cycle. <c>query_hash</c> detects a Query Store reset.
    /// The DELETEs drop old <c>planwm:</c>/<c>textwm:</c> rows, which nothing prunes.
    /// </summary>
    private const string V77Sql = @"
ALTER TABLE collect.query_store_plan_map ALTER COLUMN digest DROP NOT NULL;

ALTER TABLE collect.query_store_text ADD COLUMN IF NOT EXISTS query_hash text;

DELETE FROM collector_state WHERE collector_name = 'query_store_plan_xml' AND state_key LIKE 'planwm:%';
DELETE FROM collector_state WHERE collector_name = 'query_store_text' AND state_key LIKE 'textwm:%';";

    /// <summary>
    /// V76: the per-database Query Store health table (#2319), matching the generator's output. The capture-mode
    /// columns are V137's (#3796), repeated here for fresh stores.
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
    /// V75: the plan-content retention knob (#2316). The GC horizon follows the widest fact retention, so this ages
    /// plan XML out sooner. Clamped on read to [7,365], 0 disables.
    /// </summary>
    private const string V75Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS plan_content_retention_days integer NOT NULL DEFAULT 21;";

    /// <summary>
    /// V74: <c>collect.query_store_text</c> (#2150). Keeping <c>query_sql_text</c> out of the runtime-stats TOP stops
    /// a Top-N Sort materializing text for every qualifying row. Inline, not in the plan dimension, so no GC
    /// interlock. Pruned on <c>last_seen</c>.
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
    /// V72: the Query Store plan map (#2210), <c>plan_id</c> to a digest in <c>query_plan_dim</c>. <c>last_seen</c>
    /// drives the map prune and the dimension GC. Rung numbers are <c>max(dev) + 1</c> with no gap: the runner skips
    /// any rung at or below the stamped version, so a gap filled later is silently skipped on upgraded stores.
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
    /// V9: the FinOps copy-parity columns. Nullable and appended, so fresh and upgraded stores share a column order
    /// for the binary COPY. Bare names resolve through <c>search_path</c> (V8).
    /// </summary>
    private const string V9Sql = @"
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS sqlserver_start_time timestamp;
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS host_os_version text;
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS ag_replica_role text;
ALTER TABLE servers ADD COLUMN IF NOT EXISTS monthly_cost_usd numeric;";

    /// <summary>
    /// V15: index definition columns on <c>index_object_stats</c>. The view is re-created because Postgres freezes
    /// <c>SELECT *</c> at CREATE.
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

    /// <summary>V16: the server's UTC offset (the store is naive UTC), for Server-time display.</summary>
    private const string V16Sql = @"
ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS utc_offset_minutes integer;";

    /// <summary>
    /// V17: the store-to-service control plane: the operator-writable <c>config.*</c> tables and
    /// <c>config_command</c>. Every object is <c>config.</c>-qualified: the migrate <c>search_path</c> puts
    /// <c>collect</c> first, with the wrong ACL. Statement triggers bump <c>config_version</c>, the service's reload
    /// beacon. Passwords are DPAPI blobs.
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

    /// <summary>V18: the alert delivery mode (#1236, #1141), a global default and a nullable per-server override.</summary>
    private const string V18Sql = @"
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS delivery_mode text NOT NULL DEFAULT 'Summary';
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS per_event_max integer NOT NULL DEFAULT 5;
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS alert_delivery_mode_override text;";

    /// <summary>
    /// V19: the per-server analysis-state marker. Without it, a young deployment's empty findings read "All clear".
    /// In <c>collect</c> so the roles get SELECT by default privileges. No view.
    /// </summary>
    private const string V19Sql = @"
CREATE TABLE IF NOT EXISTS collect.analysis_state (
    server_id integer NOT NULL PRIMARY KEY,
    insufficient_data boolean NOT NULL DEFAULT FALSE,
    message text,
    analysis_time timestamp NOT NULL
);";

    /// <summary>
    /// V20: long-running-query knobs and <c>notify_connection_changes</c>, with Lite's defaults.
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
    /// V21: <c>default_trace_events</c> for stores built before the collector. Column order matches the generated V1
    /// shape so the positional COPY aligns on both paths. The MCP tool reads the base table (no view).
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
    /// V22: the index for the FinOps Index Analysis read (<c>DISTINCT ON</c> by database, object, index, newest
    /// first). The V1 index leads with <c>database_name</c>, so it cannot satisfy that order. V1's stays for
    /// <c>PgAnomalyDetector</c>.
    /// </summary>
    private const string V22Sql = @"
CREATE INDEX IF NOT EXISTS idx_index_object_stats_latest ON collect.index_object_stats (server_id, database_id, object_id, index_id, collection_time DESC);";

    /// <summary>
    /// V23: converts <c>collect.collection_log</c> to a compressed TimescaleDB hypertable, so retention is
    /// <c>drop_chunks</c>. Guarded on the extension and non-fatal (<c>EXCEPTION WHEN OTHERS</c>): <c>MigrateAsync</c>
    /// is startup-critical and plain PostgreSQL has no <c>create_hypertable</c>. On a fresh store it runs before
    /// <c>CREATE EXTENSION</c> and no-ops. <see cref="TimescaleSupport.EnsureCollectionLogHypertableAsync"/> is
    /// authoritative and adds the compression policy.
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
    /// V24: <c>job_history</c> (#1433) for stores built before the collector. No view (added after V14).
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

    /// <summary>V25: <c>agent_status</c>, for the "Agent Not Running" self-alert (#1433). No view.</summary>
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
    /// V26: the generic webhook channel (#1506), off while <c>generic_url</c> is empty. <c>generic_url</c> and
    /// <c>generic_headers</c> are secrets and must be in <c>ViewerRestrictedConfigTables</c>.
    /// </summary>
    private const string V26Sql = @"
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_url text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_headers text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_body_template text NOT NULL DEFAULT '';
ALTER TABLE config.config_notification ADD COLUMN IF NOT EXISTS generic_proxy text NOT NULL DEFAULT '';";
}
