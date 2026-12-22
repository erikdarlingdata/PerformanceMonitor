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
    /// V269 (#8881): tempdb log space and its holder on <c>collect.tempdb_stats</c>, for the TempDB Log Space alert. A
    /// full tempdb log stops every session that writes to tempdb (error 9002). <c>holder_*</c> fill only at 50 percent
    /// used or more. The columns are <b>appended LAST</b> for the positional writer, and <c>CREATE OR REPLACE VIEW</c>
    /// re-expands <c>SELECT *</c>. The alert's switch and bar are store columns because the service replaces its
    /// settings from the row.
    /// </summary>
    private const string V269Sql = @"
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS log_total_mb numeric(18,2);
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS log_used_mb numeric(18,2);
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS log_used_percent numeric(5,2);
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS log_reuse_wait_desc text;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS log_truncation_holdup_reason text;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_session_id integer;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_login_name text;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_program_name text;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_begin_time timestamp;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_log_bytes_used bigint;
ALTER TABLE collect.tempdb_stats ADD COLUMN IF NOT EXISTS holder_log_bytes_reserved bigint;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS tempdb_log_space_enabled boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS tempdb_log_space_threshold_percent integer NOT NULL DEFAULT 80;
CREATE OR REPLACE VIEW collect.v_tempdb_stats AS SELECT * FROM collect.tempdb_stats;";

    /// <summary>
    /// V270 (#8882): <c>is_autogrow_all_files</c> (tempdb data files only, SQL Server 2016+) and the TempDB Growth Fit
    /// switch. The column is <b>appended LAST</b> for the positional binary COPY, and the view is re-created.
    /// </summary>
    private const string V270Sql = @"
ALTER TABLE collect.database_size_stats ADD COLUMN IF NOT EXISTS is_autogrow_all_files boolean;
CREATE OR REPLACE VIEW v_database_size_stats AS SELECT * FROM database_size_stats;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS tempdb_growth_fit_enabled boolean NOT NULL DEFAULT TRUE;";

    /// <summary>
    /// V276 (#9000): the Store Growth alert settings. A floor of 0 removes that floor.
    /// <c>self_store_growth_object_floor_gb</c> is the probe's sentinel, added LAST.
    /// </summary>
    private const string V276Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS self_store_growth_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS self_store_growth_floor_gb integer NOT NULL DEFAULT 5,
    ADD COLUMN IF NOT EXISTS self_store_growth_object_floor_gb integer NOT NULL DEFAULT 2;";

    /// <summary>
    /// V274 (#8978): the two trigram text index options on <c>config_service</c>. NULL means darling.json governs, and
    /// it is read at every index pass. <c>query_store_text_trigram_index_enabled</c> is the probe's sentinel, added
    /// LAST.
    /// </summary>
    private const string V274Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_text_trigram_index_enabled boolean,
    ADD COLUMN IF NOT EXISTS query_store_text_trigram_index_enabled boolean;";

    /// <summary>
    /// V271 (#8884): the Instance Restarted and Memory Dumps switches. <c>memory_dumps_enabled</c> is the probe's
    /// sentinel, added LAST.
    /// </summary>
    private const string V271Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS instance_restarted_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS memory_dumps_enabled boolean NOT NULL DEFAULT TRUE;";


    /// <summary>
    /// V272 (#8798): column selectivity for the <c>column_stats</c> collector (Darling only). It stores names,
    /// densities and counts, never column values or histograms. Rows are keyed by the history key (server or
    /// availability group), so replicas share one set and <c>server_id</c> is provenance only. <c>last_updated</c> is
    /// the server's local <c>STATS_DATE</c> because the change check compares it (a DST shift must not re-read).
    /// <c>last_updated_utc</c> is shown.
    /// </summary>
    private const string V272Sql = @"
CREATE TABLE IF NOT EXISTS collect.column_stats_runs (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    history_key text,
    kind text,
    checked integer,
    read integer,
    deleted integer,
    skipped_filtered integer,
    skipped_memory_optimized integer,
    skipped_xml_spatial_columnstore integer,
    skipped_never_updated integer,
    skipped_locked integer,
    skipped_over_cap integer,
    errors integer,
    sample_error text,
    refused text,
    complete boolean,
    note text
);

CREATE INDEX IF NOT EXISTS idx_column_stats_runs_time ON collect.column_stats_runs(server_id, collection_time);

CREATE INDEX IF NOT EXISTS idx_column_stats_runs_history ON collect.column_stats_runs(database_name, history_key, collection_time);

CREATE TABLE IF NOT EXISTS collect.column_stats (
    history_key text NOT NULL,
    server_id integer NOT NULL,
    database_name text NOT NULL,
    object_id integer NOT NULL,
    schema_name text NOT NULL,
    object_name text NOT NULL,
    stats_id integer NOT NULL,
    stats_name text NOT NULL,
    origin text NOT NULL,
    prefix_length smallint NOT NULL,
    columns text[] NOT NULL,
    includes_clustering_key boolean NOT NULL,
    all_density double precision NOT NULL,
    rows bigint NOT NULL,
    rows_sampled bigint NOT NULL,
    last_updated timestamp NOT NULL,
    last_updated_utc timestamp NOT NULL,
    persisted_sample_percent real NULL,
    read_at timestamp NOT NULL,
    PRIMARY KEY (history_key, database_name, object_id, stats_id, prefix_length)
);

CREATE TABLE IF NOT EXISTS collect.column_stats_state (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    history_key text NOT NULL,
    recovery_fork_guid uuid NULL,
    last_seen_in_scope_at timestamp NULL,
    last_full_read_at timestamp NULL,
    PRIMARY KEY (server_id, database_name)
);";

    /// <summary>
    /// V278 (#8865): error-log facts on <c>database_protection</c> for per-replica CHECKDB. Raw facts only, judged at
    /// read time. <b>Appended in the collector's payload order</b> for the positional binary COPY.
    /// </summary>
    private const string V278Sql = @"
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_state text;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_message text;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_grant text;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_backfill_complete boolean;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_skipped_archives text;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_unparsed_lines integer;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_checkdb_time timestamp;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_checkdb_options text;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS errorlog_checkdb_errors integer;
ALTER TABLE collect.database_protection ADD COLUMN IF NOT EXISTS replica_readable boolean;";

    /// <summary>
    /// V268 (#8784): object usage over a long window, for <c>get_object_usage</c>. <c>answering_server_name</c> lets
    /// the read treat a change of availability group node as a counter reset. <c>is_memory_optimized</c> marks tables
    /// that <c>sys.dm_db_index_usage_stats</c> says nothing about. Both are <b>appended LAST</b> for the binary COPY,
    /// and the view is re-created to expand them. The <c>object_executions_daily</c> tables are described on
    /// <see cref="ObjectExecutionsDaily"/>.
    /// </summary>
    private const string V268Sql = @"
ALTER TABLE collect.index_object_stats ADD COLUMN IF NOT EXISTS answering_server_name text;
ALTER TABLE collect.index_object_stats ADD COLUMN IF NOT EXISTS is_memory_optimized boolean;
CREATE OR REPLACE VIEW collect.v_index_object_stats AS SELECT * FROM collect.index_object_stats;

CREATE TABLE IF NOT EXISTS collect.object_inventory (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    object_name text,
    object_id integer,
    type_desc text,
    create_date timestamp,
    modify_date timestamp,
    is_natively_compiled boolean
);

CREATE INDEX IF NOT EXISTS idx_object_inventory_time ON collect.object_inventory(server_id, collection_time);

CREATE INDEX IF NOT EXISTS idx_object_inventory_database ON collect.object_inventory (server_id, database_name, collection_time);
" + ObjectExecutionsDaily.CreateSql;

    /// <summary>
    /// V297 (#8784): view usage from Query Store statement text. <c>object_dependencies</c> reads take only the newest
    /// capture per database, and a partial index serves the cross-database rows. The <c>object_references_daily</c>
    /// tables are described on <see cref="ObjectReferencesDaily"/>.
    /// </summary>
    private const string V297Sql = @"
CREATE TABLE IF NOT EXISTS collect.object_dependencies (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    referencing_schema text,
    referencing_name text,
    referencing_type text,
    referenced_server text,
    referenced_database text,
    referenced_schema text,
    referenced_name text,
    is_bound boolean,
    is_caller_dependent boolean,
    is_ambiguous boolean
);

CREATE INDEX IF NOT EXISTS idx_object_dependencies_time ON collect.object_dependencies(server_id, collection_time);

CREATE INDEX IF NOT EXISTS idx_object_dependencies_database ON collect.object_dependencies (server_id, database_name, collection_time);

CREATE INDEX IF NOT EXISTS idx_object_dependencies_cross_database ON collect.object_dependencies (server_id, database_name, collection_time)
    WHERE COALESCE(referenced_database, '') <> '';
" + ObjectReferencesDaily.CreateSql;

    /* V256 (#7643): schema tracking. Versioned table and view definitions, kept by the schema_objects collector (Darling only).
       collect.schema_objects holds one row per version of an object: valid_from to valid_to, what changed it and who detected it, the
       SHA-256 of its canonical definition, and the properties of a table or a view. History is keyed by a server, or by an availability group
       for a database that belongs to one (exactly one of the two, a CHECK). The four child tables hold the columns, indexes, constraints and
       triggers of a version, and go with it (ON DELETE CASCADE). collect.schema_capture_state is the per-server and per-database cursor of
       the capture: the event session position (and session_ensured_at, the mark a pass leaves as soon as it finds the session running), the
       recovery fork, the baseline and the last complete read. idx_schema_objects_key_valid_from serves get_schema_changes' window (a history
       key and a valid_from range), which no other index leads with. collect.schema_capture_passes is the
       pass log, a collector table whose columns and index are exactly PgSchemaGenerator's output. Owner-written and read through the collect
       schema's blanket SELECT, so no grant. New tables, no data moves. Every statement is idempotent. */
    private const string V256Sql = @"
CREATE TABLE IF NOT EXISTS collect.schema_capture_passes (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    history_key text,
    pass_kind text,
    reason text,
    events_read integer,
    objects_read integer,
    versions_written integer,
    drops_written integer,
    complete boolean,
    note text
);

CREATE INDEX IF NOT EXISTS idx_schema_capture_passes_time ON collect.schema_capture_passes(server_id, collection_time);

CREATE TABLE IF NOT EXISTS collect.schema_objects (
    version_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    server_id integer NULL,
    ag_group_id uuid NULL,
    ag_name text NULL,
    database_name text NOT NULL,
    object_id integer NOT NULL,
    schema_name text NOT NULL,
    object_name text NOT NULL,
    object_type char(1) NOT NULL,
    valid_from timestamp NOT NULL,
    valid_to timestamp NULL,
    change_kind text NOT NULL,
    detected_by text NOT NULL,
    detected_on_server_id integer NOT NULL,
    modify_date timestamp NULL,
    definition_hash bytea NOT NULL,
    change_login text,
    change_app text,
    change_host text,
    temporal_type text,
    history_table text,
    is_memory_optimized boolean,
    durability text,
    partition_scheme text,
    partition_column text,
    lock_escalation text,
    is_schema_bound boolean,
    is_indexed boolean,
    view_definition text,
    CONSTRAINT ck_schema_objects_history_key CHECK ((server_id IS NULL) <> (ag_group_id IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_schema_objects_current_name
    ON collect.schema_objects (server_id, ag_group_id, database_name, lower(object_name)) WHERE valid_to IS NULL;

CREATE INDEX IF NOT EXISTS idx_schema_objects_object_history
    ON collect.schema_objects (server_id, ag_group_id, database_name, object_id, valid_from);

CREATE INDEX IF NOT EXISTS idx_schema_objects_key_valid_from
    ON collect.schema_objects (server_id, ag_group_id, valid_from);

CREATE INDEX IF NOT EXISTS idx_schema_objects_closed
    ON collect.schema_objects (valid_to) WHERE valid_to IS NOT NULL;

CREATE TABLE IF NOT EXISTS collect.schema_columns (
    version_id bigint NOT NULL REFERENCES collect.schema_objects (version_id) ON DELETE CASCADE,
    is_current boolean NOT NULL,
    ordinal integer NOT NULL,
    name text NOT NULL,
    type_name text NOT NULL,
    max_length integer,
    precision integer,
    scale integer,
    is_nullable boolean NOT NULL,
    identity_seed numeric(38,0),
    identity_increment numeric(38,0),
    computed_definition text,
    is_persisted boolean,
    default_name text,
    default_definition text,
    collation_name text,
    is_sparse boolean,
    is_rowguidcol boolean
);

CREATE INDEX IF NOT EXISTS idx_schema_columns_version ON collect.schema_columns (version_id);

CREATE INDEX IF NOT EXISTS idx_schema_columns_current_name ON collect.schema_columns (lower(name)) WHERE is_current;

CREATE TABLE IF NOT EXISTS collect.schema_indexes (
    version_id bigint NOT NULL REFERENCES collect.schema_objects (version_id) ON DELETE CASCADE,
    is_current boolean NOT NULL,
    index_id integer NOT NULL,
    name text,
    type_desc text NOT NULL,
    is_unique boolean NOT NULL,
    is_primary_key boolean NOT NULL,
    is_unique_constraint boolean NOT NULL DEFAULT FALSE,
    key_columns text,
    included_columns text,
    filter_definition text,
    data_compression text,
    is_disabled boolean NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_schema_indexes_version ON collect.schema_indexes (version_id);

CREATE TABLE IF NOT EXISTS collect.schema_constraints (
    version_id bigint NOT NULL REFERENCES collect.schema_objects (version_id) ON DELETE CASCADE,
    is_current boolean NOT NULL,
    kind char(1) NOT NULL,
    name text NOT NULL,
    definition text,
    fk_columns text,
    referenced_schema text,
    referenced_table text,
    referenced_columns text,
    delete_action text,
    update_action text,
    is_disabled boolean NOT NULL DEFAULT FALSE,
    is_not_trusted boolean NOT NULL DEFAULT FALSE,
    is_system_named boolean NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_schema_constraints_version ON collect.schema_constraints (version_id);

CREATE INDEX IF NOT EXISTS idx_schema_constraints_referenced_table
    ON collect.schema_constraints (lower(referenced_table)) WHERE is_current AND kind = 'F';

CREATE TABLE IF NOT EXISTS collect.schema_triggers (
    version_id bigint NOT NULL REFERENCES collect.schema_objects (version_id) ON DELETE CASCADE,
    is_current boolean NOT NULL,
    name text NOT NULL,
    is_instead_of boolean NOT NULL,
    events text NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_schema_triggers_version ON collect.schema_triggers (version_id);

CREATE TABLE IF NOT EXISTS collect.schema_capture_state (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    session_create_time timestamp,
    session_ensured_at timestamp,
    last_event_sequence bigint,
    last_event_time timestamp,
    total_events_processed bigint,
    dropped_event_count bigint,
    recovery_fork_guid uuid,
    history_server_id integer,
    history_ag_group_id uuid,
    was_primary boolean,
    baseline_at timestamp,
    last_complete_read_at timestamp,
    last_seen_in_scope_at timestamp,
    last_reconcile_at timestamp,
    last_reconcile_reason text,
    PRIMARY KEY (server_id, database_name)
);";


    /* V257 (#8464): idx_collection_log_status_time, a B-tree on collect.collection_log (server_id, status, collection_time DESC). Every
       "last collected" read (the Overview card, the sidebar dot, list_servers, get_server_summary, the fleet card, the Admin grid, the
       offline note and the FinOps inventory) descends a server's collection_log newest-first to its newest SUCCESS row.
       idx_collection_log_time (server_id, collection_time) orders that descent but holds no status, so on an uncompressed chunk every failed
       row is fetched from the heap and rejected before the next is tried, and for a server whose every collector fails the descent fetches
       the chunk's every row. With status in the key the descent reads SUCCESS entries only, and an all-failed server's probe of a chunk is
       one empty index probe. On a chunk TimescaleDB compresses after this rung the index also gives status a bloom sparse index
       (auto_sparse_indexes builds one for each column a B-tree index names), so a compressed batch that holds no SUCCESS is skipped without
       being decompressed; a chunk compressed before this rung keeps the batch metadata it has and is decompressed as before until retention
       drops it. Not CONCURRENTLY: TimescaleDB refuses it on a hypertable, so this is the plain form every other index rung on this table
       uses, inside the ladder's own transaction. Idempotent. */
    private const string V257Sql = @"
CREATE INDEX IF NOT EXISTS idx_collection_log_status_time ON collect.collection_log (server_id, status, collection_time DESC);";

    /* V260 (#8570): the two indexes the oversized-plan backlog read takes its median through, on collect.oversized_plan_backlog:
       idx_oversized_plan_backlog_server_bytes (server_id, observed_bytes) for the per-server rollup, and idx_oversized_plan_backlog_collector_bytes
       (collector_name, observed_bytes) for the fleet-wide collector census. The median used to sort every row of every group, wide rows
       and all (3,000,000 rows: a 228 MB spill, 5.9 s); the read now counts the group and walks that many rows halfway through the index, which
       holds the two narrow columns and nothing else. observed_bytes is not NULL and a re-sighting writes the value it already holds unless the
       plan really changed size, so an update of a waiting row stays heap-only. Plain B-trees on a plain table, built from one read of it. Not
       CONCURRENTLY: the rung runs inside the ladder's own transaction. Idempotent. */
    private const string V260Sql = @"
CREATE INDEX IF NOT EXISTS idx_oversized_plan_backlog_server_bytes ON collect.oversized_plan_backlog (server_id, observed_bytes);
CREATE INDEX IF NOT EXISTS idx_oversized_plan_backlog_collector_bytes ON collect.oversized_plan_backlog (collector_name, observed_bytes);";

    /* V258 (#8567): idx_oversized_plan_backlog_dropped, a partial B-tree on collect.oversized_plan_backlog (server_id, expired_at) over the
       rows the sweep dropped unfetched: no content, no attempt, an expiry stamp. Those are the rows OversizedPlanBacklog.PurgeDroppedSql
       deletes, for one server and before one cutoff, so the purge reads the rows it removes. Through the primary key it reads every row the
       server has, the waiting ones included, on every pass. The predicate keeps a waiting row out of the index, so a new sighting writes no
       entry to it, and the index names no column a re-sighting changes on a waiting row, so that update stays heap-only. The build reads the
       table once. Not CONCURRENTLY: the rung runs inside the ladder's own transaction. Idempotent. */
    private const string V258Sql = @"
CREATE INDEX IF NOT EXISTS idx_oversized_plan_backlog_dropped ON collect.oversized_plan_backlog (server_id, expired_at)
WHERE captured_at IS NULL AND last_attempt_at IS NULL AND expired_at IS NOT NULL;";

    /* V267 (#8570): ix_plan_regression_daily_server_day, a B-tree on collect.plan_regression_daily (server_id, day). The regression read's
       baseline arm, the builder's day delete and its built-day probe each name one server and a set of days and no query. The unique key leads
       with the same two columns, but its entries carry all seven key columns, the plan hash among them, so a day-driven read through it walks
       an index about 25 times the size of this one. Measured on 3,072,000 rows over eight servers and fifteen days: the regression read's
       buffers fall from 34,800 to 26,800 when a server's rows are scattered through the table and from 18,100 to 10,000 when they are
       clustered, the day delete's from 26,600 to 26,100, and a read that names a database and a query keeps its nested loop into the unique
       key. The totals are written by delete and insert and never updated, so the index adds one entry per inserted row and nothing else. The
       build reads the table once: 0.4 s for a 462 MB heap, a 20 MB index. Not CONCURRENTLY: the rung runs inside the ladder's own
       transaction. Idempotent. */
    private const string V267Sql = @"
CREATE INDEX IF NOT EXISTS ix_plan_regression_daily_server_day ON collect.plan_regression_daily (server_id, day);";


    /// <summary>
    /// V235 (#7083): blocking alerts page on blocked wait time, so three shipped bars move. The UPDATE changes only
    /// columns still holding the old default (a chosen 1 or 0 cannot be told apart). Literals, because migration text
    /// is frozen at the version that ships it.
    /// </summary>
    private const string V235Sql = @"
ALTER TABLE config.config_alert_settings
    ALTER COLUMN blocking_count_threshold SET DEFAULT 3,
    ALTER COLUMN blocking_wait_seconds_threshold SET DEFAULT 60,
    ALTER COLUMN pg_blocking_count_threshold SET DEFAULT 3;
UPDATE config.config_alert_settings SET
    blocking_count_threshold = CASE WHEN blocking_count_threshold = 1 THEN 3 ELSE blocking_count_threshold END,
    blocking_wait_seconds_threshold = CASE WHEN blocking_wait_seconds_threshold = 0 THEN 60 ELSE blocking_wait_seconds_threshold END,
    pg_blocking_count_threshold = CASE WHEN pg_blocking_count_threshold = 1 THEN 3 ELSE pg_blocking_count_threshold END
WHERE blocking_count_threshold = 1 OR blocking_wait_seconds_threshold = 0 OR pg_blocking_count_threshold = 1;";

    /// <summary>
    /// V227 (#6926): a threshold override can belong to a server tag, with a CHECK for exactly one of server or tag.
    /// No foreign key on the tag, as V181: an orphan resolves to nothing, a cascade would delete the setting and SET
    /// NULL would break the CHECK. The second unique index is needed because NULL <c>server_id</c> never collides. No
    /// Lite twin.
    /// </summary>
    private const string V227Sql = @"
ALTER TABLE config.config_threshold_overrides
    ADD COLUMN IF NOT EXISTS scope_tag_id integer;

ALTER TABLE config.config_threshold_overrides
    ALTER COLUMN server_id DROP NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_config_threshold_overrides_one_scope'
                     AND conrelid = 'config.config_threshold_overrides'::regclass) THEN
        ALTER TABLE config.config_threshold_overrides
            ADD CONSTRAINT ck_config_threshold_overrides_one_scope
            CHECK ((server_id IS NOT NULL) <> (scope_tag_id IS NOT NULL));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_config_threshold_overrides_tag_no_database'
                     AND conrelid = 'config.config_threshold_overrides'::regclass) THEN
        ALTER TABLE config.config_threshold_overrides
            ADD CONSTRAINT ck_config_threshold_overrides_tag_no_database
            CHECK (scope_tag_id IS NULL OR database_name IS NULL);
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS ux_config_threshold_overrides_tag
    ON config.config_threshold_overrides (scope_tag_id, threshold_key)
    WHERE scope_tag_id IS NOT NULL;";

    /// <summary>
    /// V225 (#6894): <c>is_aws_rds</c> from <c>DB_ID('rdsadmin')</c>, so reads can say why RDS-gated collectors have
    /// no data. NULL makes no claim.
    /// </summary>
    private const string V225Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_aws_rds boolean;";

    /// <summary>
    /// V226 (#6893): RDS Web and Express refuse Extended Events session creates, and <c>EngineEdition</c> cannot tell
    /// Web from Standard. NULL makes no claim.
    /// </summary>
    private const string V226Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_aws_rds_web_or_express boolean;";

    /// <summary>
    /// V228 (#6927): the blocking health band's four tiers. Defaults are literals of <c>ServerHealthThresholds</c>'
    /// values. No CHECK on tier order, as V120.
    /// </summary>
    private const string V228Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_warn_per_hour double precision NOT NULL DEFAULT 5.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_critical_per_hour double precision NOT NULL DEFAULT 20.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_warn_wait_seconds double precision NOT NULL DEFAULT 10.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_critical_wait_seconds double precision NOT NULL DEFAULT 60.0;";
    /// <summary>
    /// V229 (#6928): a route's <c>severities</c> filter (default <c>both</c>). Non-Critical alerts count as Warning,
    /// except a recovery alert, routed at its firing's tier. <c>fired_severities</c> lets a clear close each tier's
    /// incident (NULL reads as the newest severity). Request alert rows keep their arrival tier so the gate
    /// re-resolves the same route.
    /// </summary>
    private const string V229Sql = @"
ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS severities text NOT NULL DEFAULT 'both';
ALTER TABLE config.external_alert_state
    ADD COLUMN IF NOT EXISTS fired_severities text;
ALTER TABLE config.investigation_request_alerts
    ADD COLUMN IF NOT EXISTS severity text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_config_notification_routes_severities'
                   AND conrelid = 'config.config_notification_routes'::regclass) THEN
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_severities
            CHECK (severities IN ('both', 'critical', 'warning'));
    END IF;
END
$$;";

    /// <summary>
    /// V230 (#7028): the snapshot blocked-wait tiers of the blocking band, 0 is off. No CHECK: clamped on read.
    /// </summary>
    private const string V230Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_warn_snapshot_wait_seconds double precision NOT NULL DEFAULT 0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_critical_snapshot_wait_seconds double precision NOT NULL DEFAULT 0;";

    /// <summary>
    /// V236 (#7083): a mute rule's <c>action</c>, <c>mute</c> or <c>digest</c>. An older build ignores it and would
    /// MUTE a digest rule's matches after a rollback.
    /// </summary>
    private const string V236Sql = @"
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS action text NOT NULL DEFAULT 'mute';
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_config_mute_rules_action'
                   AND conrelid = 'config.config_mute_rules'::regclass) THEN
        ALTER TABLE config.config_mute_rules
            ADD CONSTRAINT ck_config_mute_rules_action
            CHECK (action IN ('mute', 'digest'));
    END IF;
END
$$;";

    /// <summary>
    /// V231 (#7040): a mute rule's repeat schedule. <c>recur_days</c> is a bit mask (Sunday = bit 0, NULL = every
    /// day). An end before the start crosses midnight. An older build mutes a repeating rule at every hour.
    /// </summary>
    private const string V231Sql = @"
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS recur_days smallint;
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS recur_start_time time;
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS recur_end_time time;
ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS recur_time_zone text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_config_mute_rules_recur_times'
                   AND conrelid = 'config.config_mute_rules'::regclass) THEN
        ALTER TABLE config.config_mute_rules
            ADD CONSTRAINT ck_config_mute_rules_recur_times
            CHECK ((recur_start_time IS NULL) = (recur_end_time IS NULL));
    END IF;
END
$$;";

    /// <summary>
    /// V232 (#7041): the Daily Health Report settings. NULL zone is the service host's, NULL title is the default.
    /// </summary>
    private const string V232Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS daily_report_enabled boolean NOT NULL DEFAULT FALSE;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS daily_report_send_at time NOT NULL DEFAULT '07:00';
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS daily_report_time_zone text;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS daily_report_title text;";

    /// <summary>
    /// V233 (#6979): a route's <c>report_notice</c>: <c>off</c>, <c>needs_person_or_change</c> (a needs_person verdict
    /// or any agent change) or <c>all</c>.
    /// </summary>
    private const string V233Sql = @"
ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS report_notice text NOT NULL DEFAULT 'off';
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_config_notification_routes_report_notice'
                   AND conrelid = 'config.config_notification_routes'::regclass) THEN
        ALTER TABLE config.config_notification_routes
            ADD CONSTRAINT ck_config_notification_routes_report_notice
            CHECK (report_notice IN ('off', 'needs_person_or_change', 'all'));
    END IF;
END
$$;";

    /// <summary>
    /// V234 (#7076): <c>alert_key</c> tells store-wide alerts (<c>server_id</c> 0) apart, since many keys share a
    /// metric name. Older rows are NULL, so they announce once after upgrade. No Lite twin.
    /// </summary>
    private const string V234Sql = @"
ALTER TABLE config.config_alert_log
    ADD COLUMN IF NOT EXISTS alert_key text;";

    /// <summary>
    /// V237 (#7107, child of #6980): <c>config.person</c>, <c>config.person_identity</c> and
    /// <c>config.person_grant</c>. A <c>web</c> identity is the hash of issuer and <c>sub</c>, never the display name.
    /// Server and tag grants cascade on delete because a server id is a hash of its connection, so an orphaned grant
    /// would apply again to a re-added server. <c>NULLS NOT DISTINCT</c> in the unique indexes needs PostgreSQL 15.
    /// Owner-only writes: the rung revokes the default privileges too, for a store whose provisioning has not run
    /// since the upgrade. No Lite twin.
    /// </summary>
    private const string V237Sql = @"
CREATE TABLE IF NOT EXISTS config.person
(
    person_id bigint GENERATED ALWAYS AS IDENTITY,
    display_name text NOT NULL,
    enabled boolean NOT NULL DEFAULT TRUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by text NOT NULL,
    CONSTRAINT pk_person PRIMARY KEY (person_id),
    CONSTRAINT ck_person_display_name CHECK (btrim(display_name) <> '' AND char_length(display_name) <= 128)
);

CREATE TABLE IF NOT EXISTS config.person_identity
(
    identity_id bigint GENERATED ALWAYS AS IDENTITY,
    person_id bigint NOT NULL,
    kind text NOT NULL,
    external_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    CONSTRAINT pk_person_identity PRIMARY KEY (identity_id),
    CONSTRAINT fk_person_identity_person FOREIGN KEY (person_id) REFERENCES config.person (person_id),
    CONSTRAINT uq_person_identity_kind_external UNIQUE (kind, external_id),
    CONSTRAINT ck_person_identity_kind CHECK (kind IN ('slack', 'web')),
    CONSTRAINT ck_person_identity_external_id CHECK (
        (kind = 'web' AND external_id ~ '^[A-Za-z0-9_-]{43}$')
        OR (kind = 'slack' AND external_id ~ '^[A-Z0-9]{1,32}:[A-Z0-9]{1,32}$'))
);

CREATE INDEX IF NOT EXISTS ix_person_identity_person ON config.person_identity (person_id);

CREATE TABLE IF NOT EXISTS config.person_grant
(
    grant_id bigint GENERATED ALWAYS AS IDENTITY,
    person_id bigint NOT NULL,
    scope_server_id integer,
    scope_tag_id integer,
    capability text NOT NULL,
    kinds text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    CONSTRAINT pk_person_grant PRIMARY KEY (grant_id),
    CONSTRAINT fk_person_grant_person FOREIGN KEY (person_id) REFERENCES config.person (person_id),
    CONSTRAINT fk_person_grant_server FOREIGN KEY (scope_server_id) REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT fk_person_grant_tag FOREIGN KEY (scope_tag_id) REFERENCES config.server_tags (id) ON DELETE CASCADE,
    CONSTRAINT ck_person_grant_scope CHECK (scope_server_id IS NULL OR scope_tag_id IS NULL),
    CONSTRAINT ck_person_grant_capability CHECK (capability IN ('ask', 'request_level_2', 'request_level_3', 'approve', 'undo', 'decide_note', 'feedback')),
    CONSTRAINT ck_person_grant_kinds CHECK (
        CASE WHEN capability IN ('request_level_3', 'approve')
             THEN cardinality(kinds) >= 1
                  AND kinds <@ ARRAY['force_plan', 'evict_plan', 'kill_session', 'recompile_module', 'create_plan_guide', 'drop_plan_guide']::text[]
             ELSE cardinality(kinds) = 0
        END)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_person_grant_server
    ON config.person_grant (person_id, capability, scope_server_id) WHERE scope_server_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_person_grant_tag
    ON config.person_grant (person_id, capability, scope_tag_id) WHERE scope_tag_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_person_grant_fleet
    ON config.person_grant (person_id, capability) WHERE scope_server_id IS NULL AND scope_tag_id IS NULL;

REVOKE ALL ON config.person, config.person_identity, config.person_grant FROM PUBLIC;
REVOKE ALL ON SEQUENCE config.person_person_id_seq, config.person_identity_identity_id_seq, config.person_grant_grant_id_seq FROM PUBLIC;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.person, config.person_identity, config.person_grant FROM admin;
        REVOKE ALL ON SEQUENCE config.person_person_id_seq, config.person_identity_identity_id_seq, config.person_grant_grant_id_seq FROM admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.person, config.person_identity, config.person_grant FROM viewer;
        REVOKE ALL ON SEQUENCE config.person_person_id_seq, config.person_identity_identity_id_seq, config.person_grant_grant_id_seq FROM viewer;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'web') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.person, config.person_identity, config.person_grant FROM web;
        REVOKE ALL ON SEQUENCE config.person_person_id_seq, config.person_identity_identity_id_seq, config.person_grant_grant_id_seq FROM web;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.person, config.person_identity, config.person_grant FROM mcp;
        REVOKE ALL ON SEQUENCE config.person_person_id_seq, config.person_identity_identity_id_seq, config.person_grant_grant_id_seq FROM mcp;
    END IF;
END
$do$;";

    /// <summary>
    /// V238 (#7109, child of #6980): <c>action_approval</c> and <c>approval_single_person</c> on routes, and
    /// <c>config.agent_action_proposals</c>. Approval defaults to <c>required</c>. The backfill sets <c>off</c> only
    /// on rows at <c>agent_level = 3</c> and only in the statement that adds the column, so a rewind cannot turn
    /// approval off. The proposal table holds no <c>agent_action</c> or claim id. Owner-only writes, and no <c>mcp</c>
    /// SELECT because the binding holds statement text. No Lite twin.
    /// </summary>
    private const string V238Sql = @"
DO $do$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                   WHERE attrelid = 'config.config_notification_routes'::regclass AND attname = 'action_approval' AND NOT attisdropped) THEN
        ALTER TABLE config.config_notification_routes
            ADD COLUMN action_approval text NOT NULL DEFAULT 'required'
                CONSTRAINT ck_config_notification_routes_action_approval CHECK (action_approval IN ('off', 'required'));
        UPDATE config.config_notification_routes SET action_approval = 'off' WHERE agent_level = 3;
    END IF;
END
$do$;

ALTER TABLE config.config_notification_routes
    ADD COLUMN IF NOT EXISTS approval_single_person boolean NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS config.agent_action_proposals
(
    proposal_id uuid NOT NULL,
    request_id uuid NOT NULL,
    claim_no smallint NOT NULL,
    agent text NOT NULL,
    tool text NOT NULL,
    server_id integer NOT NULL,
    target jsonb NOT NULL,
    target_key text NOT NULL,
    binding jsonb NOT NULL,
    reason text,
    proposed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'pending',
    first_press_by text,
    first_press_at timestamptz,
    first_press_facts jsonb,
    decided_by text,
    decided_at timestamptz,
    finished_at timestamptz,
    outcome jsonb,
    CONSTRAINT pk_agent_action_proposals PRIMARY KEY (proposal_id),
    CONSTRAINT fk_agent_action_proposals_request FOREIGN KEY (request_id)
        REFERENCES config.investigation_requests (request_id) ON DELETE CASCADE,
    CONSTRAINT ck_agent_action_proposals_tool CHECK (tool IN
        ('force_query_store_plan', 'unforce_query_store_plan', 'evict_cached_plan', 'kill_session', 'recompile_module', 'create_plan_guide',
         'drop_plan_guide')),
    CONSTRAINT ck_agent_action_proposals_state CHECK (state IN
        ('pending', 'approved', 'run', 'failed', 'unknown', 'refused', 'expired', 'superseded', 'voided')),
    CONSTRAINT ck_agent_action_proposals_target_key CHECK (target_key ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_agent_action_proposals_expiry CHECK (expires_at > proposed_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_action_proposals_live
    ON config.agent_action_proposals (request_id, tool, target_key) WHERE state IN ('pending', 'approved');

REVOKE ALL ON config.agent_action_proposals FROM PUBLIC;

DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'admin') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.agent_action_proposals FROM admin;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'viewer') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.agent_action_proposals FROM viewer;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'web') THEN
        REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.agent_action_proposals FROM web;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = 'mcp') THEN
        REVOKE ALL ON config.agent_action_proposals FROM mcp;
    END IF;
END
$do$;";

    /// <summary>
    /// V189 (#5867): <c>query_store_compose_stamp_failures</c>, so a build that cannot finish backs off and is shown.
    /// A const, so the ladder reads it whatever the static initializer order. No Lite twin.
    /// </summary>
    private const string V189Sql = QueryStoreComposeStamp.FailuresCreateSql;

    /// <summary>
    /// V114: the estimate columns on <c>collect.pg_index_bloat</c> (#3234). The <c>pgstatindex</c> columns stay: NULL
    /// there means the row was estimated, not an empty exact measurement. The estimate's inputs are stored so it can
    /// be rechecked. <c>est_bloat_pct</c> is NULL exactly when <c>skipped_reason</c> is set, so a suppressed estimate
    /// never reads as zero. Reads rank on <c>est_reclaimable_bytes</c>, not percent (#2561). The DELETE removes
    /// <c>rotate:</c> cursor rows that nothing else prunes, filtered on collector name and prefix.
    /// </summary>
    private const string V114Sql = @"
ALTER TABLE collect.pg_index_bloat
    ADD COLUMN IF NOT EXISTS index_pages bigint,
    ADD COLUMN IF NOT EXISTS table_rows bigint,
    ADD COLUMN IF NOT EXISTS fillfactor integer,
    ADD COLUMN IF NOT EXISTS est_tuple_bytes bigint,
    ADD COLUMN IF NOT EXISTS est_leaf_pages bigint,
    ADD COLUMN IF NOT EXISTS est_bloat_pct double precision,
    ADD COLUMN IF NOT EXISTS est_reclaimable_bytes bigint,
    ADD COLUMN IF NOT EXISTS pgstattuple_available boolean;

DELETE FROM collect.collector_state
WHERE collector_name = 'pg_index_bloat'
AND   state_key LIKE 'rotate:%';";

    /// <summary>
    /// V115: capacity-headroom columns on <c>collect.pg_cpu_utilization</c> (#3281). On Aurora Serverless v2,
    /// <c>cpu_percent</c> is of the capacity allocated right now, so a small allocation reads 100% just before scaling
    /// up. No backfill. NULL bands Unknown, never Healthy. V106's text carries the same columns for fresh stores.
    /// </summary>
    private const string V115Sql = @"
ALTER TABLE collect.pg_cpu_utilization
    ADD COLUMN IF NOT EXISTS acu_utilization_percent double precision,
    ADD COLUMN IF NOT EXISTS serverless_capacity_acu double precision,
    ADD COLUMN IF NOT EXISTS max_configured_acu double precision;";

    /// <summary>
    /// V116: the custom alerting tables (#3285). <c>custom_alert_state</c> is per <c>(rule_id, server_id)</c>, and
    /// <c>rule_version</c> resets the streak when a threshold edit bumps the rule. No <c>config_bump_version</c>
    /// trigger: the reload would not load this table, and the evaluator reads rules on its own sweep.
    /// </summary>
    private const string V116Sql = @"
CREATE TABLE IF NOT EXISTS config.custom_alert_rules (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    definition jsonb NOT NULL,
    description text,
    enabled boolean NOT NULL DEFAULT TRUE,
    version integer NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    updated_by text
);

CREATE TABLE IF NOT EXISTS config.custom_alert_state (
    rule_id bigint NOT NULL REFERENCES config.custom_alert_rules (id) ON DELETE CASCADE,
    server_id integer NOT NULL,
    rule_version integer NOT NULL,
    consecutive_breaches integer NOT NULL DEFAULT 0,
    consecutive_clears integer NOT NULL DEFAULT 0,
    firing boolean NOT NULL DEFAULT FALSE,
    fired_severity text,
    last_evaluated_at timestamp,
    next_due_at timestamp,
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (rule_id, server_id)
);";

    /// <summary>
    /// V117: puts <c>config_mute_rules</c> on the <c>config_version</c> reload beacon (#3315), or a new rule is stored
    /// but inert in <c>MuteRuleService</c>'s cache. A trigger, so writers that bypass the service (MCP tools, Viewer,
    /// tray, hand SQL) are covered. DELETE matters most: a stale cache keeps suppressing.
    /// </summary>
    private const string V117Sql = @"
DROP TRIGGER IF EXISTS trg_bump_mute_rules ON config.config_mute_rules;
CREATE TRIGGER trg_bump_mute_rules
    AFTER INSERT OR UPDATE OR DELETE ON config.config_mute_rules
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V118: the built-in alerts' persistence-gate state (#3282). Not columns on
    /// <c>config_edge_trigger_watermarks</c>: Lite's <c>INSERT OR REPLACE</c> with a partial column list would reset
    /// them on every fired alert. <c>last_observed_sample_at</c> keeps a re-read of one sample from counting twice. No
    /// bump trigger (as V116).
    /// </summary>
    private const string V118Sql = @"
CREATE TABLE IF NOT EXISTS config.alert_persistence_state (
    server_id integer NOT NULL,
    metric_name text NOT NULL,
    consecutive_breaches integer NOT NULL DEFAULT 0,
    consecutive_clears integer NOT NULL DEFAULT 0,
    firing boolean NOT NULL DEFAULT FALSE,
    last_observed_sample_at timestamp,
    updated_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (server_id, metric_name)
);";

    /// <summary>
    /// V119: the Retention Held warn and critical ratios on <c>config_alert_settings</c> (#3297, #3296). Defaults
    /// match <see cref="TimescaleSupport.RetentionHoldWarnRatioDefault"/> and its critical sibling. No CHECK orders
    /// the tiers: critical below warn means every fire is Critical, and clamping on read would silently use a
    /// different value from the one stored.
    /// </summary>
    private const string V119Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS retention_hold_warn_ratio double precision NOT NULL DEFAULT 2.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS retention_hold_critical_ratio double precision NOT NULL DEFAULT 4.0;";

    /// <summary>
    /// V120: the deadlock band's tiers in deadlocks per hour (#3368, #3297). Defaults are literals that
    /// <c>DeadlockRateBandRungTests</c> pins against <c>ServerHealthThresholds</c>.
    /// </summary>
    private const string V120Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS deadlock_warn_per_hour double precision NOT NULL DEFAULT 5.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS deadlock_critical_per_hour double precision NOT NULL DEFAULT 20.0;";

    /// <summary>
    /// V121: cached-plan XML size columns and the oversized-plan backlog (#3392). The size is recorded even over the
    /// cap, so "omitted for size" differs from "handle aged out". No backfill: 0 would claim an empty plan.
    /// <c>v_query_stats</c> resolves payloads (#1767), so it is regenerated, not <c>SELECT *</c>. It is DROPped first
    /// because <c>CREATE OR REPLACE VIEW</c> cannot insert a column mid-list. <c>V54Sql</c> precedes it for pre-V54
    /// stores.
    /// </summary>
    private const string V121Sql = @"
ALTER TABLE query_stats
    ADD COLUMN IF NOT EXISTS query_plan_xml_bytes bigint;
ALTER TABLE procedure_stats
    ADD COLUMN IF NOT EXISTS query_plan_xml_bytes bigint;
DROP VIEW IF EXISTS v_query_stats;";

    /// <summary>
    /// V122: the PostgreSQL Deadlocks and Blocking count thresholds (#3444), separate from SQL Server's because the
    /// engines count different things (#3017, #3638). No CHECK: write bound plus read-side clamp.
    /// </summary>
    private const string V122Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pg_deadlock_count_threshold integer NOT NULL DEFAULT 1;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pg_blocking_count_threshold integer NOT NULL DEFAULT 1;";

    /// <summary>
    /// V123: the fleet sweep state store (#3466). The DDL is <see cref="FleetSweepStore.CreateTablesSql"/>. No Lite
    /// twin.
    /// </summary>
    private const string V123Sql = FleetSweepStore.CreateTablesSql;

    /// <summary>
    /// V124: the fleet sweep cadence knobs (#3466). No CHECK: the write bound, save gate and read-side clamp hold the
    /// range.
    /// </summary>
    private const string V124Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS fleet_sweep_enabled boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS fleet_sweep_interval_minutes integer NOT NULL DEFAULT 60;";

    /// <summary>
    /// V125: the optional per-collector database allow-list (#3477). NULL falls through per-server, then fleet-wide,
    /// then unscoped. An empty array stops the fall-through. <c>excludedDatabases</c> still wins.
    /// </summary>
    private const string V125Sql = @"
ALTER TABLE config.config_collector_schedules
    ADD COLUMN IF NOT EXISTS databases text[];";

    /// <summary>
    /// V126: the Store Disk Pressure warning's free-GB floor (#3528), so a large volume at a low percent does not
    /// page. 0 restores percent only. Non-zero on upgrade, unlike V122, because the untouched alert firing is the
    /// defect.
    /// </summary>
    private const string V126Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS self_disk_free_warn_gb integer NOT NULL DEFAULT 50;";

    /// <summary>
    /// V127: <c>sample_interval_seconds</c> on <c>wait_stats</c>, <c>file_io_stats</c>, <c>latch_stats</c> and
    /// <c>spinlock_stats</c> (#3540). Interval 0 marks "no delta knowable", so a restart zero is not read as idle.
    /// NULL (old rows) falls back to LAG over <c>collection_time</c>. Views are refreshed because <c>SELECT *</c> is
    /// frozen (V14). <c>wait_stats_baseline</c> is untouched: rebuilding the aggregate loses history raw cannot refill
    /// (#3527, #2007).
    /// </summary>
    private const string V127Sql = @"
ALTER TABLE collect.wait_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.file_io_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.latch_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.spinlock_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the four passthroughs would keep serving
   the pre-V127 column list forever — the V14 lesson, restated by V80 and V81. Appending is the one
   alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_wait_stats AS SELECT * FROM collect.wait_stats;
CREATE OR REPLACE VIEW collect.v_file_io_stats AS SELECT * FROM collect.file_io_stats;
CREATE OR REPLACE VIEW collect.v_latch_stats AS SELECT * FROM collect.latch_stats;
CREATE OR REPLACE VIEW collect.v_spinlock_stats AS SELECT * FROM collect.spinlock_stats;";

    /// <summary>
    /// V128: completes V127 (#3540): <c>sample_interval_seconds</c> on four tables and the statement offsets on
    /// <c>query_stats</c>. No backfill: a backfilled offset pair would build a delta key nothing presents. The offsets
    /// are the DMV's raw byte offsets (<c>-1</c> is end of batch) and are never normalized. <c>v_query_stats</c> is
    /// dropped and re-created because the columns land mid-list, which <c>CREATE OR REPLACE VIEW</c> refuses.
    /// </summary>
    private const string V128Sql = @"
ALTER TABLE collect.procedure_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.memory_grant_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.pg_wait_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;
ALTER TABLE collect.pg_statement_stats
    ADD COLUMN IF NOT EXISTS sample_interval_seconds integer;

/* The delta key's two halves that were never stored. BYTE offsets into the batch's nvarchar text
   (a character position is offset / 2); statement_end_offset = -1 means ""to the end of the batch"";
   stored raw, -1 included, because the key string carries the raw values. */
ALTER TABLE collect.query_stats
    ADD COLUMN IF NOT EXISTS statement_start_offset integer;
ALTER TABLE collect.query_stats
    ADD COLUMN IF NOT EXISTS statement_end_offset integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough would keep serving the
   pre-V128 column list forever — the V14 lesson, restated by V80, V81 and V127. The other three interval
   tables have no v_ view. */
CREATE OR REPLACE VIEW collect.v_memory_grant_stats AS SELECT * FROM collect.memory_grant_stats;

/* v_query_stats is the payload-RESOLVING view (#1767), and its two new columns land ahead of the digest
   columns — mid-list, which CREATE OR REPLACE VIEW refuses. Dropped here; the ladder entry concatenates
   the regenerated resolving definition after the pre-adds, the V51/V121 idiom. */
DROP VIEW IF EXISTS collect.v_query_stats;";

    /// <summary>
    /// V129: <c>collect.pg_log_events</c>, classified server-log events (#3601). <c>raw_line_hash</c> dedupes the
    /// overlapping <c>pg_read_file</c> tail. It is not secret-safe, so no read surface returns it (#3996, #4004). The
    /// statement is never stored, only a redacted fingerprint, and DETAIL and CONTEXT SQL is normalized (#3920,
    /// #3944). Columns after <c>raw_line_hash</c> are V130's, repeated here for fresh stores (V101 rule).
    /// </summary>
    private const string V129Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_log_events (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    occurred_at timestamp,
    family text,
    severity text,
    sqlstate text,
    database_name text,
    user_name text,
    application_name text,
    pid integer,
    message text,
    detail text,
    context text,
    statement_fingerprint text,
    raw_line_hash text,
    relation_name text,
    bytes bigint,
    duration_ms bigint,
    pages_removed bigint,
    pages_remaining bigint,
    tuples_removed bigint,
    tuples_remaining bigint,
    buffer_hits bigint,
    buffer_misses bigint,
    buffer_dirtied bigint,
    wal_records bigint,
    wal_bytes bigint,
    is_analyze boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_log_events_time
    ON collect.pg_log_events(server_id, collection_time);";

    /// <summary>
    /// V130: family-specific columns on <c>collect.pg_log_events</c> (#3602, #3603), on the event row to avoid sibling
    /// tables with their own dedupe and retention. <c>family</c> says which can be non-null. No backfill. V129's
    /// CREATE carries them for fresh stores (V101 rule).
    /// </summary>
    private const string V130Sql = @"
ALTER TABLE collect.pg_log_events
    ADD COLUMN IF NOT EXISTS relation_name text,
    ADD COLUMN IF NOT EXISTS bytes bigint,
    ADD COLUMN IF NOT EXISTS duration_ms bigint,
    ADD COLUMN IF NOT EXISTS pages_removed bigint,
    ADD COLUMN IF NOT EXISTS pages_remaining bigint,
    ADD COLUMN IF NOT EXISTS tuples_removed bigint,
    ADD COLUMN IF NOT EXISTS tuples_remaining bigint,
    ADD COLUMN IF NOT EXISTS buffer_hits bigint,
    ADD COLUMN IF NOT EXISTS buffer_misses bigint,
    ADD COLUMN IF NOT EXISTS buffer_dirtied bigint,
    ADD COLUMN IF NOT EXISTS wal_records bigint,
    ADD COLUMN IF NOT EXISTS wal_bytes bigint,
    ADD COLUMN IF NOT EXISTS is_analyze boolean;";

    /// <summary>
    /// V131: <c>config.config_notification_routes</c>, sparse per-family channel routes (#3598). Empty string means
    /// inherit <c>config_notification</c>. <c>configured_channels</c> is a STORED generated column, so <c>viewer</c>
    /// and <c>mcp</c> see which channels are set without the secret URLs. Its expression must be IMMUTABLE. No GRANT
    /// here: provisioning carves the role columns (mirrored in <c>Darling/tools/provision-roles.sql</c>).
    /// </summary>
    private const string V131Sql = @"
CREATE TABLE IF NOT EXISTS config.config_notification_routes (
    route_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    metric_match text NOT NULL,
    teams_url text NOT NULL DEFAULT '',
    slack_url text NOT NULL DEFAULT '',
    generic_url text NOT NULL DEFAULT '',
    pagerduty_routing_key text NOT NULL DEFAULT '',
    smtp_recipients text NOT NULL DEFAULT '',
    configured_channels text[] GENERATED ALWAYS AS (array_remove(ARRAY[
        CASE WHEN teams_url <> '' THEN 'Teams' END,
        CASE WHEN slack_url <> '' THEN 'Slack' END,
        CASE WHEN generic_url <> '' THEN 'Generic' END,
        CASE WHEN pagerduty_routing_key <> '' THEN 'PagerDuty' END,
        CASE WHEN smtp_recipients <> '' THEN 'Email' END], NULL)) STORED,
    enabled boolean NOT NULL DEFAULT TRUE,
    modified_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    CONSTRAINT ck_config_notification_routes_metric_match CHECK (btrim(metric_match) <> '')
);

DROP TRIGGER IF EXISTS trg_bump_notification_routes ON config.config_notification_routes;
CREATE TRIGGER trg_bump_notification_routes
    AFTER INSERT OR UPDATE OR DELETE ON config.config_notification_routes
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V132: <c>cntr_type</c> on <c>perfmon_stats</c> (#3653, #3702), so readers can tell counts from levels
    /// (differencing a level reads a drop as a reset). Gauges (<c>65792</c>) store NULL delta and interval. Readers
    /// must not divide the average/fraction family's delta. NULL (old rows) is <c>counter_kind: null</c> or the
    /// viewer's name guess. No DEFAULT: it would rewrite compressed segments. See
    /// <c>PerformanceMonitor.Common.PerfmonCounterTypes</c>.
    /// </summary>
    private const string V132Sql = @"
ALTER TABLE collect.perfmon_stats
    ADD COLUMN IF NOT EXISTS cntr_type integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough would keep serving the
   pre-V132 column list forever — the V14 lesson, restated by V80, V81, V127 and V128. Appending is the one
   alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_perfmon_stats AS SELECT * FROM collect.perfmon_stats;";

    /// <summary>
    /// V133: <c>numbackends</c> on <c>pg_database_stats</c> and <c>sampled_ms</c> on <c>pg_wait_sampling</c> (#3691).
    /// NULL means not sampled. The service-side sampler (#3604) sees part of each cycle, so
    /// <c>samples × period / window</c> understates the wait rate. The extension arm writes NULL. Appended last (V101
    /// rule). No Lite twin.
    /// </summary>
    private const string V133Sql = @"
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS numbackends integer;

ALTER TABLE collect.pg_wait_sampling
    ADD COLUMN IF NOT EXISTS sampled_ms integer;";

    /// <summary>
    /// V134: <c>sample_time_utc</c> on CPU stats and <c>time_zone_id</c> on server properties (#3653, #3231). Lite
    /// twin: v63. <c>sample_time</c> stays the monitored server's local clock: it is the collector's watermark and the
    /// CPU alert gate's observation identity (#3282). A per-server offset is an hour wrong around DST (#1262), so UTC
    /// is stored per sample. <c>time_zone_id</c> exists on SQL Server 2022+ and Azure SQL only. NULL means only the
    /// offset is known. No backfill: the offset in force at old samples was never recorded.
    /// </summary>
    private const string V134Sql = @"
ALTER TABLE collect.cpu_utilization_stats
    ADD COLUMN IF NOT EXISTS sample_time_utc timestamp;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough would keep serving the
   pre-V134 column list forever — the V14 lesson, restated by V80, V81, V127, V128 and V132. Appending is
   the one alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_cpu_utilization_stats AS SELECT * FROM collect.cpu_utilization_stats;

/* server_properties has no v_ passthrough (V16), so this ALTER stands alone. */
ALTER TABLE collect.server_properties
    ADD COLUMN IF NOT EXISTS time_zone_id text;";

    /// <summary>
    /// V135: the Long-Running Query alert's excluded program prefixes and logins (#3653), applied by
    /// <c>LongRunningQueryExclusions</c> ahead of the row cap. A cleared list is an empty array and nothing re-seeds
    /// it. <c>StoreConfigProvider</c> must read every column it selects, or an unread column resets the knob at worker
    /// start.
    /// </summary>
    private const string V135Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS long_running_query_excluded_program_name_prefixes text[] NOT NULL
        DEFAULT ARRAY['SQLAgent - TSQL JobStep']::text[];
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS long_running_query_excluded_logins text[] NOT NULL
        DEFAULT ARRAY['NT AUTHORITY\SYSTEM', 'NT AUTHORITY\NETWORK SERVICE']::text[];";

    /// <summary>
    /// V136: <c>collect.pg_database_size_stats</c> and six host memory columns on <c>collect.pg_cpu_utilization</c>
    /// (#3691). Memory sits on the CPU row because another hypertable would change
    /// <c>TimescaleSupport.CompressionPhaseBandMinutes</c> (#3035, #3044, #3107). <c>size_bytes</c> is NULL, never 0,
    /// where the role cannot size a database, and <c>total_bytes</c> is NULL when any size is. No memory row reads as
    /// <c>unavailable</c>. No Lite twin.
    /// </summary>
    private const string V136Sql = @"
CREATE TABLE IF NOT EXISTS collect.pg_database_size_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    size_bytes bigint,
    total_bytes bigint,
    is_template boolean,
    allows_connections boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_database_size_stats_time
    ON collect.pg_database_size_stats(server_id, collection_time);

ALTER TABLE collect.pg_cpu_utilization
    ADD COLUMN IF NOT EXISTS memory_total_bytes bigint,
    ADD COLUMN IF NOT EXISTS memory_free_bytes bigint,
    ADD COLUMN IF NOT EXISTS memory_cached_bytes bigint,
    ADD COLUMN IF NOT EXISTS memory_buffers_bytes bigint,
    ADD COLUMN IF NOT EXISTS memory_active_bytes bigint,
    ADD COLUMN IF NOT EXISTS configured_memory_bytes bigint;";

    /// <summary>
    /// V137: (a) Query Store capture modes (#3796, #3797), (b) <c>analysis_uncorroborated_route</c> (#3712), (c) TOAST
    /// bytes (#3783), (d) the store's checkpointer deltas (#3783, #3802, #3745). Lite twin: (a) only, schema v64. (a)
    /// is the DMV's <c>*_desc</c> spelling. <c>wait_stats_capture_mode_desc</c> is 2017+, so NULL means "engine
    /// predates the option", never <c>OFF</c>. (b) is tri-state: NULL defers to the file setting. It has a CHECK
    /// because <c>FindingRouting.TryParseRoute</c> reads a misspelled value as "no opinion", turning a page back into
    /// the digest. (c) <c>toast_live_bytes</c> is NULL on purpose (no cheap accurate measure), so a reader never
    /// derives it from the total. (d) deltas need the previous run, so other <c>object_kind</c> rows hold NULL.
    /// <c>store_metrics</c> stays a plain table because it measures the hypertables. (a)'s columns are also in V76's
    /// CREATE (V101 rule).
    /// </summary>
    private const string V137Sql = @"
ALTER TABLE collect.query_store_health
    ADD COLUMN IF NOT EXISTS query_capture_mode text,
    ADD COLUMN IF NOT EXISTS wait_stats_capture_mode text;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough would keep serving the
   pre-V137 column list forever — the V14 lesson, restated by V80, V81, V127, V128, V132 and V134. Appending
   is the one alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_query_store_health AS SELECT * FROM collect.query_store_health;

/* config_alert_settings has no v_ passthrough (V17), so this ALTER stands alone. Nullable on purpose and
   nothing fills it: NULL is a value here (not set in the store; the file-level knob governs), which is what
   every existing store reads the morning after the upgrade. */
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS analysis_uncorroborated_route text;

/* The CHECK the numeric knobs on this row do without: a route has no clamp, and an unrecognised
   spelling would read as the shipped route rather than as an error. V62's guard, because ADD CONSTRAINT
   has no IF NOT EXISTS. */
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'config_alert_settings_analysis_uncorroborated_route_check'
    ) THEN
        ALTER TABLE config.config_alert_settings
            ADD CONSTRAINT config_alert_settings_analysis_uncorroborated_route_check
            CHECK (analysis_uncorroborated_route IS NULL OR analysis_uncorroborated_route IN ('digest', 'page'));
    END IF;
END $$;

/* store_metrics is a plain table with no v_ passthrough (V53), so this ALTER stands alone too. The first two
   are filled only on object_kind = 'dimension' rows; toast_live_bytes is written NULL until the maintainer
   decides how live bytes are measured (the rung doc carries the rig numbers). The last three belong to the
   object_kind = 'checkpointer' row #3783's code half will write — deltas since the previous run of the
   checkpointer's write-phase ms, sync-phase ms and requested-checkpoint count — and are NULL until then. */
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS toast_bytes bigint,
    ADD COLUMN IF NOT EXISTS toast_live_bytes bigint,
    ADD COLUMN IF NOT EXISTS checkpoint_write_ms bigint,
    ADD COLUMN IF NOT EXISTS checkpoint_sync_ms bigint,
    ADD COLUMN IF NOT EXISTS checkpoints_requested bigint;";

    /// <summary>
    /// V138: <c>database_name</c> and <c>role_name</c> on <c>collect.pg_server_config</c> (#3691), for
    /// <c>pg_db_role_setting</c> overrides that <c>pg_settings</c> hides. Server-wide rows leave both NULL. Every
    /// latest-snapshot read must filter <c>database_name IS NULL AND role_name IS NULL</c>, or an override row shadows
    /// the server value or throws on a duplicate key. Columns are appended last, so V102's CREATE carries them too.
    /// </summary>
    private const string V138Sql = @"
/* Nullable, no DEFAULT, no backfill: catalog-only on a compressed hypertable (the V127/V128/V132/V133/V134/
   V137 shape on 2.28.1), and NULL already means what every pre-rung row is — a server-wide pg_settings row.
   pg_server_config has no v_ passthrough (V102 creates none, PgSchemaGenerator.AllPassthroughViews agrees),
   so the V14 frozen-column-list refresh does not apply here. Appended LAST, matching the collector's payload
   order, so the positional COPY writer and an upgraded store's column order agree. */
ALTER TABLE collect.pg_server_config
    ADD COLUMN IF NOT EXISTS database_name text,
    ADD COLUMN IF NOT EXISTS role_name text;";

    /// <summary>
    /// V139: <c>postmaster_start_time</c> on the checkpointer row and <c>pg_write_stats</c> (#3955). Shutdown
    /// checkpoints count as requested and survive restarts, so <see cref="PostmasterRestart"/> judges nothing across a
    /// restart (#3783). Naive UTC via <c>AT TIME ZONE 'UTC'</c>, never <c>::timestamp</c> (session zone). No Lite
    /// twin.
    /// </summary>
    private const string V139Sql = @"
/* store_metrics is a plain table with no v_ passthrough (V53). Filled on the object_kind = 'checkpointer' row only,
   NULL on every other kind by the table's per-kind convention. Nullable, no DEFAULT, no backfill: a pre-rung row
   cannot know which postmaster wrote it, and NULL is what the restart rule reads as no evidence. */
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS postmaster_start_time timestamp;

/* pg_write_stats is a compressed hypertable on the fleet; a nullable, default-less ADD COLUMN is catalog-only there
   (the V127/V128/V133/V137/V138 shape). No v_ passthrough, so no view refresh. Appended LAST, matching the
   collector's payload order, so the positional COPY writer and an upgraded store's column order agree. */
ALTER TABLE collect.pg_write_stats
    ADD COLUMN IF NOT EXISTS postmaster_start_time timestamp;";

    /// <summary>
    /// V140: <c>checkpoints_timed</c> on the store's checkpointer row (#4037), so sync time is judged per checkpoint
    /// against <see cref="DarlingSelfAlertEvaluator.CheckpointSyncBarMs"/> and not on the interval's sum (#3783).
    /// NULL reads as unmeasured, not zero.
    /// </summary>
    private const string V140Sql = @"
/* store_metrics is a plain table with no v_ passthrough (V53). Filled on the object_kind = 'checkpointer' row
   only, NULL on every other kind by the table's per-kind convention. Nullable, no DEFAULT, no backfill: a
   pre-rung row cannot know how many checkpoints were timed, and NULL is what the average-per-checkpoint rule
   reads as unmeasured rather than zero. */
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS checkpoints_timed bigint;";

    /// <summary>
    /// V141 (#3691): <c>collect.analysis_collection_caveats</c>, the fact families an analysis pass could not read, so
    /// the Viewer can say so (<c>CollectionCaveatLedger</c> is per-process). A successful read deletes the row. Not a
    /// collector table. <c>CollectionCaveatStore.PruneAsync</c> reaps rows of servers the pass stops analyzing.
    /// </summary>
    private const string V141Sql = @"
CREATE TABLE IF NOT EXISTS collect.analysis_collection_caveats
(
    server_id integer NOT NULL,
    family text NOT NULL,
    reason text NOT NULL,
    first_seen_utc timestamp NOT NULL,
    last_seen_utc timestamp NOT NULL,
    CONSTRAINT pk_analysis_collection_caveats PRIMARY KEY (server_id, family)
);";

    /// <summary>
    /// V142 (#4196): the index for the anomaly detector's latest-two-snapshots read. The older indexes put other
    /// columns between <c>server_id</c> and <c>collection_time</c>. CONCURRENTLY is refused on a hypertable, and rungs
    /// run in a transaction. The <c>ShareLock</c> stays short because only about a day of chunks is uncompressed.
    /// </summary>
    private const string V142Sql = @"
CREATE INDEX IF NOT EXISTS idx_index_object_stats_server_time ON collect.index_object_stats (server_id, collection_time DESC);";

    /// <summary>
    /// V143: the latest Query Store snapshot per interval (#3953), so PLAN_REGRESSION does not dedupe raw on every
    /// pass. The unique index is <c>NULLS NOT DISTINCT</c> (PostgreSQL 15+) because <c>replica_role</c> is NULL off an
    /// availability group. Types mirror raw's, so it never refuses a row raw accepted. <c>fillfactor = 50</c> keeps
    /// refreshes HOT. A failed apply rolls back to a savepoint, queues in <c>..._pending</c> and replays. That server
    /// reads raw meanwhile. Readers use the table only where <c>..._coverage</c> covers what raw would read.
    /// </summary>
    private const string V143Sql = @"
/* One row per Regular Query Store interval identity: the raw dedup's GROUP BY plus server_id. Types and nullability
   mirror query_store_stats exactly, so no row raw accepts can be refused here. fillfactor 50 keeps the open
   interval's refreshes HOT (measured, #3953). */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_latest
(
    server_id integer NOT NULL,
    database_name text,
    query_id bigint,
    plan_id bigint,
    replica_role text,
    runtime_stats_interval_id bigint,
    first_execution_time timestamp NOT NULL,
    collection_time timestamp NOT NULL,
    query_plan_hash text,
    query_hash text,
    execution_count bigint,
    avg_cpu_time_us bigint,
    avg_duration_us bigint,
    last_execution_time timestamp,
    is_forced_plan boolean,
    force_failure_count bigint,
    query_text text
)
WITH (fillfactor = 50);

/* NULLS NOT DISTINCT: replica_role is NULL off an availability group, and a NULL-role re-collection must update its
   row, not insert a second one. Column order is the writer's locality, not the reader's. */
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_store_interval_latest
ON collect.query_store_interval_latest
(
    server_id,
    database_name,
    runtime_stats_interval_id,
    plan_id,
    query_id,
    replica_role,
    first_execution_time
)
NULLS NOT DISTINCT;

/* Per server: every raw snapshot at or after filled_since is represented (except the pending batches), and
   applied_through is the newest batch accounted for. */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_latest_coverage
(
    server_id integer NOT NULL,
    filled_since timestamp NOT NULL,
    applied_through timestamp NOT NULL,
    CONSTRAINT pk_query_store_interval_latest_coverage PRIMARY KEY (server_id)
);

/* One row per raw batch whose apply failed; it commits with that batch's raw rows, and the next apply for the
   server replays it. Empty in steady state. */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_latest_pending
(
    server_id integer NOT NULL,
    collection_time timestamp NOT NULL,
    database_name text NOT NULL,
    recorded_at timestamp NOT NULL,
    failure text,
    CONSTRAINT pk_query_store_interval_latest_pending PRIMARY KEY (server_id, collection_time, database_name)
);";

    /// <summary>
    /// V144 (#4211): history for <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalReconciler"/>: rung
    /// changes and per-run WAL volume. Never purged: <c>MAX(changed_at)</c> holds
    /// <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalPlanner.MinimumDaysBetweenMoves"/> across
    /// restarts. Plain tables outside <c>CollectorCatalog.All</c>, as store self-telemetry.
    /// </summary>
    private const string V144Sql = @"
CREATE TABLE IF NOT EXISTS collect.raw_chunk_interval_rung_history
(
    changed_at timestamp NOT NULL,
    table_name text NOT NULL,
    from_interval_hours integer NOT NULL,
    to_interval_hours integer NOT NULL,
    reason text NOT NULL,
    ingest_bytes_per_hour double precision NOT NULL,
    budget_bytes double precision NOT NULL,
    store_total_bytes double precision NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_chunk_interval_rung_history_table_time
    ON collect.raw_chunk_interval_rung_history(table_name, changed_at DESC);

CREATE TABLE IF NOT EXISTS collect.raw_chunk_interval_reconcile_runs
(
    run_at timestamp NOT NULL,
    wal_bytes numeric
);

CREATE INDEX IF NOT EXISTS idx_raw_chunk_interval_reconcile_runs_time
    ON collect.raw_chunk_interval_reconcile_runs(run_at);";

    /// <summary>
    /// V145: the latest snapshot per Query Store interval with every outcome (#3953, #5809), shaped like V143's
    /// tables. Retention is the service sweep on <c>first_execution_time</c>
    /// (<c>QueryStoreIntervalWideRetentionDays</c>). The identity adds <c>execution_type_desc</c>. No secondary index:
    /// a window index took HOT updates to 0%.
    /// </summary>
    private const string V145Sql = @"
/* One row per Query Store interval identity, every outcome. Types and nullability mirror query_store_stats except
   first_execution_time, which stays NOT NULL here (M2, ruled): the writer's IS NOT NULL filter and coverage-reset
   safeguard mean the table never silently drops a row raw accepted. fillfactor 50 keeps the open interval's
   refreshes HOT, as V143's. */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_wide
(
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    query_id bigint,
    plan_id bigint,
    execution_type_desc text,
    first_execution_time timestamp NOT NULL,
    last_execution_time timestamp,
    module_name text,
    query_text text,
    query_hash text,
    execution_count bigint,
    avg_duration_us bigint,
    min_duration_us bigint,
    max_duration_us bigint,
    avg_cpu_time_us bigint,
    min_cpu_time_us bigint,
    max_cpu_time_us bigint,
    avg_logical_io_reads bigint,
    min_logical_io_reads bigint,
    max_logical_io_reads bigint,
    avg_logical_io_writes bigint,
    min_logical_io_writes bigint,
    max_logical_io_writes bigint,
    avg_physical_io_reads bigint,
    min_physical_io_reads bigint,
    max_physical_io_reads bigint,
    avg_clr_time_us bigint,
    min_clr_time_us bigint,
    max_clr_time_us bigint,
    min_dop bigint,
    max_dop bigint,
    avg_query_max_used_memory bigint,
    min_query_max_used_memory bigint,
    max_query_max_used_memory bigint,
    avg_rowcount bigint,
    min_rowcount bigint,
    max_rowcount bigint,
    avg_num_physical_io_reads bigint,
    min_num_physical_io_reads bigint,
    max_num_physical_io_reads bigint,
    avg_log_bytes_used bigint,
    min_log_bytes_used bigint,
    max_log_bytes_used bigint,
    avg_tempdb_space_used bigint,
    min_tempdb_space_used bigint,
    max_tempdb_space_used bigint,
    plan_type text,
    plan_forcing_type text,
    is_forced_plan boolean,
    force_failure_count bigint,
    last_force_failure_reason text,
    compatibility_level integer,
    query_plan_hash text,
    replica_role text,
    runtime_stats_interval_id bigint,
    interval_start_time_utc timestamp
)
WITH (fillfactor = 50);

/* NULLS NOT DISTINCT, same reason as V143's: replica_role is NULL off an availability group. execution_type_desc
   joins the identity because this table, unlike V143's, holds every outcome. No secondary index (F1, measured). */
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_store_interval_wide
ON collect.query_store_interval_wide
(
    server_id,
    database_name,
    runtime_stats_interval_id,
    plan_id,
    query_id,
    replica_role,
    first_execution_time,
    execution_type_desc
)
NULLS NOT DISTINCT;

/* Column-for-column copy of V143's coverage table: this table's own claim, independent of V143's. */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_wide_coverage
(
    server_id integer NOT NULL,
    filled_since timestamp NOT NULL,
    applied_through timestamp NOT NULL,
    CONSTRAINT pk_query_store_interval_wide_coverage PRIMARY KEY (server_id)
);

/* Column-for-column copy of V143's pending table: one row per raw batch whose apply to THIS table failed. */
CREATE TABLE IF NOT EXISTS collect.query_store_interval_wide_pending
(
    server_id integer NOT NULL,
    collection_time timestamp NOT NULL,
    database_name text NOT NULL,
    recorded_at timestamp NOT NULL,
    failure text,
    CONSTRAINT pk_query_store_interval_wide_pending PRIMARY KEY (server_id, collection_time, database_name)
);";

    /// <summary>
    /// V146: <c>collect.managed_conf_verdicts</c> (#4215, #4251), written by the owner connection at each service
    /// start. Stored, not checked live, because <c>mcp</c> and <c>viewer</c> cannot read <c>pg_file_settings</c> or
    /// <c>sourcefile</c>. DELETE-then-INSERT, so a key that stops being owned does not linger. Naive UTC via
    /// <c>AT TIME ZONE 'UTC'</c> (V139).
    /// </summary>
    private const string V146Sql = @"
CREATE TABLE IF NOT EXISTS collect.managed_conf_verdicts
(
    setting_name text NOT NULL,
    current_value text NOT NULL,
    derived_value text NOT NULL,
    source_description text NOT NULL,
    source_file text,
    source_line integer,
    verdict text NOT NULL,
    detail text,
    computed_at timestamp NOT NULL,
    postmaster_start_time timestamp NOT NULL,
    CONSTRAINT pk_managed_conf_verdicts PRIMARY KEY (setting_name)
);";

    /// <summary>
    /// V147: raises the shipped default of <c>config.config_service.compose_statement_timeout_seconds</c> from 15 to
    /// 60 (#4442) and moves only rows still at 15. An operator-set value such as 45 stays, and a row at 15 cannot be
    /// told from untouched.
    /// </summary>
    private const string V147Sql = @"
ALTER TABLE config.config_service ALTER COLUMN compose_statement_timeout_seconds SET DEFAULT 60;
UPDATE config.config_service SET compose_statement_timeout_seconds = 60 WHERE compose_statement_timeout_seconds = 15;";

    /// <summary>
    /// V148: <c>collect.read_latency</c>, the hourly histogram of read durations (#4442). Outside
    /// <c>CollectorCatalog.All</c>. <c>bucket_counts</c> has a fixed length
    /// (<c>ReadLatencyAccumulator.BucketUpperBoundsMs</c>), so rows sum element-wise across releases.
    /// </summary>
    private const string V148Sql = @"
CREATE TABLE IF NOT EXISTS collect.read_latency
(
    metric_time timestamp NOT NULL,
    surface text NOT NULL,
    route text NOT NULL,
    outcome text NOT NULL,
    run_count integer NOT NULL,
    total_ms bigint NOT NULL,
    max_ms bigint NOT NULL,
    bucket_counts bigint[] NOT NULL,
    PRIMARY KEY (metric_time, surface, route, outcome)
);

CREATE INDEX IF NOT EXISTS idx_read_latency_time
    ON collect.read_latency(metric_time);";

    /// <summary>
    /// V149 (#4250): makes the Query Store liveness touch HOT: drops the <c>last_seen</c> indexes and sets
    /// <c>fillfactor = 90</c>. Only the two prunes read <c>last_seen</c> and neither needs the index. Not
    /// CONCURRENTLY, which cannot run in the rung's transaction. Fillfactor applies to newly written pages only.
    /// </summary>
    private const string V149Sql = @"
DROP INDEX IF EXISTS collect.idx_query_store_plan_map_last_seen;
DROP INDEX IF EXISTS collect.idx_query_store_text_last_seen;
ALTER TABLE collect.query_store_plan_map SET (fillfactor = 90);
ALTER TABLE collect.query_store_text SET (fillfactor = 90);";

    /// <summary>
    /// V150: indexes for the newest-run read <c>DarlingWorker.ReadCollectorWatermarksSql</c> and the Viewer's Job
    /// History (#4469, #4477). Plain <c>CREATE INDEX</c> (as V149) because <c>timescaledb.transaction_per_chunk</c>
    /// cannot run inside the rung's transaction. Each build takes a <c>ShareLock</c> that blocks writes.
    /// <c>PgSchemaGenerator</c> builds neither.
    /// </summary>
    private const string V150Sql = @"
CREATE INDEX IF NOT EXISTS idx_collection_log_watermark
    ON collect.collection_log (server_id, collector_name, collection_time DESC);
CREATE INDEX IF NOT EXISTS idx_job_history_server_run
    ON collect.job_history (server_id, run_datetime DESC, instance_id DESC);";

    /// <summary>
    /// V151: <c>group_id</c> on the AG tables (#4475), appended last. <see cref="AgTopology.CountDistinctGroups"/>
    /// groups by it, so two secondaries sharing no replica name still count as one AG. NULL falls back to the name
    /// rule.
    /// </summary>
    private const string V151Sql = @"
ALTER TABLE collect.ag_replica_states
    ADD COLUMN IF NOT EXISTS group_id text;

ALTER TABLE collect.ag_database_replica_states
    ADD COLUMN IF NOT EXISTS group_id text;";
}
