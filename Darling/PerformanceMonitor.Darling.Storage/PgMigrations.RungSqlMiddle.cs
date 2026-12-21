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
    /// V269 (#8881): the tempdb LOG's space and what holds it, on <c>collect.tempdb_stats</c>, for the TempDB Log Space alert and
    /// <c>get_tempdb_trend</c>. A tempdb log that fills stops every session that writes to tempdb, and the data-file-only alert and
    /// finding gave no sign before error 9002.
    ///
    /// The same row carries the log, so a collection's data files and log share one clock and need no join. The log columns come from
    /// <c>tempdb.sys.dm_db_log_space_usage</c>, <c>sys.databases</c> (<c>log_reuse_wait_desc</c>) and <c>sys.dm_db_log_stats(2)</c>
    /// (<c>log_truncation_holdup_reason</c>). The <c>holder_*</c> columns name the oldest active tempdb transaction and are filled only
    /// while the log is at or above 50 percent used.
    ///
    /// Nullable, no DEFAULT, no backfill (V80 and V81's shape): NULL for older rows, an engine without the function and a holder below
    /// the bar. <b>Appended LAST</b> in the collector's payload order for the positional writer. The <c>CREATE OR REPLACE VIEW</c>
    /// re-expands <c>v_tempdb_stats</c>' pinned <c>SELECT *</c>, the V81 lesson.
    ///
    /// The alert's switch and bar are two more columns on <c>config.config_alert_settings</c>, V20's shape. The service replaces its
    /// alert settings from that row at every start, so a switch or bar that lived only in darling.json read its default. Both defaults
    /// match the engine's.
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
    /// V270 (#8882): <c>collect.database_size_stats.is_autogrow_all_files</c>, from <c>sys.filegroups.is_autogrow_all_files</c>: whether
    /// the file's filegroup grows its files together. Collected for tempdb's data files only, so NULL elsewhere, on SQL Server before
    /// 2016 and on older rows. Nullable <c>boolean</c>, no DEFAULT, no backfill (V241's shape). <b>Appended LAST</b> for the positional
    /// binary COPY. The trailing <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_database_size_stats</c>' pinned <c>SELECT *</c>. The rung
    /// also adds <c>config.config_alert_settings.tempdb_growth_fit_enabled</c>, the TempDB Growth Fit alert's switch
    /// (<c>boolean NOT NULL DEFAULT TRUE</c>), so the switch a Viewer saves is the one the service reads back at startup.
    /// </summary>
    private const string V270Sql = @"
ALTER TABLE collect.database_size_stats ADD COLUMN IF NOT EXISTS is_autogrow_all_files boolean;
CREATE OR REPLACE VIEW v_database_size_stats AS SELECT * FROM database_size_stats;
ALTER TABLE config.config_alert_settings ADD COLUMN IF NOT EXISTS tempdb_growth_fit_enabled boolean NOT NULL DEFAULT TRUE;";

    /// <summary>
    /// V276 (#9000): the Store Growth alert's settings on <c>config.config_alert_settings</c>: an enabled switch and two daily growth
    /// floors in GB, one for the whole store and one for a single object. The DEFAULTs fill the singleton row. A floor of 0 removes
    /// that floor. <c>self_store_growth_object_floor_gb</c> is the probe's sentinel, added LAST. Rolling back past this rung loses the
    /// alert and nothing else.
    /// </summary>
    private const string V276Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS self_store_growth_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS self_store_growth_floor_gb integer NOT NULL DEFAULT 5,
    ADD COLUMN IF NOT EXISTS self_store_growth_object_floor_gb integer NOT NULL DEFAULT 2;";

    /// <summary>
    /// V274 (#8978): <c>config.config_service.query_text_trigram_index_enabled</c> and <c>query_store_text_trigram_index_enabled</c>,
    /// the store's values of the two trigram text index options. Nullable boolean, no default: NULL means darling.json governs and a
    /// value overrides the file, read at the start of every index pass, so no restart. No GRANT (table-level SELECT and the admin role's
    /// table-level UPDATE cover them, and the managed-roles sweep grants the mcp role's column-level UPDATE for
    /// <c>update_service_flags</c>) and no trigger (config_version fires on any row update).
    /// <c>query_store_text_trigram_index_enabled</c> is the probe's sentinel, added LAST.
    /// </summary>
    private const string V274Sql = @"
ALTER TABLE config.config_service
    ADD COLUMN IF NOT EXISTS query_text_trigram_index_enabled boolean,
    ADD COLUMN IF NOT EXISTS query_store_text_trigram_index_enabled boolean;";

    /// <summary>
    /// V271 (#8884): the switches of the Instance Restarted and Memory Dumps alerts on <c>config.config_alert_settings</c>, each
    /// <c>boolean NOT NULL DEFAULT TRUE</c> so an existing store keeps both on. <c>memory_dumps_enabled</c> is the probe's sentinel,
    /// added LAST. An older build keeps both alerts on whatever the store holds.
    /// </summary>
    private const string V271Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS instance_restarted_enabled boolean NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS memory_dumps_enabled boolean NOT NULL DEFAULT TRUE;";


    /// <summary>
    /// V272 (#8798): column selectivity, for the <c>column_stats</c> collector (Darling only).
    ///
    /// <c>collect.column_stats_runs</c> is the run log, one row per database per run: a PLAIN table (<c>StaysPlainTable</c>) whose
    /// columns and index match <c>PgSchemaGenerator</c>'s output, so a fresh and an upgraded store agree. Its
    /// (database_name, history_key, collection_time) index serves the newest-run and writing-server lookups.
    ///
    /// <c>collect.column_stats</c> holds the CURRENT density vector rows, one per (statistic, leading-column prefix), replaced in place
    /// on a re-read. It carries names, densities, counts and update times, and no column value, histogram or filter expression. Rows are
    /// keyed by the HISTORY KEY, as the schema tables are ('server:' and the server id, or 'ag:' and the availability group id), so
    /// the replicas of a group share one set of rows and a new primary's reads replace the old primary's. <c>server_id</c> is
    /// provenance only. The primary key also serves the reads by table and the retention join. <c>collect.column_stats_state</c> is the
    /// per-server, per-database cursor. <c>last_updated</c> is <c>STATS_DATE</c> exactly as the monitored server returns it, in its
    /// local time, the value the change check compares, so a daylight saving shift never re-reads a database.
    /// <c>last_updated_utc</c> is the same instant in UTC, shown by <c>get_object_definition</c> as <c>stats_updated_at</c>.
    ///
    /// New tables, no grant (the <c>collect</c> schema carries blanket SELECT).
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
    /// V278 (#8865): the error-log facts on <c>collect.database_protection</c>, so CHECKDB can be judged per Availability Group replica
    /// from that replica's own error log. <b>Raw facts only</b>: how the log read went, whether the backfill reached the start of the
    /// retained logs, archives skipped, CHECKDB lines that did not parse, the newest completed CHECKDB the log shows and whether the
    /// database was readable on that replica. What they mean for the band is decided at read time. Nullable, no DEFAULT, no backfill:
    /// an older row carries NULL and bands as before. <b>Appended in the collector's payload order</b> for the positional binary COPY.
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
    /// V268 (#8784): object usage over a long window, for <c>get_object_usage</c>.
    ///
    /// <c>collect.index_object_stats.answering_server_name</c> is the <c>@@SERVERNAME</c> of the instance that answered. Through an
    /// availability group listener with read-only routing, the node behind one registration can change between collections, so the
    /// window read treats a change of node as a counter reset. Nullable <c>text</c>, no DEFAULT, no backfill (V250's shape).
    /// <b>Appended LAST</b> for the positional binary COPY. The <c>CREATE OR REPLACE VIEW</c> re-expands <c>v_index_object_stats</c>'
    /// pinned <c>SELECT *</c>. <c>is_memory_optimized</c> follows the same way: <c>sys.dm_db_index_usage_stats</c> holds no rows for a
    /// memory-optimized table, so the usage read has to know which tables its counters say nothing about.
    ///
    /// <c>collect.object_inventory</c> is <c>ObjectInventoryCollector</c>'s table, the daily list of procedures, functions and views
    /// per database (Darling only): PLAIN (<c>StaysPlainTable</c>), columns and index as <c>PgSchemaGenerator</c> outputs, plus a
    /// (server_id, database_name, collection_time) index that finds a database's newest capture by one seek.
    ///
    /// <c>collect.object_executions_daily</c> and its <c>_built</c>, <c>_databases</c> and <c>_retention</c> tables are the per-day
    /// module execution summary, its build record, the days each database was looked at and the retention its cleanup applies
    /// (<see cref="ObjectExecutionsDaily"/>), created empty. No grant.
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
    /// V297 (#8784 part 2): view usage from Query Store statement text.
    ///
    /// <c>collect.object_dependencies</c> is <c>ObjectDependenciesCollector</c>'s table, the daily dependency list per database from
    /// <c>sys.sql_expression_dependencies</c> (Darling only): PLAIN (<c>StaysPlainTable</c>), columns and index as
    /// <c>PgSchemaGenerator</c> outputs. The (server_id, database_name, collection_time) index finds a database's newest capture by one
    /// seek, and its partial twin on the rows that name another database lets the cross-database read skip the rest (#8784). Every
    /// read takes only the newest capture.
    ///
    /// <c>collect.object_references_daily</c> and its <c>_built</c> and <c>_databases</c> tables are the per-day summary of referenced
    /// names, its build record and the per-database statement counts (<see cref="ObjectReferencesDaily"/>), created empty. No grant.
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
    /// V235 (#7083): the blocking alert pages on blocked wait time. The shipped bars move: <c>blocking_count_threshold</c> 1 to 3,
    /// <c>blocking_wait_seconds_threshold</c> 0 (off) to 60 and <c>pg_blocking_count_threshold</c> 1 to 3. The column defaults change,
    /// and the one row a store has moves only where a column still holds the OLD default.
    ///
    /// Nothing recorded a chosen 1 or 0 as distinct from the default and a Settings save sends the whole row back, so a stored 1 or 0
    /// is usually the old default. An operator who set 1 on purpose is moved too and sets it back once (Settings, the web settings page
    /// or <c>update_alert_settings</c>). Any other value is a choice and is kept. Each column moves on its own. The UPDATE fires V17's
    /// statement trigger, which bumps <c>config_version</c> so a running service reloads the bars. Literals, because a migration's text
    /// is frozen at the version it ships in. An older build is unaffected apart from paging on the older rule.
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
    /// V227 (#6926): a threshold override can be held for a server tag. <c>config.config_threshold_overrides</c> gains the nullable
    /// <c>scope_tag_id</c> (a <c>config.server_tags</c> id), <c>server_id</c> becomes nullable, and a CHECK says exactly one of the two
    /// is set, so a stored row keeps its meaning. A tag row holds no database (CHECK). A second unique index keeps one value per tag and
    /// key, since V191's index is on <c>server_id</c> and NULLs never collide.
    ///
    /// <b>No foreign key on the tag, deliberately</b>, as V181 for a route: an override whose tag was deleted shows as orphaned and the
    /// service resolves it to nothing. A cascade would delete the person's setting and SET NULL would break the CHECK. The reload
    /// triggers of V191 and V181 already bump the config version. No GRANT: V191's table-level grants cover the column.
    /// <b>No Lite twin:</b> Lite has no overrides.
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
    /// V225 (#6894): <c>collect.servers.is_aws_rds</c>, whether the target is an Amazon RDS for SQL Server instance (the connect
    /// query's <c>DB_ID('rdsadmin') IS NOT NULL</c>), written on every connect. The collectors RDS gates off never run there, so
    /// without the column the read side could not say why they have no data and answered as if a setup step could fix it. NULL means no
    /// connect has stamped it (or a PostgreSQL target) and makes no claim. No backfill: a registration fills its own on its next
    /// connect. <c>collect.servers</c> is a registry, so no view refresh.
    /// </summary>
    private const string V225Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_aws_rds boolean;";

    /// <summary>
    /// V226 (#6893): <c>collect.servers.is_aws_rds_web_or_express</c>, whether that RDS instance is on the Web or Express edition
    /// (<c>SERVERPROPERTY('Edition')</c> with the RDS flag), written on every connect. RDS refuses every Extended Events session create
    /// on those editions, so the deadlock, blocked-process, client-timeout and long-query captures never run, and
    /// <c>SERVERPROPERTY('EngineEdition')</c> is 2 for both Web and Standard, so <c>sql_engine_edition</c> cannot say it. The read side
    /// answers with the edition limit instead of a setup step that cannot help. NULL makes no claim. No backfill, no view refresh.
    /// </summary>
    private const string V226Sql = @"
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_aws_rds_web_or_express boolean;";

    /// <summary>
    /// V228 (#6927): the blocking health band's four tiers on the alert settings row, beside the V120 deadlock ones. The defaults are
    /// the figures of <c>ServerHealthThresholds.BlockingWarnPerHour</c>, <c>BlockingCriticalPerHour</c>,
    /// <c>BlockingWarnWaitSeconds</c> and <c>BlockingCriticalWaitSeconds</c>, as literals because SQL text cannot name a C# constant.
    /// No CHECK ordering a pair's tiers, for V120's reason: the writers refuse critical below warn and a hand-edited row reads as
    /// written. Table-level grants cover the new columns.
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
    /// V229 (#6928): <c>config.config_notification_routes.severities</c>, a route's severity filter: <c>both</c> (the default, so every
    /// stored route keeps its effect), <c>critical</c> or <c>warning</c>, with a CHECK. An alert that is not Critical counts as Warning,
    /// except a recovery delivered as an alert of its own (Server Restored, AG Replica Reconnected), which is routed at the tier of the
    /// firing it closes. A route whose filter excludes an alert does not match it and matching goes on to the next route. No backfill
    /// and no view refresh: a registry table.
    /// Also <c>config.external_alert_state.fired_severities</c>, every severity an external alert sent during its open episode (comma
    /// separated), so its clear closes each tier's route incident. NULL on an episode already open reads as the newest severity alone.
    /// And <c>config.investigation_request_alerts.severity</c>, the tier each alert row of an agent request arrived at, so the
    /// agent-action gate re-resolves each alert's route at the tier dispatch used. NULL on an older row resolves with no tier.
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
    /// V230 (#7028): the two snapshot wait tiers of the blocking health band on the alert settings row, beside V228's four: warn and
    /// critical bars in seconds for the longest total blocked wait in one sampled snapshot, the measure the Blocking Wait Time alert
    /// reads. Both default to 0, which is off, as the alert's own bar. No CHECK, for V228's reason: the writers hold the range and the
    /// pair's order and a hand-edited row is clamped on read.
    /// </summary>
    private const string V230Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_warn_snapshot_wait_seconds double precision NOT NULL DEFAULT 0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS blocking_critical_snapshot_wait_seconds double precision NOT NULL DEFAULT 0;";

    /// <summary>
    /// V236 (#7083): <c>config.config_mute_rules.action</c>: <c>mute</c> (the default, so every stored rule keeps its effect) or
    /// <c>digest</c>, which holds a matching alert back from paging and records it as a digest row for the daily digest. A CHECK holds
    /// the two words. No GRANT (table-level grants cover a new column) and no trigger (the V117 reload beacon fires on any change). An
    /// older build ignores the column and would MUTE a digest rule's matches, so a rolled-back build silences what the operator meant
    /// to see in the digest.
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
    /// V231 (#7040): the repeat schedule of a mute rule on <c>config.config_mute_rules</c>. <c>recur_days</c> is a smallint bit mask
    /// (bit n = day of week n, Sunday = bit 0, NULL = every day), <c>recur_start_time</c> and <c>recur_end_time</c> are the daily window
    /// in the rule's zone (an end before the start crosses midnight), and <c>recur_time_zone</c> is the IANA id. Nullable, no default,
    /// no backfill: NULL times mean no schedule, so every stored rule keeps its effect. A CHECK holds the two times to both-null or
    /// both-set. No GRANT and no trigger, as V236. An older build ignores the columns and would mute a repeating rule at every hour.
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
    /// V232 (#7041): the scheduled Daily Health Report's four settings on the alert settings row: <c>daily_report_enabled</c> ships
    /// FALSE, <c>daily_report_send_at</c> is a local time of day, and <c>daily_report_time_zone</c> (an IANA id, NULL is the service
    /// host's zone) and <c>daily_report_title</c> (NULL is the default title) have no default. Table-level grants cover the columns.
    /// Catalog-only, no backfill.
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
    /// V233 (#6979): <c>config.config_notification_routes.report_notice</c>, whether a route posts a chat notice when an agent files its
    /// report on an investigation request: <c>off</c> (the default, so every stored route keeps its effect),
    /// <c>needs_person_or_change</c> (a needs_person verdict, or a request that made at least one agent change) or <c>all</c>. A CHECK
    /// holds the three words. No backfill, no view refresh: a registry table.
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
    /// V234 (#7076): <c>config.config_alert_log.alert_key</c>, the exact key of a store-wide alert whose rows are written under
    /// <c>server_id</c> 0 (Store Job Over Cadence, Retention Held, Raw Purge Over Horizon, Compose Rollup Hours Stuck and the Policy Job
    /// bands). Many keys share one metric name there, so only free text told them apart and a restart could not find an alert's own
    /// open row. Nullable, no default, catalog-only: older rows read NULL, so those alerts announce once after the upgrade. No GRANT.
    /// <b>No Lite twin</b>: Lite never writes these alerts.
    /// </summary>
    private const string V234Sql = @"
ALTER TABLE config.config_alert_log
    ADD COLUMN IF NOT EXISTS alert_key text;";

    /// <summary>
    /// V237 (#7107, child (a) of #6980): the people an administrator names, the identities that map a sign-in to one of them, and the
    /// grants that narrow what each may ask for, approve, undo or decide. Three new empty tables: <c>config.person</c>,
    /// <c>config.person_identity</c> (a kind and an external id, unique per kind: <c>web</c> is a signed-in web seat's owner key, the
    /// 43-character base64url hash of the issuer and <c>sub</c>, never the display name, and <c>slack</c> is <c>team id:user id</c>)
    /// and <c>config.person_grant</c> (a person, a scope copied from a route's, and a capability, with server action kinds for
    /// <c>request_level_3</c> and <c>approve</c>).
    ///
    /// <b>No gate reads a grant yet</b>, so no current path changes. A grant's server and tag carry a foreign key with
    /// <c>ON DELETE CASCADE</c>: a server id is a hash of its host, database and read-only flag, so a grant left behind by a removed
    /// server would apply again when the server is added back. The cascade runs as the table's owner, so removing a server or tag is
    /// never blocked. Three partial unique indexes keep one grant per person, capability and scope. They use <c>NULLS NOT DISTINCT</c>
    /// as earlier rungs do, which needs PostgreSQL 15 (the product minimum is 16).
    ///
    /// <b>Owner-only:</b> only the store owner writes them (<c>PersonDirectory</c> journals each change in the same transaction).
    /// Managed provisioning section 10e3 and <c>provision-roles.sql</c> step 3j3 take every privilege back from the four roles and
    /// give SELECT back, as for <c>config.config_server_actions</c>. The rung takes the writes back too, as V198 does, so a store whose
    /// provisioning has not run since the upgrade does not leave <c>admin</c> the default privileges' write privileges on the three
    /// tables and their identity sequences (a table's <c>REVOKE</c> does not reach them), from <c>PUBLIC</c> and each of the four roles
    /// that exists. The journal trigger's owner-only list is provisioning's, so the people events reach it when provisioning next runs.
    /// <b>No Lite twin</b>: Lite has no people.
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
    /// V238 (#7109, child (d1) of #6980): the approval core's store: two route columns and one table.
    ///
    /// <c>action_approval</c> (<c>off</c> or <c>required</c>) says whether a Level 3 action on the route needs a person's approval, and
    /// <c>approval_single_person</c> whether the person who asked may approve it. The column defaults to <c>required</c>, so a route
    /// raised to Level 3 later gets approval, and the backfill sets <c>off</c> only on rows at <c>agent_level = 3</c> today, so no route
    /// that acts now starts to wait. The backfill runs only in the statement that adds the column, so a re-run (a rewind) cannot turn
    /// approval off on a Level 3 route a person has since set to <c>required</c>.
    ///
    /// <c>config.agent_action_proposals</c> holds one proposed Level 3 action: the request, claim number and agent, the tool, the
    /// server, the parsed target (canonical JSON, its SHA-256 in <c>target_key</c>), the binding, the agent's reason, the state, the
    /// first of a person's two presses (who, when and the facts it showed, so the confirming press can be checked against it on any
    /// surface and across a restart), who decided it and the outcome. It holds no <c>agent_action</c> and no claim id, as the journal
    /// holds none. One live proposal (pending or approved) per request, tool and target (<c>uq_agent_action_proposals_live</c>), so a
    /// retry gets the same id. The request's foreign key cascades, as every other request table's does.
    ///
    /// <b>Owner-only</b> (the proposal store journals each state change in the same transaction). Managed provisioning section 10e4 and
    /// <c>provision-roles.sql</c> step 3j4 take every privilege back and give SELECT to <c>admin</c>, <c>viewer</c> and <c>web</c>, not
    /// <c>mcp</c>, because the binding holds statement text. The rung takes the writes back too, as V237 does. The table has no
    /// sequence. <b>No Lite twin</b>: Lite has no agent actions.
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
    /// V189 (#5867): <c>collect.query_store_compose_stamp_failures</c>, one row per hour whose last build threw, with its consecutive
    /// failures, last error and next attempt, so a build that cannot finish backs off to one attempt a day and
    /// <c>get_store_metrics</c> and the self-alert can show it (<see cref="QueryStoreComposeStamp.FailuresCreateSql"/>). A plain empty
    /// table, no GRANT. <b>No Lite twin.</b> A const, so the ladder reads it whatever the order of the static initializers.
    /// </summary>
    private const string V189Sql = QueryStoreComposeStamp.FailuresCreateSql;

    /// <summary>
    /// V114: the statistics ESTIMATE columns on <c>collect.pg_index_bloat</c>, and the retirement of the rotation cursor that the
    /// exact census needed (#3234).
    ///
    /// <b>ADD only.</b> The seven <c>pgstatindex</c> measurement columns stay and the collector writes them NULL: earlier exact
    /// measurements are history, and an on-request measurement needs somewhere to land. A NULL there means the row was ESTIMATED, not
    /// that an exact measurement came back empty, and the read keeps those apart.
    ///
    /// Every input of the estimate is stored (<c>index_pages</c>, <c>table_rows</c>, <c>fillfactor</c>, <c>est_tuple_bytes</c>,
    /// <c>est_leaf_pages</c>), so a reader can disagree with the number and a change to the width model can be evaluated against
    /// history.
    ///
    /// <c>est_bloat_pct</c> is a page count comparison and is NULL exactly when <c>skipped_reason</c> is set, so a suppressed estimate
    /// never reads as zero bloat. Reads rank on <c>est_reclaimable_bytes</c>, because a 64 kB index at 20 percent would top a
    /// percentage ranking and is worth 50 kB (#2561).
    ///
    /// The DELETE is the cursor cleanup, scoped twice: the estimate covers every index in one statement, so <c>pg_index_bloat</c>
    /// declares no <c>StateKeys</c>, the per-database prune does not own the <c>rotate:</c> prefix, and nothing else would retire those
    /// <c>collector_state</c> rows. It filters on the collector name AND the prefix, because the prefix is generic enough for another
    /// collector to adopt and the name alone would delete a future key of this one.
    ///
    /// No index for the ranking column: the read is a per-index DISTINCT ON ordered by <c>collection_time</c>, served by
    /// <c>idx_pg_index_bloat_time</c>.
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
    /// V115: the capacity-headroom columns on <c>collect.pg_cpu_utilization</c> (#3281).
    ///
    /// <c>cpu_percent</c> holds Performance Insights' <c>os.cpuUtilization.total.avg</c>, percent of the capacity CURRENTLY ALLOCATED.
    /// On Aurora Serverless v2 that allocation is re-sized continuously, so a one-vCPU instance reads 100% whenever one core stays busy
    /// for a minute, the routine trigger for scaling up, and both consumers banded it as an incident.
    ///
    /// Nullable, no DEFAULT, no backfill: Performance Insights holds no history for earlier minutes and a 0 would claim measured
    /// headroom nobody measured. A NULL bands Unknown, never Healthy, which is also what an instance class with no ACU concept produces.
    ///
    /// Column-for-column identical to what <see cref="PgSchemaGenerator"/> generates from
    /// <see cref="PgCpuUtilizationCollector.PayloadColumns"/>, so V106's text carries the same three columns for a fresh store.
    /// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> is the only thing forcing the two to agree.
    /// </summary>
    private const string V115Sql = @"
ALTER TABLE collect.pg_cpu_utilization
    ADD COLUMN IF NOT EXISTS acu_utilization_percent double precision,
    ADD COLUMN IF NOT EXISTS serverless_capacity_acu double precision,
    ADD COLUMN IF NOT EXISTS max_configured_acu double precision;";

    /// <summary>
    /// V116: the custom-alerting core (#3285): two NEW config-plane tables, added as V31's <c>custom_views</c> and V32's fleet tags were.
    ///
    /// <c>custom_alert_rules</c> is the user-authored rule: a jsonb <c>definition</c> (a Scalar compose metric spec, predicate,
    /// hysteresis and scope, validated by the compose <c>TryParsePanel</c> authority plus a thin rule validator), an <c>enabled</c>
    /// flag the evaluator filters on, and <c>custom_views</c>' optimistic-concurrency <c>version</c> and audit columns. Qualified
    /// <c>config.</c> because the migrate session's <c>search_path</c> puts <c>collect</c> first (as V31). No secret columns, so no
    /// <c>ViewerRestrictedConfigTables</c> carve.
    ///
    /// <b>No <c>config_bump_version</c> trigger</b>, as <c>custom_views</c>: the reload beacon re-reads only the fixed
    /// <c>DarlingConfig</c> view and would not load this table, and a bump would force a needless fleet-wide
    /// <c>ReloadFromStoreAsync</c> on every threshold tweak. <c>CustomAlertEvaluator</c> reads enabled rules directly on its own sweep.
    ///
    /// <c>custom_alert_state</c> is the per-<c>(rule_id, server_id)</c> state the shared <c>AlertPersistenceGate</c> needs: a
    /// resettable <c>consecutive_breaches</c> and <c>consecutive_clears</c> pair (the edge-trigger watermark is one int with no reset,
    /// and <c>incident_occurrences</c> is a replace-the-set accumulator). <c>rule_version</c> resets the streak when a threshold edit
    /// bumps the rule's version. <c>firing</c> and <c>fired_severity</c> track the open incident so a resolve can be emitted and a
    /// Warning to Critical transition detected. <c>next_due_at</c> carries per-rule cadence. The FK to <c>custom_alert_rules</c> with
    /// <c>ON DELETE CASCADE</c> is the teardown (the evaluator force-resolves an open incident first). The evaluator writes it on the
    /// owner pool, with no viewer or mcp grant.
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
    /// V117: <c>config.config_mute_rules</c> joins the <c>config_version</c> reload beacon (#3315).
    ///
    /// The alert engine's mute rules live in the in-memory <c>MuteRuleService</c> cache, which only a <c>config_version</c> change
    /// reloads. A rule that lands without bumping the beacon is persisted and inert: <c>get_mute_rules</c> lists it and the evaluator
    /// keeps delivering matching alerts until something unrelated bumps the beacon or the service restarts, with nothing reporting it.
    ///
    /// A trigger rather than a bump at each write site, so it covers the writers nobody enumerated: the MCP tools
    /// (<c>create_mute_rule</c> and <c>delete_mute_rule</c> build their own <c>PgMuteRuleStore</c> and never touch the live service),
    /// the Viewer, the tray Snooze, <c>PgMuteRuleStore.DeleteExpiredAsync</c> and hand-written SQL. <c>AFTER INSERT OR UPDATE OR
    /// DELETE</c> because a DELETE is the costly direction: an operator un-mutes and a stale cache keeps suppressing.
    ///
    /// Statement-level, sharing V17's <c>config.config_bump_version()</c> verbatim: same SECURITY INVOKER beacon UPDATE, and the
    /// <c>mcp</c> role's existing column-level <c>UPDATE (config_version, updated_at) ON config.config_service</c> grant is what it
    /// needs, so no grant moves. <c>DROP TRIGGER IF EXISTS</c> first, as V17, so a replay is a no-op.
    /// </summary>
    private const string V117Sql = @"
DROP TRIGGER IF EXISTS trg_bump_mute_rules ON config.config_mute_rules;
CREATE TRIGGER trg_bump_mute_rules
    AFTER INSERT OR UPDATE OR DELETE ON config.config_mute_rules
    FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version();";

    /// <summary>
    /// V118: the BUILT-IN alert catalog's persistence-gate state (#3282), a config-plane table that is the twin of V116's
    /// <c>custom_alert_state</c> for alerts nobody authored.
    ///
    /// A separate table because <c>custom_alert_state</c> has a foreign key to <c>custom_alert_rules</c> and a built-in alert has no
    /// rule row. The built-in subject is <c>(server_id, metric_name)</c>, the key the engine's other state uses. Not columns on
    /// <c>config_edge_trigger_watermarks</c>, which has that key: its column is one monotonic integer, and Lite's twin of the row is
    /// written with <c>INSERT OR REPLACE</c> over a PARTIAL column list, which resets every unlisted column, so a streak there would
    /// zero itself on every fired blocking or deadlock alert (the finding V61's <c>incident_occurrences</c> was split out for).
    ///
    /// <c>last_observed_sample_at</c> is the gate's observation identity. The gate counts consecutive breaching SAMPLES and the alert
    /// sweep runs twice as fast as a CPU sample arrives, so without it a re-read of one sample would count as a second and "three
    /// consecutive breaches" would be met inside ninety seconds, shorter than every excursion #3282 measured.
    ///
    /// No <c>config_bump_version</c> trigger, as V116: this is evaluator state written every new sample, and a beacon on it would
    /// force a fleet-wide <c>ReloadFromStoreAsync</c> once a minute per server. No per-table GRANT (provisioning re-runs
    /// <c>GRANT ... ON ALL TABLES IN SCHEMA config</c> after migration) and no viewer or mcp read: the service's alert pass is the only
    /// consumer.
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
    /// V119: the Retention Held tiers on the singleton <c>config_alert_settings</c> row (#3297), settable so the alert an operator most
    /// needs to tune can be tuned (#3296).
    ///
    /// Store-backed like <c>store_job_cadence_warn_percent</c> (V57). <c>double precision</c> because the value is a ratio, as
    /// <c>analysis_notify_severity</c> on this table. The column defaults are the figures of
    /// <see cref="TimescaleSupport.RetentionHoldWarnRatioDefault"/> and its critical sibling, so an untouched upgraded store fires where
    /// it did.
    ///
    /// No ACL change (<c>config_alert_settings</c> has table-level grants with no column carve) and no new trigger: V17's
    /// <c>trg_bump_alert_settings</c> bumps <c>config_version</c> on any write, so a running service picks up a change on its next
    /// sweep.
    ///
    /// <b>No CHECK ordering the two tiers.</b> Critical below warn is not a broken state: firing gates on warn and severity on
    /// critical, so every fire is Critical, which is what that operator asked for. A <c>GREATEST</c> on read would accept the value and
    /// use a different one, the "setting did not stick" failure the MCP bound-equals-clamp parity exists to prevent.
    /// </summary>
    private const string V119Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS retention_hold_warn_ratio double precision NOT NULL DEFAULT 2.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS retention_hold_critical_ratio double precision NOT NULL DEFAULT 4.0;";

    /// <summary>
    /// V120: the deadlock health band's two tiers, in deadlocks per HOUR (#3368). Banding on a rate instead of <c>count &gt; 0</c>
    /// stops a single resolved deadlock making a server Critical, and the right numbers differ per workload, which is #3297's argument
    /// for the control plane. The column defaults are literals because SQL text cannot reference a C# constant. They are the figures of
    /// <c>ServerHealthThresholds.DeadlockWarnPerHourDefault</c> and <c>DeadlockCriticalPerHourDefault</c>, and
    /// <c>DeadlockRateBandRungTests</c> pins the pair against drift.
    /// </summary>
    private const string V120Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS deadlock_warn_per_hour double precision NOT NULL DEFAULT 5.0;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS deadlock_critical_per_hour double precision NOT NULL DEFAULT 20.0;";

    /// <summary>
    /// V121: the measured size of each row's cached-plan XML, and the backlog of plans the size cap declined to capture (#3392).
    ///
    /// <c>query_plan_xml_bytes</c> on <c>query_stats</c> and <c>procedure_stats</c> is the <c>DATALENGTH</c> the collectors' cap
    /// evaluates, never gated by the cap, so a row over it carries a size and a NULL plan, the only pairing that tells "omitted for
    /// size" from "the handle aged out" (what <c>collect.oversized_plan_backlog</c> is keyed on). Nullable, no DEFAULT, no backfill: a
    /// 0 would claim a plan of zero bytes. TimescaleDB accepts a nullable ADD COLUMN on a compressed hypertable.
    ///
    /// The table's DDL comes from <see cref="OversizedPlanBacklog.CreateTableSql"/>, appended to this constant (the V38 idiom), so
    /// the shape a store gets and the shape the code writes cannot drift.
    ///
    /// <b><c>v_query_stats</c> is NOT a passthrough on a V38+ store.</b> It is the #1767 payload-RESOLVING view
    /// (<see cref="PgSchemaGenerator.GenerateQueryStatsResolvingView"/>), so it is rebuilt from the generator, because
    /// <c>SELECT *</c> would return NULL query_text and plan XML for every digest-era row. The generator emits payload columns BEFORE
    /// the trailing digest columns, so the new column lands mid-list, which <c>CREATE OR REPLACE VIEW</c> refuses (append-at-end only),
    /// hence DROP + recreate as V51 did for <c>host_object_name</c>. Plain DROP, no CASCADE: nothing persistent depends on the view.
    /// <c>V54Sql</c> is concatenated ahead of the regenerated view because that view references the plan dim's compressed-content
    /// column, which a store upgrading from below V54 lacks (<c>MigrationLadderPins</c> pins the ordering).
    /// </summary>
    private const string V121Sql = @"
ALTER TABLE query_stats
    ADD COLUMN IF NOT EXISTS query_plan_xml_bytes bigint;
ALTER TABLE procedure_stats
    ADD COLUMN IF NOT EXISTS query_plan_xml_bytes bigint;
DROP VIEW IF EXISTS v_query_stats;";

    /// <summary>
    /// V122: the PostgreSQL Deadlocks and Blocking alert count thresholds on the singleton
    /// <c>config_alert_settings</c> row (#3444), settable in place of constants in the evaluator.
    /// Own columns, not the SQL Server twins': the engines count different things (#3017, #3638), and
    /// sharing would silently quiet PostgreSQL alerting on a store whose operator had raised the twins.
    /// Defaults equal the evaluator's constants, so an untouched store fires where it did.
    /// No CHECK: the floor is the <c>update_alert_settings</c> write bound plus a read-side clamp.
    /// No GRANT or reload beacon: V17's <c>trg_bump_alert_settings</c> covers writes to this row.
    /// </summary>
    private const string V122Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pg_deadlock_count_threshold integer NOT NULL DEFAULT 1;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS pg_blocking_count_threshold integer NOT NULL DEFAULT 1;";

    /// <summary>
    /// V123: the fleet sweep state store (#3466), the sweep-run tables and the watch-item worklist.
    /// The DDL is <see cref="FleetSweepStore.CreateTablesSql"/>, referenced and not transcribed (the V38/V121 idiom).
    /// Darling-only: a sweep summarizes a fleet, which Lite does not have. No GRANT: the <c>collect</c>
    /// schema's blanket SELECT and default privileges cover new tables.
    /// </summary>
    private const string V123Sql = FleetSweepStore.CreateTablesSql;

    /// <summary>
    /// V124: the fleet sweep cadence knobs on the singleton <c>config_alert_settings</c> row (#3466):
    /// whether the scheduled sweep runs and how often. That row already holds every evaluation cadence (V17).
    /// Defaults equal <c>FleetSweepCadence</c>'s constants. Darling-only: Lite has no fleet.
    /// No CHECK: the bounds are the write bound, the Viewer's save gate and the worker's read-side clamp.
    /// V17's <c>trg_bump_alert_settings</c> reloads the service.
    /// </summary>
    private const string V124Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS fleet_sweep_enabled boolean NOT NULL DEFAULT TRUE;
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS fleet_sweep_interval_minutes integer NOT NULL DEFAULT 60;";

    /// <summary>
    /// V125: the optional per-collector database scope on <c>config_collector_schedules</c> (#3477): an allow-list
    /// of database names, so an expensive per-database collector can run on a sample instead of being turned off.
    /// An allow-list, not a deny-list: under a deny-list every new database rejoins collection.
    /// Nullable, no default: NULL falls through the per-server &gt; fleet-wide &gt; unscoped layering, and an
    /// empty array is distinct and stops the fall-through, so one server can opt out of a fleet scope.
    /// <c>excludedDatabases</c> on the server row still wins. V17's <c>trg_bump_collector_schedules</c> reloads the service.
    /// </summary>
    private const string V125Sql = @"
ALTER TABLE config.config_collector_schedules
    ADD COLUMN IF NOT EXISTS databases text[];";

    /// <summary>
    /// V126: the Store Disk Pressure warning's GB floor on the singleton <c>config_alert_settings</c> row (#3528):
    /// the percent trigger also requires free space below this many GB, so a large volume at a low percent stops
    /// paging CRITICAL. 0 restores the percent-only condition.
    /// The default is <c>DarlingSelfAlertEvaluator.DiskFreeWarnFloorGb</c>, non-zero on upgrade unlike V122,
    /// because the untouched firing is the defect. No CHECK: the floor is the write bound plus a read-side clamp.
    /// V17's <c>trg_bump_alert_settings</c> reloads the service.
    /// </summary>
    private const string V126Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS self_disk_free_warn_gb integer NOT NULL DEFAULT 50;";

    /// <summary>
    /// V127: <c>sample_interval_seconds</c> on the four delta families that stored deltas without it (#3540):
    /// <c>wait_stats</c>, <c>file_io_stats</c>, <c>latch_stats</c>, <c>spinlock_stats</c>. The calculator reports
    /// (delta 0, interval 0) when no delta is knowable and (0, n) for a genuinely idle interval, and only the
    /// interval tells them apart, so a restart zero otherwise reads as a measurement.
    /// Same <c>integer</c> type as <c>perfmon_stats</c> and <c>query_stats</c>, so readers share <c>NULLIF(sample_interval_seconds, 0)</c>.
    /// Nullable, no default, no backfill: an old row never recorded its interval, and a backfilled 0 would blank
    /// rate history. Readers map n &gt; 0 to measured, 0 to NULL, and NULL to the LAG-over-collection_time derivation.
    /// A nullable ADD COLUMN is catalog-only, also on a compressed hypertable.
    /// The passthrough views are refreshed because PostgreSQL freezes <c>SELECT *</c> at CREATE (V14).
    /// <c>collect.wait_stats_baseline</c> is untouched: a continuous aggregate cannot change its query in place,
    /// and a rebuild forfeits baseline history that raw cannot refill (#3527, #2007).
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
    /// V128: completes V127 (#3540): <c>sample_interval_seconds</c> on <c>procedure_stats</c>, <c>memory_grant_stats</c>,
    /// <c>pg_wait_stats</c>, <c>pg_statement_stats</c>, plus the two statement offsets on <c>query_stats</c> that
    /// make up its delta key. Nullable, no default, no backfill as in V127: a backfilled offset pair would build a
    /// delta key nothing presents, and the restart seed keys only on rows whose offsets are not NULL.
    /// The offsets are <c>sys.dm_exec_query_stats</c>'s own columns: BYTE offsets into the <c>nvarchar</c> batch text
    /// (slicing divides by two), <c>statement_end_offset = -1</c> means to the end of the batch, and both are stored
    /// verbatim, never normalized, because the delta key is built over the raw ints.
    /// The <c>pg_wait_stats</c> and <c>pg_statement_stats</c> columns are added in two places (the V101 rule): their
    /// CREATE TABLE rungs for stores that first meet them (<c>PgSchemaGeneratorTests</c> checks those against the
    /// generator) and this ALTER for stores that already have the table.
    /// <c>v_memory_grant_stats</c> is refreshed as in V127. <c>v_query_stats</c> is dropped, not replaced, because the
    /// offsets land mid-list, which <c>CREATE OR REPLACE VIEW</c> refuses. The ladder entry re-creates it after this
    /// constant (as V51 and V121), with <c>V54Sql</c> and <c>GenerateQueryStatsPayloadColumnPreAdds()</c> ahead of it.
    /// <c>collect.wait_stats_baseline</c> stays untouched, as in V127.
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
    /// V129: <c>collect.pg_log_events</c>, the classified PostgreSQL server-log events (#3601): errors, connections,
    /// lock waits and the recognised-only spill, autovacuum and checkpoint shapes, read from the same log as the
    /// deadlock (V103) and plan (V99) readers.
    /// <c>raw_line_hash</c> dedupes the overlapping tail the <c>pg_read_file</c> transport re-reads every cycle, as
    /// <c>deadlock_hash</c> does. It hashes the raw entry text so two events that store alike stay apart. It is not
    /// secret-safe (#3996), so no read surface returns it (#4004).
    /// The statement is never stored: <c>statement_fingerprint</c> hashes the redacted <c>STATEMENT</c> line, and SQL
    /// inside DETAIL or CONTEXT is normalized by <c>PgLogTextRedactor</c> with literals replaced by <c>?</c> (#3920, #3944).
    /// The row constructor enforces both.
    /// Retention is 30 days (<c>CollectorScheduleDefaults</c>), not the deadlock table's 90, because log events can be frequent.
    /// One index, the generated one: a family index is a separate rung (as V104), because <c>PgSchemaGeneratorTests</c>
    /// requires the rung to equal the generator's output.
    /// The columns after <c>raw_line_hash</c> are V130's and sit here for the V101 rule: this CREATE serves fresh stores,
    /// V130's ALTER serves stores that already have the older table.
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
    /// V130: the family-specific numbers on <c>collect.pg_log_events</c> (#3602, #3603): a spill's bytes and an
    /// autovacuum run's relation, duration, pages, tuples, buffers and WAL.
    /// Columns on the event row, not sibling tables, which would each need their own identity, dedupe, retention,
    /// hypertable and join on <c>raw_line_hash</c>. <c>family</c> says which columns can be non-null.
    /// Nullable, no default, no backfill (as V127): V129 rows never had the figures lifted. A nullable ADD COLUMN is
    /// catalog-only and works on a compressed hypertable.
    /// Types follow the collector: bigint counts, <c>duration_ms</c> whole milliseconds, <c>relation_name</c> as
    /// <c>schema.table</c> (the key <c>get_pg_autovacuum_health</c> joins on), <c>is_analyze</c> boolean.
    /// Added in two places (V101 rule): V129's CREATE for fresh stores, this ALTER for existing ones.
    /// No view. No index: a per-table run history index is a separate rung.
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
    /// V131: <c>config.config_notification_routes</c>, sparse routes that land alert families on different channels (#3598).
    /// A row per family or exact metric name holds a destination per channel type, empty meaning inherit the parent
    /// <c>config_notification</c> row, so a store with no rows behaves as before.
    /// The columns mirror the parent's destinations, <c>NOT NULL DEFAULT ''</c> so inherit and unset are one state.
    /// Proxies, headers, template and PagerDuty region say how a channel is reached, so they are not mirrored.
    /// The CHECK refuses a blank <c>metric_match</c>, which would match nothing.
    /// <c>configured_channels</c> is a STORED generated column over the secret columns, so the <c>viewer</c> and <c>mcp</c>
    /// roles (carved from the URLs, <c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>) see which channels a route
    /// sets without the values. Its expression must be IMMUTABLE.
    /// The trigger is V117's, statement-level <c>config.config_bump_version()</c> on INSERT, UPDATE and DELETE (a stale
    /// route list after a delete keeps sending elsewhere). <c>GENERATED ALWAYS AS IDENTITY</c> so admin INSERT needs no sequence grant.
    /// No GRANT: admin writes come from default privileges, and the role carve is provisioning, re-asserted every managed
    /// start and mirrored in <c>Darling/tools/provision-roles.sql</c>.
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
    /// V132: <c>cntr_type</c> on <c>collect.perfmon_stats</c> (#3653, #3702): the <c>sys.dm_os_performance_counters</c>
    /// counter type, stored verbatim so the store can tell counts from levels. Differencing a level reads a drop as a
    /// counter reset.
    /// <c>272696576</c> (bulk count) is a rate. <c>65792</c> (large raw count) is a gauge, written with
    /// <c>delta_cntr_value</c> and <c>sample_interval_seconds</c> NULL because 0 is the "no delta knowable" marker.
    /// The average/fraction family keeps its delta, which readers must not divide. The reading lives in
    /// <c>PerformanceMonitor.Common.PerfmonCounterTypes</c>.
    /// Nullable, no default, no backfill (as V127): readers treat NULL as "classify as before" (viewers by the name
    /// proxy, MCP as <c>counter_kind: null</c>), and any row's non-null type classifies the whole series.
    /// A DEFAULT would force TimescaleDB to rewrite compressed segments. The passthrough view is refreshed for the V14 reason.
    /// Not done: dividing a <c>PERF_AVERAGE_BULK</c> numerator by its base sibling needs a join the store does not make.
    /// </summary>
    private const string V132Sql = @"
ALTER TABLE collect.perfmon_stats
    ADD COLUMN IF NOT EXISTS cntr_type integer;

/* Postgres FREEZES a view's SELECT * column list at CREATE, so the passthrough would keep serving the
   pre-V132 column list forever — the V14 lesson, restated by V80, V81, V127 and V128. Appending is the one
   alteration CREATE OR REPLACE VIEW permits, which is exactly what an ADD COLUMN produces. */
CREATE OR REPLACE VIEW collect.v_perfmon_stats AS SELECT * FROM collect.perfmon_stats;";

    /// <summary>
    /// V133: two nullable integer columns for #3691: <c>numbackends</c> on <c>collect.pg_database_stats</c> and
    /// <c>sampled_ms</c> on <c>collect.pg_wait_sampling</c>. Nothing reads either yet.
    /// <c>numbackends</c> is a per-database LEVEL of connected client backends, the saturation numerator
    /// (<c>pg_session_states.total_sessions</c> counts only sessions holding an old open transaction).
    /// NULL means not sampled, not 0 connections.
    /// <c>sampled_ms</c> is the milliseconds of observation a collection folded into the tally (snapshots read times
    /// the period). The service-side sampler (#3604) observes only part of each cycle, so <c>Δsamples × period / window</c>
    /// understates the wait rate by the duty cycle. The extension arm writes NULL because it samples the whole interval.
    /// Every row of a collection carries the same figure, like <c>profile_period_ms</c>.
    /// Nullable, no default, no backfill (as V132). No view: PostgreSQL collector tables have none since V63.
    /// The columns are appended last so the positional COPY writer and an upgraded store's ALTER agree, and V83's and
    /// V96's CREATE texts carry them too (V101 rule).
    /// Lite has no <c>pg_*</c> tables, so there is no twin (V96). <c>DarlingPgWaitSamplingReader.EstimatedWaitMs</c> still uses <c>samples × period</c>.
    /// </summary>
    private const string V133Sql = @"
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS numbackends integer;

ALTER TABLE collect.pg_wait_sampling
    ADD COLUMN IF NOT EXISTS sampled_ms integer;";

    /// <summary>
    /// V134: two nullable columns that say which clock a value is in (#3653, #3231): <c>sample_time_utc</c> on
    /// <c>collect.cpu_utilization_stats</c> (the instant <c>sample_time</c> records, in UTC) and <c>time_zone_id</c> on
    /// <c>collect.server_properties</c> (the engine's zone name, beside V16's <c>utc_offset_minutes</c>).
    /// The Lite twin is schema v63 (<c>DuckDbInitializer</c>).
    /// <c>sample_time</c> is the monitored server's local clock and the collector's watermark. It is not converted:
    /// converted and old rows would be indistinguishable, and a watermark that changed frame would re-ingest or skip
    /// samples. Deriving UTC from a per-batch or per-server offset (#1262) is an hour wrong around a DST change, which a
    /// stored UTC instant and a zone id (<c>AT TIME ZONE</c> applies the rule in force at that instant) avoid.
    /// <c>sample_time_utc</c> is written beside <c>sample_time</c>, anchored on <c>SYSUTCDATETIME()</c> (on Azure SQL DB
    /// <c>drs.end_time</c>, which is UTC). Readers that window against UTC use <c>COALESCE(sample_time_utc, …)</c> with the
    /// old derivation as fallback. Latest-row reads that ORDER BY it (<c>DarlingWorker.LatestCpuSql</c> and siblings) keep
    /// <c>sample_time</c>: it is the CPU alert gate's observation identity, and a frame change would freeze the gate (#3282).
    /// <c>time_zone_id</c> is <c>CURRENT_TIMEZONE_ID()</c>, which exists on SQL Server 2022+ and Azure SQL only, so the
    /// collector reads it in its own <c>sp_executesql</c> batch behind a version and edition gate with <c>TRY … CATCH</c>.
    /// NULL means "pre-2022 engine: only the offset is known". It sits on <c>server_properties</c>, beside the offset, not on
    /// <c>servers</c>. Nothing converts through the zone yet, so the offset stays.
    /// Nullable, no default, no backfill: the offset in force at each old sample was never recorded, and no zone can be
    /// derived from an offset. The <c>cpu_utilization_stats</c> passthrough is refreshed for the V14 reason, and
    /// <c>server_properties</c> has none (V16). Compose CPU measures and analysis windows bucket on <c>collection_time</c>.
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
    /// V135: the Long-Running Query alert's opt-out knob on the singleton <c>config_alert_settings</c> row (#3653): two
    /// <c>text[]</c> lists, <c>program_name</c> PREFIXES and exact <c>login_name</c> values, whose sessions the alert does
    /// not evaluate (a mute rule silences a fire already decided).
    /// A knob, not a persistence gate: permanent background requests exceed any duration threshold forever. Programs match
    /// by case-insensitive prefix (job-step names embed the job id), logins exactly and case-insensitively, with no wildcard
    /// grammar. <c>PerformanceMonitor.Alerting.LongRunningQueryExclusions</c> holds the rule and both SKUs apply it in their
    /// reads ahead of the row cap. The store holds normalised lists.
    /// The defaults are non-empty seeds: the prefix <c>SQLAgent - TSQL JobStep</c> and the <c>NT AUTHORITY\SYSTEM</c> and
    /// <c>NT AUTHORITY\NETWORK SERVICE</c> logins, equal to <c>LongRunningQueryExclusions.DefaultProgramNamePrefixes</c> and
    /// <c>DefaultLogins</c> and to what Lite ships. A cleared list is an explicit empty array and nothing re-seeds it.
    /// <c>StoreConfigProvider</c> must read each column it selects (an unread column resets the knob on every worker start).
    /// V17's <c>trg_bump_alert_settings</c> reloads the service. No GRANT.
    /// </summary>
    private const string V135Sql = @"
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS long_running_query_excluded_program_name_prefixes text[] NOT NULL
        DEFAULT ARRAY['SQLAgent - TSQL JobStep']::text[];
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS long_running_query_excluded_logins text[] NOT NULL
        DEFAULT ARRAY['NT AUTHORITY\SYSTEM', 'NT AUTHORITY\NETWORK SERVICE']::text[];";

    /// <summary>
    /// V136: two PostgreSQL-target series for the analysis engine (#3691): the new hourly per-database size table
    /// <c>collect.pg_database_size_stats</c> and six host memory columns from AWS Performance Insights on
    /// <c>collect.pg_cpu_utilization</c>.
    /// Memory is columns on the CPU row, not a <c>pg_host_memory</c> table: it comes from the same
    /// <c>GetResourceMetrics</c> response, minute and watermark, and a 73rd hypertable would change
    /// <c>TimescaleSupport.CompressionPhaseBandMinutes</c> and shrink the heaviest refresh's watch margin below its
    /// recorded ceiling, a scheduling decision (#3035, #3044, #3107). V130 chose the same way.
    /// The new table equals the generator's output (V104 rule, <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c>).
    /// The six columns are added in two places (V101 rule): V106's CREATE for fresh stores, this ALTER for existing ones.
    /// Nullable, no default, no backfill (as V127). No view.
    /// <c>size_bytes</c> is <c>pg_database_size(oid)</c>, NULL (never 0, never a failed collection) where the role cannot
    /// size a database. <c>total_bytes</c> repeats the instance total on every row of a collection and is NULL when any
    /// size is, because a partial sum is not the total. Templates are collected and flagged by <c>is_template</c>.
    /// <c>*_bytes bigint</c> names and naive-UTC timestamps keep joins against <c>collect.store_metrics</c> (V53) possible.
    /// The five <c>memory_*_bytes</c> columns are PI's kilobyte counters × 1024. <c>configured_memory_bytes</c> is the
    /// Serverless v2 capacity × 2 GiB per ACU, NULL on a provisioned class. A stock PostgreSQL target has no
    /// <c>pg_cpu_utilization</c> row, and a consumer reads that as <c>unavailable</c>, never as "no memory".
    /// Nothing reads the new table or columns yet (#3691). Lite stores neither, so there is no DuckDB twin.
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
    /// V137: four column sets on three existing tables: (a) the two Query Store capture modes on
    /// <c>collect.query_store_health</c> (#3796), (b) the store-backed <c>analysis_uncorroborated_route</c> knob on
    /// <c>config.config_alert_settings</c> (#3712), (c) TOAST bytes on <c>collect.store_metrics</c> (#3783), (d) the store's
    /// own checkpointer phases on <c>collect.store_metrics</c> (#3783, #3802, #3745).
    /// The Lite twin is schema v64 (<c>DuckDbInitializer</c>), for (a) only.
    /// (a) <c>query_capture_mode</c> and <c>wait_stats_capture_mode</c> hold the DMV's <c>*_desc</c> spelling verbatim
    /// (<c>ALL</c>/<c>AUTO</c>/<c>CUSTOM</c>/<c>NONE</c>, <c>ON</c>/<c>OFF</c>) as <c>text</c>. They say what Query Store
    /// captures, which the health columns could not: <c>ALL</c> on an ad-hoc workload is a plan-churn factory (#3796, #3797).
    /// <c>wait_stats_capture_mode_desc</c> is 2017+ and a 2016 body naming it fails to compile, so the collector gates that
    /// column (<c>QueryStoreHealthCollector.HasWaitStatsCaptureMode</c>) and writes NULL, which readers publish as "engine
    /// predates the option", never <c>OFF</c>. NULL on a pre-rung row means never asked.
    /// (b) is a tri-state, so nullable with no default: NULL means "not set in the store" and the file-level
    /// <c>analysis.uncorroboratedRoute</c> (or its default <c>digest</c>) governs. A non-NULL store value wins
    /// (<c>DarlingAlertSettings.UncorroboratedFindingRoute</c>, <c>StoreConfigProvider.LoadViewAsync</c>).
    /// (b) carries a CHECK, unlike the numeric knobs (V119, V120, V122, V124, V126) whose clamp makes any stored value valid:
    /// <c>FindingRouting.TryParseRoute</c> reads anything but <c>digest</c> or <c>page</c> as "no opinion", so a misspelled
    /// value would silently turn a page back into the digest. The CHECK (<c>IS NULL OR IN ('digest', 'page')</c>, lower case)
    /// follows V62's <c>plan_xml_compression</c> precedent and sits in V62's <c>DO</c> guard because ADD CONSTRAINT has no
    /// IF NOT EXISTS.
    /// (c) <c>toast_bytes</c> is <c>pg_relation_size(reltoastrelid)</c>, the TOAST file whose slack #3783 measured, filled on
    /// <c>object_kind = 'dimension'</c> rows (<c>StoreSelfMetrics.DimensionInsertSql</c>) and NULL on other kinds and on tables
    /// without TOAST. Ordinary VACUUM returns pages to the table, not the OS, and only <c>--recompress-plan-dim --vacuum-full</c>
    /// (#2076) compacts the file.
    /// <c>toast_live_bytes</c> is written NULL on purpose: the bundled store has neither <c>pgstattuple</c> nor
    /// <c>pg_freespacemap</c> (contrib modules the image ships but does not CREATE), the tuple-share proxy reads 100 percent
    /// after a VACUUM, and the chunk-count estimate depends on value size. A reader that finds it NULL beside a non-NULL
    /// <c>toast_bytes</c> says "utilisation not measured" and never computes one from the total.
    /// (d) <c>checkpoint_write_ms</c>, <c>checkpoint_sync_ms</c> and <c>checkpoints_requested</c> are DELTAS since the previous
    /// run, on the <c>object_kind = 'checkpointer'</c> row (<c>object_name = 'pg_stat_checkpointer'</c>) the inventory writes
    /// once per run. Requested checkpoints include base backups and <c>CHECKPOINT</c>, so the count alone does not prove
    /// <c>max_wal_size</c> was outrun. The source is <c>pg_stat_checkpointer</c> on PostgreSQL 17+ and <c>pg_stat_bgwriter</c>
    /// before it, and the writer guards the version. The deltas need the previous run's cumulative, so other kinds' rows hold NULL.
    /// All eight nullable, no default, no backfill (as V127). Only <c>query_store_health</c> is a hypertable, and
    /// <c>store_metrics</c> must stay a plain table because it measures the hypertables. <c>v_query_store_health</c> is refreshed
    /// for the V14 reason and the other two tables have no view. (a)'s columns are added in two places (V101 rule), so V76's
    /// CREATE carries them too. No GRANT on (b), and V17's <c>trg_bump_alert_settings</c> reloads the service.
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
    /// V138: two nullable columns on <c>collect.pg_server_config</c>, <c>database_name</c> and <c>role_name</c>, so a setting
    /// row says whose setting it is (#3691). Server-wide rows, which include every row stored before, leave both NULL.
    /// Darling-only (Lite has no PostgreSQL collectors). No default, no backfill, no passthrough (V102 creates none).
    /// <c>pg_settings</c> is the resolved view for the collector's own backend, so overrides in <c>pg_db_role_setting</c>
    /// (<c>ALTER DATABASE … SET</c>, <c>ALTER ROLE … SET</c>) were invisible and the <c>CONFIG_PG_*</c> facts graded a value
    /// some sessions never use. The collector reads that catalog beside <c>pg_settings</c>, where <c>setdatabase = 0</c> and
    /// <c>setrole = 0</c> mean all, and its <c>LEFT JOIN</c> turns both into NULL.
    /// Columns, not a second table: an override is a setting with the same name, value, server and snapshot clock.
    /// The edge is the reads. Several load a dictionary keyed by <c>name</c>, so an override row would shadow the server-wide
    /// value or throw on the duplicate key. Every latest-snapshot read filters <c>AND database_name IS NULL AND role_name IS NULL</c>
    /// on its outer row select (the inner <c>MAX(collection_time)</c> is per server and needs none), and only the
    /// <c>get_pg_server_config</c> override section selects the NOT NULL rows.
    /// The columns are appended last (V101 rule), so V102's CREATE carries them too. The <c>CONFIG_PG_*</c> facts stay
    /// server-wide. A role's effective settings are not resolved against the database's: PostgreSQL does that per session.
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
    /// V139: nullable <c>postmaster_start_time</c> on the <c>checkpointer</c> row of <c>collect.store_metrics</c> and on
    /// <c>collect.pg_write_stats</c> (#3955), so each sample says which postmaster produced it and a reader can tell an
    /// interval that spans a restart. No Lite twin (Lite stores neither table). No default, no backfill, no passthrough.
    /// PostgreSQL counts a shutdown checkpoint in <c>pg_stat_checkpointer.num_requested</c> (<c>pg_stat_bgwriter.checkpoints_req</c>
    /// through 16) and keeps the count across restarts, so every restart read as WAL pressure in the Store Checkpointer Pressure
    /// self-alert (#3783), <c>PG_CHECKPOINT_PRESSURE</c> and <c>get_pg_write_stats</c>. <see cref="PostmasterRestart"/> is the
    /// shared rule: across a restart the readers state none of those figures and judge neither arm.
    /// A stored column, not <c>pg_postmaster_start_time()</c> at read time: a live read dates only the newest sample, and the
    /// monitored-target reads difference stored rows about servers the store does not query at read time. Two samples with one
    /// start time came from one postmaster, on the server's own clock.
    /// Naive UTC, written as <c>pg_postmaster_start_time() AT TIME ZONE 'UTC'</c> by <c>StoreSelfMetrics.CheckpointerInsertSql</c>
    /// and <c>PgWriteStatsCollector</c>, never a bare <c>::timestamp</c> cast, which renders in the session's zone.
    /// NULL reads as "no evidence": on the newer sample the interval is judged as usual, and on the older the rule checks whether
    /// it predates the newer sample's start, so the first interval after the upgrade is unknown, not a warning.
    /// <c>pg_write_stats</c> gets the column in two places (V101 rule), so V88's CREATE carries it too. <c>store_metrics</c> is not a
    /// collector table (V53 creates it by hand), so its column lives in this ALTER alone, and it must stay a plain table.
    /// A crash still reaches the counter-reset handling (the Reset status, the <c>stats_reset</c> guards) first.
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
    /// V140: <c>checkpoints_timed</c> on the store's own checkpointer row (#4037), the cumulative count of timed checkpoints
    /// beside V137's write-ms, sync-ms and requested counters.
    /// Store Checkpointer Pressure (#3783) and <c>get_store_metrics</c> judged the interval's SUMMED sync milliseconds against
    /// the per-checkpoint <see cref="DarlingSelfAlertEvaluator.CheckpointSyncBarMs"/>, so a healthy store summed past the bar
    /// every interval. Judging the average (<c>SyncMs / (timed + requested)</c>) needs the timed count on the same row.
    /// <c>pg_write_stats.num_timed</c> (V88) is the monitored-target series.
    /// Filled on the <c>object_kind = 'checkpointer'</c> row only. Nullable, no default, no backfill: readers treat NULL as
    /// unmeasured for the average arm, not zero. <c>store_metrics</c> has no view (V53). Appended last, as V137 and V139.
    /// </summary>
    private const string V140Sql = @"
/* store_metrics is a plain table with no v_ passthrough (V53). Filled on the object_kind = 'checkpointer' row
   only, NULL on every other kind by the table's per-kind convention. Nullable, no DEFAULT, no backfill: a
   pre-rung row cannot know how many checkpoints were timed, and NULL is what the average-per-checkpoint rule
   reads as unmeasured rather than zero. */
ALTER TABLE collect.store_metrics
    ADD COLUMN IF NOT EXISTS checkpoints_timed bigint;";

    /// <summary>
    /// V141 (#3691): <c>collect.analysis_collection_caveats</c>, the current set of fact families an analysis pass could not
    /// read, one row per (server, family). <see cref="PerformanceMonitor.Analysis.CollectionCaveatLedger"/> is per-process, so
    /// the Viewer, which reads only the store, could not say a family was unread. <c>CollectionCaveatStore</c> writes this
    /// table beside the ledger on the same pass, best-effort.
    /// Current, not historical: a family a pass reads successfully has its row deleted. The primary key is
    /// <c>(server_id, family)</c>, and <c>reason</c> keeps the latest failure's <c>CollectionFailure.Label</c>.
    /// Not a collector table: absent from <see cref="CollectorCatalog"/>, so <see cref="TimescaleSupport"/> and
    /// <c>DarlingRetention</c> never reach it (the V121 <c>collect.oversized_plan_backlog</c> precedent).
    /// <c>CollectionCaveatStore.PruneAsync</c> reaps rows for servers the pass stops analysing after 7 days.
    /// No GRANT: the <c>collect</c> schema's blanket grant covers it (V54/V101 convention).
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
    /// V142 (#4196): the index behind the anomaly detector's "latest two object-stats snapshots" read, the <c>snaps</c> CTE of
    /// <c>PgAnomalyDetector.ObjectGrowthSql</c> and <c>ObjectContentionSql</c> (<c>SELECT DISTINCT collection_time FROM
    /// v_index_object_stats WHERE server_id = $1 ORDER BY collection_time DESC LIMIT 2</c>).
    /// V1's <c>idx_index_object_stats_object</c> and V22's <c>idx_index_object_stats_latest</c> both put two unconstrained
    /// columns between <c>server_id</c> and <c>collection_time</c>, and TimescaleDB's per-chunk <c>collection_time</c> index has
    /// no <c>server_id</c>, so the read filters the whole fleet's newest chunk. Only <c>snaps</c> needs it: the <c>cur</c> and
    /// <c>prv</c> CTEs are bounded to one server by V22's index. No SQL text changes. The issue holds the before and after plans.
    /// Plain <c>CREATE INDEX</c>: CONCURRENTLY is refused on a hypertable (see <see cref="PgTableTuning"/>'s
    /// <c>ForcePlanFailuresIndexName</c>), and <c>MigrateAsync</c> wraps every rung in a transaction, which rules out
    /// <c>timescaledb.transaction_per_chunk</c>. The ShareLock stays short because <see cref="TimescaleSupport.CompressAfterDays"/>
    /// leaves about one day's chunk uncompressed and a compressed chunk's CREATE INDEX costs one page, so unlike the
    /// <c>PgTableTuning</c> query_store_stats index this daily table stays in the ladder.
    /// Idempotent (<c>IF NOT EXISTS</c>) and <c>collect.</c>-qualified like V21 to V23.
    /// </summary>
    private const string V142Sql = @"
CREATE INDEX IF NOT EXISTS idx_index_object_stats_server_time ON collect.index_object_stats (server_id, collection_time DESC);";

    /// <summary>
    /// V143: the latest Query Store snapshot per interval, kept as written (#3953), so PLAN_REGRESSION and its drill-down read
    /// one row per interval instead of deduplicating the raw <c>query_store_stats</c> slice every pass. Three new engine-plain
    /// tables, no backfill.
    /// <c>collect.query_store_interval_latest</c>: one row per Regular interval identity (the dedup's <c>GROUP BY</c> plus
    /// <c>server_id</c>) holding the snapshot the raw read's <c>ORDER BY collection_time DESC, execution_count DESC</c> keeps.
    /// Types and nullability mirror raw's, so it never refuses a row raw accepted. The unique index is <c>NULLS NOT DISTINCT</c>
    /// because <c>replica_role</c> is NULL off an availability group and must still collapse (PostgreSQL 15+). Column order is
    /// the writer's, so each batch forms one contiguous run. <c>fillfactor = 50</c> keeps the open interval's refreshes HOT
    /// (#3953). Hypertable conversion, compression and retention are runtime work in <c>collection_log</c>'s shape.
    /// <c>..._coverage</c>: per server, <c>filled_since</c> (every raw snapshot at or after it is represented, except pending
    /// batches) and <c>applied_through</c> (the newest batch accounted for). The reader uses the table only where that covers
    /// what raw would read.
    /// <c>..._pending</c>: one row per raw batch whose apply failed. The apply runs behind a savepoint in the raw COPY's
    /// transaction, so a fault rolls back only the apply and raw still commits. The next apply replays it, and a server with
    /// any pending row reads raw.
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
    /// V144 (#4211): the rung history <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalReconciler"/> writes and
    /// reads <c>IntervalLastChangedUtc</c> back from, plus a per-run WAL volume record. Two engine-plain tables in V111's
    /// <c>collect.store_log_events</c> shape (plain tables, no serial id, a time index, naive-UTC <c>timestamp</c>), outside
    /// <c>CollectorCatalog.All</c> because they are self-telemetry about the store's own tuning.
    /// Neither is purged: growth is one row per daily pass or per move, and the history must hold at least
    /// <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalPlanner.MinimumDaysBetweenMoves"/> days because the next
    /// pass reads <c>MAX(changed_at)</c>.
    /// <c>raw_chunk_interval_rung_history</c>: one row per rung change, with the reason text from
    /// <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalPlanner.Decision"/> and the decision's inputs. Its per-table
    /// <c>MAX(changed_at)</c> feeds <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalPlanner.TableInput.IntervalLastChangedUtc"/>,
    /// so the minimum holds across restarts.
    /// <c>raw_chunk_interval_reconcile_runs</c>: one row per run. <c>wal_bytes</c> is <c>numeric</c>, <c>pg_stat_wal.wal_bytes</c>'s own type.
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
    /// V145: the wide latest-snapshot-per-interval table beside V143's (#3953, #5809): every outcome (Regular, Aborted,
    /// Exception) and every raw column the three new reads need except <c>collection_id</c>, <c>server_name</c> and
    /// <c>query_plan_text</c>. Three more engine-plain tables shaped like V143's, no backfill.
    /// Retention is the service's sweep on <c>first_execution_time</c>, 10 days (<c>DarlingRetention.QueryStoreIntervalWideRetentionDays</c>):
    /// <c>get_query_store_regressions</c> needs a 7-day baseline plus a 24-hour window and the gate's 26-hour purge-edge margin.
    /// <c>collect.query_store_interval_wide</c>: V143's identity plus <c>execution_type_desc</c>, because two outcomes can share
    /// every other key. <c>first_execution_time</c> stays NOT NULL (M2 ruling). <c>fillfactor = 50</c> as V143.
    /// No secondary index: a window index took HOT updates to 0% and the reads are slower on it than the plain scan.
    /// <c>..._coverage</c> and <c>..._pending</c> copy V143's, so a later gate can parametrize V143's decision on the table.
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
    /// V146: <c>collect.managed_conf_verdicts</c> (#4215, #4251): the per-key verdict the managed store's OWNER connection
    /// computes at every service-owned start, replacing the previous start's rows.
    /// <c>DarlingStoreHostProfile.ComputeAndStoreManagedConfVerdictsAsync</c> is the only writer.
    /// A table, not <c>collect.collector_state</c> key/value rows (#3580 precedent): a verdict has several typed fields readers
    /// filter and display, and one text column would make every reader parse JSON.
    /// Stored, not checked live: the <c>mcp</c> and <c>viewer</c> roles get a NULL <c>pg_settings.sourcefile</c> and cannot read
    /// <c>pg_file_settings</c> (see <c>DarlingStoreMetricsReader.JobExecutionLoggingSql</c>), so every other reader,
    /// <c>--check-settings</c> included (it prints <c>computed_at</c>), reads these rows back.
    /// Keyed on <c>setting_name</c> alone, with no <c>server_id</c> (the store's own settings). The write is DELETE-then-INSERT
    /// in one round trip, so a key a later version stops owning does not linger.
    /// A plain <c>collect</c> table, no view and not a hypertable: <c>TimescaleSupport.HypertableTables</c> is
    /// <c>CollectorCatalog.All</c>, and the schema's blanket SELECT grant covers it. <c>computed_at</c> and
    /// <c>postmaster_start_time</c> are naive UTC via <c>AT TIME ZONE 'UTC'</c> (V139), never a bare cast.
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
    /// V147: raises the shipped default of <c>config.config_service.compose_statement_timeout_seconds</c> from 15 to 60 (#4442)
    /// and moves only rows still at 15. An operator-set value such as 45 stays, and a row at 15 cannot be told from untouched.
    /// </summary>
    private const string V147Sql = @"
ALTER TABLE config.config_service ALTER COLUMN compose_statement_timeout_seconds SET DEFAULT 60;
UPDATE config.config_service SET compose_statement_timeout_seconds = 60 WHERE compose_statement_timeout_seconds = 15;";

    /// <summary>
    /// V148: <c>collect.read_latency</c>, the hourly histogram of <c>/api/read/*</c> and composed-panel read durations (#4442),
    /// the V105 <c>collector_cost</c> shape for reads. Internal self-telemetry flushed by the worker's hourly self-metrics sweep,
    /// so it is outside <c>CollectorCatalog.All</c> and the generator-parity pins. No GRANT (the blanket <c>collect</c> grant).
    /// A plain table: the accumulator aggregates to one row per (surface, route, outcome) per hour and a bounded retention
    /// DELETE keeps it small.
    /// <c>bucket_counts</c> is the fixed log-scale <c>ReadLatencyAccumulator.BucketUpperBoundsMs</c> array, equal in length on
    /// every row, so rows sum element-wise across releases. The primary key <c>(metric_time, surface, route, outcome)</c> backs
    /// the flush's <c>ON CONFLICT</c> upsert.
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
    /// V149 (#4250): makes the Query Store liveness touch a HOT update on <c>collect.query_store_plan_map</c> and
    /// <c>collect.query_store_text</c>: drops each <c>last_seen</c> btree index and sets <c>fillfactor = 90</c>.
    /// The touches (<see cref="QueryStorePlanMap.TouchAndProbeSql"/>, <see cref="QueryStoreTextStore.RefreshTextRowSql"/>)
    /// write only <c>last_seen</c> and an unindexed hash, so with the index gone and page headroom the tuple stays on its page.
    /// Only each table's own <c>PruneSql</c> read <c>last_seen</c>, and neither prune needs the index: the plan map's is
    /// <see cref="PerformanceMonitor.Darling.Service.DarlingRetention.UnorderedRowCappedDeleteSql"/>, the text table's is
    /// <see cref="QueryStoreTextSeen.PruneSql"/> over the narrow table V281 keeps the stamp in.
    /// Plain <c>DROP INDEX</c> and <c>SET (fillfactor)</c>, not CONCURRENTLY, which cannot run inside the rung's transaction.
    /// Both are metadata-only. Fillfactor applies to newly written pages only, and no rewrite ships.
    /// </summary>
    private const string V149Sql = @"
DROP INDEX IF EXISTS collect.idx_query_store_plan_map_last_seen;
DROP INDEX IF EXISTS collect.idx_query_store_text_last_seen;
ALTER TABLE collect.query_store_plan_map SET (fillfactor = 90);
ALTER TABLE collect.query_store_text SET (fillfactor = 90);";

    /// <summary>
    /// V150: two indexes for #4469 and #4477:
    /// <list type="bullet">
    /// <item><c>idx_collection_log_watermark</c> on <c>collect.collection_log (server_id, collector_name, collection_time DESC)</c>
    /// lets <see cref="PerformanceMonitor.Darling.Service.DarlingWorker.ReadCollectorWatermarksSql"/> find each collector's newest run
    /// with one index-only descent instead of a bitmap heap scan of the newest chunks. It costs one more btree on every
    /// <c>collection_log</c> write.</item>
    /// <item><c>idx_job_history_server_run</c> on <c>collect.job_history (server_id, run_datetime DESC, instance_id DESC)</c> serves
    /// the Viewer's Job History tab (<see cref="PerformanceMonitor.Darling.Viewer.ViewerDataService.BuildJobHistorySql"/>), matching its
    /// <c>ORDER BY run_datetime_utc DESC, instance_id DESC</c> so a per-server top-N needs no extra sort. It does not help the
    /// per-job stats aggregate half of that read.</item>
    /// </list>
    /// Plain <c>CREATE INDEX IF NOT EXISTS</c> (as V149): <c>CREATE INDEX ... WITH (timescaledb.transaction_per_chunk)</c> cannot
    /// run inside the rung's transaction. Each build holds a <c>ShareLock</c> that blocks writes to the table, and the window grows
    /// with the uncompressed row count (a long compression-policy gap or a raised <c>CompressAfterDays</c>). <c>PgSchemaGenerator</c>
    /// builds neither index, so this rung is the real create on fresh and upgraded stores alike.
    /// </summary>
    private const string V150Sql = @"
CREATE INDEX IF NOT EXISTS idx_collection_log_watermark
    ON collect.collection_log (server_id, collector_name, collection_time DESC);
CREATE INDEX IF NOT EXISTS idx_job_history_server_run
    ON collect.job_history (server_id, run_datetime DESC, instance_id DESC);";

    /// <summary>
    /// V151 — <c>sys.availability_groups.group_id</c> on both AG collector tables (#4475), appended last as text.
    /// <see cref="AgTopology.CountDistinctGroups"/> groups by it, which closes the gap where two monitored
    /// secondaries of one AG share no replica name. Nullable, no DEFAULT, no backfill: NULL falls back to the
    /// name and overlap rule. A fresh store gets the column from the generated CREATE TABLE and the ALTER no-ops
    /// there (pinned by <c>PgSchemaGeneratorTests</c>).
    /// </summary>
    private const string V151Sql = @"
ALTER TABLE collect.ag_replica_states
    ADD COLUMN IF NOT EXISTS group_id text;

ALTER TABLE collect.ag_database_replica_states
    ADD COLUMN IF NOT EXISTS group_id text;";
}
