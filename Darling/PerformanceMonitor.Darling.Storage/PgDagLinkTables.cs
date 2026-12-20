/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V392 (#12342): the distributed availability group link tables, <c>collect.dag_link_states</c> (one row per distributed AG and member AG) and
/// <c>collect.dag_link_database_states</c> (one row per distributed AG, member AG and database). Two new empty tables, each with its (server, time)
/// index, nothing scanned and no existing table altered, so no answer of the ordinary AG tables changes. The text of each CREATE is what
/// <c>PgSchemaGenerator</c> emits from the collector's payload columns, the shape V34 gave the ordinary AG tables. TimescaleDB hypertable conversion,
/// compression and retention come from the collector catalog at runtime, as they do for every other collector table. An older build never reads or
/// writes either table, so a rollback reads nothing differently, and the tables stay in the store unused.
/// </summary>
public static class PgDagLinkTables
{
    /// <summary>The store schema version that has the two tables.</summary>
    public const int Version = 392;

    /// <summary>The rung's script: both tables and their time indexes.</summary>
    public const string MigrationSql = """
/* V392 (#12342): the distributed availability group link tables. */
CREATE TABLE IF NOT EXISTS collect.dag_link_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    dag_name text,
    member_ag_name text,
    role_desc text,
    operational_state_desc text,
    connected_state_desc text,
    synchronization_health_desc text,
    availability_mode_desc text,
    failover_mode_desc text,
    seeding_mode_desc text,
    endpoint_url text,
    is_local boolean,
    last_connect_error_number integer,
    last_connect_error_description text,
    last_connect_error_time timestamp,
    group_id text
);

CREATE INDEX IF NOT EXISTS idx_dag_link_states_time
    ON collect.dag_link_states(server_id, collection_time);

CREATE TABLE IF NOT EXISTS collect.dag_link_database_states (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    dag_name text,
    member_ag_name text,
    database_name text,
    is_local boolean,
    synchronization_state_desc text,
    synchronization_health_desc text,
    is_suspended boolean,
    suspend_reason_desc text,
    log_send_queue_size bigint,
    log_send_rate bigint,
    redo_queue_size bigint,
    redo_rate bigint,
    secondary_lag_seconds bigint,
    last_commit_time timestamp,
    last_hardened_time timestamp,
    group_id text
);

CREATE INDEX IF NOT EXISTS idx_dag_link_database_states_time
    ON collect.dag_link_database_states(server_id, collection_time);
""";
}
