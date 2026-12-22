/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V392 (#12342): two new empty distributed AG link tables, <c>collect.dag_link_states</c> and
/// <c>collect.dag_link_db_states</c>, with no existing table altered. Each CREATE is what <c>PgSchemaGenerator</c> emits
/// from the collector's payload columns. Hypertable conversion, compression and retention come from the collector
/// catalog at runtime. An older build never reads or writes them, so a rollback reads nothing differently.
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

CREATE TABLE IF NOT EXISTS collect.dag_link_db_states (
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

CREATE INDEX IF NOT EXISTS idx_dag_link_db_states_time
    ON collect.dag_link_db_states(server_id, collection_time);
""";
}
