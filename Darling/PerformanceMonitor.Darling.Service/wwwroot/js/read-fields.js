/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The field definitions for reads, once: read name -> { table, line, stat }, each the part of a panel descriptor that viz
 * needs and the read's payload decides (table: rowsKey + columns; line: rowsKey + xKey + series; stat: stats). An
 * alert notebook's read cell names a read and a viz and nothing else, so the page looks the fields up here. The
 * starter dashboards spread the same `table` entries into their panels, so a read's columns live in one place.
 */
export const READ_FIELDS = {
  get_blocking: {
    table: {
      rowsKey: "events",
      emptyText: "No blocking events in this window.",
      columns: [
        { key: "event_time", label: "Time", format: "time" },
        { key: "blocked_sql_text", label: "Blocked SQL", wrap: true },
        { key: "blocking_sql_text", label: "Blocking SQL", wrap: true },
        { key: "database_name", label: "Database", name: true },
        { key: "blocked_spid", label: "Blocked", format: "int" },
        { key: "blocking_spid", label: "Blocker", format: "int" },
        { key: "wait_time_ms", label: "Wait", format: "ms" },
        { key: "lock_mode", label: "Mode" },
        { key: "contentious_object", label: "Object" },
      ],
    },
  },
  get_top_queries_by_cpu: {
    table: {
      rowsKey: "queries",
      emptyText: "No query stats in this window. It needs two samples, about 30 minutes.",
      /* #4231: raw query_stats is dropped at 4 days once the rollups are armed; `noteKey` (#3278)
         surfaces the read's own `truncation_note` when this panel's 24-hour default (or an edited,
         wider one) outran what the raw tier still holds. */
      noteKey: "truncation_note",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "query_text", label: "Query", wrap: true },
        { key: "execution_count", label: "Execs", format: "int" },
        { key: "total_cpu_ms", label: "Total CPU", format: "ms" },
        { key: "avg_cpu_ms", label: "Avg CPU", format: "ms" },
        { key: "max_cpu_ms", label: "Max CPU", format: "ms" },
        { key: "max_dop", label: "Max DOP", format: "int" },
      ],
    },
  },
  get_top_procedures_by_cpu: {
    table: {
      rowsKey: "procedures",
      emptyText: "No procedure stats in this window. It needs two samples, about 30 minutes.",
      noteKey: "truncation_note",
      columns: [
        { key: "full_name", label: "Procedure" },
        { key: "database_name", label: "Database", name: true },
        { key: "execution_count", label: "Execs", format: "int" },
        { key: "total_cpu_ms", label: "Total CPU", format: "ms" },
        { key: "avg_cpu_ms", label: "Avg CPU", format: "ms" },
        { key: "avg_elapsed_ms", label: "Avg Elapsed", format: "ms" },
      ],
    },
  },
  get_wait_stats: {
    table: {
      rowsKey: "waits",
      emptyText: "No waits accumulated in this window.",
      columns: [
        { key: "wait_type", label: "Wait Type" },
        { key: "total_wait_time_ms", label: "Total Wait", format: "ms" },
        { key: "resource_wait_ms", label: "Resource", format: "ms" },
        { key: "total_signal_wait_ms", label: "Signal", format: "ms" },
        { key: "waiting_tasks", label: "Tasks", format: "int" },
        { key: "signal_wait_pct", label: "Signal %", format: "num1" },
      ],
    },
  },
  get_collection_health: {
    table: {
      rowsKey: "collectors",
      emptyText: "No collection log rows for this server yet.",
      columns: [
        { key: "collector", label: "Collector" },
        { key: "status", label: "Status", statusSev: true },
        { key: "last_error_at", label: "Last Error At", format: "time" },
        { key: "total_runs", label: "Runs", format: "int" },
        { key: "successes", label: "Success", format: "int" },
        { key: "errors", label: "Errors", format: "int" },
        { key: "avg_duration_ms", label: "Avg Duration", format: "ms" },
        { key: "last_success", label: "Last Success", format: "time" },
        { key: "last_run", label: "Last Run", format: "time" },
        { key: "note_summary", label: "Note", wrap: true, localizeText: true, plain: true },
        { key: "recovered_note", label: "Recovered", wrap: true, localizeText: true, plain: true, hideWhenEmpty: true },
        { key: "read_source", label: "Read source", wrap: true, hideWhenEmpty: true },
        { key: "message", label: "Message", wrap: true, localizeText: true, plain: true },
      ],
    },
  },

  get_active_queries: {
    table: {
      rowsKey: "queries",
      emptyText: "No active-query snapshots in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "query_text", label: "Query", wrap: true, follow: true },
        { key: "session_id", label: "SPID", format: "int" },
        { key: "database_name", label: "Database", name: true },
        { key: "status", label: "Status" },
        { key: "cpu_time_ms", label: "CPU", format: "ms" },
        { key: "elapsed_time_formatted", label: "Elapsed", format: "elapsed", nullKey: "elapsed_time_note", nullText: "over 24 d 20:31:23" },
        { key: "wait_type", label: "Wait" },
        { key: "blocking_session_id", label: "Blocked by", format: "int" },
      ],
    },
  },
  get_cpu_scheduler_pressure: {
    table: {
      rowsKey: ".",
      tools: false,
      emptyText: "No scheduler snapshot in this window.",
      columns: [
        { key: "pressure_level", label: "Pressure" },
        { key: "schedulers", label: "Schedulers", format: "int" },
        { key: "runnable_tasks", label: "Runnable tasks", format: "int" },
        { key: "runnable_percent", label: "Runnable %", format: "num1", nullAs: 0, hint: "The share of the other requests running at that moment that were waiting for a CPU. 0.0 means no other request was running." },
        { key: "worker_utilization_percent", label: "Worker use %", format: "num1" },
        { key: "queued_requests", label: "Queued requests", format: "int" },
      ],
    },
    stat: {
      emptyText: "No scheduler snapshot in this window.",
      stats: [
        { key: "pressure_level", label: "Pressure", format: "text", small: true },
        { key: "schedulers", label: "Schedulers", format: "int" },
        { key: "runnable_tasks", label: "Runnable tasks", format: "int" },
        { key: "runnable_percent", label: "Runnable %", format: "num1", nullAs: 0, hint: "The share of the other requests running at that moment that were waiting for a CPU. 0.0 means no other request was running." },
        { key: "worker_utilization_percent", label: "Worker use %", format: "num1" },
        { key: "queued_requests", label: "Queued requests", format: "int" },
      ],
    },
  },
  get_deadlock_detail: {
    table: {
      rowsKey: "deadlocks",
      emptyText: "No deadlock graph XML in this window.",
      columns: [
        { key: "deadlock_time", label: "Deadlock Time", format: "time" },
        { key: "victim_process_id", label: "Victim" },
        { key: "deadlock_graph_xml", label: "Deadlock graph", wrap: true },
      ],
    },
  },
  get_deadlock_trend: {
    table: {
      rowsKey: "trend",
      emptyText: "No deadlocks in this window.",
      columns: [
        { key: "time", label: "Time", format: "time" },
        { key: "count", label: "Deadlocks", format: "int" },
      ],
    },
    line: {
      rowsKey: "trend",
      xKey: "time",
      format: "int",
      emptyText: "No deadlocks happened in this window.",
      series: [{ key: "count", label: "Deadlocks" }],
    },
  },
  /* #8553: the PostgreSQL deadlock reads a deadlock alert's notebook carries on a PostgreSQL target. The columns are the
     Activity tab's (PG_DEADLOCK_COLUMNS, PG_DEADLOCK_GRAPH_COLUMNS in server-tabs/pg-activity.js). */
  get_pg_deadlocks: {
    table: {
      rowsKey: "deadlocks",
      emptyText: "No deadlock in this window. If you expected one, the server log may not be readable.",
      noteKey: "truncation_note",
      columns: [
        { key: "occurred_at", label: "When", format: "time" },
        { key: "victim_pid", label: "Victim PID", format: "id" },
        { key: "participant_count", label: "Sessions", format: "int" },
        { key: "lock_modes", label: "Lock Modes" },
        { key: "resources", label: "Resources" },
        { key: "victim_statement", label: "Victim Statement", wrap: true },
        { key: "times_seen", label: "Sightings", format: "int" },
      ],
    },
  },
  get_pg_deadlock_detail: {
    table: {
      rowsKey: "deadlocks",
      emptyText: "No deadlock graph to show.",
      columns: [
        { key: "occurred_at", label: "When", format: "time" },
        { key: "victim_pid", label: "Victim PID", format: "id" },
        { key: "graph", label: "Graph", wrap: true },
      ],
    },
  },
  /* #8584: the PostgreSQL blocking notebook cell. One row per sampled chain, worst first by victim count. */
  get_pg_blocking: {
    table: {
      rowsKey: "chains",
      emptyText: "No blocking was sampled in this window. A short episode can be missed.",
      columns: [
        { key: "captured_at", label: "Captured", format: "time" },
        { key: "root_pid", label: "Root PID", format: "int" },
        { key: "root_application", label: "Application" },
        { key: "root_state", label: "Root State" },
        { key: "total_victims", label: "Victims", format: "int" },
        { key: "worst_victim_wait_ms", label: "Worst Wait", format: "ms" },
        { key: "root_xact_duration_ms", label: "Root Xact", format: "ms" },
        { key: "root_query", label: "Root Query", wrap: true },
        { key: "recommended_action", label: "Action", wrap: true },
      ],
    },
  },
  get_pg_wait_stats: {
    table: {
      rowsKey: "waits",
      emptyText: "No waits accumulated in this window.",
      columns: [
        { key: "wait_type", label: "Wait" },
        { key: "total_wait_time_ms", label: "Total Wait", format: "ms" },
        { key: "avg_wait_time_ms", label: "Avg Wait", format: "ms" },
        { key: "pct_of_total_wait", label: "% of Total", format: "num1" },
      ],
    },
  },
  get_waiting_tasks: {
    table: {
      rowsKey: "tasks",
      emptyText: "No waiting tasks were sampled in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "session_id", label: "SPID", format: "int" },
        { key: "wait_type", label: "Wait" },
        { key: "wait_duration_ms", label: "Duration", format: "ms" },
        { key: "thread_count", label: "Threads", format: "int" },
        { key: "blocking_session_id", label: "Blocked by", format: "int" },
        { key: "database_name", label: "Database", name: true },
      ],
    },
  },
  get_resource_semaphore: {
    table: {
      rowsKey: "grants",
      emptyText: "No resource semaphore samples in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "resource_semaphore_id", label: "Semaphore", format: "semaphore" },
        { key: "target_memory_mb", label: "Target MB", format: "mb" },
        { key: "granted_memory_mb", label: "Granted MB", format: "mbfit" },
        { key: "available_memory_mb", label: "Available MB", format: "mbfit" },
        { key: "grantee_count", label: "Grantees", format: "int" },
        { key: "waiter_count", label: "Waiters", format: "int" },
      ],
    },
  },
  get_memory_grants: {
    table: {
      rowsKey: "grants",
      emptyText: "No memory grant samples in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "granted_memory_mb", label: "Granted MB", format: "mbfit" },
        { key: "used_memory_mb", label: "Used MB", format: "mbfit" },
        { key: "available_memory_mb", label: "Available MB", format: "mbfit" },
        { key: "grantee_count", label: "Grantees", format: "int" },
        { key: "waiter_count", label: "Waiters", format: "int" },
      ],
    },
  },
  get_pg_wait_trend: {
    table: {
      rowsKey: "points",
      emptyText: "No waits of this kind recorded in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "estimated_wait_ms_per_second", label: "Wait ms/sec", format: "num1" },
      ],
    },
    line: {
      rowsKey: "points",
      xKey: "collection_time",
      format: "num1",
      emptyText: "No waits of this kind recorded in this window.",
      series: [{ key: "estimated_wait_ms_per_second", label: "Wait ms/sec" }],
    },
  },
  get_wait_trend: {
    table: {
      rowsKey: "trend",
      emptyText: "No waits of this kind recorded in this window.",
      columns: [
        { key: "time", label: "Time", format: "time" },
        { key: "wait_time_ms_per_second", label: "Wait ms/sec", format: "num1" },
      ],
    },
    line: {
      rowsKey: "trend",
      xKey: "time",
      format: "num1",
      emptyText: "No waits of this kind recorded in this window.",
      series: [{ key: "wait_time_ms_per_second", label: "Wait ms/sec" }],
    },
  },
  get_pg_top_queries: {
    table: {
      rowsKey: "queries",
      emptyText: "No query shapes in this window. pg_stat_statements needs at least two collections to difference.",
      noteKey: "truncation_note",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "query_text", label: "Query", wrap: true },
        { key: "calls", label: "Calls", format: "int" },
        { key: "total_exec_time_ms", label: "Total Time", format: "ms" },
        { key: "avg_exec_time_ms", label: "Avg Time", format: "ms" },
        { key: "max_exec_time_ms", label: "Max Time", format: "ms" },
        { key: "pct_of_total_time", label: "% of Total", format: "num1" },
        { key: "rows_returned", label: "Rows", format: "int" },
      ],
    },
  },
  get_pg_top_functions: {
    table: {
      rowsKey: "functions",
      emptyText: "No function activity in this window.",
      noteKey: "truncation_note",
      columns: [
        { key: "database", label: "Database", name: true },
        { key: "schema", label: "Schema" },
        { key: "function", label: "Function" },
        { key: "identity_arguments", label: "Arguments" },
        { key: "language", label: "Language" },
        { key: "calls", label: "Calls", format: "int" },
        { key: "self_ms", label: "Self Time", format: "ms" },
        { key: "self_share_pct", label: "Self Share %", format: "num1" },
        { key: "total_ms", label: "Total Time", format: "ms" },
        { key: "avg_self_ms", label: "Avg Self", format: "ms" },
        { key: "avg_total_ms", label: "Avg Total", format: "ms" },
        { key: "last_seen", label: "Last Seen", format: "time" },
      ],
    },
  },
  get_pg_wraparound_risk: {
    table: {
      rowsKey: "databases",
      emptyText: "No freeze-headroom samples in this window.",
      columns: [
        { key: "database_name", label: "Database" },
        { key: "severity", label: "Severity", format: "status" },
        { key: "frozen_xid_age", label: "Frozen XID Age", format: "int" },
        { key: "xids_remaining", label: "XIDs Left", format: "int" },
        { key: "pct_toward_wraparound", label: "% to Wraparound", format: "num2" },
        { key: "pct_toward_emergency_vacuum", label: "% to Emergency Vacuum", format: "num1" },
      ],
    },
  },
  /* #12133: the relations that hold each database's freeze floor, from the newest capture. */
  get_pg_wraparound_tables: {
    table: {
      rowsKey: "relations",
      emptyText: "No relation was captured in this window.",
      columns: [
        { key: "database", label: "Database" },
        { key: "schema", label: "Schema" },
        { key: "relation", label: "Relation" },
        { key: "kind", label: "Kind" },
        { key: "owner_table", label: "TOAST Of" },
        { key: "worst_age", label: "Worst Age", format: "int" },
        { key: "counter", label: "Counter" },
        { key: "is_temp", label: "Temporary", format: "bool" },
      ],
    },
  },
  get_pg_autovacuum_health: {
    table: {
      rowsKey: "tables",
      emptyText: "No table has pending autovacuum work.",
      columns: [
        { key: "database_name", label: "Database" },
        { key: "table_name", label: "Table" },
        { key: "severity", label: "Severity", format: "status" },
        { key: "dead_tuples", label: "Dead Tuples", format: "int" },
        { key: "vacuum_threshold", label: "Vacuum At", format: "int" },
        { key: "threshold_ratio", label: "× Vacuum Threshold", format: "num2" },
        { key: "dead_tuples_growing", label: "Growing", format: "bool" },
      ],
    },
  },
  get_pg_xmin_horizon: {
    table: {
      rowsKey: "holders",
      emptyText: "Nothing held the xmin horizon back in this window.",
      columns: [
        { key: "source", label: "Source" },
        { key: "is_currently_winning", label: "Winning", format: "bool" },
        { key: "xmin_age", label: "xmin Age", format: "int" },
        { key: "peak_xmin_age", label: "Peak Age", format: "int" },
        { key: "holder", label: "Holder", wrap: true },
        { key: "peak_holder", label: "Peak Holder", wrap: true },
        { key: "detail", label: "Detail", wrap: true },
      ],
    },
  },
  get_pg_connections: {
    table: {
      rowsKey: "groups",
      emptyText: "No connections were captured in this window.",
      columns: [
        { key: "name", label: "Group", wrap: true },
        { key: "connections", label: "Connections", format: "int" },
        { key: "new_connections", label: "New", format: "int" },
        { key: "long_idle_connections", label: "Idle 10 min+", format: "int" },
        { key: "peak_connections", label: "Peak", format: "int" },
      ],
    },
  },
  get_pg_session_states: {
    table: {
      rowsKey: "sessions",
      emptyText: "No sessions were captured in this window.",
      columns: [
        { key: "pid", label: "PID", format: "int" },
        { key: "backend_type", label: "Backend" },
        { key: "database", label: "Database" },
        { key: "application_name", label: "Application" },
        { key: "last_state", label: "State" },
        { key: "last_wait_event", label: "Wait" },
        { key: "peak_xact_duration_ms", label: "Peak Xact", format: "ms" },
      ],
    },
  },
  get_pg_replication_slots: {
    table: {
      rowsKey: "slots",
      emptyText: "This server has no replication slots.",
      columns: [
        { key: "slot_name", label: "Slot" },
        { key: "slot_type", label: "Type" },
        { key: "is_active", label: "Active", format: "bool" },
        { key: "wal_status", label: "WAL Status" },
        { key: "retained_wal_gb", label: "Retained WAL GB", format: "num2" },
        { key: "severity", label: "Severity", format: "status" },
      ],
    },
  },
  /* #12103: the pg_cron jobs, failing first. */
  get_pg_cron_jobs: {
    table: {
      rowsKey: "jobs",
      noteKey: "jobs_hidden_note",
      noteShort: "Jobs of other logins may be hidden.",
      emptyText: "No pg_cron job or finished run in this window.",
      columns: [
        { key: "job_name", label: "Job" },
        { key: "cron_database", label: "Database" },
        { key: "schedule", label: "Schedule" },
        { key: "runs", label: "Runs", format: "int" },
        { key: "failures", label: "Failures", format: "int" },
      ],
    },
  },
  /* #12096, #12097: the stored snapshots behind the archiving and disk figures. */
  get_pg_autovacuum_workers: {
    table: {
      rowsKey: "active",
      emptyText: "No autovacuum worker is running in the newest sample.",
      columns: [
        { key: "database", label: "Database" },
        { key: "relation", label: "Relation" },
        { key: "operation", label: "Operation" },
        { key: "phase", label: "Phase" },
        { key: "percent_scanned", label: "% Scanned", format: "num1" },
        { key: "index_vacuum_count", label: "Index Passes", format: "int" },
        { key: "running_seconds", label: "Running Seconds", format: "int" },
        { key: "to_prevent_wraparound", label: "Anti-Wraparound", format: "bool" },
      ],
    },
  },
  get_pg_progress: {
    table: {
      rowsKey: "operations",
      emptyText: "No index build, ANALYZE, CLUSTER, base backup or COPY was seen in this window.",
      columns: [
        { key: "operation", label: "Operation" },
        { key: "command", label: "Command" },
        { key: "relation", label: "Relation" },
        { key: "database", label: "Database" },
        { key: "phase", label: "Phase" },
        { key: "running", label: "Running", format: "bool" },
        { key: "percent", label: "Percent of Phase", format: "num1" },
        { key: "done", label: "Done", format: "int" },
        { key: "total", label: "Total", format: "int" },
        { key: "unit", label: "Unit" },
        { key: "unmoved_seconds", label: "Not Moved For (s)", format: "int" },
        { key: "waiting_on_pid", label: "Waiting On PID", format: "id" },
        { key: "pid", label: "PID", format: "id" },
        { key: "started_seen_at", label: "First Seen", format: "time" },
        { key: "last_seen_at", label: "Last Seen", format: "time" },
        { key: "last_moved_at", label: "Last Moved", format: "time" },
      ],
    },
  },
  get_pg_disk_usage: {
    table: {
      rowsKey: "snapshots",
      emptyText: "No disk usage snapshot in this window.",
      columns: [
        { key: "captured_at", label: "Captured", format: "time" },
        { key: "failed_count", label: "Archive Failures", format: "int" },
        { key: "archive_ready_files", label: "Files Waiting", format: "int" },
        { key: "wal_dir_bytes", label: "pg_wal Size", format: "bytes" },
        { key: "temp_dir_bytes", label: "Temp Size", format: "bytes" },
        { key: "log_dir_bytes", label: "Log Dir Size", format: "bytes" },
      ],
    },
  },
  get_pg_capacity_forecast: {
    table: {
      rowsKey: "disk.volumes",
      emptyText: "No volume has a forecast.",
      columns: [
        { key: "name", label: "Volume" },
        { key: "date", label: "Runs Out" },
        { key: "days_left", label: "Days Left", format: "num1" },
        { key: "used", label: "Used", format: "bytes" },
        { key: "limit", label: "Limit", format: "bytes" },
        { key: "growth_per_day", label: "Growth per Day", format: "bytes" },
        { key: "sentence", label: "What It Says" },
      ],
    },
  },
  /* #12052: the fullest sequences first, the columns the Activity tab panel draws. */
  get_pg_sequence_capacity: {
    table: {
      rowsKey: "sequences",
      emptyText: "No sequence is at or above the percent used filter.",
      columns: [
        { key: "database", label: "Database" },
        { key: "sequence", label: "Sequence" },
        { key: "owner_table", label: "Owner Table" },
        { key: "owner_column", label: "Owner Column" },
        { key: "percent_used", label: "% Used", format: "num2" },
        { key: "band", label: "Band" },
        { key: "days_to_exhaustion", label: "Days Left", format: "num1" },
      ],
    },
  },
  /* #12101: the logical replication subscribers, stalled ones first. */
  get_pg_subscriptions: {
    table: {
      rowsKey: "subscriptions",
      emptyText: "No logical replication subscription on this server.",
      columns: [
        { key: "database", label: "Database" },
        { key: "subscription", label: "Subscription" },
        { key: "state", label: "State" },
        { key: "lag_seconds", label: "Lag (s)", format: "num1" },
        { key: "apply_errors_in_window", label: "Apply Errors" },
        { key: "sync_errors_in_window", label: "Sync Errors" },
        { key: "sync_seq_errors_in_window", label: "Sequence Sync Errors" },
      ],
    },
  },
  /* #12844: the pools of the PgBouncer in front of the server. */
  get_pg_bouncer: {
    table: {
      rowsKey: "pools",
      emptyText: "No PgBouncer pool is stored for this server.",
      columns: [
        { key: "database", label: "Database" },
        { key: "user_name", label: "User" },
        { key: "pool_mode", label: "Mode" },
        { key: "clients_active", label: "Active", format: "int" },
        { key: "clients_waiting", label: "Waiting", format: "int" },
        { key: "max_wait_ms", label: "Longest", format: "ms" },
        { key: "servers_active", label: "Servers", format: "int" },
        { key: "servers_idle", label: "Idle", format: "int" },
        { key: "pool_size", label: "Size", format: "int" },
        { key: "backend", label: "Host" },
      ],
    },
  },
  get_pg_patroni: {
    table: {
      rowsKey: "members",
      stampKey: "collected_at",
      noteQuiet: true,
      emptyText: "No Patroni member is stored for this server.",
      columns: [
        { key: "name", label: "Member" },
        { key: "role", label: "Role" },
        { key: "state", label: "State" },
        { key: "lag_bytes", label: "Lag", format: "bytes" },
        { key: "timeline", label: "Timeline" },
      ],
    },
  },
  get_pg_replication_stats: {
    table: {
      rowsKey: "replicas",
      emptyText: "No replica was connected in this window.",
      columns: [
        { key: "application_name", label: "Replica" },
        { key: "state", label: "State" },
        { key: "sync_state", label: "Sync" },
        { key: "replay_lag_ms", label: "Replay Lag", format: "ms" },
        { key: "worst_replay_lag_ms", label: "Worst Lag", format: "ms" },
        { key: "replay_bytes_behind", label: "Bytes Behind", format: "int" },
      ],
    },
  },
  get_long_query_completions: {
    table: {
      rowsKey: "completions",
      emptyText: "No long-running completions in this window.",
      columns: [
        { key: "event_time", label: "Time", format: "time" },
        { key: "statement", label: "Statement", wrap: true, valueList: false },
        { key: "database_name", label: "Database", name: true },
        { key: "duration_ms", label: "Duration", format: "ms" },
        { key: "cpu_ms", label: "CPU", format: "ms" },
        { key: "row_count", label: "Rows", format: "int" },
        { key: "session_id", label: "SPID", format: "int" },
      ],
    },
  },
  get_plan_corrections: {
    table: {
      rowsKey: "recommendations",
      emptyText: "No tuning recommendations in this window.",
      columns: [
        { key: "collection_time", label: "Collected", format: "time" },
        { key: "query_text", label: "Query", wrap: true },
        { key: "database_name", label: "Database", name: true },
        { key: "query_id", label: "Query ID", format: "int" },
        { key: "recommendation_state", label: "State" },
        { key: "recommendation_reason", label: "Reason", wrap: true },
        { key: "score", label: "Score", format: "int" },
      ],
    },
  },
  get_collection_log: {
    table: {
      rowsKey: "runs",
      emptyText: "No collector runs in the selected window.",
      columns: [
        { key: "collection_time", label: "When", format: "time" },
        { key: "collector", label: "Collector" },
        { key: "status", label: "Status", statusSev: true },
        { key: "duration_ms", label: "Total", format: "ms" },
        { key: "rows_collected", label: "Rows", format: "int" },
        { key: "error_message", label: "Error", wrap: true, localizeText: true, plain: "counts" },
        { key: "run_note", label: "Run note", wrap: true, localizeText: true, plain: "counts", hideWhenEmpty: true },
        { key: "read_source", label: "Read source", wrap: true, hideWhenEmpty: true },
      ],
    },
  },
  get_running_jobs: {
    table: {
      rowsKey: "jobs",
      emptyText: "No SQL Agent jobs were running at the last collection.",
      columns: [
        { key: "job_name", label: "Job", name: true },
        { key: "start_time", label: "Started", format: "time" },
        { key: "current_duration_formatted", label: "Running for" },
        { key: "avg_duration_formatted", label: "Average" },
        { key: "is_running_long", label: "Long", format: "bool" },
      ],
    },
  },
  get_collector_cost: {
    table: {
      rowsKey: "trend",
      emptyText: "No cost samples for this collector.",
      columns: [
        { key: "day", label: "Day" },
        { key: "partial", label: "Part Of A Day", format: "bool" },
        { key: "run_count", label: "Runs", format: "int" },
        { key: "total_sql_ms", label: "Total SQL", format: "ms" },
        { key: "avg_sql_ms", label: "Avg SQL", format: "ms" },
        { key: "max_sql_ms", label: "Max SQL", format: "ms" },
      ],
    },
    /* Without a collector_name the read answers for the whole fleet: collectors[] ranked, not a day trend. */
    tableFleet: {
      rowsKey: "collectors",
      emptyText: "No collector cost samples in this window.",
      columns: [
        { key: "collector_name", label: "Collector" },
        { key: "run_count", label: "Runs", format: "int" },
        { key: "total_sql_ms", label: "Total SQL", format: "ms" },
        { key: "avg_sql_ms", label: "Avg SQL", format: "ms" },
        { key: "max_sql_ms", label: "Max SQL", format: "ms" },
      ],
    },
  },
  get_tempdb_trend: {
    table: {
      rowsKey: "trend",
      emptyText: "No tempdb samples in this window.",
      columns: [
        { key: "time", label: "Time", format: "time" },
        { key: "total_reserved_mb", label: "Reserved", format: "mbfit" },
        { key: "user_objects_mb", label: "User objects", format: "mbfit" },
        { key: "internal_objects_mb", label: "Internal objects", format: "mbfit" },
        { key: "version_store_mb", label: "Version store", format: "mbfit" },
      ],
    },
    line: {
      rowsKey: "trend",
      xKey: "time",
      format: "mb",
      emptyText: "No tempdb samples in this window.",
      series: [
        { key: "total_reserved_mb", label: "Reserved" },
        { key: "user_objects_mb", label: "User objects" },
        { key: "internal_objects_mb", label: "Internal objects" },
        { key: "version_store_mb", label: "Version store" },
        /* #8881: the tempdb log's used space (the fullest it was in the bucket), null where the engine could not report the log or the row predates it. */
        { key: "peak_log_used_mb", label: "Log used" },
      ],
    },
  },
  get_database_sizes: {
    table: {
      rowsKey: "databases",
      emptyText: "No database sizes in the latest snapshot.",
      noteKey: "note",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "total_size_mb", label: "Total", format: "mbfit" },
        { key: "used_size_mb", label: "Used", format: "mbfit" },
        /* size_note: the read's own sentence for the row another database on an Azure SQL Database server gets (its log
           size is not reported). Only that row has the key, so the column is left out unless a row fills it. */
        { key: "size_note", label: "Note", wrap: true, hideWhenEmpty: true },
      ],
    },
  },
  get_file_io_stats: {
    table: {
      rowsKey: "files",
      emptyText: "No file I/O rows in the latest snapshot.",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "file_name", label: "File", name: true },
        { key: "file_type", label: "Type" },
        { key: "size_mb", label: "Size", format: "mbfit", nullKey: "size_note" },
        { key: "avg_read_latency_ms", label: "Read latency (ms)", format: "num1" },
        { key: "avg_write_latency_ms", label: "Write latency (ms)", format: "num1" },
        { key: "delta_reads", label: "Reads", format: "int" },
        { key: "delta_writes", label: "Writes", format: "int" },
        { key: "physical_name", label: "Path", name: true, path: true },
      ],
    },
  },
  get_pvs_stats: {
    table: {
      rowsKey: "databases",
      emptyText:
        "No PVS rows. The collector reads a SQL Server 2019+ DMV, and a server with Accelerated Database Recovery off has nothing to report.",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "is_adr_on", label: "ADR", format: "bool" },
        { key: "pvs_size_mb", label: "PVS size", format: "mbfit" },
        { key: "pct_of_database", label: "% of DB", format: "num1" },
        { key: "database_data_size_mb", label: "Data size", format: "mbfit" },
        { key: "aborted_transaction_count", label: "Aborted txns", format: "int" },
        { key: "oldest_active_transaction_id", label: "Oldest active txn", format: "int" },
      ],
    },
  },
  get_default_trace_events: {
    table: {
      rowsKey: "events",
      emptyText: "No significant default trace events in this window.",
      columns: [
        { key: "event_time", label: "Time", format: "time" },
        { key: "category", label: "Category" },
        { key: "event_name", label: "Event" },
        { key: "database_name", label: "Database", name: true },
        { key: "object_name", label: "Object" },
        { key: "login_name", label: "Login" },
        { key: "application_name", label: "Application" },
        { key: "duration_ms", label: "Duration", format: "ms" },
        { key: "growth_mb", label: "Growth", format: "mbfit" },
        { key: "error_number", label: "Error", format: "int" },
        { key: "text_data", label: "Detail", wrap: true },
      ],
    },
  },
  get_server_summary: {
    /* One object, so the table draws it as one row (rowsKey "."); the stat part is the same keys as tiles. */
    table: {
      rowsKey: ".",
      tools: false,
      emptyText: "No server summary is available.",
      columns: [
        { key: "cpu_percent", label: "SQL CPU", format: "pct" },
        { key: "memory_mb", label: "Memory", format: "mb" },
        { key: "blocking_count", label: "Blocking (recent)", format: "int" },
        { key: "blocking_measured", label: "Blocking watched", format: "bool" },
        { key: "deadlock_count", label: "Deadlocks (recent)", format: "int" },
        { key: "deadlocks_measured", label: "Deadlocks watched", format: "bool" },
        { key: "last_collection", label: "Last collection", format: "time" },
      ],
    },
    stat: {
      emptyText: "No server summary is available.",
      stats: [
        { key: "cpu_percent", label: "SQL CPU", format: "pct" },
        { key: "memory_mb", label: "Memory", format: "mb" },
        /* #12948: a 0 that nothing watched is no measurement, so the tile says n/a as the fleet card does. */
        { key: "blocking_count", label: "Blocking (recent)", format: "int", measuredKey: "blocking_measured" },
        { key: "deadlock_count", label: "Deadlocks (recent)", format: "int", measuredKey: "deadlocks_measured" },
        { key: "last_collection", label: "Last collection", format: "reltime", small: true },
      ],
    },
  },
  get_ag_health: {
    table: {
      rowsKey: "availability_groups",
      emptyText: "No availability groups reported.",
      columns: [
        { key: "server_name", label: "Reporting server" },
        { key: "ag_name", label: "Group" },
        { key: "primary_replica", label: "Primary" },
        { key: "severity_label", label: "Severity", statusSev: true },
        { key: "collection_time", label: "Snapshot", format: "time" },
      ],
    },
  },
  get_store_metrics: {
    /* objects[] holds byte rows and background-job rows; the columns the other kind lacks stay empty. */
    table: {
      rowsKey: "objects",
      emptyText: "No store metrics were recorded.",
      columns: [
        { key: "object_kind", label: "Kind" },
        { key: "object_name", label: "Object" },
        { key: "total_bytes", label: "Bytes", format: "int", hideWhenEmpty: true },
        { key: "size_estimated", label: "Estimated", format: "bool", hideWhenEmpty: true },
        { key: "growth_mixed_forms", label: "Growth mixes forms", format: "bool", hideWhenEmpty: true },
        { key: "growth_bytes", label: "Growth (bytes)", format: "int", hideWhenEmpty: true },
        { key: "delta_since", label: "Since", hideWhenEmpty: true },
        { key: "size_note", label: "Size note", wrap: true, hideWhenEmpty: true },
        { key: "last_run_duration_ms", label: "Last run", format: "ms", hideWhenEmpty: true },
        { key: "schedule_interval_ms", label: "Cadence", format: "ms", hideWhenEmpty: true },
        { key: "duration_vs_cadence_percent", label: "Of cadence %", format: "num1", hideWhenEmpty: true },
        { key: "total_failures", label: "Failures", format: "int", hideWhenEmpty: true },
        { key: "failures_in_window", label: "Failures in window", format: "int", hideWhenEmpty: true },
      ],
    },
  },
  get_mute_rules: {
    table: {
      rowsKey: "mute_rules",
      emptyText: "No mute rules are configured.",
      columns: [
        { key: "id", label: "Id", format: "int" },
        { key: "enabled", label: "Enabled", format: "bool" },
        { key: "server_name", label: "Server" },
        { key: "metric_name", label: "Metric" },
        { key: "expires_at_utc", label: "Expires", format: "time" },
        { key: "reason", label: "Reason", wrap: true },
      ],
    },
  },
  get_alert_history: {
    table: {
      rowsKey: "alerts",
      emptyText: "No alerts recorded in this window",
      columns: [
        { key: "alert_time", label: "Time", format: "time" },
        { key: "server_name", label: "Server" },
        { key: "metric_name", label: "Alert Type" },
        /* stateZeroDash: a state-only row's stored 0 (the row's state_only: a resolution, Database State, Agent Not Running) is not a
           reading and shows as the dash Alert History shows, not 0.00; a measured row keeps its number. */
        { key: "current_value", label: "Value", format: "num2", stateZeroDash: true },
        { key: "threshold_value", label: "Threshold", format: "num2", stateZeroDash: true },
        { key: "notification_type", label: "Channel" },
        { key: "muted", label: "Muted", format: "bool" },
        { key: "detail_text", label: "Detail", wrap: true, localizeAlertDetail: true },
      ],
    },
  },
  get_cpu_utilization: {
    table: {
      rowsKey: "samples",
      emptyText: "No CPU samples in this window.",
      columns: [
        { key: "sample_time", label: "Time", format: "time" },
        { key: "sql_server_cpu", label: "SQL CPU %", format: "int" },
        { key: "other_process_cpu", label: "Other %", format: "int" },
        { key: "total_cpu", label: "Total %", format: "int" },
      ],
    },
    line: {
      rowsKey: "samples",
      xKey: "sample_time",
      format: "pct",
      unit: "%",
      emptyText: "No CPU samples in this window.",
      series: [
        { key: "sql_server_cpu", label: "SQL CPU %" },
        { key: "other_process_cpu", label: "Other %" },
        { key: "total_cpu", label: "Total %" },
      ],
    },
  },
  get_pg_cpu_utilization: {
    table: {
      rowsKey: "samples",
      emptyText: "No instance CPU samples in this window. It is collected for Amazon Aurora, Amazon RDS, Azure and Google servers.",
      columns: [
        { key: "sample_time", label: "Time", format: "time" },
        { key: "cpu_percent", label: "CPU %", format: "num1" },
        { key: "peak_cpu_percent", label: "Peak CPU %", format: "num1" },
        { key: "acu_utilization_percent", label: "ACU %", format: "num1" },
        { key: "memory_percent", label: "Memory %", format: "num1" },
      ],
    },
    line: {
      rowsKey: "samples",
      xKey: "sample_time",
      format: "pct",
      unit: "%",
      emptyText: "No instance CPU samples in this window. It is collected for Amazon Aurora, Amazon RDS, Azure and Google servers.",
      series: [
        { key: "cpu_percent", label: "CPU %" },
        { key: "acu_utilization_percent", label: "ACU %" },
        { key: "memory_percent", label: "Memory %" },
      ],
    },
  },
  get_blocking_stats: {
    table: {
      rowsKey: "blocking_duration",
      sourceKey: "source",
      noteKey: "count_note",
      windowKey: "windows.blocking",
      emptyText: "No blocking in this window.",
      columns: [
        { key: "time", label: "Time", format: "time" },
        { key: "event_count", label: "Events", format: "int" },
        { key: "total_duration_ms", label: "Total wait", format: "ms" },
        { key: "max_duration_ms", label: "Max wait", format: "ms" },
        { key: "avg_duration_ms", label: "Avg wait", format: "ms" },
      ],
    },
    line: {
      rowsKey: "blocking_duration",
      sourceKey: "source",
      windowKey: "windows.blocking",
      xKey: "time",
      format: "ms",
      emptyText: "No blocking in this window.",
      series: [
        { key: "total_duration_ms", label: "Total Wait (ms)" },
        { key: "max_duration_ms", label: "Max Wait (ms)" },
      ],
    },
  },
  get_lock_wait_trend: {
    table: {
      rowsKey: "trend",
      emptyText: "No lock waits in this window.",
      columns: [
        { key: "collection_time", label: "Time", format: "time" },
        { key: "wait_time_ms_per_second", label: "Lock wait ms/sec", format: "num1" },
        { key: "peak_wait_time_ms_per_second", label: "Peak ms/sec", format: "num1" },
      ],
    },
    line: {
      rowsKey: "trend",
      xKey: "collection_time",
      format: "num1",
      emptyText: "No lock waits in this window.",
      series: [{ key: "wait_time_ms_per_second", label: "Lock wait ms/sec" }],
    },
  },
  get_deadlocks: {
    table: {
      rowsKey: "deadlocks",
      emptyText: "No deadlocks in this window.",
      columns: [
        { key: "deadlock_time", label: "Deadlock Time", format: "time" },
        { key: "victim_process_id", label: "Victim" },
        { key: "victim_sql_text", label: "Victim SQL", wrap: true },
        { key: "process_summary", label: "Processes", wrap: true },
        { key: "has_deadlock_xml", label: "Graph captured", format: "bool" },
      ],
    },
  },
  get_query_store_regressions: {
    table: {
      rowsKey: "regressions",
      emptyText: "No Query Store regressions in this window.",
      columns: [
        { key: "database_name", label: "Database", name: true },
        { key: "query_id", label: "Query id" },
        { key: "severity", label: "Severity", format: "status" },
        { key: "baseline_cpu_ms", label: "Baseline CPU", format: "ms" },
        { key: "recent_cpu_ms", label: "Recent CPU", format: "ms" },
        { key: "cpu_regression_percent", label: "CPU change %", format: "num1" },
        { key: "duration_regression_percent", label: "Duration change %", format: "num1" },
        { key: "additional_duration_ms", label: "Added time", format: "ms" },
        { key: "query_text", label: "Query", wrap: true },
      ],
    },
  },
  get_slow_reads: {
    table: {
      rowsKey: "reads",
      emptyText: "No slow reads were recorded.",
      columns: [
        { key: "read_time", label: "Time", format: "time" },
        { key: "surface", label: "Surface" },
        { key: "route", label: "Route" },
        { key: "outcome", label: "Outcome" },
        { key: "total_ms", label: "Total", format: "ms" },
        { key: "source", label: "Source" },
        { key: "server_name", label: "Server" },
        { key: "caller", label: "Caller" },
        { key: "reply_bytes", label: "Reply (bytes)", format: "int" },
        { key: "statement_summary", label: "Statements", wrap: true },
      ],
    },
  },
  get_read_latency: {
    table: {
      rowsKey: "reads",
      emptyText: "No reads were recorded in this window.",
      /* #5506 part 3: the live long-read admission of this service process (never stored), above the stored rows. */
      statusKey: "admission",
      columns: [
        { key: "surface", label: "Surface" },
        { key: "route", label: "Route" },
        { key: "window_band", label: "Window" },
        { key: "count", label: "Reads", format: "int" },
        { key: "p50_ms", label: "p50", format: "ms" },
        { key: "p95_ms", label: "p95", format: "ms" },
        { key: "p99_ms", label: "p99", format: "ms" },
        { key: "mean_ms", label: "Mean", format: "ms" },
        { key: "max_ms", label: "Max", format: "ms" },
        { key: "timeouts", label: "Timeouts", format: "int" },
        { key: "fallbacks", label: "Fallbacks", format: "int" },
        { key: "gate_failures", label: "Gate failures", format: "int" },
        { key: "max_in_flight", label: "Max in flight", format: "int" },
        /* #5506 part 3 (round 2, L6): the wait for a store connection only; the admission queue's wait is its own column. */
        { key: "wait_total_ms", label: "Store wait", format: "ms" },
        { key: "queued", label: "Queued", format: "int" },
        { key: "queue_wait_ms", label: "Queue wait", format: "ms" },
        { key: "queue_wait_p95_ms", label: "Queue p95", format: "ms" },
        { key: "rejected", label: "Busy", format: "int" },
        { key: "cache_hits", label: "Cache hits", format: "int" },
        { key: "cancelled", label: "Cancelled", format: "int" },
        { key: "refused", label: "Refused", format: "int" },
        { key: "distinct_callers", label: "Callers", format: "int" },
        { key: "mean_reply_bytes", label: "Mean reply (bytes)", format: "int" },
      ],
    },
  },
  get_collector_stall_probes: {
    table: {
      rowsKey: "probes",
      emptyText: "No stall probes were recorded.",
      columns: [
        { key: "probe_time", label: "Time", format: "time" },
        { key: "collector_name", label: "Collector" },
        { key: "outcome", label: "Outcome" },
        { key: "query_ms", label: "Query", format: "ms" },
        { key: "top_wait_type", label: "Top Wait" },
        { key: "waiting_task_count", label: "Waiting Tasks", format: "int" },
      ],
    },
  },
  get_analysis_findings: {
    table: {
      rowsKey: "findings",
      emptyText: "No findings in this window.",
      columns: [
        { key: "last_seen", label: "Last seen", format: "time" },
        { key: "category_name", label: "Category" },
        { key: "story_path", label: "Story", wrap: true },
        { key: "severity", label: "Severity", format: "num2" },
        { key: "confidence", label: "Confidence", format: "num2" },
        { key: "occurrences", label: "Occurrences", format: "int" },
        { key: "first_seen", label: "First seen", format: "time" },
      ],
    },
  },
  /* #5904: the Investigations page's two reads. The page reads the requests' columns from here, so they live once. */
  list_investigation_requests: {
    table: {
      rowsKey: "requests",
      emptyText: "No investigation requests.",
      columns: [
        { key: "opened_at", label: "Opened", format: "time" },
        { key: "state", label: "State" },
        /* #8578: the registry's display name, which every row carries (it falls back to the name the request was opened with). server_name is the
           label the opening alert or finding carried, so requests opened before that was one name show one server under two. */
        { key: "display_name", label: "Server" },
        { key: "first_metric", label: "Metric" },
        { key: "family", label: "Family" },
        { key: "alert_count", label: "Alerts", format: "int" },
        { key: "claimed_by", label: "Agent" },
        { key: "held_by", label: "Held", format: "held", wrap: true },
        { key: "lease_until", label: "Lease until", format: "time" },
        { key: "reported_at", label: "Reported", format: "time" },
        { key: "route_id", label: "Route", format: "int" },
        { key: "verdict", label: "Verdict" },
        { key: "claim_count", label: "Claims", format: "int" },
        { key: "expires_at", label: "Expires", format: "time" },
        { key: "practice_of", label: "Practice" },
      ],
    },
  },
  get_investigation_reports: {
    table: {
      rowsKey: "journal",
      emptyText: "No journal rows for this request.",
      columns: [
        { key: "event_time", label: "Time", format: "time" },
        { key: "event", label: "Event" },
        { key: "actor", label: "Actor" },
        { key: "reason", label: "Reason", wrap: true },
      ],
    },
  },
};

/**
 * #7670: a table cell that carries its own columns (a Custom View built from a sample read keeps only key, label and format) still says its
 * collector notes in the words the catalog's column for the same read and key uses ("shred gated: 1", not "shred_gated=1"). `plain` and
 * `localizeText` come across only for a column that sets neither and has no format. `stateZeroDash` (#8492: an alert-history value column
 * whose stored 0 on a state-only row is not a reading) comes across to a column of the same key whatever its format, so a saved view's
 * Value and Threshold columns show the dash Alert History shows rather than 0.00. A cell that is not a table, or has no columns of its
 * own, comes back as it is.
 */
export function withCatalogWords(cell) {
  if (!cell || cell.viz !== "table" || !(Array.isArray(cell.columns) && cell.columns.length)) return cell;
  const entry = READ_FIELDS[cell.read];
  const known = entry ? [...((entry.table && entry.table.columns) || []), ...((entry.tableFleet && entry.tableFleet.columns) || [])] : [];
  if (!known.length) return cell;
  let changed = false;
  const columns = cell.columns.map((c) => {
    if (!c) return c;
    let next = c;
    if (!c.format && c.plain === undefined && c.localizeText === undefined) {
      const words = known.find((k) => k.key === c.key && k.plain);
      if (words) next = { ...next, plain: words.plain, localizeText: words.localizeText };
    }
    if (c.stateZeroDash === undefined && known.some((k) => k.key === c.key && k.stateZeroDash === true)) {
      next = { ...next, stateZeroDash: true };
    }
    if (next !== c) changed = true;
    return next;
  });
  return changed ? { ...cell, columns } : cell;
}

/**
 * The cell with the fields its viz needs filled in from READ_FIELDS. A cell that already carries its own field
 * array, a viz the catalog has no part for, and a read with no entry come back as they were.
 */
export function resolveReadTable(cell) {
  if (!cell) return cell;
  const field = cell.viz === "line" ? "series" : cell.viz === "stat" ? "stats" : cell.viz === "table" ? "columns" : null;
  if (!field) return cell;
  if (Array.isArray(cell[field]) && cell[field].length) return withCatalogWords(cell);
  const entry = READ_FIELDS[cell.read];
  const fleet = cell.viz === "table" && entry && entry.tableFleet && !(cell.params && cell.params.collector_name);
  const part = entry && (fleet ? entry.tableFleet : entry[cell.viz]);
  return part ? { ...cell, ...part } : cell;
}
