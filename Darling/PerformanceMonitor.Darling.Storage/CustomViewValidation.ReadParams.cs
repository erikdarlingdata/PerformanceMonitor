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

public static partial class CustomViewValidation
{
    /// <summary>
    /// The declared parameters of every read a v1 read panel may name (#6390 S5): read name to its parameters (name, and whether
    /// required), in the order the Service's catalog (<c>DarlingWebEndpoints.CatalogDescriptors</c>) gives them. The Viewer has no catalog,
    /// so it validates against this table, and a test pins every entry equal to the catalog's.
    /// </summary>
    private static readonly IReadOnlyDictionary<string, IReadOnlyList<ReadPanelParam>> SharedReadParams =
        new Dictionary<string, IReadOnlyList<ReadPanelParam>>(StringComparer.Ordinal)
        {
            // New tools do NOT add entries here. A new tool adds one file in the Service (handler and catalog entry) and one in Storage (ReadParams/, its parameters), #9477.
            ["audit_config"] = new ReadPanelParam[] { new("server", false) },
            ["compare_analysis"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("baseline_hours_back", false), new("as_of", false) },
            ["get_analysis_facts"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("source", false), new("min_severity", false), new("as_of", false) },
            ["get_analysis_findings"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("limit", false), new("include_drilldown", false), new("full_text", false) },
            ["get_active_queries"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("blocking_only", false), new("wait_type", false), new("limit", false), new("as_of", false), new("tag", false), new("collection_time", false), new("snapshots_only", false), new("include_monitor", false), new("related", false) },
            ["get_session_stats"] = new ReadPanelParam[] { new("server", false) },
            ["get_waiting_tasks"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("database_name", false), new("as_of", false), new("include_monitor", false) },
            ["get_alert_history"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("include_dismissed", false), new("metric_name", false), new("family", false), new("include_streak", false) },
            ["get_alert_badge_summary"] = Array.Empty<ReadPanelParam>(),
            ["get_alert_settings"] = Array.Empty<ReadPanelParam>(),
            ["get_daily_health_report"] = new ReadPanelParam[] { new("date", false) },
            ["get_alert_details"] = new ReadPanelParam[] { new("server_id", true), new("metric_name", true), new("alert_time", true) },
            ["list_investigation_requests"] = new ReadPanelParam[] { new("state", false), new("server", false), new("family", false), new("limit", false), new("held", false) },
            ["get_investigation_reports"] = new ReadPanelParam[] { new("server", false), new("request_id", false), new("hours", false) },
            ["get_mute_rules"] = new ReadPanelParam[] { new("enabled_only", false) },
            ["get_notification_routes"] = Array.Empty<ReadPanelParam>(),
            ["get_blocked_process_xml"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("database_name", false), new("as_of", false) },
            ["get_block_chain"] = new ReadPanelParam[] { new("server", false), new("event_time", true), new("blocked_spid", true), new("blocked_ecid", false), new("database", false) },
            ["get_blocking"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("database_name", false), new("as_of", false) },
            ["get_blocking_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("as_of", false) },
            ["get_deadlock_detail"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_graph", false), new("as_of", false) },
            ["get_deadlock_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_deadlocks"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_lock_wait_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_plan_corrections"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("full_text", false), new("database_name", false), new("query_id", false) },
            ["get_database_config"] = new ReadPanelParam[] { new("server", false), new("database_name", false) },
            ["get_server_config"] = new ReadPanelParam[] { new("server", false) },
            ["get_trace_flags"] = new ReadPanelParam[] { new("server", false) },
            ["get_database_config_changes"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database_name", false) },
            ["get_database_scoped_config"] = new ReadPanelParam[] { new("server", false), new("database_name", false) },
            ["get_query_store_health"] = new ReadPanelParam[] { new("server", false), new("database_name", false) },
            ["get_server_config_changes"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_trace_flag_changes"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_known_patterns"] = new ReadPanelParam[] { new("server", false), new("metric_name", false) },
            ["get_change_watches"] = new ReadPanelParam[] { new("server", false), new("state", false), new("limit", false), new("watch_id", false), new("applied_offset", false) },
            ["get_collection_health"] = new ReadPanelParam[] { new("server", false), new("collector_name", false) },
            ["get_collection_log"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("collector_name", false), new("min_duration_ms", false), new("status", false) },
            ["get_current_waits_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_client_timeouts"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_identity_capacity"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database_name", false), new("limit", false) },
            ["get_blocking_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("as_of", false) },
            ["get_cpu_utilization"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_file_io_stats"] = new ReadPanelParam[] { new("server", false), new("database_name", false), new("as_of", false) },
            ["get_memory_clerks"] = new ReadPanelParam[] { new("server", false) },
            ["get_memory_stats"] = new ReadPanelParam[] { new("server", false) },
            ["get_perfmon_stats"] = new ReadPanelParam[] { new("server", false), new("counter_name", false), new("instance_name", false) },
            ["get_query_heatmap"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("metric", false), new("database_name", false), new("bucket_minutes", false), new("limit", false), new("as_of", false), new("texts_on_demand", false) },
            ["get_query_store_regressions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("limit", false), new("full_text", false), new("as_of", false) },
            ["get_query_store_clutter"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("include_fleet_median", false), new("as_of", false), new("database_name", false) },
            ["get_resource_use_by_tag"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("tag", false), new("limit", false), new("as_of", false) },
            ["get_query_store_query_history"] = new ReadPanelParam[] { new("database_name", true), new("query_id", true), new("server", false), new("hours", false), new("as_of", false), new("detail", false), new("limit", false), new("offset", false) },
            ["get_forced_plans"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database_name", false) },
            ["get_query_store_hints"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database_name", false) },
            ["get_plan_force_precheck"] = new ReadPanelParam[] { new("database_name", true), new("query_id", true), new("plan_id", true), new("compare_plan_id", false), new("server", false), new("hours", false), new("as_of", false) },
            ["get_query_store_aborts"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("database_name", false), new("as_of", false), new("full_text", false) },
            ["get_cpu_by_database"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("as_of", false) },
            ["get_load_by_caller"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("statements", false), new("as_of", false) },
            ["get_query_pileups"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("min_sessions", false), new("top", false), new("as_of", false) },
            ["get_query_store_top"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("database_name", false), new("as_of", false), new("execution_type", false), new("module_name", false), new("full_text", false), new("tag", false) },
            ["get_long_query_completions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("database_name", false), new("tag", false), new("include_monitor", false) },
            ["get_server_properties"] = new ReadPanelParam[] { new("server", false) },
            ["get_tempdb_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_top_procedures_by_cpu"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("database_name", false), new("order_by", false), new("as_of", false), new("detail", false), new("tag", false) },
            ["get_top_queries_by_cpu"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("database_name", false), new("parallel_only", false), new("min_dop", false), new("order_by", false), new("as_of", false), new("detail", false), new("tag", false) },
            ["get_pg_top_queries"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_text", false), new("as_of", false), new("group_by", false), new("window_start", false), new("window_end", false) },
            ["get_pg_plans"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("query_id", false), new("full_text", false), new("as_of", false) },
            ["get_pg_plan_capture_readiness"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_logging_audit"] = new ReadPanelParam[] { new("server", false) },
            ["get_pg_wraparound_risk"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_xmin_horizon"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_replication_slots"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_autovacuum_health"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_io_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_wait_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_cpu_utilization"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_wait_sampling"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_text", false), new("as_of", false) },
            ["get_pg_kernel_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_text", false), new("as_of", false) },
            ["get_pg_predicate_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_text", false), new("as_of", false) },
            ["get_pg_index_bloat"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("answered_only", false), new("as_of", false) },
            ["get_pg_cron_jobs"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("failed_only", false), new("limit", false), new("as_of", false) },
            ["get_pg_index_gaps"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("kind", false), new("limit", false), new("as_of", false) },
            ["get_pg_top_functions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("order", false), new("limit", false), new("as_of", false) },
            ["get_pg_patroni"] = new ReadPanelParam[] { new("server", false), new("limit", false), new("as_of", false) },
            ["get_pg_bouncer"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_security_checks"] = new ReadPanelParam[] { new("server", false) },
            ["get_pg_index_candidates"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("limit", false), new("as_of", false) },
            ["get_pg_subscriptions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("subscription_name", false), new("limit", false), new("as_of", false) },
            ["get_pg_wraparound_tables"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("database_name", false), new("limit", false), new("as_of", false) },
            ["get_pg_disk_usage"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_autovacuum_workers"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_progress"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_capacity_forecast"] = new ReadPanelParam[] { new("server", false), new("as_of", false) },
            ["get_pg_sequence_capacity"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("min_percent_used", false), new("database_name", false), new("limit", false), new("as_of", false) },
            ["get_pg_column_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_buffer_usage"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_extensions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("database_name", false), new("as_of", false) },
            ["get_pg_lock_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_connections"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("group_by", false), new("limit", false), new("as_of", false) },
            ["get_pg_connection_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_host_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_write_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_server_config"] = new ReadPanelParam[] { new("server", false), new("limit", false), new("include_defaults", false) },
            ["get_pg_server_config_changes"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_schema_changes"] = new ReadPanelParam[] { new("server", false), new("database_name", false), new("object_name", false), new("hours", false), new("as_of", false), new("include_baseline", false), new("limit", false), new("offset", false) },
            ["get_pg_deadlocks"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_deadlock_detail"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("deadlock_hash", false), new("limit", false), new("as_of", false) },
            ["get_pg_instance_events"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("event_kind", false), new("limit", false), new("as_of", false) },
            ["get_instance_events"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("event_kind", false), new("limit", false), new("as_of", false) },
            ["get_pg_log_events"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("family", false), new("min_severity", false), new("limit", false), new("as_of", false), new("sqlstate", false), new("application", false), new("user", false), new("database", false), new("from", false), new("client", false) },
            ["get_pg_log_summary"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database", false), new("application", false), new("user", false), new("sqlstate", false), new("top", false), new("family", false), new("from", false), new("client", false) },
            ["get_pg_wait_trend"] = new ReadPanelParam[] { new("server", false), new("wait_event", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_wait_load_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_query_duration_trend"] = new ReadPanelParam[] { new("server", false), new("queryid", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_query_detail"] = new ReadPanelParam[] { new("server", false), new("queryid", false), new("database", false), new("hours", false), new("as_of", false) },
            ["get_pg_io_trend"] = new ReadPanelParam[] { new("server", false), new("backend_type", false), new("context", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_server_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_checkpoint_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_database_trend"] = new ReadPanelParam[] { new("server", false), new("database", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_pg_standby_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_pg_replication_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_blocking"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("one_per_root", false), new("as_of", false) },
            ["get_pg_blocking_tree"] = new ReadPanelParam[] { new("server", false), new("captured_at", true) },
            ["get_pg_database_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_index_usage"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_table_bloat"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_pg_session_states"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("full_text", false), new("as_of", false) },
            ["get_wait_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_wait_trend"] = new ReadPanelParam[] { new("wait_type", true), new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_wait_types"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["find_database"] = new ReadPanelParam[] { new("database_name", true) },
            ["list_servers"] = Array.Empty<ReadPanelParam>(),
            ["list_query_tags"] = Array.Empty<ReadPanelParam>(),
            ["get_file_io_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false), new("database_name", false) },
            ["get_memory_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_server_trend"] = new ReadPanelParam[] { new("metric", true), new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false), new("clerk_types", false), new("names", false) },
            ["get_perfmon_trend"] = new ReadPanelParam[] { new("counter_name", true), new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_procedure_duration_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false), new("database_name", false), new("procedure_name", false) },
            ["get_query_duration_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false), new("database_name", false) },
            ["get_query_store_duration_trend"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("database_name", false) },
            ["get_query_fleet_summary"] = new ReadPanelParam[] { new("query_hash", true), new("hours", false), new("as_of", false), new("limit", false) },
            ["get_query_trend"] = new ReadPanelParam[] { new("query_hash", true), new("database_name", true), new("server", false), new("hours", false), new("as_of", false), new("bucket_minutes", false) },
            ["get_server_summary"] = new ReadPanelParam[] { new("server", false), new("as_of", false) },
            ["get_overview_baselines"] = new ReadPanelParam[] { new("server", false), new("window_start", true) },
            ["get_daily_summary"] = new ReadPanelParam[] { new("server", false), new("summary_date", false) },
            ["get_daily_summary_range"] = new ReadPanelParam[] { new("server", false), new("days_back", false), new("as_of", false) },
            ["get_fleet_overview"] = new ReadPanelParam[] { new("hours", false), new("detail", false), new("worst_only", false), new("band", false) },
            ["get_sweep_reports"] = new ReadPanelParam[] { new("hours", false), new("as_of", false), new("sweep_id", false), new("watch_state", false) },
            ["get_ag_health"] = new ReadPanelParam[] { new("server", false), new("limit", false), new("as_of", false) },
            ["get_store_metrics"] = new ReadPanelParam[] { new("days_back", false), new("object_kind", false), new("object_name", false), new("limit", false), new("wal_hours_back", false), new("table_activity", false), new("hours", false), new("rank_by", false), new("as_of", false) },
            ["get_store_table_health"] = new ReadPanelParam[] { new("top", false), new("candidates_only", false), new("section", false) },
            ["measure_store_table"] = new ReadPanelParam[] { new("table", false) },
            ["get_store_log"] = new ReadPanelParam[] { new("hours", false), new("limit", false), new("as_of", false), new("query_id", false) },
            ["get_service_starts"] = new ReadPanelParam[] { new("limit", false), new("service_host", false), new("rung", false), new("hours_back", false) },
            ["get_store_checkpoints"] = new ReadPanelParam[] { new("hours", false), new("limit", false), new("as_of", false) },
            ["get_store_pass_steps"] = new ReadPanelParam[] { new("hours", false), new("pass", false), new("step", false), new("limit", false), new("as_of", false) },
            ["get_store_query_history"] = new ReadPanelParam[] { new("query_id", false), new("role", false), new("hours", false), new("top", false), new("order_by", false) },
            ["get_store_query_stats"] = new ReadPanelParam[] { new("role", false), new("order_by", false), new("top", false), new("full_text", false) },
            ["get_store_host"] = new ReadPanelParam[] { new("free_floor_percent", false) },
            ["get_collector_cost"] = new ReadPanelParam[] { new("days_back", false), new("collector_name", false) },
            ["get_collector_stall_probes"] = new ReadPanelParam[] { new("server", false), new("days_back", false), new("limit", false) },
            ["get_oversized_plan_backlog"] = new ReadPanelParam[] { new("server", false), new("include_rows", false), new("limit", false) },
            ["get_slow_reads"] = new ReadPanelParam[] { new("hours", false), new("server", false), new("surface", false), new("route", false), new("limit", false) },
            ["get_read_latency"] = new ReadPanelParam[] { new("hours", false), new("surface", false), new("route", false), new("limit", false), new("split_at", false) },
            ["get_latch_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("as_of", false) },
            ["get_spinlock_stats"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("top", false), new("as_of", false) },
            ["get_memory_grants"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("chart", false), new("bucket_minutes", false) },
            ["get_memory_pressure_events"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_resource_semaphore"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_headroom_projection"] = new ReadPanelParam[] { new("server", false), new("lookback_days", false), new("lookahead_days", false), new("queries_multiplier", false), new("level_shift", false), new("include_hours", false), new("as_of", false), new("offset", false) },
            ["get_database_sizes"] = new ReadPanelParam[] { new("server", false), new("database_name", false), new("as_of", false) },
            ["get_database_protection"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false), new("overdue_only", false) },
            ["get_pvs_stats"] = new ReadPanelParam[] { new("server", false), new("trend_hours_back", false), new("database_name", false), new("as_of", false) },
            ["get_index_usage"] = new ReadPanelParam[] { new("server", false), new("database_name", false), new("limit", false) },
            ["get_object_locking"] = new ReadPanelParam[] { new("server", false), new("limit", false), new("database_name", false), new("detail_database", false), new("detail_schema", false), new("detail_table", false), new("detail_index", false) },
            ["get_object_usage"] = new ReadPanelParam[] { new("server", false), new("days_back", false), new("include_paired_replica", false), new("limit", false), new("offset", false), new("database_name", false) },
            ["get_table_index_sizes"] = new ReadPanelParam[] { new("server", false), new("database_name", false) },
            ["get_cpu_scheduler_pressure"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_plan_cache_bloat"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_running_jobs"] = new ReadPanelParam[] { new("server", false), new("as_of", false) },
            ["get_agent_alerts"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("as_of", false) },
            ["get_job_history"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("job_name", false), new("status", false), new("category", false), new("limit", false), new("min_duration_seconds", false), new("as_of", false) },
            ["get_plan_xml"] = new ReadPanelParam[] { new("query_hash", true), new("server", false), new("database_name", false) },
            ["get_query_store_plan_xml"] = new ReadPanelParam[] { new("database_name", true), new("query_id", true), new("server", false), new("plan_id", false) },
            ["get_procedure_plan_xml"] = new ReadPanelParam[] { new("sql_handle", true), new("server", false) },
            ["get_active_query_plan_xml"] = new ReadPanelParam[] { new("collection_time", true), new("session_id", true), new("server", false), new("request_id", false), new("live", false), new("database_name", false) },
            ["get_blocking_plan_xml"] = new ReadPanelParam[] { new("event_time", true), new("blocked_spid", true), new("blocking_spid", true), new("server", false), new("blocked_ecid", false), new("blocking_ecid", false), new("side", false), new("database_name", false) },
            ["get_deadlock_plan_xml"] = new ReadPanelParam[] { new("collection_time", true), new("deadlock_time", true), new("server", false), new("victim_process_id", false), new("database_name", false) },
            ["get_query_repro_script"] = new ReadPanelParam[] { new("kind", true), new("server", false), new("database_name", false), new("query_hash", false), new("query_id", false), new("plan_id", false), new("collection_time", false), new("session_id", false), new("request_id", false) },
            ["get_default_trace_events"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("database_name", false) },
            ["get_health_parser_cpu_tasks"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_io_issues"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_memory_broker"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_memory_conditions"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_memory_node_oom"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_scheduler_issues"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_severe_errors"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("database_name", false) },
            ["get_health_parser_significant_waits"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false) },
            ["get_health_parser_system_health"] = new ReadPanelParam[] { new("server", false), new("hours", false), new("limit", false), new("as_of", false), new("chart", false), new("bucket_minutes", false) },
            ["get_finops_inventory"] = new ReadPanelParam[] { new("view", false), new("limit", false), new("include_removed", false) },
            ["get_finops_recommendations"] = new ReadPanelParam[] { new("server", false) },
            ["get_finops"] = new ReadPanelParam[] { new("server", false), new("view", false), new("hours", false), new("limit", false), new("database_name", false), new("full_text", false), new("object_name", false) },
        };

    /// <summary>The declared parameters of every read a v1 read panel may name: the shared list above plus the reads each tool registers in
    /// its own file under <c>ReadParams/</c> (<see cref="IReadParamsRegistration"/>).</summary>
    public static IReadOnlyDictionary<string, IReadOnlyList<ReadPanelParam>> KnownReadParams => Reads.Params;

    /// <summary>The declared parameters of one read from <see cref="KnownReadParams"/>, null when the name is not a known read.</summary>
    public static IReadOnlyList<ReadPanelParam>? ReadParams(string read) =>
        KnownReadParams.TryGetValue(read, out var declared) ? declared : null;

    /// <summary>One consistent view of the known reads: the shared lists plus the registered ones.</summary>
    private sealed class ReadSet
    {
        public ReadSet(IReadOnlyList<string> names, IReadOnlyDictionary<string, IReadOnlyList<ReadPanelParam>> parameters)
        {
            Names = names;
            Set = new HashSet<string>(names, StringComparer.Ordinal);
            Params = parameters;
        }

        public IReadOnlyList<string> Names { get; }

        public HashSet<string> Set { get; }

        public IReadOnlyDictionary<string, IReadOnlyList<ReadPanelParam>> Params { get; }
    }

    // Lazy, because the shared lists live in two partial files and C# gives no order between their static initializers. Built once, on
    // first use, by reflection over this assembly, so no caller has to register anything first.
    private static readonly Lazy<ReadSet> AllReads = new(() =>
    {
        var (names, parameters) = ReadParamsRegistrations.Merge(SharedReadNames, SharedReadParams, ReadParamsRegistrations.Discover());
        return new ReadSet(names, parameters);
    });

    private static ReadSet Reads => AllReads.Value;
}
