/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The Daily Health Report settings write (#7041), <c>PUT /api/alert-settings/daily-report</c>. The body is the <c>daily_report</c>
/// group of <c>get_alert_settings</c>, run through <see cref="DarlingMcpAlertTools.UpdateAlertSettings"/> on the writes arm, so
/// the ranges and time zone check are the tool's. A refused value answers 400 with the tool's sentence.
/// </summary>
internal static class DarlingWebAlertSettings
{
    /// <summary>
    /// The settings <c>PUT /api/alert-settings</c> may write (#12805): only what the Alert Settings tab draws. The key "" is the
    /// top level. Delivery credentials, webhook addresses and mail settings are on no list, so this route can neither set nor read them.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string[]> EditableSettings = new Dictionary<string, string[]>(StringComparer.Ordinal)
    {
        [""] = ["alerts_enabled", "notify_connection_changes", "notify_connection_down_at_startup", "connection_refire_minutes", "cooldown_minutes", "excluded_databases", "excluded_volumes"],
        ["cpu"] = ["enabled", "threshold_percent", "mode"],
        ["blocking"] = ["enabled", "count_threshold", "wait_threshold_seconds", "pg_count_threshold"],
        ["deadlocks"] = ["enabled", "count_threshold", "pg_count_threshold"],
        ["health_bands"] = ["deadlock_warn_per_hour", "deadlock_critical_per_hour", "blocking_warn_per_hour", "blocking_critical_per_hour",
            "blocking_warn_wait_seconds", "blocking_critical_wait_seconds", "blocking_warn_snapshot_wait_seconds", "blocking_critical_snapshot_wait_seconds"],
        ["poison_wait"] = ["enabled"],
        ["runnable_queue"] = ["enabled", "warning_per_scheduler", "critical_per_scheduler"],
        ["client_timeouts"] = ["enabled", "warning_per_minute", "critical_per_minute", "warning_multiple", "critical_multiple"],
        ["identity_capacity"] = ["enabled", "warning_percent", "critical_percent"],
        ["report_failure"] = ["enabled", "lookback_minutes"],
        ["long_running_query"] = ["enabled", "threshold_minutes", "max_results", "exclude_sp_server_diagnostics", "exclude_wait_for",
            "exclude_backups", "exclude_misc_waits", "exclude_cdc", "excluded_program_name_prefixes", "excluded_logins"],
        ["tempdb_space"] = ["enabled", "threshold_percent"],
        ["tempdb_log_space"] = ["enabled", "threshold_percent"],
        ["tempdb_growth_fit"] = ["enabled"],
        ["instance_restarted"] = ["enabled"],
        ["memory_dumps"] = ["enabled"],
        ["severe_error"] = ["enabled"],
        ["wait_pileup"] = ["enabled", "warning_requests", "critical_requests", "window_minutes"],
        ["low_disk"] = ["enabled", "threshold_percent", "threshold_gb", "critical_free_percent", "critical_free_gb"],
        ["self_alerts"] = ["disk_free_warn_percent", "disk_free_warn_gb", "store_growth_enabled", "store_growth_floor_gb", "store_growth_object_floor_gb",
            "collection_stale_minutes", "collection_failure_threshold", "store_job_cadence_warn_percent", "retention_hold_warn_ratio", "retention_hold_critical_ratio"],
        ["pvs"] = ["enabled", "threshold_percent", "floor_gb"],
        ["file_growth"] = ["enabled", "rise_mb", "volume_percent", "lookback_minutes"],
        ["long_running_job"] = ["enabled", "multiplier", "max_minutes"],
        ["failed_job"] = ["enabled", "lookback_minutes"],
        ["database_state"] = ["enabled"],
        ["backup_overdue"] = ["enabled"],
        ["log_backup_overdue"] = ["enabled"],
        ["checkdb_overdue"] = ["enabled"],
        ["agent_alert_gaps"] = ["enabled"],
        ["agent_alert_fired"] = ["enabled"],
        ["ag"] = ["enabled", "lag_threshold_seconds", "redo_queue_threshold_kb", "disconnect_refire_minutes"],
        ["delivery"] = ["mode", "per_event_max", "cooldown_minutes"],
        ["analysis"] = ["enabled", "interval_minutes", "notifications_enabled", "notify_severity", "notify_cooldown_minutes", "uncorroborated_route"],
        ["fleet_sweep"] = ["enabled", "interval_minutes"],
    };

    /// <summary>A partial settings object in <c>get_alert_settings</c>' shape, written by <c>update_alert_settings</c>. Anything off
    /// <see cref="EditableSettings"/> is refused before anything is written. The log line names the person and the fields, never a value.</summary>
    internal static async Task<(int Status, JsonNode Body)> SaveAsync(
        NpgsqlDataSource postgres, ILogger logger, JsonObject body, string editor, bool managedStore = false, bool adminWritesOff = false)
    {
        var fields = new List<string>();
        var status = 500;
        try
        {
            foreach (var (key, value) in body)
            {
                if (key.Length > 0 && value is JsonObject group && EditableSettings.TryGetValue(key, out var names))
                {
                    foreach (var (field, _) in group)
                    {
                        if (Array.IndexOf(names, field) < 0)
                        {
                            return (status = 400, Invalid(key + "." + field));
                        }

                        fields.Add(key + "." + field);
                    }
                }
                else if (Array.IndexOf(EditableSettings[""], key) >= 0)
                {
                    fields.Add(key);
                }
                else
                {
                    return (status = 400, Invalid(key));
                }
            }

            if (fields.Count == 0)
            {
                return (status = 400, new JsonObject { ["status"] = "invalid", ["error"] = "Send at least one setting to change." });
            }

            var answer = await UpdateAsync(postgres, (JsonObject)body.DeepClone(), managedStore, adminWritesOff, logger);
            status = answer.Status;
            return answer;
        }
        finally
        {
            logger.LogInformation("Web alert settings write by {Editor}: status {Status}, fields: {Fields}", editor, status, string.Join(", ", fields));
        }
    }

    private static JsonObject Invalid(string field) =>
        new() { ["status"] = "invalid", ["error"] = "Unknown field: " + (field.Length > 60 ? field[..60] : field) + "." };

    private static readonly string[] s_dailyReportKeys = ["enabled", "send_at", "time_zone", "title"];

    /// <summary>The 403 sentence a refused write answers: the web host runs on whatever login <c>postgres.webConnectionString</c> names.</summary>
    internal static string RefusedMessage(bool managedStore, bool adminWritesOff = false) =>
        DarlingWebStoreWrites.Refused("change alert settings", managedStore, "Change them in the Viewer app", adminWritesOff: adminWritesOff);

    internal static async Task<(int Status, JsonNode Body)> SaveDailyReportAsync(
        NpgsqlDataSource postgres, JsonObject body, bool managedStore = false, bool adminWritesOff = false, ILogger? logger = null)
    {
        var group = new JsonObject();
        foreach (var (key, value) in body)
        {
            if (Array.IndexOf(s_dailyReportKeys, key) < 0)
            {
                return (400, new JsonObject { ["error"] = "Unknown field: " + (key.Length > 40 ? key[..40] : key) + "." });
            }

            group[key] = value?.DeepClone();
        }

        if (group.Count == 0)
        {
            return (400, new JsonObject { ["error"] = "Send at least one of enabled, send_at, time_zone and title." });
        }

        return await UpdateAsync(postgres, new JsonObject { ["daily_report"] = group }, managedStore, adminWritesOff, logger);
    }

    /// <summary>The group and field each Database Protection age is written under, as <c>get_alert_settings</c> names them (#7611).</summary>
    private static readonly (string Group, string Field)[] s_databaseProtectionKeys =
    [
        ("backup_overdue", "threshold_hours"),
        ("log_backup_overdue", "threshold_minutes"),
        ("checkdb_overdue", "threshold_hours"),
    ];

    /// <summary>
    /// The Database Protection overdue ages (#7611), <c>PUT /api/alert-settings/database-protection</c>. Only the age field of each
    /// group is writable (<c>{"backup_overdue":{"threshold_hours":168}, ...}</c>), through <c>update_alert_settings</c>' bounds.
    /// </summary>
    internal static async Task<(int Status, JsonNode Body)> SaveDatabaseProtectionAsync(
        NpgsqlDataSource postgres, JsonObject body, bool managedStore = false, bool adminWritesOff = false, ILogger? logger = null)
    {
        var payload = new JsonObject();
        foreach (var (groupName, groupValue) in body)
        {
            if (groupValue is not JsonObject fields || Array.FindIndex(s_databaseProtectionKeys, k => k.Group == groupName) < 0)
            {
                return (400, new JsonObject { ["error"] = "Unknown field: " + (groupName.Length > 40 ? groupName[..40] : groupName) + "." });
            }

            var group = new JsonObject();
            foreach (var (field, value) in fields)
            {
                if (Array.IndexOf(s_databaseProtectionKeys, (groupName, field)) < 0)
                {
                    return (400, new JsonObject { ["error"] = "Unknown field: " + groupName + "." + (field.Length > 40 ? field[..40] : field) + "." });
                }

                group[field] = value?.DeepClone();
            }

            if (group.Count > 0)
            {
                payload[groupName] = group;
            }
        }

        if (payload.Count == 0)
        {
            return (400, new JsonObject { ["error"] = "Send at least one of backup_overdue.threshold_hours, log_backup_overdue.threshold_minutes and checkdb_overdue.threshold_hours." });
        }

        return await UpdateAsync(postgres, payload, managedStore, adminWritesOff, logger);
    }

    private static async Task<(int Status, JsonNode Body)> UpdateAsync(
        NpgsqlDataSource postgres, JsonObject payload, bool managedStore, bool adminWritesOff, ILogger? logger)
    {
        var json = await DarlingMcpAlertTools.UpdateAlertSettings(postgres, payload.ToJsonString());
        var answer = JsonNode.Parse(json) as JsonObject;
        var status = answer?["status"]?.GetValue<string>();
        switch (status)
        {
            case "updated":
                return (200, answer!);
            case "invalid":
                return (400, new JsonObject { ["error"] = answer!["message"]?.GetValue<string>() ?? "That setting was refused." });
            default:
                var message = answer?["message"]?.GetValue<string>() ?? string.Empty;
                logger?.LogWarning("Web alert settings write failed: {Message}", message);
                return message.Contains("permission denied", StringComparison.OrdinalIgnoreCase)
                    ? (403, new JsonObject { ["error"] = RefusedMessage(managedStore, adminWritesOff) })
                    : (500, new JsonObject { ["error"] = "The settings could not be saved." });
        }
    }
}
