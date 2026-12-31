/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's writes to the single-row (id=1) <c>config.config_alert_settings</c>: the desired state of the shared alert engine and
/// the scheduled-analysis cadence, which the service's <c>StoreConfigProvider</c> hot-swaps on each reload beacon.
/// <para>Follows <see cref="MonitoredServerUpsertSql"/> / <see cref="GetMuteRulesAsync"/>: public-const SQL (Darling.Tests pin dialect
/// and column parity with <c>StoreConfigProvider.ReadAlertSettingsAsync</c> without a live Postgres), values bound as <c>$N</c>, writes
/// through <see cref="ExecuteWriteAsync"/> so a read-only <c>viewer</c> seat gets <see cref="ViewerReadOnlyException"/> (42501).
/// <c>modified_at</c> is server-side naive-UTC. The bare table name resolves through the <c>collect,config,public</c> search_path.</para>
/// <para>cpu_mode holds the SERVICE's vocabulary, <c>"sql"</c> or <c>"total"</c> (all non-idle CPU), compared case-insensitively against
/// <c>"sql"</c>. The Settings window maps its combo through <see cref="MapCpuModeToStore"/>.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /* The 47 AlertsConfig + AnalysisConfig columns in the SAME order the service reads them
       (StoreConfigProvider.ReadAlertSettingsAsync), so the parity test pins one list against both ends.
       delivery_mode/per_event_max (V18, #1141) then the six long-running-query read knobs + the connection-change
       notify toggle (V20) are appended so the existing ordinals stay pinned. */
    private const string AlertSettingsColumns =
        "enabled, cpu_enabled, cpu_threshold_percent, cpu_mode, blocking_enabled, blocking_count_threshold, " +
        "deadlock_enabled, deadlock_count_threshold, poison_wait_enabled, poison_wait_threshold_ms, " +
        "long_running_query_enabled, long_running_query_threshold_minutes, tempdb_space_enabled, " +
        "tempdb_space_threshold_percent, low_disk_enabled, low_disk_threshold_percent, low_disk_threshold_gb, " +
        "long_running_job_enabled, long_running_job_multiplier, failed_job_enabled, failed_job_lookback_minutes, " +
        "cooldown_minutes, excluded_databases, analysis_enabled, analysis_interval_minutes, " +
        "analysis_notifications_enabled, analysis_notify_severity, delivery_mode, per_event_max, " +
        "long_running_query_max_results, long_running_query_exclude_sp_server_diagnostics, " +
        "long_running_query_exclude_wait_for, long_running_query_exclude_backups, " +
        "long_running_query_exclude_misc_waits, long_running_query_exclude_cdc, notify_connection_changes, " +
        "notify_connection_down_at_startup, connection_refire_minutes, " +
        "notify_ag_health, ag_lag_alert_seconds, ag_redo_queue_alert_kb, " +
        "ag_disconnect_refire_minutes, blocking_wait_seconds_threshold, " +
        "pvs_enabled, pvs_threshold_percent, pvs_floor_gb, database_state_enabled, " +
        "self_disk_free_warn_percent, collection_stale_minutes, collection_failure_threshold, " +
        "disk_critical_free_percent, disk_critical_free_gb, analysis_notify_cooldown_minutes, " +
        "store_job_cadence_warn_percent, " +
        /* #2391: V79 (#2349). APPENDED — this list drives the SELECT ordinals AND the upsert
           parameter positions, so inserting anywhere but the end re-maps both at once. */
        "file_growth_enabled, file_growth_rise_mb, file_growth_volume_percent, file_growth_lookback_minutes, " +
        /* #3297: V119's Retention Held tiers, APPENDED for the reason one line up. */
        "retention_hold_warn_ratio, retention_hold_critical_ratio, " +
        /* #3368: V120's deadlock health-band tiers, APPENDED for the same reason. */
        "deadlock_warn_per_hour, deadlock_critical_per_hour, " +
        /* #3444: V122's PostgreSQL Deadlocks/Blocking count thresholds, APPENDED for the same reason. */
        "pg_deadlock_count_threshold, pg_blocking_count_threshold, " +
        /* #3466: V124's fleet-sweep cadence knobs, APPENDED for the same reason. */
        "fleet_sweep_enabled, fleet_sweep_interval_minutes, " +
        /* #3528: V126's store-disk-warn GB floor, APPENDED for the same reason. */
        "self_disk_free_warn_gb, " +
        /* #3653 (A5, Q5): the Long-Running Query opt-out lists (text[], the excluded_databases shape), APPENDED. */
        "long_running_query_excluded_program_name_prefixes, long_running_query_excluded_logins, " +
        /* #3712 (V137): the uncorroborated-finding route knob's STORE half — nullable text under a CHECK, the one
           tri-state on the row (NULL = the file governs), APPENDED for the same reason. */
        "analysis_uncorroborated_route, " +
        /* #5641 (V177): the Runnable Queue alert's switch and two bars, APPENDED for the same reason. */
        "runnable_queue_enabled, runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler, " +
        /* #5640 (V179): the Client Timeouts alert's switch and two bars, APPENDED for the same reason. The viewer refuses a
           store below StorageVersion.SchemaVersion (RequiredStoreSchemaVersion, checked at connect in MainWindow), so
           the columns always exist where this runs and the SELECT and upsert need no per-version gate (#5641 had none either). */
        "client_timeouts_enabled, client_timeouts_warning_per_minute, client_timeouts_critical_per_minute, " +
        /* #6098 (V200): the Volume Free Space alert's excluded mount points (text[], the excluded_databases shape), APPENDED for
           the same reason and under the same connect-time store gate. */
        "excluded_volumes, " +
        /* #5736 (V211): the relative Client Timeouts bars' two multiples, APPENDED for the same reason and under the same gate. */
        "client_timeouts_warning_multiple, client_timeouts_critical_multiple, " +
        /* #6874 (V222): the Agent Alert Gaps alert's switch (off by default), APPENDED for the same reason and under the same gate. */
        "agent_alert_gaps_enabled, " +
        /* #6873 (V223): the three database protection alert switches (backup, log backup, CHECKDB overdue), APPENDED, same gate. */
        "backup_overdue_enabled, log_backup_overdue_enabled, checkdb_overdue_enabled, " +
        /* #6875 (V224): the Identity Capacity alert's switch (off by default) and its two bars, APPENDED for the same reason and under the same gate. */
        "identity_capacity_enabled, identity_capacity_warning_percent, identity_capacity_critical_percent, " +
        /* #6927 (V228): the blocking health band's four tiers, APPENDED for the same reason and under the same connect-time store gate. */
        "blocking_warn_per_hour, blocking_critical_per_hour, blocking_warn_wait_seconds, blocking_critical_wait_seconds, " +
        /* #7028 (V230): the two snapshot wait tiers, APPENDED under the same connect-time store gate. */
        "blocking_warn_snapshot_wait_seconds, blocking_critical_snapshot_wait_seconds, " +
        /* #7041 (V232): the Daily Health Report's switch, send time (a time of day), zone and title, APPENDED for the same reason and under the same connect-time store gate. */
        "daily_report_enabled, daily_report_send_at, daily_report_time_zone, daily_report_title, " +
        /* #7611 (V245): the three Database Protection ages, APPENDED for the same reason and under the same connect-time store gate. */
        "backup_overdue_threshold_hours, log_backup_overdue_threshold_minutes, checkdb_overdue_threshold_hours, " +
        /* #8881 (V269): the TempDB Log Space switch and bar, APPENDED for the same reason and under the same connect-time store gate (a store below V269 is refused at connect, so the columns exist). */
        "tempdb_log_space_enabled, tempdb_log_space_threshold_percent, " +
        /* #8882 (V270): the TempDB Growth Fit alert's switch, APPENDED for the same reason and under the same connect-time store gate. */
        "tempdb_growth_fit_enabled, " +
        /* #8884 (V271): the Instance Restarted and Memory Dumps switches, APPENDED for the same reason and under the same connect-time store gate. */
        "instance_restarted_enabled, memory_dumps_enabled, " +
        /* #9000 (V276): the Store Growth switch and its two floors, APPENDED for the same reason and under the same connect-time store gate. */
        "self_store_growth_enabled, self_store_growth_floor_gb, self_store_growth_object_floor_gb, " +
        /* #8890 (V328): the Severe Error switch, APPENDED for the same reason and under the same connect-time store gate. */
        "severe_error_enabled, " +
        /* #10153 (V342): the Wait Pile-up switch, bars and window, APPENDED for the same reason and under the same connect-time store gate. */
        "wait_pileup_enabled, wait_pileup_warning_requests, wait_pileup_critical_requests, wait_pileup_window_minutes";


    /// <summary>The single global alert-settings row (id=1), for the Settings window prefill + the migrate-in
    /// defaults check. Column order matches <see cref="AlertSettingsColumns"/>.</summary>
    public const string AlertSettingsSelectSql =
        "SELECT " + AlertSettingsColumns + " FROM config_alert_settings WHERE id = 1";

    /// <summary>Upserts the single global alert-settings row (Settings window Save). ON CONFLICT rewrites every column and bumps
    /// <c>modified_at</c> (and, via the V17 statement trigger, <c>config_version</c>, so the service reloads on its next sweep).
    /// Parameters bind in <see cref="AlertSettingsColumns"/> order, and <c>ViewerControlPlaneStage3bTests</c> pins that every
    /// position exists.</summary>
    public const string AlertSettingsUpsertSql = @"
INSERT INTO config_alert_settings (id, " + AlertSettingsColumns + @", modified_at)
VALUES (1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
        $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43,
        $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54, $55, $56, $57, $58, $59, $60, $61, $62,
        $63, $64, $65, $66, $67, $68, $69, $70, $71, $72, $73, $74, $75, $76, $77, $78, $79, $80, $81, $82, $83, $84, $85, $86, $87, $88, $89, $90, $91, $92, $93, $94, $95, $96, $97, $98, $99, $100, $101, $102, $103, $104, $105, $106, $107, $108, $109, $110, $111, $112,
        (now() AT TIME ZONE 'UTC'))
ON CONFLICT (id) DO UPDATE SET
    enabled = EXCLUDED.enabled,
    cpu_enabled = EXCLUDED.cpu_enabled,
    cpu_threshold_percent = EXCLUDED.cpu_threshold_percent,
    cpu_mode = EXCLUDED.cpu_mode,
    blocking_enabled = EXCLUDED.blocking_enabled,
    blocking_count_threshold = EXCLUDED.blocking_count_threshold,
    deadlock_enabled = EXCLUDED.deadlock_enabled,
    deadlock_count_threshold = EXCLUDED.deadlock_count_threshold,
    poison_wait_enabled = EXCLUDED.poison_wait_enabled,
    poison_wait_threshold_ms = EXCLUDED.poison_wait_threshold_ms,
    long_running_query_enabled = EXCLUDED.long_running_query_enabled,
    long_running_query_threshold_minutes = EXCLUDED.long_running_query_threshold_minutes,
    tempdb_space_enabled = EXCLUDED.tempdb_space_enabled,
    tempdb_space_threshold_percent = EXCLUDED.tempdb_space_threshold_percent,
    low_disk_enabled = EXCLUDED.low_disk_enabled,
    low_disk_threshold_percent = EXCLUDED.low_disk_threshold_percent,
    low_disk_threshold_gb = EXCLUDED.low_disk_threshold_gb,
    long_running_job_enabled = EXCLUDED.long_running_job_enabled,
    long_running_job_multiplier = EXCLUDED.long_running_job_multiplier,
    failed_job_enabled = EXCLUDED.failed_job_enabled,
    failed_job_lookback_minutes = EXCLUDED.failed_job_lookback_minutes,
    cooldown_minutes = EXCLUDED.cooldown_minutes,
    excluded_databases = EXCLUDED.excluded_databases,
    analysis_enabled = EXCLUDED.analysis_enabled,
    analysis_interval_minutes = EXCLUDED.analysis_interval_minutes,
    analysis_notifications_enabled = EXCLUDED.analysis_notifications_enabled,
    analysis_notify_severity = EXCLUDED.analysis_notify_severity,
    delivery_mode = EXCLUDED.delivery_mode,
    per_event_max = EXCLUDED.per_event_max,
    long_running_query_max_results = EXCLUDED.long_running_query_max_results,
    long_running_query_exclude_sp_server_diagnostics = EXCLUDED.long_running_query_exclude_sp_server_diagnostics,
    long_running_query_exclude_wait_for = EXCLUDED.long_running_query_exclude_wait_for,
    long_running_query_exclude_backups = EXCLUDED.long_running_query_exclude_backups,
    long_running_query_exclude_misc_waits = EXCLUDED.long_running_query_exclude_misc_waits,
    long_running_query_exclude_cdc = EXCLUDED.long_running_query_exclude_cdc,
    notify_connection_changes = EXCLUDED.notify_connection_changes,
    notify_connection_down_at_startup = EXCLUDED.notify_connection_down_at_startup,
    connection_refire_minutes = EXCLUDED.connection_refire_minutes,
    notify_ag_health = EXCLUDED.notify_ag_health,
    ag_lag_alert_seconds = EXCLUDED.ag_lag_alert_seconds,
    ag_redo_queue_alert_kb = EXCLUDED.ag_redo_queue_alert_kb,
    ag_disconnect_refire_minutes = EXCLUDED.ag_disconnect_refire_minutes,
    blocking_wait_seconds_threshold = EXCLUDED.blocking_wait_seconds_threshold,
    pvs_enabled = EXCLUDED.pvs_enabled,
    pvs_threshold_percent = EXCLUDED.pvs_threshold_percent,
    pvs_floor_gb = EXCLUDED.pvs_floor_gb,
    database_state_enabled = EXCLUDED.database_state_enabled,
    self_disk_free_warn_percent = EXCLUDED.self_disk_free_warn_percent,
    collection_stale_minutes = EXCLUDED.collection_stale_minutes,
    collection_failure_threshold = EXCLUDED.collection_failure_threshold,
    disk_critical_free_percent = EXCLUDED.disk_critical_free_percent,
    disk_critical_free_gb = EXCLUDED.disk_critical_free_gb,
    analysis_notify_cooldown_minutes = EXCLUDED.analysis_notify_cooldown_minutes,
    store_job_cadence_warn_percent = EXCLUDED.store_job_cadence_warn_percent,
    file_growth_enabled = EXCLUDED.file_growth_enabled,
    file_growth_rise_mb = EXCLUDED.file_growth_rise_mb,
    file_growth_volume_percent = EXCLUDED.file_growth_volume_percent,
    file_growth_lookback_minutes = EXCLUDED.file_growth_lookback_minutes,
    retention_hold_warn_ratio = EXCLUDED.retention_hold_warn_ratio,
    retention_hold_critical_ratio = EXCLUDED.retention_hold_critical_ratio,
    deadlock_warn_per_hour = EXCLUDED.deadlock_warn_per_hour,
    deadlock_critical_per_hour = EXCLUDED.deadlock_critical_per_hour,
    pg_deadlock_count_threshold = EXCLUDED.pg_deadlock_count_threshold,
    pg_blocking_count_threshold = EXCLUDED.pg_blocking_count_threshold,
    fleet_sweep_enabled = EXCLUDED.fleet_sweep_enabled,
    fleet_sweep_interval_minutes = EXCLUDED.fleet_sweep_interval_minutes,
    self_disk_free_warn_gb = EXCLUDED.self_disk_free_warn_gb,
    long_running_query_excluded_program_name_prefixes = EXCLUDED.long_running_query_excluded_program_name_prefixes,
    long_running_query_excluded_logins = EXCLUDED.long_running_query_excluded_logins,
    analysis_uncorroborated_route = EXCLUDED.analysis_uncorroborated_route,
    runnable_queue_enabled = EXCLUDED.runnable_queue_enabled,
    runnable_queue_warning_per_scheduler = EXCLUDED.runnable_queue_warning_per_scheduler,
    runnable_queue_critical_per_scheduler = EXCLUDED.runnable_queue_critical_per_scheduler,
    client_timeouts_enabled = EXCLUDED.client_timeouts_enabled,
    client_timeouts_warning_per_minute = EXCLUDED.client_timeouts_warning_per_minute,
    client_timeouts_critical_per_minute = EXCLUDED.client_timeouts_critical_per_minute,
    excluded_volumes = EXCLUDED.excluded_volumes,
    client_timeouts_warning_multiple = EXCLUDED.client_timeouts_warning_multiple,
    client_timeouts_critical_multiple = EXCLUDED.client_timeouts_critical_multiple,
    agent_alert_gaps_enabled = EXCLUDED.agent_alert_gaps_enabled,
    backup_overdue_enabled = EXCLUDED.backup_overdue_enabled,
    log_backup_overdue_enabled = EXCLUDED.log_backup_overdue_enabled,
    checkdb_overdue_enabled = EXCLUDED.checkdb_overdue_enabled,
    identity_capacity_enabled = EXCLUDED.identity_capacity_enabled,
    identity_capacity_warning_percent = EXCLUDED.identity_capacity_warning_percent,
    identity_capacity_critical_percent = EXCLUDED.identity_capacity_critical_percent,
    blocking_warn_per_hour = EXCLUDED.blocking_warn_per_hour,
    blocking_critical_per_hour = EXCLUDED.blocking_critical_per_hour,
    blocking_warn_wait_seconds = EXCLUDED.blocking_warn_wait_seconds,
    blocking_critical_wait_seconds = EXCLUDED.blocking_critical_wait_seconds,
    blocking_warn_snapshot_wait_seconds = EXCLUDED.blocking_warn_snapshot_wait_seconds,
    blocking_critical_snapshot_wait_seconds = EXCLUDED.blocking_critical_snapshot_wait_seconds,
    daily_report_enabled = EXCLUDED.daily_report_enabled,
    daily_report_send_at = EXCLUDED.daily_report_send_at,
    daily_report_time_zone = EXCLUDED.daily_report_time_zone,
    daily_report_title = EXCLUDED.daily_report_title,
    backup_overdue_threshold_hours = EXCLUDED.backup_overdue_threshold_hours,
    log_backup_overdue_threshold_minutes = EXCLUDED.log_backup_overdue_threshold_minutes,
    checkdb_overdue_threshold_hours = EXCLUDED.checkdb_overdue_threshold_hours,
    tempdb_log_space_enabled = EXCLUDED.tempdb_log_space_enabled,
    tempdb_log_space_threshold_percent = EXCLUDED.tempdb_log_space_threshold_percent,
    tempdb_growth_fit_enabled = EXCLUDED.tempdb_growth_fit_enabled,
    instance_restarted_enabled = EXCLUDED.instance_restarted_enabled,
    memory_dumps_enabled = EXCLUDED.memory_dumps_enabled,
    self_store_growth_enabled = EXCLUDED.self_store_growth_enabled,
    self_store_growth_floor_gb = EXCLUDED.self_store_growth_floor_gb,
    self_store_growth_object_floor_gb = EXCLUDED.self_store_growth_object_floor_gb,
    severe_error_enabled = EXCLUDED.severe_error_enabled,
    wait_pileup_enabled = EXCLUDED.wait_pileup_enabled,
    wait_pileup_warning_requests = EXCLUDED.wait_pileup_warning_requests,
    wait_pileup_critical_requests = EXCLUDED.wait_pileup_critical_requests,
    wait_pileup_window_minutes = EXCLUDED.wait_pileup_window_minutes,
    modified_at = (now() AT TIME ZONE 'UTC')";

    /* #10165 (V352): the Long-Running Job absolute limit. The base statements above stay as they were and run against a store below V352 (a Viewer
       can open a store an older service has not migrated yet). At V352 or newer the column is APPENDED to both, the same way every other
       appended column is. The upsert is derived from the base text so the two cannot drift: the column joins the INSERT list, the VALUES list
       takes $113, and the ON CONFLICT SET takes the column. */
    private const string LongRunningJobMaxMinutesColumn = "long_running_job_max_minutes";

    /// <summary>The alert-settings read for a store at V352 or newer: <see cref="AlertSettingsSelectSql"/> plus the Long-Running Job limit at ordinal 112.</summary>
    public const string AlertSettingsSelectSqlV352 =
        "SELECT " + AlertSettingsColumns + ", " + LongRunningJobMaxMinutesColumn + " FROM config_alert_settings WHERE id = 1";

    /// <summary>The alert-settings upsert for a store at V352 or newer: <see cref="AlertSettingsUpsertSql"/> plus the Long-Running Job limit at $113.</summary>
    public static readonly string AlertSettingsUpsertSqlV352 = AlertSettingsUpsertSql
        .Replace(", modified_at)", ", " + LongRunningJobMaxMinutesColumn + ", modified_at)", StringComparison.Ordinal)
        .Replace("(now() AT TIME ZONE 'UTC'))", "$113, (now() AT TIME ZONE 'UTC'))", StringComparison.Ordinal)
        .Replace("modified_at = (now()", LongRunningJobMaxMinutesColumn + " = EXCLUDED." + LongRunningJobMaxMinutesColumn + ", modified_at = (now()", StringComparison.Ordinal);

    /// <summary>Whether the store has <c>long_running_job_max_minutes</c> (V352, #10165). A probe that cannot tell reads as "no", so an unreachable probe
    /// never makes the viewer name a column an older store lacks. Same rule as <see cref="SupportsMuteRecurrenceAsync"/>.</summary>
    public async Task<bool> StoreHasLongRunningJobMaxMinutesAsync(CancellationToken cancellationToken = default)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= LongRunningJobMaxMinutesSetting.Version;
    }

    /* #1119 (V363): the Report Failure switch and lookback, APPENDED after the Long-Running Job limit the same way (a store at V363 has V352's column):
       ordinals 113-114 in the read, $114-$115 in the upsert. */
    private const string ReportFailureColumns = "report_failure_enabled, report_failure_lookback_minutes";

    /// <summary>The alert-settings read for a store at V363 or newer: <see cref="AlertSettingsSelectSqlV352"/> plus the Report Failure settings at ordinals 113-114.</summary>
    public const string AlertSettingsSelectSqlV363 =
        "SELECT " + AlertSettingsColumns + ", " + LongRunningJobMaxMinutesColumn + ", " + ReportFailureColumns + " FROM config_alert_settings WHERE id = 1";

    /// <summary>The alert-settings upsert for a store at V363 or newer: <see cref="AlertSettingsUpsertSqlV352"/> plus the Report Failure settings at $114-$115.</summary>
    public static readonly string AlertSettingsUpsertSqlV363 = AlertSettingsUpsertSql
        .Replace(", modified_at)", ", " + LongRunningJobMaxMinutesColumn + ", " + ReportFailureColumns + ", modified_at)", StringComparison.Ordinal)
        .Replace("(now() AT TIME ZONE 'UTC'))", "$113, $114, $115, (now() AT TIME ZONE 'UTC'))", StringComparison.Ordinal)
        .Replace("modified_at = (now()", LongRunningJobMaxMinutesColumn + " = EXCLUDED." + LongRunningJobMaxMinutesColumn
            + ", report_failure_enabled = EXCLUDED.report_failure_enabled, report_failure_lookback_minutes = EXCLUDED.report_failure_lookback_minutes, modified_at = (now()", StringComparison.Ordinal);

    /// <summary>Whether the store has the Report Failure settings (V363, #1119). A probe that cannot tell reads as "no", the rule above.</summary>
    public async Task<bool> StoreHasReportFailureSettingsAsync(CancellationToken cancellationToken = default)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= SsrsExecutionLogTable.Version;
    }

    /* #14043 (V422): the Agent Alert Fired switch, APPENDED after the Report Failure settings the same way: ordinal 115 in the read, $116 in the upsert. */
    /// <summary>The alert-settings read for a store at V422 or newer: <see cref="AlertSettingsSelectSqlV363"/> plus the Agent Alert Fired switch at ordinal 115.</summary>
    public const string AlertSettingsSelectSqlV422 =
        "SELECT " + AlertSettingsColumns + ", " + LongRunningJobMaxMinutesColumn + ", " + ReportFailureColumns + ", " + AgentAlertFiredSwitch.Column
        + " FROM config_alert_settings WHERE id = 1";

    /// <summary>The alert-settings upsert for a store at V422 or newer: <see cref="AlertSettingsUpsertSqlV363"/> plus the Agent Alert Fired switch at $116.</summary>
    public static readonly string AlertSettingsUpsertSqlV422 = AlertSettingsUpsertSqlV363
        .Replace(", modified_at)", ", " + AgentAlertFiredSwitch.Column + ", modified_at)", StringComparison.Ordinal)
        .Replace("(now() AT TIME ZONE 'UTC'))", "$116, (now() AT TIME ZONE 'UTC'))", StringComparison.Ordinal)
        .Replace("modified_at = (now()", AgentAlertFiredSwitch.Column + " = EXCLUDED." + AgentAlertFiredSwitch.Column + ", modified_at = (now()", StringComparison.Ordinal);

    /// <summary>Whether the store has the Agent Alert Fired switch (V422, #14043). A probe that cannot tell reads as "no", the rule above.</summary>
    public async Task<bool> StoreHasAgentAlertFiredSwitchAsync(CancellationToken cancellationToken = default)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= AgentAlertFiredSwitch.Version;
    }

    /// <summary>The two <c>cpu_mode</c> values the service honors (it compares case-insensitively against
    /// <see cref="CpuModeSql"/>; anything else is total).</summary>
    public const string CpuModeSql = "sql";
    public const string CpuModeTotal = "total";

    /// <summary>Reads the single global alert-settings row, or null when the store has not seeded it yet
    /// (a pre-Stage-1 store, or the service has not started) — the caller then shows viewer defaults.</summary>
    public async Task<AlertSettingsRow?> GetAlertSettingsAsync(CancellationToken cancellationToken = default)
    {
        var withMaxMinutes = await StoreHasLongRunningJobMaxMinutesAsync(cancellationToken);
        var withReportFailure = await StoreHasReportFailureSettingsAsync(cancellationToken);
        var withAgentAlertFired = await StoreHasAgentAlertFiredSwitchAsync(cancellationToken);
        await using var command = _dataSource.CreateCommand(withAgentAlertFired ? AlertSettingsSelectSqlV422 : withReportFailure ? AlertSettingsSelectSqlV363 : withMaxMinutes ? AlertSettingsSelectSqlV352 : AlertSettingsSelectSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return await reader.ReadAsync(cancellationToken) ? ReadAlertSettingsRow(reader) : null;
    }

    /// <summary>Upserts the single global alert-settings row whole. The Settings window saves with <see cref="SaveAlertSettingsAsync"/>. Read-only seats throw
    /// <see cref="ViewerReadOnlyException"/> via <see cref="ExecuteWriteAsync"/>.</summary>
    public async Task UpsertAlertSettingsAsync(AlertSettingsRow row, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(row);

        var withMaxMinutes = await StoreHasLongRunningJobMaxMinutesAsync(cancellationToken);
        var withReportFailure = await StoreHasReportFailureSettingsAsync(cancellationToken);
        var withAgentAlertFired = await StoreHasAgentAlertFiredSwitchAsync(cancellationToken);
        await using var command = _dataSource.CreateCommand(withAgentAlertFired ? AlertSettingsUpsertSqlV422 : withReportFailure ? AlertSettingsUpsertSqlV363 : withMaxMinutes ? AlertSettingsUpsertSqlV352 : AlertSettingsUpsertSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        BindAlertSettingsUpsert(command, row, withMaxMinutes, withReportFailure, withAgentAlertFired);
        await ExecuteWriteAsync(command, cancellationToken);
    }

    /// <summary>The Settings window Save: writes only what differs between <paramref name="opened"/> and <paramref name="edited"/>
    /// (<see cref="SaveEditsAsync"/>).</summary>
    public async Task SaveAlertSettingsAsync(AlertSettingsRow opened, AlertSettingsRow edited, CancellationToken cancellationToken = default)
    {
        var withMaxMinutes = await StoreHasLongRunningJobMaxMinutesAsync(cancellationToken);
        var withReportFailure = await StoreHasReportFailureSettingsAsync(cancellationToken);
        var withAgentAlertFired = await StoreHasAgentAlertFiredSwitchAsync(cancellationToken);
        await SaveEditsAsync(
            opened, edited, s_noGroups,
            withAgentAlertFired ? AlertSettingsSelectSqlV422 : withReportFailure ? AlertSettingsSelectSqlV363 : withMaxMinutes ? AlertSettingsSelectSqlV352 : AlertSettingsSelectSql, ReadAlertSettingsRow,
            withAgentAlertFired ? AlertSettingsUpsertSqlV422 : withReportFailure ? AlertSettingsUpsertSqlV363 : withMaxMinutes ? AlertSettingsUpsertSqlV352 : AlertSettingsUpsertSql,
            (command, row) => BindAlertSettingsUpsert(command, row, withMaxMinutes, withReportFailure, withAgentAlertFired),
            (_, _, row) =>
            {
                KeepPairsInOrder(opened, edited, row);
                return Task.CompletedTask;
            },
            cancellationToken);
    }

    private static void BindAlertSettingsUpsert(NpgsqlCommand command, AlertSettingsRow row, bool withMaxMinutes, bool withReportFailure, bool withAgentAlertFired)
    {
        BindAlertSettings(command, row);
        if (withMaxMinutes)
        {
            /* #10165 (V352): $113, bound only when the statement names the column so the placeholder count matches. BindAlertSettings stays the
               112-parameter bind a store below V352 takes. */
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Math.Clamp(row.LongRunningJobMaxMinutes, 0, 10080) });   // $113
        }

        if (withReportFailure)
        {
            /* #1119 (V363): $114-$115, bound only when the statement names the columns. The lookback is clamped to the bounds the service reads it with. */
            command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.ReportFailureEnabled });                                  // $114
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ReportFailureLookback.Clamp(row.ReportFailureLookbackMinutes) });     // $115
        }

        if (withAgentAlertFired)
        {
            command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = row.AgentAlertFiredEnabled });   // $116, #14043 (V422)
        }
    }

    private static void BindAlertSettings(NpgsqlCommand command, AlertSettingsRow r)
    {
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.Enabled });                          // $1
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.CpuEnabled });                       // $2
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.CpuThresholdPercent });               // $3
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = r.CpuMode });                        // $4
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.BlockingEnabled });                  // $5
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.BlockingCountThreshold });            // $6
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.DeadlockEnabled });                  // $7
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.DeadlockCountThreshold });            // $8
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.PoisonWaitEnabled });                // $9
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PoisonWaitThresholdMs });             // $10
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryEnabled });          // $11
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.LongRunningQueryThresholdMinutes });  // $12
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.TempDbSpaceEnabled });               // $13
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.TempDbSpaceThresholdPercent });       // $14
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LowDiskEnabled });                   // $15
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.LowDiskThresholdPercent });           // $16
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.LowDiskThresholdGb });                // $17
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningJobEnabled });            // $18
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.LongRunningJobMultiplier });          // $19
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.FailedJobEnabled });                 // $20
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.FailedJobLookbackMinutes });          // $21
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.CooldownMinutes });                   // $22
        AddTextArray(command, ExcludedDatabaseNames.Normalize(r.ExcludedDatabases));                                                             // $23
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.AnalysisEnabled });                  // $24
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.AnalysisIntervalMinutes });           // $25
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.AnalysisNotificationsEnabled });     // $26
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.AnalysisNotifySeverity });         // $27
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = r.DeliveryMode });                   // $28
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PerEventMax });                       // $29
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.LongRunningQueryMaxResults });        // $30
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryExcludeSpServerDiagnostics }); // $31
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryExcludeWaitFor });   // $32
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryExcludeBackups });   // $33
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryExcludeMiscWaits });  // $34
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LongRunningQueryExcludeCdc });       // $35
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.NotifyConnectionChanges });          // $36
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.NotifyConnectionDownAtStartup });   // $37 (#1659, V33)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.ConnectionRefireMinutes });          // $38 (#1659, V33)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.NotifyAgHealth });                  // $39 (#991, V35)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.AgLagAlertSeconds });                // $40 (#991, V35)
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = r.AgRedoQueueAlertKb });              // $41 (#991, V35)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.AgDisconnectRefireMinutes });        // $42 (#1696, V37)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.BlockingWaitSecondsThreshold });    // $43 (#1839, V40)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.PvsEnabled });                     // $44 (#1984, V48)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PvsThresholdPercent });             // $45 (#1984, V48)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PvsFloorGb });                      // $46 (#1984, V48)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.DatabaseStateEnabled });            // $47 (database-state alert, V49)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.SelfDiskFreeWarnPercent });          // $48 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.CollectionStaleMinutes });           // $49 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.CollectionFailureThreshold });       // $50 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.DiskCriticalFreePercent });          // $51 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.DiskCriticalFreeGb });               // $52 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.AnalysisNotifyCooldownMinutes });    // $53 (#2107, V55)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.StoreJobCadenceWarnPercent });      // $54 (#2136, V57)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.FileGrowthEnabled });             // $55 (#2349/#2391, V79)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.FileGrowthRiseMb });               // $56 (#2349/#2391, V79)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.FileGrowthVolumePercent });        // $57 (#2349/#2391, V79)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.FileGrowthLookbackMinutes });      // $58 (#2349/#2391, V79)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.RetentionHoldWarnRatio });     // $59 (#3297, V119)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.RetentionHoldCriticalRatio }); // $60 (#3297, V119)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.DeadlockWarnPerHour });        // $61 (#3368, V120)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.DeadlockCriticalPerHour });    // $62 (#3368, V120)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PgDeadlockCountThreshold });      // $63 (#3444, V122)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.PgBlockingCountThreshold });      // $64 (#3444, V122)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.FleetSweepEnabled });            // $65 (#3466, V124)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.FleetSweepIntervalMinutes });     // $66 (#3466, V124)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = r.SelfDiskFreeWarnGb });            // $67 (#3528, V126)
        /* #3653 (A5, Q5): normalised on the way in (trim, blanks dropped, case-insensitive dedupe) so the store
           holds the list the engine applies and get_alert_settings reports back. An emptied box is an explicit
           empty array — the operator clearing a seeded default — and is stored as such, never re-seeded. */
        AddTextArray(command, LongRunningQueryExclusions.Normalize(r.LongRunningQueryExcludedProgramNamePrefixes));   // $68
        AddTextArray(command, LongRunningQueryExclusions.Normalize(r.LongRunningQueryExcludedLogins));         // $69
        /* #3712 (V137): the route knob's store half, the one NULLABLE text on this row. Normalised to the
           canonical lower-case wire spelling the V137 CHECK admits (FindingRouting.RouteText), so the store
           never holds a 'Page' no reader wrote; a value that parses to neither route is written as NULL --
           "the file governs" -- rather than refused, because the Settings window's combo can only produce the
           three states and a hand-built row carrying garbage should land on the honest third state, not on a
           23514 the operator cannot see past. NULL is bound as a typed text NULL so the upsert's positional
           parameter keeps its type on the INSERT arm. */
        var route = FindingRouting.TryParseRoute(r.AnalysisUncorroboratedRoute);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = route is { } parsed ? FindingRouting.RouteText(parsed) : DBNull.Value }); // $70 (#3712, V137)
        /* #5641 (V177): the Runnable Queue switch and bars. The bars go through the engine's own clamp (Warning at
           least 1, Critical never below Warning) so the store never holds a pair the engine would rewrite on read. */
        var (rqWarning, rqCritical) = RunnableQueueEvaluator.ClampBars(r.RunnableQueueWarningPerScheduler, r.RunnableQueueCriticalPerScheduler);
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.RunnableQueueEnabled });          // $71 (#5641, V177)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = rqWarning });                        // $72 (#5641, V177)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = rqCritical });                       // $73 (#5641, V177)
        /* #5640 (V179): the Client Timeouts switch and bars, through the engine's own clamp for the same reason. */
        var (ctWarning, ctCritical) = AttentionEvaluator.ClampBars(r.ClientTimeoutsWarningPerMinute, r.ClientTimeoutsCriticalPerMinute);
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.ClientTimeoutsEnabled });         // $74 (#5640, V179)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ctWarning });                        // $75 (#5640, V179)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ctCritical });                       // $76 (#5640, V179)
        /* #6098 (V200): the excluded mount points, normalised on the way in (trim, blanks dropped, a trailing separator ignored
           when de-duplicating) so the store holds the list the engine applies and get_alert_settings reports back. */
        AddTextArray(command, VolumeExclusions.Normalize(r.ExcludedVolumes));                               // $77
        /* #5736 (V211): the two multiples, through the shared clamp (each at least 1, Critical never below Warning). */
        var (ctWarningMultiple, ctCriticalMultiple) = AttentionBaselineMath.ClampMultiples(r.ClientTimeoutsWarningMultiple, r.ClientTimeoutsCriticalMultiple);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ctWarningMultiple });                // $78 (#5736, V211)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ctCriticalMultiple });               // $79 (#5736, V211)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.AgentAlertGapsEnabled });          // $80 (#6874, V222)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.BackupOverdueEnabled });          // $81 (#6873, V223)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.LogBackupOverdueEnabled });       // $82 (#6873, V223)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.CheckDbOverdueEnabled });         // $83 (#6873, V223)
        /* #6875 (V224): the Identity Capacity switch and its bars, the bars clamped the way the service clamps them (warning 1 to 100, critical not below warning). */
        var identityWarning = Math.Clamp(r.IdentityCapacityWarningPercent, 1, 100);
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.IdentityCapacityEnabled });       // $84 (#6875, V224)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = identityWarning });                  // $85 (#6875, V224)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Math.Clamp(r.IdentityCapacityCriticalPercent, identityWarning, 100) }); // $86 (#6875, V224)
        /* #6927 (V228): the blocking band tiers, stored raw like the deadlock pair above them. */
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingWarnPerHour });         // $87 (#6927, V228)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingCriticalPerHour });     // $88 (#6927, V228)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingWarnWaitSeconds });     // $89 (#6927, V228)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingCriticalWaitSeconds }); // $90 (#6927, V228)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingWarnSnapshotWaitSeconds });     // $91 (#7028, V230)
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = r.BlockingCriticalSnapshotWaitSeconds }); // $92 (#7028, V230)
        /* #7041 (V232): the Daily Health Report. The send time binds as a time of day (a value that does not parse falls back to 07:00, as the service does), and a blank zone or title binds as a typed text NULL: NULL is "the host's zone" and "the default title". */
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.DailyReportEnabled });                                                                       // $93 (#7041, V232)
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Time, Value = ViewerDailyReportRules.ResolveSendAt(r.DailyReportSendAt).ToTimeSpan() }); // $94 (#7041, V232)
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = ViewerDailyReportRules.TextOrNull(r.DailyReportTimeZone) });            // $95 (#7041, V232)
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = ViewerDailyReportRules.TextOrNull(r.DailyReportTitle) });               // $96 (#7041, V232)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DatabaseProtectionThresholdSettings.Clamp(r.BackupOverdueThresholdHours, DatabaseProtectionThresholdSettings.BackupHoursKey) });           // $97 (#7611, V245)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DatabaseProtectionThresholdSettings.Clamp(r.LogBackupOverdueThresholdMinutes, DatabaseProtectionThresholdSettings.LogBackupMinutesKey) }); // $98 (#7611, V245)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DatabaseProtectionThresholdSettings.Clamp(r.CheckDbOverdueThresholdHours, DatabaseProtectionThresholdSettings.CheckDbHoursKey) });        // $99 (#7611, V245)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.TempDbLogSpaceEnabled });                                                                    // $100 (#8881, V269)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Math.Clamp(r.TempDbLogSpaceThresholdPercent, 1, 100) });                                        // $101 (#8881, V269)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.TempDbGrowthFitEnabled });                                                                   // $102 (#8882, V270)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.InstanceRestartedEnabled });                                                                 // $103 (#8884, V271)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.MemoryDumpsEnabled });                                                                       // $104 (#8884, V271)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.SelfStoreGrowthEnabled });                                                                   // $105 (#9000, V276)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Math.Max(0, r.SelfStoreGrowthFloorGb) });                                                       // $106 (#9000, V276)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Math.Max(0, r.SelfStoreGrowthObjectFloorGb) });                                                 // $107 (#9000, V276)
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.SevereErrorEnabled });                                                                       // $108 (#8890, V328)
        /* #10153 (V342): the Wait Pile-up switch, bars and window, through the engine's own clamps so the store never holds a value the engine would rewrite. */
        var (wpWarning, wpCritical) = WaitPileupEvaluator.ClampBars(r.WaitPileupWarningRequests, r.WaitPileupCriticalRequests);
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = r.WaitPileupEnabled });                                                                        // $109 (#10153, V342)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = wpWarning });                                                                                   // $110 (#10153, V342)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = wpCritical });                                                                                  // $111 (#10153, V342)
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = WaitPileupEvaluator.ClampWindow(r.WaitPileupWindowMinutes) });                                  // $112 (#10153, V342)
    }

    private static AlertSettingsRow ReadAlertSettingsRow(NpgsqlDataReader reader) => new()
    {
        Enabled = reader.GetBoolean(0),
        CpuEnabled = reader.GetBoolean(1),
        CpuThresholdPercent = reader.GetInt32(2),
        CpuMode = reader.GetString(3),
        BlockingEnabled = reader.GetBoolean(4),
        BlockingCountThreshold = reader.GetInt32(5),
        DeadlockEnabled = reader.GetBoolean(6),
        DeadlockCountThreshold = reader.GetInt32(7),
        PoisonWaitEnabled = reader.GetBoolean(8),
        PoisonWaitThresholdMs = reader.GetInt32(9),
        LongRunningQueryEnabled = reader.GetBoolean(10),
        LongRunningQueryThresholdMinutes = reader.GetInt32(11),
        TempDbSpaceEnabled = reader.GetBoolean(12),
        TempDbSpaceThresholdPercent = reader.GetInt32(13),
        LowDiskEnabled = reader.GetBoolean(14),
        LowDiskThresholdPercent = reader.GetInt32(15),
        LowDiskThresholdGb = reader.GetInt32(16),
        LongRunningJobEnabled = reader.GetBoolean(17),
        LongRunningJobMultiplier = reader.GetInt32(18),
        FailedJobEnabled = reader.GetBoolean(19),
        FailedJobLookbackMinutes = reader.GetInt32(20),
        CooldownMinutes = reader.GetInt32(21),
        ExcludedDatabases = reader.IsDBNull(22) ? new List<string>() : reader.GetFieldValue<string[]>(22).ToList(),
        AnalysisEnabled = reader.GetBoolean(23),
        AnalysisIntervalMinutes = reader.GetInt32(24),
        AnalysisNotificationsEnabled = reader.GetBoolean(25),
        AnalysisNotifySeverity = reader.GetDouble(26),
        DeliveryMode = reader.GetString(27),
        PerEventMax = reader.GetInt32(28),
        LongRunningQueryMaxResults = reader.GetInt32(29),
        LongRunningQueryExcludeSpServerDiagnostics = reader.GetBoolean(30),
        LongRunningQueryExcludeWaitFor = reader.GetBoolean(31),
        LongRunningQueryExcludeBackups = reader.GetBoolean(32),
        LongRunningQueryExcludeMiscWaits = reader.GetBoolean(33),
        LongRunningQueryExcludeCdc = reader.GetBoolean(34),
        NotifyConnectionChanges = reader.GetBoolean(35),
        /* #1659 opt-ins appended (V33) at ordinals 36-37. */
        NotifyConnectionDownAtStartup = reader.GetBoolean(36),
        ConnectionRefireMinutes = reader.GetInt32(37),
        /* #991 AG knobs appended (V35) at ordinals 38-40. */
        NotifyAgHealth = reader.GetBoolean(38),
        AgLagAlertSeconds = reader.GetInt32(39),
        AgRedoQueueAlertKb = reader.GetInt64(40),
        /* #1696 AG disconnect re-fire appended (V37) at ordinal 41. */
        AgDisconnectRefireMinutes = reader.GetInt32(41),
        /* #1839 total-blocked-wait gate appended (V40) at ordinal 42. */
        BlockingWaitSecondsThreshold = reader.GetInt32(42),
        /* #1984 PVS-pressure knobs appended (V48) at ordinals 43-45. */
        PvsEnabled = reader.GetBoolean(43),
        PvsThresholdPercent = reader.GetInt32(44),
        PvsFloorGb = reader.GetInt32(45),
        /* database-state alert master switch appended (V49) at ordinal 46. */
        DatabaseStateEnabled = reader.GetBoolean(46),
        /* #2107 threshold knobs appended (V55) at ordinals 47–52. */
        SelfDiskFreeWarnPercent = reader.GetInt32(47),
        CollectionStaleMinutes = reader.GetInt32(48),
        CollectionFailureThreshold = reader.GetInt32(49),
        DiskCriticalFreePercent = reader.GetInt32(50),
        DiskCriticalFreeGb = reader.GetInt32(51),
        AnalysisNotifyCooldownMinutes = reader.GetInt32(52),
        StoreJobCadenceWarnPercent = reader.GetInt32(53),
        FileGrowthEnabled = reader.GetBoolean(54),
        FileGrowthRiseMb = reader.GetInt32(55),
        FileGrowthVolumePercent = reader.GetInt32(56),
        FileGrowthLookbackMinutes = reader.GetInt32(57),
        /* #3297 Retention Held tiers appended (V119) at ordinals 58-59. */
        RetentionHoldWarnRatio = reader.GetDouble(58),
        RetentionHoldCriticalRatio = reader.GetDouble(59),
        /* #3368 deadlock health-band tiers appended (V120) at ordinals 60-61. */
        DeadlockWarnPerHour = reader.GetDouble(60),
        DeadlockCriticalPerHour = reader.GetDouble(61),
        /* #3444 PostgreSQL Deadlocks/Blocking count thresholds appended (V122) at ordinals 62-63. */
        PgDeadlockCountThreshold = reader.GetInt32(62),
        PgBlockingCountThreshold = reader.GetInt32(63),
        /* #3466 fleet-sweep cadence knobs appended (V124) at ordinals 64-65. */
        FleetSweepEnabled = reader.GetBoolean(64),
        FleetSweepIntervalMinutes = reader.GetInt32(65),
        /* #3528 store-disk-warn GB floor appended (V126) at ordinal 66. */
        SelfDiskFreeWarnGb = reader.GetInt32(66),
        /* #3653 (A5, Q5) Long-Running Query opt-out lists appended at ordinals 67-68 (V135; text[] NOT NULL, DEFAULT
           the production read's seeds, so a pre-rung row reads as the defaults Lite ships with). */
        LongRunningQueryExcludedProgramNamePrefixes = reader.IsDBNull(67) ? new List<string>() : reader.GetFieldValue<string[]>(67).ToList(),
        LongRunningQueryExcludedLogins = reader.IsDBNull(68) ? new List<string>() : reader.GetFieldValue<string[]>(68).ToList(),
        /* #3712 (V137) the route knob's store half appended at ordinal 69 (nullable text; NULL is the expected
           reading on every store nobody has written a route into, and it means "darling.json governs"). */
        AnalysisUncorroboratedRoute = reader.IsDBNull(69) ? null : reader.GetString(69),
        /* #5641 (V177) Runnable Queue switch and bars appended at ordinals 70-72 (NOT NULL, DEFAULT true / 8 / 16). */
        RunnableQueueEnabled = reader.GetBoolean(70),
        RunnableQueueWarningPerScheduler = reader.GetInt32(71),
        RunnableQueueCriticalPerScheduler = reader.GetInt32(72),
        /* #5640 (V179) Client Timeouts switch and bars appended at ordinals 73-75 (NOT NULL, DEFAULT false / 10 / 60). */
        ClientTimeoutsEnabled = reader.GetBoolean(73),
        ClientTimeoutsWarningPerMinute = reader.GetInt32(74),
        ClientTimeoutsCriticalPerMinute = reader.GetInt32(75),
        /* #6098 (V200) excluded mount points appended at ordinal 76 (text[] NOT NULL, DEFAULT empty). */
        ExcludedVolumes = reader.IsDBNull(76) ? new List<string>() : reader.GetFieldValue<string[]>(76).ToList(),
        /* #5736 (V211) the relative bars' multiples appended at ordinals 77-78. */
        ClientTimeoutsWarningMultiple = reader.GetInt32(77),
        ClientTimeoutsCriticalMultiple = reader.GetInt32(78),
        /* #6874 (V222) the Agent Alert Gaps switch appended at ordinal 79. */
        AgentAlertGapsEnabled = reader.GetBoolean(79),
        /* #6873 (V223) the database protection switches appended at ordinals 80-82. */
        BackupOverdueEnabled = reader.GetBoolean(80),
        LogBackupOverdueEnabled = reader.GetBoolean(81),
        CheckDbOverdueEnabled = reader.GetBoolean(82),
        /* #6875 (V224) the Identity Capacity switch and bars appended at ordinals 83-85. */
        IdentityCapacityEnabled = reader.GetBoolean(83),
        IdentityCapacityWarningPercent = reader.GetInt32(84),
        IdentityCapacityCriticalPercent = reader.GetInt32(85),
        /* #6927 (V228) the four blocking band tiers appended at ordinals 86-89. */
        BlockingWarnPerHour = reader.GetDouble(86),
        BlockingCriticalPerHour = reader.GetDouble(87),
        BlockingWarnWaitSeconds = reader.GetDouble(88),
        BlockingCriticalWaitSeconds = reader.GetDouble(89),
        /* #7028 (V230) the two blocking band snapshot wait tiers appended at ordinals 90-91. */
        BlockingWarnSnapshotWaitSeconds = reader.GetDouble(90),
        BlockingCriticalSnapshotWaitSeconds = reader.GetDouble(91),
        /* #7041 (V232) the Daily Health Report switch, send time, zone and title appended at ordinals 92-95. */
        DailyReportEnabled = reader.GetBoolean(92),
        DailyReportSendAt = ViewerDailyReportRules.FormatSendAt(TimeOnly.FromTimeSpan(reader.GetTimeSpan(93))),
        DailyReportTimeZone = reader.IsDBNull(94) ? null : reader.GetString(94),
        DailyReportTitle = reader.IsDBNull(95) ? null : reader.GetString(95),
        BackupOverdueThresholdHours = reader.GetInt32(96),
        LogBackupOverdueThresholdMinutes = reader.GetInt32(97),
        CheckDbOverdueThresholdHours = reader.GetInt32(98),
        TempDbLogSpaceEnabled = reader.GetBoolean(99),
        TempDbLogSpaceThresholdPercent = reader.GetInt32(100),
        /* #8882 (V270): the TempDB Growth Fit switch appended at ordinal 101. */
        TempDbGrowthFitEnabled = reader.GetBoolean(101),
        /* #8884 (V271): the Instance Restarted and Memory Dumps switches appended at ordinals 102-103. */
        InstanceRestartedEnabled = reader.GetBoolean(102),
        MemoryDumpsEnabled = reader.GetBoolean(103),
        /* #9000 (V276): the Store Growth switch and its two floors at ordinals 104-106. */
        SelfStoreGrowthEnabled = reader.GetBoolean(104),
        SelfStoreGrowthFloorGb = reader.GetInt32(105),
        SelfStoreGrowthObjectFloorGb = reader.GetInt32(106),
        /* #8890 (V328): the Severe Error switch appended at ordinal 107. */
        SevereErrorEnabled = reader.GetBoolean(107),
        /* #10153 (V342): the Wait Pile-up switch, bars and window appended at ordinals 108-111. */
        WaitPileupEnabled = reader.GetBoolean(108),
        WaitPileupWarningRequests = reader.GetInt32(109),
        WaitPileupCriticalRequests = reader.GetInt32(110),
        WaitPileupWindowMinutes = reader.GetInt32(111),
        /* #10165 (V352): the Long-Running Job limit at ordinal 112, present only when the V352 SELECT ran. */
        LongRunningJobMaxMinutes = reader.FieldCount > 112 ? reader.GetInt32(112) : 0,
        /* #1119 (V363): the Report Failure switch and lookback at ordinals 113-114, present only when the V363 SELECT ran. */
        ReportFailureEnabled = reader.FieldCount > 113 && reader.GetBoolean(113),
        ReportFailureLookbackMinutes = reader.FieldCount > 114 ? reader.GetInt32(114) : ReportFailureLookback.DefaultMinutes,
        /* #14043 (V422): the Agent Alert Fired switch at ordinal 115, present only when the V422 SELECT ran. */
        AgentAlertFiredEnabled = reader.FieldCount > 115 && reader.GetBoolean(115),
    };

    /// <summary>Maps the Settings window's CPU-mode combo tag ("Total"/"SqlOnly") to the store value.</summary>
    public static string MapCpuModeToStore(string viewerMode) =>
        string.Equals(viewerMode, "SqlOnly", StringComparison.OrdinalIgnoreCase) ? CpuModeSql : CpuModeTotal;

    /// <summary>Maps the store value back to the Settings window's combo tag.</summary>
    public static string MapCpuModeFromStore(string? storeMode) =>
        string.Equals(storeMode, CpuModeSql, StringComparison.OrdinalIgnoreCase) ? "SqlOnly" : "Total";
}

/// <summary>
/// The viewer's desired-state twin of the service's <c>AlertsConfig</c> + <c>AnalysisConfig</c>, carrying ONLY columns the store has.
/// Tray minimize, mute-rule default expiration, dismissal logging and analysis re-notify cooldown are not service-honored and stay in
/// <see cref="ViewerAppSettings"/>. Defaults mirror the V17/V18/V20 DDL (and Lite's <c>App.*</c>), so <see cref="Defaults"/> equals a
/// freshly seeded row.
/// </summary>
public sealed class AlertSettingsRow
{
    public bool Enabled { get; set; } = true;

    /// <summary>Whether the service delivers the Server-Unreachable/Restored connect-edge alerts (V20 DDL default true).</summary>
    public bool NotifyConnectionChanges { get; set; } = true;

    /// <summary>#1659 opt-in (V33): announce a server already down on the service's first-ever connect attempt.</summary>
    public bool NotifyConnectionDownAtStartup { get; set; }

    /// <summary>#1659 opt-in (V33): re-announce a standing outage every N minutes (0 = off).</summary>
    public int ConnectionRefireMinutes { get; set; }

    /// <summary>#991 (V35): the master switch for the Availability Group alert family (DDL default true).</summary>
    public bool NotifyAgHealth { get; set; } = true;

    /// <summary>#991 (V35): "AG Sync Fell Behind" lag trigger in seconds (0 = off).</summary>
    public int AgLagAlertSeconds { get; set; } = 300;

    /// <summary>#991 (V35): "AG Sync Fell Behind" redo-queue trigger in KB (0 = off).</summary>
    public long AgRedoQueueAlertKb { get; set; }

    /// <summary>#1696 (V37): re-announce a still-disconnected AG replica every N minutes (0 = off).</summary>
    public int AgDisconnectRefireMinutes { get; set; }

    /// <summary>Master switch for the baseline-deviation database-state alert (V40 DDL default true).</summary>
    public bool DatabaseStateEnabled { get; set; } = true;

    /* #2107 (V55): the previously-hardcoded thresholds; defaults are the constants they replaced. */
    public int SelfDiskFreeWarnPercent { get; set; } = 10;

    /// <summary>#3528 (V126): the Store Disk Pressure warning's GB floor. The percent also requires free space below this many GB
    /// before the alert fires (an AND qualifier, like the PVS floor). 0 removes the floor. The default is a literal copy of
    /// <c>DarlingSelfAlertEvaluator.DiskFreeWarnFloorGb</c>, which lives on the service assembly the viewer does not reference.
    /// <c>SelfDiskWarnGbFloorRungTests</c> pins the two equal.</summary>
    public int SelfDiskFreeWarnGb { get; set; } = 50;

    /// <summary>#9000 (V276): the Store Growth alert's switch and its two daily growth floors in GB (the whole store, then one object). 0 removes a
    /// floor. The defaults mirror the V276 DDL defaults.</summary>
    public bool SelfStoreGrowthEnabled { get; set; } = true;
    public int SelfStoreGrowthFloorGb { get; set; } = 5;
    public int SelfStoreGrowthObjectFloorGb { get; set; } = 2;
    /// <summary>#8890 (V328): the Severe Error alert switch. Off by default.</summary>
    public bool SevereErrorEnabled { get; set; }
    /// <summary>#10153 (V342): the Wait Pile-up alert switch (off by default), its two bars and its window. The defaults mirror the V342 DDL defaults.</summary>
    public bool WaitPileupEnabled { get; set; }
    public int WaitPileupWarningRequests { get; set; } = WaitPileupEvaluator.DefaultWarningRequests;
    public int WaitPileupCriticalRequests { get; set; } = WaitPileupEvaluator.DefaultCriticalRequests;
    public int WaitPileupWindowMinutes { get; set; } = WaitPileupEvaluator.DefaultWindowMinutes;
    /// <summary>#10165 (V352): the Long-Running Job absolute limit in minutes, 0 = off. Read and written only when the store is at V352 or newer
    /// (<see cref="ViewerDataService.StoreHasLongRunningJobMaxMinutesAsync"/>), so a row read from an older store holds the default 0.</summary>
    public int LongRunningJobMaxMinutes { get; set; }
    /// <summary>#1119 (V363): the Report Failure alert switch (off by default) and its lookback in minutes (default 60, 1 to 1440). Read and written only when
    /// the store is at V363 or newer (<see cref="ViewerDataService.StoreHasReportFailureSettingsAsync"/>); the defaults mirror the V363 DDL defaults.</summary>
    public bool ReportFailureEnabled { get; set; }
    public int ReportFailureLookbackMinutes { get; set; } = ReportFailureLookback.DefaultMinutes;
    /// <summary>#14043 (V422): the Agent Alert Fired switch, off by default. Read and written only when the store is at V422 or newer
    /// (<see cref="ViewerDataService.StoreHasAgentAlertFiredSwitchAsync"/>).</summary>
    public bool AgentAlertFiredEnabled { get; set; }
    public int CollectionStaleMinutes { get; set; } = 30;
    public int CollectionFailureThreshold { get; set; } = 10;
    public int DiskCriticalFreePercent { get; set; } = 3;
    public int DiskCriticalFreeGb { get; set; } = 2;
    public int AnalysisNotifyCooldownMinutes { get; set; } = 360;
    /* #3060: derived, unlike its neighbours, because this one is not merely a mirrored column default
       — it is one refresh slot as a share of the hourly cadence. BuildAlertRowFromControls only
       overwrites it when the textbox parses inside the clamp, so out-of-range input persists whatever
       sits here, and a stale 25 after the grid moved would arm the alert past the point it exists to
       precede. */
    public int StoreJobCadenceWarnPercent { get; set; } = TimescaleSupport.RefreshSlotPercentOfHourlyCadence;

    /* #3297 (V119): the Retention Held tiers. Derived from the shared constants rather than mirroring the
       column defaults as literals, for the reason the cadence knob above is: BuildAlertRowFromControls only
       overwrites these when the textbox parses inside the clamp, so out-of-range input persists whatever
       sits here — and a frozen copy would survive a moved default and write a threshold nobody chose. */
    public double RetentionHoldWarnRatio { get; set; } = TimescaleSupport.RetentionHoldWarnRatioDefault;
    public double RetentionHoldCriticalRatio { get; set; } = TimescaleSupport.RetentionHoldCriticalRatioDefault;

    /* #3368 (V120): the deadlock health-band tiers, in deadlocks per hour. Derived from the shared
       constants for the reason the pair above is. */
    public double DeadlockWarnPerHour { get; set; } = ServerHealthThresholds.DeadlockWarnPerHourDefault;
    public double DeadlockCriticalPerHour { get; set; } = ServerHealthThresholds.DeadlockCriticalPerHourDefault;

    /* #3444 (V122): the PostgreSQL Deadlocks/Blocking alert count thresholds. Derived from the shared
       constants for the reason the pairs above are. Distinct from BlockingCountThreshold and
       DeadlockCountThreshold, which are the SQL Server figures — see the V122 rung for why the two
       engines do not share one calibration. */
    public int PgDeadlockCountThreshold { get; set; } = PostgresAlertEvaluator.DeadlockCountThresholdDefault;
    public int PgBlockingCountThreshold { get; set; } = PostgresAlertEvaluator.BlockingCountThresholdDefault;

    /* #3466 (V124): the fleet sweep's own switch and cadence. Derived from the shared constants for the
       reason the pairs above are; the enabled default is TRUE, matching the V124 column default (the
       feature is dogfooded before production per the owner's deployment note, and a report surface that
       ships dark is one nobody evaluates). NOT governed by the alerts master switch — sweeps under
       master-off carry the would-have-paged ledger, which is the muted-mode contract's whole point. */
    public bool FleetSweepEnabled { get; set; } = true;
    public int FleetSweepIntervalMinutes { get; set; } = FleetSweepCadence.DefaultIntervalMinutes;

    /* #2391: defaults mirror the V79 column defaults, so a viewer prefilling against a store that has
       not seeded the row shows what the store would have given it. Ships OFF, per #2349. The rise column
       is MB per HOUR averaged over the lookback (#3539 A8c) -- the Settings row's label says so. */
    public bool FileGrowthEnabled { get; set; }
    public int FileGrowthRiseMb { get; set; } = 10240;
    public int FileGrowthVolumePercent { get; set; } = 60;
    public int FileGrowthLookbackMinutes { get; set; } = 60;

    public bool CpuEnabled { get; set; } = true;
    public int CpuThresholdPercent { get; set; } = 80;

    /// <summary><see cref="ViewerDataService.CpuModeSql"/> or <see cref="ViewerDataService.CpuModeTotal"/>.</summary>
    public string CpuMode { get; set; } = ViewerDataService.CpuModeTotal;

    public bool BlockingEnabled { get; set; } = true;
    public int BlockingCountThreshold { get; set; } = BlockingPageRule.CountThresholdDefault;

    /// <summary>#1839 (V40): fire when the latest blocking snapshot's TOTAL blocked wait reaches this many
    /// seconds, and the bar for one blocked event (#7083). 0 = off. Default 60 since #7083 (V235 moves a store still at the old 0).</summary>
    public int BlockingWaitSecondsThreshold { get; set; } = BlockingPageRule.WaitSecondsThresholdDefault;

    public bool DeadlockEnabled { get; set; } = true;
    public int DeadlockCountThreshold { get; set; } = 1;
    public bool PoisonWaitEnabled { get; set; } = true;
    public int PoisonWaitThresholdMs { get; set; } = 500;
    /// <summary>#5641 (V177): the Runnable Queue alert's switch (default on, like Poison Wait).</summary>
    public bool RunnableQueueEnabled { get; set; } = true;
    /// <summary>#5641 (V177): Warning bar, runnable tasks per scheduler (average of the last 5 minutes' collections, or the newest 3 inside 10 minutes). Default 8.</summary>
    public int RunnableQueueWarningPerScheduler { get; set; } = RunnableQueueEvaluator.DefaultWarningPerScheduler;
    /// <summary>#5641 (V177): Critical bar, runnable tasks per scheduler. Default 16; never below the Warning bar.</summary>
    public int RunnableQueueCriticalPerScheduler { get; set; } = RunnableQueueEvaluator.DefaultCriticalPerScheduler;
    /// <summary>#5640 (V179): the Client Timeouts alert's switch. ON by default since #5736 (V216). Its two bars are floors scaled by each server's own baseline.</summary>
    public bool ClientTimeoutsEnabled { get; set; } = true;
    /// <summary>#5640 (V179), #5736: Warning FLOOR, client attentions (cancels and timeouts) per minute over the covered span. Default 10. The bar is
    /// max(this, <see cref="ClientTimeoutsWarningMultiple"/> x the server's own baseline).</summary>
    public int ClientTimeoutsWarningPerMinute { get; set; } = AttentionEvaluator.DefaultWarningPerMinute;
    /// <summary>#5640 (V179), #5736: Critical FLOOR, attentions per minute. Default 60; never below the Warning floor.</summary>
    public int ClientTimeoutsCriticalPerMinute { get; set; } = AttentionEvaluator.DefaultCriticalPerMinute;
    /// <summary>#5736 (V211): the Warning bar is at least this many times the server's baseline (p99.9 of its 3-minute average attention rate over 7 days). Default 3.</summary>
    public int ClientTimeoutsWarningMultiple { get; set; } = AttentionBaselineMath.DefaultWarningMultiple;
    /// <summary>#5736 (V211): the Critical bar is at least this many times the baseline. Default 10; never below the Warning multiple.</summary>
    public int ClientTimeoutsCriticalMultiple { get; set; } = AttentionBaselineMath.DefaultCriticalMultiple;
    /// <summary>#6874 (V222): judge the SQL Server Agent alert setup and alert on a gap. Off by default: a new alert must not start firing on upgrade.</summary>
    public bool AgentAlertGapsEnabled { get; set; }
    /// <summary>#6873 (V223): the Backup Overdue alert (a full backup older than 7 days). Off by default.</summary>
    public bool BackupOverdueEnabled { get; set; }
    /// <summary>#6873 (V223): the Log Backup Overdue alert (a log backup older than 60 minutes). Off by default.</summary>
    public bool LogBackupOverdueEnabled { get; set; }
    /// <summary>#6873 (V223): the CHECKDB Overdue alert (a last good CHECKDB older than 14 days). Off by default.</summary>
    public bool CheckDbOverdueEnabled { get; set; }
    /// <summary>#6875 (V224): alert when an identity column is nearly out of values. Off by default: a new alert must not start firing on upgrade.</summary>
    public bool IdentityCapacityEnabled { get; set; }
    /// <summary>#6875 (V224): percent used at which an identity column warns.</summary>
    public int IdentityCapacityWarningPercent { get; set; } = 70;
    /// <summary>#6875 (V224): percent used at which an identity column is critical.</summary>
    public int IdentityCapacityCriticalPercent { get; set; } = 90;
    /// <summary>#6927 (V228): the blocking health band's tiers, today's constants by default.</summary>
    public double BlockingWarnPerHour { get; set; } = ServerHealthThresholds.BlockingWarnPerHour;
    public double BlockingCriticalPerHour { get; set; } = ServerHealthThresholds.BlockingCriticalPerHour;
    public double BlockingWarnWaitSeconds { get; set; } = ServerHealthThresholds.BlockingWarnWaitSeconds;
    public double BlockingCriticalWaitSeconds { get; set; } = ServerHealthThresholds.BlockingCriticalWaitSeconds;
    /// <summary>#7028 (V230): the snapshot wait tiers of the blocking band, seconds. 0 means the tier is off.</summary>
    public double BlockingWarnSnapshotWaitSeconds { get; set; }
    public double BlockingCriticalSnapshotWaitSeconds { get; set; }
    /// <summary>#7041 (V232): send the scheduled Daily Health Report. Off by default: a new report must not start going out on upgrade.</summary>
    public bool DailyReportEnabled { get; set; }
    /// <summary>#7041 (V232): the local time of day, HH:mm, in <see cref="DailyReportTimeZone"/> the report goes out.</summary>
    public string DailyReportSendAt { get; set; } = ViewerDailyReportRules.DefaultSendAt;
    /// <summary>#7041 (V232): the report's time zone id; null means the service host's local zone.</summary>
    public string? DailyReportTimeZone { get; set; }
    /// <summary>#7041 (V232): the report's title; null means "Daily Health Report".</summary>
    public string? DailyReportTitle { get; set; }
    /// <summary>#7611 (V245): the Database Protection ages. A full backup older than this many hours (default 168), a log backup older than this many minutes (default 60) or a good CHECKDB older than this many hours (default 336) is overdue; a threshold override replaces each for a server or a database.</summary>
    public int BackupOverdueThresholdHours { get; set; } = 168;
    public int LogBackupOverdueThresholdMinutes { get; set; } = 60;
    public int CheckDbOverdueThresholdHours { get; set; } = 336;
    /// <summary>#8884 (V271): the Instance Restarted and Memory Dumps alert switches. On by default.</summary>
    public bool InstanceRestartedEnabled { get; set; } = true;
    public bool MemoryDumpsEnabled { get; set; } = true;
    public bool LongRunningQueryEnabled { get; set; } = true;
    public int LongRunningQueryThresholdMinutes { get; set; } = 30;
    public bool TempDbSpaceEnabled { get; set; } = true;
    /// <summary>#8882 (V270): alert when the next autogrowth of a tempdb file will not fit on its volume. On by default.</summary>
    public bool TempDbGrowthFitEnabled { get; set; } = true;
    public int TempDbSpaceThresholdPercent { get; set; } = 80;
    /// <summary>#8881 (V269): the TempDB Log Space alert's switch and bar (percent of the tempdb log used).</summary>
    public bool TempDbLogSpaceEnabled { get; set; } = true;
    public int TempDbLogSpaceThresholdPercent { get; set; } = 80;
    public bool LowDiskEnabled { get; set; } = true;
    public int LowDiskThresholdPercent { get; set; } = 10;
    public int LowDiskThresholdGb { get; set; } = 5;

    /// <summary>#1984 (V48): the PVS-pressure alert — enabled at 40% of database with a 1 GB floor
    /// (AND semantics; percent 0 disables the check, floor 0 removes the qualifier).</summary>
    public bool PvsEnabled { get; set; } = true;
    public int PvsThresholdPercent { get; set; } = 40;
    public int PvsFloorGb { get; set; } = 1;

    public bool LongRunningJobEnabled { get; set; } = true;
    public int LongRunningJobMultiplier { get; set; } = 3;
    public bool FailedJobEnabled { get; set; } = true;
    public int FailedJobLookbackMinutes { get; set; } = 60;
    public int CooldownMinutes { get; set; } = 5;
    public List<string> ExcludedDatabases { get; set; } = new();

    /// <summary>#6098 (V200): mount points the Volume Free Space alert ignores on every server (the rule is
    /// <c>VolumeExclusions</c> in the Alerting library: the whole mount point, case-insensitive, a trailing separator
    /// ignored). Stored as <c>excluded_volumes</c> (<c>text[]</c>), edited as comma-separated text on the Settings
    /// window like <see cref="ExcludedDatabases"/>. Empty by default.</summary>
    public List<string> ExcludedVolumes { get; set; } = new();

    /// <summary>#3653 (A5, Q5): the Long-Running Query opt-out knob's <c>program_name</c> PREFIXES. Sessions whose program name
    /// starts with one are NOT EVALUATED (case-insensitive, no wildcards, rule <c>LongRunningQueryExclusions</c> applied in the read
    /// ahead of its row cap). Seeded with <c>SQLAgent - TSQL JobStep</c>, empty evaluates every program. Stored as
    /// <c>long_running_query_excluded_program_name_prefixes</c> (<c>text[]</c>, V135), edited one per line like
    /// <see cref="ExcludedDatabases"/>.</summary>
    public List<string> LongRunningQueryExcludedProgramNamePrefixes { get; set; } = LongRunningQueryExclusions.DefaultProgramNamePrefixes.ToList();

    /// <summary>#3653 (A5, Q5): the knob's EXACT <c>login_name</c> arm (case-insensitive, whole name); a session is
    /// excluded when EITHER arm matches and counted once, under the prefix. Seeded with <c>NT AUTHORITY\SYSTEM</c> and
    /// <c>NT AUTHORITY\NETWORK SERVICE</c>; the application's admin login is deliberately not a default. Stored as
    /// <c>long_running_query_excluded_logins</c> (V135).</summary>
    public List<string> LongRunningQueryExcludedLogins { get; set; } = LongRunningQueryExclusions.DefaultLogins.ToList();

    /// <summary>#3712 (V137): the uncorroborated-finding route knob's STORE half, <c>config_alert_settings.analysis_uncorroborated_route</c>
    /// (nullable <c>text</c>, CHECK admitting <c>digest</c> / <c>page</c>). A TRI-STATE, so the one nullable member on the row:
    /// null means "not set in the store, darling.json's <c>analysis.uncorroboratedRoute</c> governs" (what <see cref="Defaults"/>
    /// holds), and a non-null route WINS over the file from the service's next reload. The Settings window edits it as a three-way
    /// combo and the bind normalises to the lower-case wire spelling.</summary>
    public string? AnalysisUncorroboratedRoute { get; set; }
    public bool AnalysisEnabled { get; set; } = true;
    public int AnalysisIntervalMinutes { get; set; } = 30;

    /// <summary>Darling's shipped default is TRUE (Lite's App default is false) — matches the V17 DDL.</summary>
    public bool AnalysisNotificationsEnabled { get; set; } = true;
    public double AnalysisNotifySeverity { get; set; } = 1.5;

    /// <summary>Deadlock/blocking delivery mode: "Summary" (one card per cycle) or "PerEvent" (#1141) — the store's
    /// <c>delivery_mode</c> text, matching the service's <c>AlertNotificationMode</c> names. Default "Summary" (V18 DDL).</summary>
    public string DeliveryMode { get; set; } = "Summary";

    /// <summary>Per-event mode's per-cycle incident cap before the "+N more" batch. Default <see cref="AlertDefaults.PerEventMax"/>, the
    /// V18 column default; clamped 1–100.</summary>
    public int PerEventMax { get; set; } = AlertDefaults.PerEventMax;

    /* The long-running-query read shape (V20): the service forwards these to the LRQ read. Defaults match Lite's
       App.* (5 rows / every filter on) so a freshly-seeded row suppresses the same noise it always did. */

    /// <summary>Row cap for the long-running-query read (V20 DDL default 5; the read adapter clamps 1–1000).</summary>
    public int LongRunningQueryMaxResults { get; set; } = 5;

    /// <summary>Exclude sessions waiting on SP_SERVER_DIAGNOSTICS (V20 DDL default true).</summary>
    public bool LongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;

    /// <summary>Exclude WAITFOR / BROKER_RECEIVE_WAITFOR sessions (V20 DDL default true).</summary>
    public bool LongRunningQueryExcludeWaitFor { get; set; } = true;

    /// <summary>Exclude backups (V20 DDL default true): requests whose command or statement is BACKUP or RESTORE, and the BACKUPTHREAD and BACKUPIO waits.</summary>
    public bool LongRunningQueryExcludeBackups { get; set; } = true;

    /// <summary>Exclude XE_LIVE_TARGET_TVF sessions (V20 DDL default true).</summary>
    public bool LongRunningQueryExcludeMiscWaits { get; set; } = true;

    /// <summary>Exclude CDC capture sessions (V20 DDL default true).</summary>
    public bool LongRunningQueryExcludeCdc { get; set; } = true;

    /// <summary>A row equal to the V17/V18/V20 seed defaults — the migrate-in "is the service section still at defaults?" baseline.</summary>
    public static AlertSettingsRow Defaults() => new();

    /// <summary>Value-equality against another row (sequence-comparing the excluded-databases list) — the
    /// migrate-in uses it to detect an untouched (default) store section and a genuine viewer customization.</summary>
    public bool ValueEquals(AlertSettingsRow other)
    {
        ArgumentNullException.ThrowIfNull(other);
        return Enabled == other.Enabled
            && NotifyConnectionChanges == other.NotifyConnectionChanges
            && NotifyConnectionDownAtStartup == other.NotifyConnectionDownAtStartup
            && ConnectionRefireMinutes == other.ConnectionRefireMinutes
            && NotifyAgHealth == other.NotifyAgHealth
            && AgLagAlertSeconds == other.AgLagAlertSeconds
            && AgRedoQueueAlertKb == other.AgRedoQueueAlertKb
            && AgDisconnectRefireMinutes == other.AgDisconnectRefireMinutes
            && DatabaseStateEnabled == other.DatabaseStateEnabled
            && BackupOverdueEnabled == other.BackupOverdueEnabled
            && LogBackupOverdueEnabled == other.LogBackupOverdueEnabled
            && CheckDbOverdueEnabled == other.CheckDbOverdueEnabled
            && SelfDiskFreeWarnPercent == other.SelfDiskFreeWarnPercent
            && SelfDiskFreeWarnGb == other.SelfDiskFreeWarnGb
            && CollectionStaleMinutes == other.CollectionStaleMinutes
            && CollectionFailureThreshold == other.CollectionFailureThreshold
            && DiskCriticalFreePercent == other.DiskCriticalFreePercent
            && DiskCriticalFreeGb == other.DiskCriticalFreeGb
            && AnalysisNotifyCooldownMinutes == other.AnalysisNotifyCooldownMinutes
            && CpuEnabled == other.CpuEnabled
            && CpuThresholdPercent == other.CpuThresholdPercent
            && string.Equals(CpuMode, other.CpuMode, StringComparison.OrdinalIgnoreCase)
            && BlockingEnabled == other.BlockingEnabled
            && BlockingCountThreshold == other.BlockingCountThreshold
            && BlockingWaitSecondsThreshold == other.BlockingWaitSecondsThreshold
            && DeadlockEnabled == other.DeadlockEnabled
            && DeadlockCountThreshold == other.DeadlockCountThreshold
            && PoisonWaitEnabled == other.PoisonWaitEnabled
            && PoisonWaitThresholdMs == other.PoisonWaitThresholdMs
            && RunnableQueueEnabled == other.RunnableQueueEnabled
            && RunnableQueueWarningPerScheduler == other.RunnableQueueWarningPerScheduler
            && RunnableQueueCriticalPerScheduler == other.RunnableQueueCriticalPerScheduler
            && ClientTimeoutsEnabled == other.ClientTimeoutsEnabled
            && ClientTimeoutsWarningPerMinute == other.ClientTimeoutsWarningPerMinute
            && ClientTimeoutsCriticalPerMinute == other.ClientTimeoutsCriticalPerMinute
            && ClientTimeoutsWarningMultiple == other.ClientTimeoutsWarningMultiple
            && ClientTimeoutsCriticalMultiple == other.ClientTimeoutsCriticalMultiple
            && AgentAlertGapsEnabled == other.AgentAlertGapsEnabled
            && IdentityCapacityEnabled == other.IdentityCapacityEnabled
            && IdentityCapacityWarningPercent == other.IdentityCapacityWarningPercent
            && IdentityCapacityCriticalPercent == other.IdentityCapacityCriticalPercent
            && Math.Abs(BlockingWarnPerHour - other.BlockingWarnPerHour) < 0.0001
            && Math.Abs(BlockingCriticalPerHour - other.BlockingCriticalPerHour) < 0.0001
            && Math.Abs(BlockingWarnWaitSeconds - other.BlockingWarnWaitSeconds) < 0.0001
            && Math.Abs(BlockingCriticalWaitSeconds - other.BlockingCriticalWaitSeconds) < 0.0001
            && Math.Abs(BlockingWarnSnapshotWaitSeconds - other.BlockingWarnSnapshotWaitSeconds) < 0.0001
            && Math.Abs(BlockingCriticalSnapshotWaitSeconds - other.BlockingCriticalSnapshotWaitSeconds) < 0.0001
            && LongRunningQueryEnabled == other.LongRunningQueryEnabled
            && LongRunningQueryThresholdMinutes == other.LongRunningQueryThresholdMinutes
            && TempDbSpaceEnabled == other.TempDbSpaceEnabled
            && TempDbSpaceThresholdPercent == other.TempDbSpaceThresholdPercent
            && TempDbLogSpaceEnabled == other.TempDbLogSpaceEnabled
            && TempDbLogSpaceThresholdPercent == other.TempDbLogSpaceThresholdPercent
            && LowDiskEnabled == other.LowDiskEnabled
            && LowDiskThresholdPercent == other.LowDiskThresholdPercent
            && LowDiskThresholdGb == other.LowDiskThresholdGb
            && PvsEnabled == other.PvsEnabled
            && PvsThresholdPercent == other.PvsThresholdPercent
            && PvsFloorGb == other.PvsFloorGb
            && LongRunningJobEnabled == other.LongRunningJobEnabled
            && LongRunningJobMultiplier == other.LongRunningJobMultiplier
            && FailedJobEnabled == other.FailedJobEnabled
            && FailedJobLookbackMinutes == other.FailedJobLookbackMinutes
            && CooldownMinutes == other.CooldownMinutes
            && (ExcludedDatabases ?? new List<string>()).SequenceEqual(other.ExcludedDatabases ?? new List<string>())
            && (ExcludedVolumes ?? new List<string>()).SequenceEqual(other.ExcludedVolumes ?? new List<string>())
            && AnalysisEnabled == other.AnalysisEnabled
            && AnalysisIntervalMinutes == other.AnalysisIntervalMinutes
            && AnalysisNotificationsEnabled == other.AnalysisNotificationsEnabled
            && Math.Abs(AnalysisNotifySeverity - other.AnalysisNotifySeverity) < 0.0001
            && string.Equals(DeliveryMode, other.DeliveryMode, StringComparison.OrdinalIgnoreCase)
            && PerEventMax == other.PerEventMax
            && LongRunningQueryMaxResults == other.LongRunningQueryMaxResults
            && LongRunningQueryExcludeSpServerDiagnostics == other.LongRunningQueryExcludeSpServerDiagnostics
            && LongRunningQueryExcludeWaitFor == other.LongRunningQueryExcludeWaitFor
            && LongRunningQueryExcludeBackups == other.LongRunningQueryExcludeBackups
            && LongRunningQueryExcludeMiscWaits == other.LongRunningQueryExcludeMiscWaits
            && LongRunningQueryExcludeCdc == other.LongRunningQueryExcludeCdc
            /* Store-only knobs the viewer never projected: #2136's cadence warn percent, #2349/#2391's
               file-growth gates and #3297's Retention Held tiers. They were missing here, and the
               consequence was one-directional and silent — ShouldImportAlerts asks "is the store section
               untouched", so a store whose ONLY customization lived in an uncompared column read as default
               and had the whole row overwritten by the viewer's on the one-time migrate-in. Compared now,
               and AlertSettingsRowValueEqualsTests holds the property by reflection rather than by this
               list, so a column added to the row cannot go uncompared again. */
            && StoreJobCadenceWarnPercent == other.StoreJobCadenceWarnPercent
            && FileGrowthEnabled == other.FileGrowthEnabled
            && FileGrowthRiseMb == other.FileGrowthRiseMb
            && FileGrowthVolumePercent == other.FileGrowthVolumePercent
            && FileGrowthLookbackMinutes == other.FileGrowthLookbackMinutes
            && Math.Abs(RetentionHoldWarnRatio - other.RetentionHoldWarnRatio) < 0.0001
            && Math.Abs(RetentionHoldCriticalRatio - other.RetentionHoldCriticalRatio) < 0.0001
            && Math.Abs(DeadlockWarnPerHour - other.DeadlockWarnPerHour) < 0.0001
            && Math.Abs(DeadlockCriticalPerHour - other.DeadlockCriticalPerHour) < 0.0001
            && PgDeadlockCountThreshold == other.PgDeadlockCountThreshold
            && PgBlockingCountThreshold == other.PgBlockingCountThreshold
            && FleetSweepEnabled == other.FleetSweepEnabled
            && FleetSweepIntervalMinutes == other.FleetSweepIntervalMinutes
            && (LongRunningQueryExcludedProgramNamePrefixes ?? new List<string>()).SequenceEqual(other.LongRunningQueryExcludedProgramNamePrefixes ?? new List<string>())
            && (LongRunningQueryExcludedLogins ?? new List<string>()).SequenceEqual(other.LongRunningQueryExcludedLogins ?? new List<string>())
            /* #3712 (V137): the route knob's tri-state -- null and a route differ, two spellings of one route
               do not (the store holds the lower-case form; a row built from the combo does too). */
            && string.Equals(AnalysisUncorroboratedRoute, other.AnalysisUncorroboratedRoute, StringComparison.OrdinalIgnoreCase)
            && DailyReportEnabled == other.DailyReportEnabled
            && string.Equals(DailyReportSendAt, other.DailyReportSendAt, StringComparison.Ordinal)
            && string.Equals(DailyReportTimeZone, other.DailyReportTimeZone, StringComparison.Ordinal)
            && string.Equals(DailyReportTitle, other.DailyReportTitle, StringComparison.Ordinal)
            && BackupOverdueThresholdHours == other.BackupOverdueThresholdHours
            && LogBackupOverdueThresholdMinutes == other.LogBackupOverdueThresholdMinutes
            && CheckDbOverdueThresholdHours == other.CheckDbOverdueThresholdHours
            && TempDbGrowthFitEnabled == other.TempDbGrowthFitEnabled
            && InstanceRestartedEnabled == other.InstanceRestartedEnabled
            && MemoryDumpsEnabled == other.MemoryDumpsEnabled
            && SelfStoreGrowthEnabled == other.SelfStoreGrowthEnabled
            && SelfStoreGrowthFloorGb == other.SelfStoreGrowthFloorGb
            && SelfStoreGrowthObjectFloorGb == other.SelfStoreGrowthObjectFloorGb
            && SevereErrorEnabled == other.SevereErrorEnabled
            && WaitPileupEnabled == other.WaitPileupEnabled
            && WaitPileupWarningRequests == other.WaitPileupWarningRequests
            && WaitPileupCriticalRequests == other.WaitPileupCriticalRequests
            && WaitPileupWindowMinutes == other.WaitPileupWindowMinutes
            && LongRunningJobMaxMinutes == other.LongRunningJobMaxMinutes
            && ReportFailureEnabled == other.ReportFailureEnabled
            && ReportFailureLookbackMinutes == other.ReportFailureLookbackMinutes
            && AgentAlertFiredEnabled == other.AgentAlertFiredEnabled;
    }
}
