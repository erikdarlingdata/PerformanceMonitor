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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Configuration Changes tab's three change histories (server-config, database-config and trace-flag drift), ported from
/// the Dashboard's <c>ConfigChangesContent</c>. The Dashboard reads <c>report.*_configuration_changes</c> views, which
/// Darling lacks, so the history is computed in C# by diffing the store's append-only config snapshots
/// (<c>v_server_config</c>, <c>v_database_config</c>, <c>v_trace_flags</c>, every setting written every capture, keyed by
/// <c>capture_time</c>). The diff, the records and the derived columns live in
/// <see cref="PerformanceMonitor.Common.ConfigChangeDiff"/>, shared with the MCP host and Lite. This class owns the viewer
/// reads and the display-row wrappers that add timezone rendering.
/// <para>
/// Windowing: the snapshot read is upper-bounded at the window end (<c>capture_time &lt;= $2</c>) and both window edges apply
/// to the computed <c>change_time</c> in <see cref="ConfigChangeDiff"/>. The snapshot before the window stays as the diff
/// baseline, so a change on the first in-window snapshot is still detected, as in the Dashboard views, which LAG over the full
/// history and then filter on <c>change_time</c>.
/// </para>
/// <para>
/// The config collectors run on connect only (<c>FrequencyMinutes = 0</c>), so change granularity equals the connect/restart
/// cadence, and a server with a single snapshot has no change yet (the diff needs &gt;= 2). The grids emit only collected
/// values: server-config <c>description</c> and database-config <c>setting_type</c> (the store is wide, so
/// <c>setting_name</c> is the literal column name) are omitted. <c>requires_restart</c> is derived from collected columns
/// (<c>is_dynamic = false AND value_configured != value_in_use</c>, the Dashboard view's definition), and the change
/// narrative is derived from the values.
/// </para>
/// </summary>
public sealed partial class ViewerDataService
{
    /* ─────────────────────────── snapshot-read SQL (upper-bound at window end) ─────────────────────────── */

    /// <summary>Every sys.configurations snapshot for a server up to the window end, oldest-first per name —
    /// the diff walks consecutive captures per configuration_name (every config row is present in every
    /// snapshot, so a per-name walk suffices). $1 server_id, $2 window end (naive UTC).</summary>
    public const string ServerConfigChangesSnapshotsSql = """
        SELECT
            capture_time,
            configuration_name,
            value_configured,
            value_in_use,
            is_dynamic,
            is_advanced
        FROM v_server_config
        WHERE server_id = $1
        AND   capture_time <= $2
        ORDER BY configuration_name, capture_time
        """;

    /// <summary>Every sys.databases snapshot for a server up to the window end, with the 27 setting columns
    /// CAST to text for a uniform value-diff. $1 server_id, $2 window end (naive UTC). The SELECT order is
    /// <see cref="ConfigChangeDiff.DatabaseConfigChangeSettingNames"/> (load-bearing — the diff walks the wide
    /// row positionally).</summary>
    public const string DatabaseConfigChangesSnapshotsSql = """
        SELECT
            capture_time,
            database_name,
            state_desc,
            compatibility_level::text,
            collation_name,
            recovery_model,
            is_read_only::text,
            is_auto_close_on::text,
            is_auto_shrink_on::text,
            is_auto_create_stats_on::text,
            is_auto_update_stats_on::text,
            is_auto_update_stats_async_on::text,
            is_read_committed_snapshot_on::text,
            snapshot_isolation_state,
            is_parameterization_forced::text,
            is_query_store_on::text,
            is_encrypted::text,
            is_trustworthy_on::text,
            is_db_chaining_on::text,
            is_broker_enabled::text,
            is_cdc_enabled::text,
            is_mixed_page_allocation_on::text,
            log_reuse_wait_desc,
            page_verify_option,
            target_recovery_time_seconds::text,
            delayed_durability,
            is_accelerated_database_recovery_on::text,
            is_memory_optimized_enabled::text,
            is_optimized_locking_on::text
        FROM v_database_config
        WHERE server_id = $1
        AND   capture_time <= $2
        AND   ($3::text[] IS NULL OR database_name = ANY($3))
        ORDER BY lower(database_name), database_name, capture_time
        """;

    /// <summary>Every trace-flag snapshot for a server up to the window end (a row exists only while a flag is
    /// enabled), oldest-first — the diff set-diffs consecutive captures. $1 server_id, $2 window end (naive UTC).</summary>
    public const string TraceFlagChangesSnapshotsSql = """
        SELECT
            capture_time,
            trace_flag,
            status,
            is_global,
            is_session
        FROM v_trace_flags
        WHERE server_id = $1
        AND   capture_time <= $2
        ORDER BY capture_time, trace_flag
        """;

    /* ─────────────────────────── public read + diff (composes the read with the shared ConfigChangeDiff) ─────────────────────────── */

    /// <summary>Server-configuration changes in the window [startUtc, endUtc]. Reads every snapshot up to
    /// endUtc (so the pre-window baseline is kept) then diffs per configuration_name via the shared
    /// <see cref="ConfigChangeDiff"/>, wrapping each change in a display row that adds Darling's timezone render.</summary>
    public async Task<List<ServerConfigChangeRow>> GetServerConfigChangesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var snapshots = await ReadServerConfigSnapshotsAsync(serverId, endUtc, cancellationToken);
        /* #11030: the hourly checks that stored nothing start a change's gap, as the MCP tool and the analysis finding do. */
        var noChangeRuns = await ReadEmptyServerConfigRunsAsync(serverId, startUtc, endUtc, cancellationToken);
        return ConfigChangeDiff.DiffServerConfigChanges(snapshots, noChangeRuns, startUtc, endUtc)
            .Select(c => new ServerConfigChangeRow(c))
            .ToList();
    }

    /// <summary>Database-configuration changes in the window [startUtc, endUtc]. Reads every snapshot up to
    /// endUtc then UNPIVOTs the wide row per (database, setting) whose value moved via the shared
    /// <see cref="ConfigChangeDiff"/>.</summary>
    public async Task<List<DatabaseConfigChangeRow>> GetDatabaseConfigChangesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var snapshots = await ReadDatabaseConfigSnapshotsAsync(serverId, endUtc, databaseNames, cancellationToken);
        /* #7416 item 2: log_reuse_wait_desc is the engine's live reason the log cannot truncate, not a setting an operator changed.
           The grid lists settings only (Change Watch and the analysis engine drop it the same way). */
        var diffed = ConfigChangeDiff.DiffDatabaseConfigChanges(snapshots, startUtc, endUtc);
        /* #7662: a state_desc change takes the minute database_states first saw the new state, not the next config snapshot. */
        var dated = ConfigChangeDiff.ApplyDatabaseStateTimes(
            diffed,
            await DatabaseStateReadings.ReadAsync(_dataSource, serverId, diffed, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken),
            startUtc, endUtc);
        return dated
            .Where(c => ConfigChangeAttribution.IsAttributableDatabaseSetting(c.SettingName))
            .Select(c => new DatabaseConfigChangeRow(c))
            .ToList();
    }

    /// <summary>Trace-flag changes in the window [startUtc, endUtc]. Reads every snapshot up to endUtc then
    /// set-diffs consecutive captures via the shared <see cref="ConfigChangeDiff"/> (flag appears = enabled,
    /// disappears = disabled, status/scope moves = modified).</summary>
    public async Task<List<TraceFlagChangeRow>> GetTraceFlagChangesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var snapshots = await ReadTraceFlagSnapshotsAsync(serverId, endUtc, cancellationToken);
        var emptyRuns = await ReadEmptyTraceFlagRunsAsync(serverId, startUtc, endUtc, cancellationToken);
        return ConfigChangeDiff.DiffTraceFlagChanges(snapshots, emptyRuns, startUtc, endUtc)
            .Select(c => new TraceFlagChangeRow(c))
            .ToList();
    }

    /* ─────────────────────────── data-start probes (#4966): where each change history's snapshots start ─────────────────────────── */

    /// <summary>
    /// Where this server's <c>server_config</c> coverage starts for the window (#4966), through <see cref="DataWindowFloor"/>: the
    /// later of its first collection and the table's retention edge, or its first snapshot in the window if that is earlier. The
    /// three change grids diff the snapshots, so a change's time can never precede the table's coverage. The caller names the
    /// earlier of this and the earliest change shown (<see cref="ViewerEventDataStart.Of"/>), and no row cap applies because every
    /// snapshot up to the window's end is read. Null when the window holds no snapshot and no logged run of the collector, lies
    /// wholly before the coverage, or is 90 minutes or less (<see cref="DataWindowFloor.GetForServerAsync"/> starts no query for one).
    /// </summary>
    public Task<DateTime?> GetServerConfigChangesDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("server_config"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>The <c>database_config</c> twin of <see cref="GetServerConfigChangesDataStartAsync"/> (the Database Config Changes grid).
    /// It asks about the server, not about the databases the grid's filter names: coverage belongs to the table's collector.</summary>
    public Task<DateTime?> GetDatabaseConfigChangesDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("database_config"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>The <c>trace_flags</c> twin of <see cref="GetServerConfigChangesDataStartAsync"/> (the Trace Flag Changes grid).</summary>
    public Task<DateTime?> GetTraceFlagChangesDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("trace_flags"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    private async Task<List<ConfigChangeDiff.ServerConfigSnapshot>> ReadServerConfigSnapshotsAsync(
        int serverId, DateTime endUtc, CancellationToken cancellationToken)
    {
        var rows = new List<ConfigChangeDiff.ServerConfigSnapshot>();
        await using var command = _dataSource.CreateCommand(ServerConfigChangesSnapshotsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerIdAndWindowEnd(command, serverId, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ConfigChangeDiff.ServerConfigSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetBoolean(5)));
        }

        return rows;
    }

    private async Task<List<ConfigChangeDiff.DatabaseConfigSnapshot>> ReadDatabaseConfigSnapshotsAsync(
        int serverId, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var rows = new List<ConfigChangeDiff.DatabaseConfigSnapshot>();
        await using var command = _dataSource.CreateCommand(DatabaseConfigChangesSnapshotsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerIdAndWindowEnd(command, serverId, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var values = new string?[ConfigChangeDiff.DatabaseConfigChangeSettingNames.Count];
            for (var i = 0; i < values.Length; i++)
            {
                var ordinal = i + 2; /* capture_time, database_name precede the settings */
                values[i] = reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
            }

            rows.Add(new ConfigChangeDiff.DatabaseConfigSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                values));
        }

        return rows;
    }

    private Task<List<DateTime>> ReadEmptyTraceFlagRunsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        ReadEmptyRunsAsync(DarlingRetentionHorizons.EmptyTraceFlagRunsSql, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>#11030: the server_config checks that stored nothing because no value changed.</summary>
    private Task<List<DateTime>> ReadEmptyServerConfigRunsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        ReadEmptyRunsAsync(DarlingRetentionHorizons.EmptyServerConfigRunsSql, serverId, startUtc, endUtc, cancellationToken);

    private async Task<List<DateTime>> ReadEmptyRunsAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var times = new List<DateTime>();
        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            times.Add(reader.GetDateTime(0));
        }

        return times;
    }

    private async Task<List<ConfigChangeDiff.TraceFlagSnapshot>> ReadTraceFlagSnapshotsAsync(
        int serverId, DateTime endUtc, CancellationToken cancellationToken)
    {
        var rows = new List<ConfigChangeDiff.TraceFlagSnapshot>();
        await using var command = _dataSource.CreateCommand(TraceFlagChangesSnapshotsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerIdAndWindowEnd(command, serverId, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ConfigChangeDiff.TraceFlagSnapshot(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetBoolean(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4)));
        }

        return rows;
    }

    /// <summary>$1 server_id, $2 window end re-stamped naive-UTC (the store is naive-UTC, matching the other
    /// windowed viewer reads — see ViewerDataService.SystemEvents.cs).</summary>
    private static void AddServerIdAndWindowEnd(NpgsqlCommand command, int serverId, DateTime endUtc)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
    }
}

/* ─────────────────────────── grid row view-models — thin DISPLAY WRAPPERS over the shared change records:
   they add ONLY the timezone-rendered ChangeTimeDisplay (Darling's ViewerTimeHelper, applied at bind time on
   the UI thread) and bind the shared pure-derived columns. No diff logic here — that lives in ConfigChangeDiff. ─────────────────────────── */

/// <summary>One server-configuration change (Server Config Changes grid). Wraps
/// <see cref="ConfigChangeDiff.ServerConfigChange"/>; only <see cref="ChangeTimeDisplay"/> is viewer-specific.</summary>
public sealed class ServerConfigChangeRow(ConfigChangeDiff.ServerConfigChange change)
{
    public DateTime ChangeTime => change.ChangeTime;
    public string ConfigurationName => change.ConfigurationName;
    public long? OldValueConfigured => change.OldValueConfigured;
    public long? NewValueConfigured => change.NewValueConfigured;
    public long? OldValueInUse => change.OldValueInUse;
    public long? NewValueInUse => change.NewValueInUse;
    public bool? IsDynamic => change.IsDynamic;
    public bool? IsAdvanced => change.IsAdvanced;

    /// <summary>#7662: the first capture that held the new value, with the capture before it when there is one (the change happened between the two).</summary>
    public string ChangeTimeDisplay => ConfigChangeRowText.FirstSeen(change.ChangeTime, change.PreviousCaptureTime);
    public string DynamicDisplay => change.DynamicDisplay;
    public string AdvancedDisplay => change.AdvancedDisplay;
    public bool RequiresRestart => change.RequiresRestart;
    public string RequiresRestartDisplay => change.RequiresRestartDisplay;
    public string ChangeDescription => change.ChangeDescription;
}

/// <summary>One database-configuration change (Database Config Changes grid). Wraps
/// <see cref="ConfigChangeDiff.DatabaseConfigChange"/>; only <see cref="ChangeTimeDisplay"/> is viewer-specific.</summary>
public sealed class DatabaseConfigChangeRow(ConfigChangeDiff.DatabaseConfigChange change)
{
    public DateTime ChangeTime => change.ChangeTime;
    public string DatabaseName => change.DatabaseName;
    public string SettingName => change.SettingName;
    /* #7416 item 3: a pair that differs only in whitespace shows it, so the two cells never read the same. */
    public string? OldValue => ConfigValueText.Shown(change.OldValue, change.NewValue);
    public string? NewValue => ConfigValueText.Shown(change.NewValue, change.OldValue);

    /// <summary>#7662: as the server grid: a state_desc row dated from database_states has no earlier capture and shows its one time.</summary>
    public string ChangeTimeDisplay => ConfigChangeRowText.FirstSeen(change.ChangeTime, change.PreviousCaptureTime);
    public string ChangeDescription => change.ChangeDescription;
}

/// <summary>#7662: the Config Changes time column's text.</summary>
public static class ConfigChangeRowText
{
    public static string FirstSeen(DateTime changeTime, DateTime? previousCaptureTime)
    {
        var seen = ViewerTimeHelper.FormatForDisplay(changeTime, "yyyy-MM-dd HH:mm:ss");
        return previousCaptureTime is null
            ? seen
            : "between " + ViewerTimeHelper.FormatForDisplay(previousCaptureTime.Value, "yyyy-MM-dd HH:mm:ss") + " and " + seen;
    }
}

/// <summary>One trace-flag change (Trace Flag Changes grid). Wraps
/// <see cref="ConfigChangeDiff.TraceFlagChange"/>; only <see cref="ChangeTimeDisplay"/> is viewer-specific.</summary>
public sealed class TraceFlagChangeRow(ConfigChangeDiff.TraceFlagChange change)
{
    public DateTime ChangeTime => change.ChangeTime;
    public int TraceFlag => change.TraceFlag;
    public bool? PreviousStatus => change.PreviousStatus;
    public bool? NewStatus => change.NewStatus;
    public bool? IsGlobal => change.IsGlobal;
    public bool? IsSession => change.IsSession;

    /// <summary>enabled / disabled / modified (the set-diff outcome).</summary>
    public string ChangeType => change.ChangeType;

    /// <summary>#11187: as the server grid, the change happened between the previous capture and the first one that shows it.</summary>
    public string ChangeTimeDisplay => ConfigChangeRowText.FirstSeen(change.ChangeTime, change.PreviousCaptureTime);
    public string PreviousStatusDisplay => change.PreviousStatusDisplay;
    public string NewStatusDisplay => change.NewStatusDisplay;
    public string GlobalDisplay => change.GlobalDisplay;
    public string SessionDisplay => change.SessionDisplay;
    public string Scope => change.Scope;
    public string ChangeDescription => change.ChangeDescription;
}
