using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The configuration change-history MCP tools — get_server_config_changes, get_database_config_changes,
/// get_trace_flag_changes — served over Lite's DuckDB store. Each wraps the existing change reader, which
/// diffs the store's append-only config snapshots via the shared PerformanceMonitor.Common.ConfigChangeDiff.
/// STORED reads, no live monitored-server hit. Server configuration (<c>server_config</c>) is captured on connect and then
/// on its collector schedule, hourly by default (#10999), so a change shows at the next run that sees it. Database configuration
/// and trace flags are captured ON CONNECT, so their change granularity equals the connect/restart cadence. At least two
/// snapshots are needed before a change can be detected — the empty result explains this rather than silently returning nothing.
///
/// <para>#4966: each tool says where its data starts (<c>effective_start</c>, <c>window_truncated</c>,
/// <c>truncation_note</c>), from the coverage probe (<see cref="LocalDataService.GetConfigSnapshotCoverageFloorAsync"/>) over
/// the snapshot view the diff reads (<c>v_server_config</c>, <c>v_database_config</c>, <c>v_trace_flags</c>, on <c>capture_time</c>),
/// which also counts the snapshot before the window that the diff keeps as its baseline.
/// A change is stamped with the capture time of the snapshot that showed it, so a first run cannot store a change from
/// before itself: the oldest change can never be older than the probe's floor, and the plain notice
/// (<see cref="McpQueryTools.WindowNoticeAsync"/>) is the right one, not the event-time form.</para>
/// </summary>
[McpServerToolType]
public sealed class McpConfigHistoryTools
{
    /// <summary>
    /// #4966: the window notice of one config-change tool. The window is the one the read took
    /// (<c>windowEnd</c> minus <c>hours_back</c>, which is what <c>GetTimeRange</c> gives for an <c>as_of</c> anchor).
    /// A data answer over a window of 90 minutes or less starts no probe; an empty one always does.
    /// </summary>
    private static Task<McpQueryTools.McpWindowNotice> WindowNoticeAsync(
        LocalDataService dataService, QueryWindowRelation relation, int serverId, int hoursBack, DateTime windowEnd, string table, bool emptyAnswer = false)
    {
        var requestedStart = windowEnd.AddHours(-hoursBack);
        return McpQueryTools.WindowNoticeAsync(
            () => dataService.GetConfigSnapshotCoverageFloorAsync(relation, serverId, requestedStart, windowEnd),
            requestedStart, windowEnd, table, emptyAnswer: emptyAnswer);
    }

    /// <summary>#11044: true when no server configuration capture is stored for the server. A failed read counts as a capture, so the
    /// empty answer stands.</summary>
    private static async Task<bool> NoCaptureStoredAsync(LocalDataService dataService, int serverId)
    {
        try
        {
            return !await dataService.HasServerConfigCaptureAsync(serverId);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    [McpServerTool(Name = "get_server_config_changes"), Description("Gets server configuration change history by diffing sp_configure (sys.configurations) snapshots. Shows which settings changed, their old vs new configured/in-use values, whether the change requires a restart, and dynamic/advanced flags. NOTE: server configuration is captured on server connect and then hourly, so changes are detected between snapshots and need at least two.")]
    public static async Task<string> GetServerConfigChanges(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var rows = await dataService.GetServerConfigChangesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            if (rows.Count == 0)
            {
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config", awsRdsKind: AwsRdsKind.None)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config");
                if (gated is not null) return gated;

                /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline answer). */
                var answer = await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config",
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty",
                        $"No server configuration changes detected {McpHelpers.InTheLast($"{hours_back} hours")}. Server configuration is captured on connect and then on its schedule (hourly by default), so at least two snapshots are needed to detect a change.",
                        (await WindowNoticeAsync(dataService, QueryWindowRelation.ServerConfig, resolved.ServerId, hours_back, windowEnd, "server_config", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back)));

                /* #11044: with no capture stored, logged runs that all timed out or failed read nothing from the server, so that is unavailable
                   too. Darling's twin. */
                return await NoCaptureStoredAsync(dataService, resolved.ServerId)
                    ? await McpRuntimePrecondition.NoRunSucceededAsync(dataService, resolved.ServerId, resolved.DisplayName, "server_config", answer)
                    : answer;
            }

            var notice = await WindowNoticeAsync(dataService, QueryWindowRelation.ServerConfig, resolved.ServerId, hours_back, windowEnd, "server_config");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's config snapshots start for the window, always present (false and null when
                   the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                change_count = rows.Count,
                changes = rows.Select(r => new
                {
                    change_time = McpHelpers.FormatUtcInstant(r.ChangeTime),
                    configuration_name = r.ConfigurationName,
                    old_value_configured = r.OldValueConfigured,
                    new_value_configured = r.NewValueConfigured,
                    old_value_in_use = r.OldValueInUse,
                    new_value_in_use = r.NewValueInUse,
                    requires_restart = r.RequiresRestartDisplay,
                    is_dynamic = r.DynamicDisplay,
                    is_advanced = r.AdvancedDisplay,
                    /* #7662: change_time is the first capture that held the new value; the change happened after this one. */
                    previous_capture_time = McpHelpers.FormatUtcInstant(r.PreviousCaptureTime),
                    change_description = r.ChangeDescription
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_server_config_changes", ex);
        }
    }

    [McpServerTool(Name = "get_database_config_changes"), Description("Gets database configuration change history by diffing sys.databases snapshots. Shows which database settings changed (recovery model, RCSI, compatibility level, etc.) with old and new values; setting_name is the underlying column name. log_reuse_wait_desc is the engine's live reason the log cannot truncate, not a setting, so its flips are listed apart in status_changes and never in changes. NOTE: config is captured on server connect (not on a fixed schedule), so changes are detected between connect snapshots and need at least two.")]
    public static async Task<string> GetDatabaseConfigChanges(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #5244: database_name appended LAST (H1). The reader filters the snapshots in SQL before the diff, the way Darling's
               does; a blank is "no filter". The empty answer names the database it looked at instead of speaking for the server. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var allRows = await dataService.GetDatabaseConfigChangesAsync(
                resolved.ServerId, hours_back, databaseNames: database is null ? null : new[] { database }, asOfUtc: windowEnd, includeStatusColumns: true);
            /* #7416 item 2: log_reuse_wait_desc is the engine's live reason the log cannot truncate, not a setting. It is reported apart in
               status_changes so the history is kept without calling it a configuration change. */
            var rows = allRows.Where(r => ConfigChangeAttribution.IsAttributableDatabaseSetting(r.SettingName)).ToList();
            var statusRows = allRows.Where(r => !ConfigChangeAttribution.IsAttributableDatabaseSetting(r.SettingName)).ToList();
            if (allRows.Count == 0)
                return McpHelpers.WithDatabase(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "database_config"), database)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? McpHelpers.WithDatabase(await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "database_config"), database)
                    /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline answer). */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "database_config",
                        await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.StatusForDatabase("empty",
                            $"No database configuration changes detected {McpHelpers.InTheLast($"{hours_back} hours")}{McpDatabaseSelection.ForChosen(database is null ? null : new[] { database })}. Config is captured on connect, so at least two snapshots are needed to detect a change.",
                            database,
                            (await WindowNoticeAsync(dataService, QueryWindowRelation.DatabaseConfig, resolved.ServerId, hours_back, windowEnd, "database_config", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back)));

            var notice = await WindowNoticeAsync(dataService, QueryWindowRelation.DatabaseConfig, resolved.ServerId, hours_back, windowEnd, "database_config");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's config snapshots start for the window, always present (false and null when
                   the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                database_name = database,
                change_count = rows.Count,
                changes = rows.Select(r => new
                {
                    change_time = McpHelpers.FormatUtcInstant(r.ChangeTime),
                    database_name = r.DatabaseName,
                    setting_name = r.SettingName,
                    old_value = r.OldValue,
                    new_value = r.NewValue,
                    previous_capture_time = McpHelpers.FormatUtcInstant(r.PreviousCaptureTime),
                    change_description = r.ChangeDescription
                }),
                status_change_count = statusRows.Count,
                status_changes = statusRows.Select(r => new
                {
                    change_time = McpHelpers.FormatUtcInstant(r.ChangeTime),
                    database_name = r.DatabaseName,
                    setting_name = r.SettingName,
                    old_value = r.OldValue,
                    new_value = r.NewValue,
                    previous_capture_time = McpHelpers.FormatUtcInstant(r.PreviousCaptureTime)
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_database_config_changes", ex);
        }
    }

    /// <summary>#5633 item 19: the empty message of get_trace_flag_changes. When the trace_flags collector's newest successful run stored zero rows,
    /// no flag is on, and that is what it says; otherwise the old "at least two snapshots" text, which is then the true one. Darling's twin is
    /// <c>DarlingMcpConfigHistoryTools.NoTraceFlagChanges</c>; the words for "no flag is on" are shared in <see cref="CollectorRunFacts"/>.</summary>
    internal static string NoTraceFlagChangesMessage(CollectorRunFacts runFacts, int hoursBack)
    {
        var none = runFacts.NoTraceFlagsEnabled();
        return none is null
            ? $"No trace flag changes detected {McpHelpers.InTheLast($"{hoursBack} hours")}. Config is captured on connect, so at least two snapshots are needed to detect a change."
            : none + " A successful run that finds no flag stores no rows and counts as an empty capture, so a flag turned off shows as a change at that run's time; none falls in this window.";
    }

    [McpServerTool(Name = "get_trace_flag_changes"), Description("Gets trace flag change history by diffing DBCC TRACESTATUS snapshots. Shows which trace flags were enabled or disabled, with scope (global/session) and the change time. NOTE: config is captured on server connect (not on a fixed schedule), so changes are detected between connect snapshots and need at least two.")]
    public static async Task<string> GetTraceFlagChanges(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 168 (7 days).")] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var rows = await dataService.GetTraceFlagChangesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            if (rows.Count == 0)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "trace_flags", awsRdsKind: AwsRdsKind.None)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "trace_flags")
                    /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable (an offline server keeps its offline answer). */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "trace_flags",
                        await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty",
                            NoTraceFlagChangesMessage(await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "trace_flags", asOfUtc: windowEnd), hours_back),
                            (await WindowNoticeAsync(dataService, QueryWindowRelation.TraceFlags, resolved.ServerId, hours_back, windowEnd, "trace_flags", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back)));

            var notice = await WindowNoticeAsync(dataService, QueryWindowRelation.TraceFlags, resolved.ServerId, hours_back, windowEnd, "trace_flags");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's config snapshots start for the window, always present (false and null when
                   the store covered it). No effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                change_count = rows.Count,
                changes = rows.Select(r => new
                {
                    change_time = McpHelpers.FormatUtcInstant(r.ChangeTime),
                    /* #11187: change_time is the first capture that showed the new state; the change happened after this earlier capture. */
                    previous_capture_time = McpHelpers.FormatUtcInstant(r.PreviousCaptureTime),
                    trace_flag = r.TraceFlag,
                    previous_status = r.PreviousStatusDisplay,
                    new_status = r.NewStatusDisplay,
                    scope = r.Scope,
                    is_global = r.GlobalDisplay,
                    is_session = r.SessionDisplay,
                    change_description = r.ChangeDescription
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_trace_flag_changes", ex);
        }
    }
}
