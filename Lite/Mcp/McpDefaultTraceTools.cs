using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The Default Trace MCP tool — get_default_trace_events — served over Lite's DuckDB store. Wraps the
/// existing GetDefaultTraceEventsAsync reader, which returns the SIGNIFICANT set from the built-in Default
/// Trace (gated through the shared PerformanceMonitor.Common.DefaultTraceEventSignificance, the same gate the
/// viewer's System Events surface uses), each row tagged with its category. STORED read, no live hit.
/// Config-change events are intentionally NOT here — use get_server_config_changes /
/// get_database_config_changes / get_trace_flag_changes for those.
/// </summary>
[McpServerToolType]
public sealed class McpDefaultTraceTools
{
    /// <summary>
    /// #4966: the window notice. The window is the one the read took (<paramref name="windowEnd"/> minus
    /// <paramref name="hoursBack"/>, the same start <c>GetTimeRange</c> gives for an <c>as_of</c> anchor). The probe takes the
    /// same server clock as the read: the Default Trace stores its <c>StartTime</c> in the monitored server's local time, and
    /// the probe converts each candidate row to UTC through that clock (#4989), so the floor it names is UTC like every other
    /// <c>effective_start</c>. The plain form, not the event-time one: the probe reads <c>event_time</c>, the column the read
    /// windows on, so no row a page shows is older than its floor. A data answer over a window of 90 minutes or less starts
    /// no probe; an empty one always does.
    /// </summary>
    private static Task<McpQueryTools.McpWindowNotice> WindowNoticeAsync(
        LocalDataService dataService, int serverId, int hoursBack, DateTime windowEnd, ServerClock serverClock, bool emptyAnswer = false)
    {
        var requestedStart = windowEnd.AddHours(-hoursBack);
        return McpQueryTools.WindowNoticeAsync(
            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.DefaultTraceEvents, serverId, requestedStart, windowEnd, serverClock),
            requestedStart, windowEnd, "default_trace_events", emptyAnswer: emptyAnswer);
    }

    [McpServerTool(Name = "get_default_trace_events"), Description("Significant Default Trace events: file auto-grow/shrink stalls over 1 second (and tempdb auto-grows of any duration, capped per cycle), ErrorLog writes at severity 16+ (a null severity also counts), schema DDL, security audits, Server Memory Change, with category, over an event_time window ending at as_of, newest first. Config-change events are excluded: use get_server_config_changes / get_database_config_changes / get_trace_flag_changes. Empty: nothing significant in the window, or nothing collected in it; not_collected means this engine has no default trace (Azure SQL Database). <<GUIDE>> A reply past the 32 KB budget drops the oldest events and says so (budget_truncated, budget_note). Gets significant server events captured by the built-in Default Trace (stored, read-only): data/log file auto-grow/shrink STALLS (over 1 second) plus tempdb data/log auto-grows of any duration (sub-1-second tempdb auto-grows are stored at most 50 per collection cycle, and tempdb_autogrows_dropped is how many the cap dropped in the window, 0 when none, so add it to the stored auto-grows in by_event read with database_name = tempdb for the full count), severe ErrorLog writes (severity >= 16), schema DDL (object create/alter/delete), security audits (audit-change / DBCC / alter-trace), and Server Memory Change. Each event is tagged with a category. event_time is UTC, the same frame as as_of (the Default Trace stores its StartTime in the monitored server's local clock; this read de-skews it). NOTE: configuration-change events are excluded here, use get_server_config_changes / get_database_config_changes / get_trace_flag_changes for those. Not available on Azure SQL Database (no default trace there).")]
    public static async Task<string> GetDefaultTraceEvents(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of events to return. Default 100.")] int limit = 100,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            /* Default Trace event_time is THIS server's local wall clock, so the window — and the de-skew
               that puts each returned event_time back into UTC — need THIS server's clock, not the desktop
               tab's. See McpServerLocalWindow. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            /* #5244: database_name appended LAST (H1). The reader filters in SQL, before the limit below, so total_events and the page
               are the chosen database's; a blank is "no filter". Events with no database (server-level ones) are in no chosen database. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var rows = await dataService.GetDefaultTraceEventsAsync(
                resolved.ServerId, hours_back, databaseNames: database is null ? null : new[] { database }, asOfUtc: windowEnd, serverClock: serverClock);
            if (rows.Count == 0)
                return McpHelpers.WithDatabase(await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "default_trace_events", awsRdsKind: AwsRdsKind.None), database)
                    /* #9107: a server whose default trace is turned off needs setup: the capability gap above wins, then this. */
                    ?? McpHelpers.WithDatabase(await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "default_trace_events"), database)
                    /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable. Darling's twin. */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "default_trace_events",
                        await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.StatusForDatabase("empty",
                            $"No significant default trace events found in the requested time range{McpDatabaseSelection.ForChosen(database is null ? null : new[] { database })}.",
                            database,
                            (await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd, serverClock, emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back)));

            var notice = await WindowNoticeAsync(dataService, resolved.ServerId, hours_back, windowEnd, serverClock);

            /* #10366: the collector stores at most 50 sub-second tempdb auto-grows per cycle and counts the rest only in the cycle's
               collection_log note, so the stored rows alone read an auto-growth storm as 50 per cycle. Darling's twin returns the same two keys. */
            var autogrowsDropped = await dataService.GetTempDbAutoGrowsDroppedAsync(
                resolved.ServerId, hours_back, databaseNames: database is null ? null : new[] { database }, asOfUtc: windowEnd);

            var reply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where this server's default trace data starts for the window, always present (false and null
                   when the store covered it). No effective_hours_back: the payload's total_events/shown cap is a page. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                database_name = database,
                total_events = rows.Count,
                /* #7729: how many of the window's events each name holds, from every row the reader returned (it filters in SQL, before the limit, so
                   not the page), as Darling's twin does, so one noisy event cannot hide the others and a page that stops at the limit still says what it left out. */
                by_event = rows
                    .GroupBy(r => r.EventName)
                    .Select(g => new { event_name = g.Key, count = g.Count() })
                    .OrderByDescending(g => g.count).ThenBy(g => g.event_name, StringComparer.Ordinal)
                    .ToList(),
                tempdb_autogrows_dropped = autogrowsDropped,
                tempdb_autogrows_note = TempDbAutoGrowsDropped.NoteFor(autogrowsDropped),
                shown = Math.Min(rows.Count, limit),
                events = rows.Take(limit).Select(r => new
                {
                    event_time = McpHelpers.FormatUtcInstant(r.EventTimeUtc),
                    category = r.Category,
                    event_name = r.EventName,
                    database_name = r.DatabaseName,
                    object_name = r.ObjectName,
                    login_name = r.LoginName,
                    host_name = r.HostName,
                    application_name = r.ApplicationName,
                    spid = r.Spid,
                    duration_ms = r.DurationMs,
                    growth_mb = r.GrowthMb,
                    error_number = r.ErrorNumber,
                    severity = r.Severity,
                    text_data = McpHelpers.TruncateStatement(r.TextData, 2000)
                })
            }, McpHelpers.JsonOptions);

            /* #11243: limit caps the events by count, not by bytes, and each event carries up to 2,000 characters of text_data, so a busy
               week at the default limit ran past the 32,768-byte response budget with no word of it. The events are newest first: the
               first ones that fit are kept, whole events only, and the oldest of the page are the ones left off. budget_truncated and
               budget_note say so, and shown counts what the reply holds. total_events and by_event still describe the whole window.
               Darling's twin does the same. */
            return McpResponseBudget.CapArrayInReply(
                reply, "events", "newest events kept, newest first", "events",
                kept => McpEventListBudget.CutRemedy(kept, "oldest", rows[kept - 1].EventTimeUtc),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes,
                onKept: (payload, kept) => payload["shown"] = kept);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_default_trace_events", ex);
        }
    }
}
