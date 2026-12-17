/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The Default Trace MCP tool — <c>get_default_trace_events</c>, the same name the Dashboard's
/// <c>McpSystemEventTools</c> exposes — served over Darling's Postgres store (a STORED read, no live
/// monitored-server hit). Where the Dashboard reads its server-side <c>collect.default_trace_events</c>
/// table, this reads Darling's collected copy (<see cref="DarlingDefaultTraceReader"/>) and returns the
/// SIGNIFICANT set, gating each row through the shared <see cref="DefaultTraceEventSignificance"/> — the
/// exact same significant-set gate the viewer's System Events surface uses, so the tool and the viewer
/// agree. Each row is tagged with its <see cref="DefaultTraceEventCategory"/>.
///
/// <para>The collector already curates the event set server-side (auto-grow/shrink only when a stall &gt; 1 s, except
/// tempdb auto-grows of any duration, kept since #10358 and capped at 50 sub-second rows per cycle, #10366; tempdb /
/// <c>_WA_</c> auto-stats DDL excluded), so the one filter this layer adds is the ErrorLog severity
/// floor. <b>Config-change events are intentionally NOT here</b> — Darling tracks that slice via the config
/// snapshot diffs, so use <c>get_server_config_changes</c> / <c>get_database_config_changes</c> /
/// <c>get_trace_flag_changes</c> for configuration changes.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpDefaultTraceTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_default_trace_events"), Description("Significant Default Trace events: file auto-grow/shrink stalls over 1 second (and tempdb auto-grows of any duration, capped per cycle), ErrorLog writes at severity 16+ (a null severity also counts), schema DDL, security audits, Server Memory Change, with category, over an event_time window ending at as_of, newest first. Config-change events are excluded: use get_server_config_changes / get_database_config_changes / get_trace_flag_changes. Empty: nothing significant in the window, or nothing collected in it; not_collected means this engine has no default trace (Azure SQL Database). <<GUIDE>> A reply past the 32 KB budget drops the oldest events and says so (budget_truncated, budget_note). Gets significant server events captured by the built-in Default Trace (stored, read-only): data/log file auto-grow/shrink STALLS (over 1 second) plus tempdb data/log auto-grows of any duration (sub-1-second tempdb auto-grows are stored at most 50 per collection cycle, and tempdb_autogrows_dropped is how many the cap dropped in the window, 0 when none, so add it to the stored auto-grows in by_event read with database_name = tempdb for the full count), severe ErrorLog writes (severity >= 16), schema DDL (object create/alter/delete), security audits (audit-change / DBCC / alter-trace), and Server Memory Change. Each event is tagged with a category. event_time is UTC here, the same frame as this tool's own as_of, so it lines up directly against get_collection_log's collection_time and list_servers' last_collection (the Default Trace stores its StartTime in the monitored server's local clock; this read de-skews it). NOTE: configuration-change events are intentionally excluded here to avoid double-counting, use get_server_config_changes / get_database_config_changes / get_trace_flag_changes for those. Not available on Azure SQL Database (no default trace there).")]
    public static Task<string> GetDefaultTraceEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to retrieve. Default 24.")] int hours_back = 24,
        [Description("Maximum number of events to return. Default 100.")] int limit = 100,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetDefaultTraceEventsCore(postgres, server_name, hours_back, limit, DatabaseFilter.One(database_name), as_of, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5245). The MCP tool passes <c>DatabaseFilter.One(database_name)</c> (blank is every
    /// database) and the web route the repeated keys (#5244). The filter is applied in SQL, before the page limit, so the page and
    /// <c>total_events</c> are the chosen databases' events. An empty answer under a filter says " for the database X" or " for the
    /// chosen databases" (<see cref="DarlingMcpBlockingTools.ForChosenDatabases"/>, the sentence Lite's twin builds): it is no verdict
    /// on a database the read did not look at, and the not_collected answer stays the server's own. Every answer shape echoes
    /// <c>database_name</c> (the name for one database, "the chosen databases" for two or more, null for all). This overload, which
    /// the web route calls, keeps every event up to the limit: only the MCP tool holds its reply to the response budget (#11243).
    /// </summary>
    internal static Task<string> GetDefaultTraceEvents(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int limit,
        DatabaseFilter databases,
        string? as_of,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetDefaultTraceEventsCore(postgres, server_name, hours_back, limit, databases, as_of, logger, responseByteBudget: null, cancellationToken);

    private static async Task<string> GetDefaultTraceEventsCore(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int limit,
        DatabaseFilter databases,
        string? as_of,
        ILogger? logger,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            var all = await DarlingDefaultTraceReader.ReadEventsAsync(
                postgres, resolved.ServerId, windowStart, now, databases, cancellationToken);

            /* The significant-set gate (shared with the viewer's System Events surface): every curated
               category is significant as collected, except ErrorLog which must clear the severity floor. */
            var significant = all
                .Where(r => DefaultTraceEventSignificance.IsSignificant(r.EventName, r.Severity))
                .ToList();

            /* #4966: where the store's coverage of the window starts. The reader gives event times already converted from the server's
               local clock to UTC, while the coverage probe reads collection_time, the collector's own UTC clock, so both sides are UTC.
               The first collection of a server stores the trace's history, so an event can be older than the coverage: the notice names
               the earlier of the two (the rule the viewer's Default Trace grid follows). not_collected carries no notice, so it is decided
               before any probe; an answer with rows over a window of 90 minutes or less starts none. */
            if (significant.Count == 0)
            {
                var notCollected = McpHelpers.WithDatabase(
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "default_trace_events", cancellationToken),
                    databases.Describe());
                if (notCollected is not null)
                    return notCollected;

                /* #9107: a server whose default trace is turned off needs setup: the capability gap above wins, then this. */
                var needsSetup = McpHelpers.WithDatabase(
                    await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "default_trace_events", cancellationToken),
                    databases.Describe());
                if (needsSetup is not null)
                    return needsSetup;
            }

            /* Taken from every significant row, before the page limit applies: the read has no SQL cap, so the store really reaches that
               event, and the answer's shown / total counts show the page cap. effective_start can name an event the page does not carry. */
            var earliestShown = significant.Select(e => e.EventTimeUtc).Where(t => t.HasValue).Min();
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                async () =>
                {
                    var floor = await DarlingMcpWindowNotice.Probe(postgres, "default_trace_events", resolved.ServerName, windowStart, now, cancellationToken);
                    return floor is DateTime covered && earliestShown is DateTime shown && shown < covered ? shown : floor ?? earliestShown;
                },
                windowStart, now, "default_trace_events", emptyAnswer: significant.Count == 0, logger: logger, cancellationToken: cancellationToken);

            if (significant.Count == 0)
                /* #7167: an offline server's empty window answers unavailable, as Lite's twin does. */
                /* #10250: a collector with no run ever logged looked at nothing, so the empty answer is unavailable. Lite's twin. */
                return await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "default_trace_events",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.StatusForDatabase(
                        "empty",
                        $"No significant default trace events found in the requested time range{DarlingMcpBlockingTools.ForChosenDatabases(databases)}.",
                        databases.Describe(),
                        notice.AsHints()), cancellationToken, windowStart), cancellationToken);

            var events = significant.Take(limit).Select(r =>
            {
                var category = DefaultTraceEventSignificance.Classify(r.EventName);
                return new
                {
                    event_time = McpHelpers.FormatUtcInstant(r.EventTimeUtc),
                    category = category.ToString(),
                    event_name = r.EventName,
                    event_class = r.EventClass,
                    database_name = r.DatabaseName,
                    object_name = r.ObjectName,
                    login_name = r.LoginName,
                    host_name = r.HostName,
                    application_name = r.ApplicationName,
                    spid = r.Spid,
                    filename = r.Filename,
                    /* Duration is meaningful for the auto-grow/shrink stalls (how long the growth blocked). */
                    duration_ms = r.DurationUs.HasValue ? r.DurationUs.Value / 1000.0 : (double?)null,
                    /* IntegerData is the 8-KB page count on an auto-grow/shrink event -> the grown/shrunk size. */
                    growth_mb = category == DefaultTraceEventCategory.AutoGrowShrink && r.IntegerData.HasValue
                        ? r.IntegerData.Value * 8.0 / 1024.0
                        : (double?)null,
                    error_number = r.ErrorNumber,
                    severity = r.Severity,
                    text_data = McpHelpers.TruncateStatement(r.TextData, 2000)
                };
            }).ToList();

            /* #10366: the collector stores at most 50 sub-second tempdb auto-grows per cycle and counts the rest only in the cycle's
               collection_log note, so the stored rows alone read an auto-growth storm as 50 per cycle. Read after the empty answers
               return, so they pay no extra read. Lite's twin returns the same two keys. */
            var autogrowsDropped = await DarlingDefaultTraceReader.ReadTempDbAutoGrowsDroppedAsync(
                postgres, resolved.ServerId, windowStart, now, databases, cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                database_name = databases.Describe(),
                total_events = significant.Count,
                /* #7729: how many of the window's events each name holds, from every significant row (not the page), so one noisy event
                   (143 Server Memory Change rows) cannot hide the others, and a page that stops at the limit still says what it left out. */
                by_event = significant
                    .GroupBy(r => r.EventName)
                    .Select(g => new { event_name = g.Key, count = g.Count() })
                    .OrderByDescending(g => g.count).ThenBy(g => g.event_name, StringComparer.Ordinal)
                    .ToList(),
                tempdb_autogrows_dropped = autogrowsDropped,
                tempdb_autogrows_note = TempDbAutoGrowsDropped.NoteFor(autogrowsDropped),
                shown = events.Count,
                events
            }, McpHelpers.JsonOptions);
            var reply = notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;

            /* #11243: limit caps the events by count, not by bytes, and each event carries up to 2,000 characters of text_data, so a busy
               week at the default limit ran past the 32,768-byte response budget with no word of it. The events are newest first: the MCP
               tool keeps the first ones that fit, whole events only, and the oldest of the page are the ones left off. It says so
               (budget_truncated, budget_note), and shown counts what the reply holds. total_events and by_event still describe the whole
               window. Lite's twin does the same. The web route passes no budget. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    reply, "events", "newest events kept, newest first", "events",
                    kept => McpEventListBudget.CutRemedy(kept, "oldest", significant[kept - 1].EventTimeUtc),
                    "budget_truncated", "budget_note", byteBudget,
                    onKept: (payload, kept) => payload["shown"] = kept)
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_default_trace_events", ex);
        }
    }
}
