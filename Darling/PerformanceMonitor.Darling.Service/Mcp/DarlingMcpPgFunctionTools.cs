/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>#12757: <c>get_pg_top_functions</c>, a stored read of the <c>pg_function_stats</c> collector, never a monitored server.</summary>
[McpServerToolType]
public sealed class DarlingMcpPgFunctionTools
{
    internal const int DefaultTop = 25;

    internal const int MaxTop = 100;

    private const string CollectorTable = "pg_function_stats";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_top_functions"), Description(
        "Time per function on a PostgreSQL target: calls, total and self milliseconds and averages in the window, per database and overload. <<GUIDE>> " +
        "Reads the pg_function_stats collector (every 5 minutes, per database, from pg_stat_user_functions), never a monitored server. " +
        "self_ms is time in the function's own code. total_ms also includes the functions it calls, so total_ms does not add up across functions. " +
        "self_share_pct is the share of the self time of every captured function active in the window, listed or not (of the one database when database_name is given). identity_arguments keeps overloaded functions apart. " +
        "Counters are differenced between a function's stored captures, so a function's first capture in the window is only its starting point. " +
        "counter_reset true means a counter fell (a statistics reset or a recreated function) or the server restarted or changed, so some activity around it is not counted. " +
        "Each capture keeps the top 200 functions of a database by total time and by self time. " +
        "track_functions is none by default, and then PostgreSQL records nothing: the answer is status precondition. pl counts PL/pgSQL and other procedural languages, " +
        "all adds SQL and C functions (a SQL function inlined into its caller is never counted). " +
        "Status words: empty (nothing ran in the window), unavailable (the collector has stored nothing and logged no clean run), precondition (track_functions is none, or the collector's latest run was refused), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgTopFunctions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history ending at as_of (default 24).")] int hours_back = 24,
        [Description("Maximum functions to list. Default 25, most 100.")] int top = DefaultTop,
        [Description("Order by self (default) or total time.")] string? order = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (top < 1 || top > MaxTop)
            return McpHelpers.Refusal("top", $"Invalid top value '{top}'. Must be 1-{MaxTop}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var orderBy = string.IsNullOrEmpty(order) ? DarlingPgFunctionStatsReader.OrderBySelf : order.ToLowerInvariant();
        if (orderBy != DarlingPgFunctionStatsReader.OrderBySelf && orderBy != DarlingPgFunctionStatsReader.OrderByTotal)
            return McpHelpers.Refusal("order", $"Invalid order value '{order}'. Must be self or total.");

        var validation = DarlingReadWindow.Validate(hours_back, as_of, McpHelpers.MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var page = await DarlingPgFunctionStatsReader.GetTopFunctionsAsync(
                postgres, resolved.ServerId, start, windowEnd, database_name, orderBy == DarlingPgFunctionStatsReader.OrderByTotal, top, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "The totals cover only the captures that exist.",
                emptyAnswer: page.Rows.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));
            var trackFunctions = await DarlingPgFunctionStatsReader.GetTrackFunctionsAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);

            if (page.Rows.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken)
                    ?? await DarlingRuntimePrecondition.DatabaseNotCollectedAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, database_name, start, windowEnd, cancellationToken);
                if (unmet is not null) return unmet;

                var where = string.IsNullOrEmpty(database_name) ? "" : $" in database '{database_name}'";
                string answer;
                if (trackFunctions == "none")
                {
                    answer = McpHelpers.Status(
                        "precondition",
                        $"track_functions is none on {resolved.DisplayName} (the collected server configuration), so PostgreSQL records no function statistics and there is no function activity{where} to show. " +
                        "Set track_functions to pl to count PL/pgSQL and other procedural languages, or all to add SQL and C functions. It takes a configuration reload, not a restart.",
                        notice.AsHints());
                }
                else
                {
                    var setting = trackFunctions is null
                        ? "track_functions has not been collected for this server."
                        : $"track_functions is {trackFunctions} (pl counts procedural languages, all adds SQL and C functions).";
                    var cleanRun = await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, resolved.ServerId, CollectorTable, start, windowEnd, cancellationToken);
                    if (cleanRun is not null) notice = notice.WithCleanRun();
                    answer = cleanRun is { } ranAt
                        ? McpHelpers.Status(
                            "empty",
                            notice.QuietUnlessCut(
                                factual: $"No function activity{where} is stored for the {hours_back}-hour window ending {Format(windowEnd)}",
                                coveredClaim: ".",
                                tail: $" The pg_function_stats collector completed a clean run at {Format(ranAt)}. {setting} A function needs two captures in the window before its activity is counted."),
                            notice.AsHints())
                        : McpHelpers.Status(
                            "unavailable",
                            $"No pg_function_stats capture{where} in the {hours_back}-hour window ending {Format(windowEnd)}, and no clean run of the collector is logged in it. {notice.WatchSentenceOr("")}{(notice.WatchSentence is null ? "" : " ")}{setting} get_collection_log shows its runs.",
                            notice.WithoutAllClear().AsHints());
                }

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.FinishEmpty(answer, notice),
                    cancellationToken, start);
            }

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                order_by = orderBy,
                track_functions = trackFunctions,
                active_functions = page.ActiveFunctions,
                functions_returned = page.Rows.Count,
                truncated = page.Rows.Count < page.ActiveFunctions,
                functions = page.Rows.Select(r => new
                {
                    database = r.DatabaseName,
                    schema = r.SchemaName,
                    function = r.FunctionName,
                    identity_arguments = r.IdentityArguments,
                    function_oid = r.FunctionOid,
                    language = r.LanguageName,
                    calls = r.Calls,
                    total_ms = Math.Round(r.TotalTimeMs, 3),
                    self_ms = Math.Round(r.SelfTimeMs, 3),
                    avg_total_ms = TrendPayloads.RoundRate(r.TotalTimeMs / r.Calls, 3),
                    avg_self_ms = TrendPayloads.RoundRate(r.SelfTimeMs / r.Calls, 3),
                    self_share_pct = page.SelfSharePct(r) is { } share ? Math.Round(share, 1) : (double?)null,
                    counter_reset = r.CounterReset,
                    last_seen = Format(r.LastSeen),
                    stats_reset = Format(r.StatsReset),
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_top_functions", ex);
        }
    }
}
