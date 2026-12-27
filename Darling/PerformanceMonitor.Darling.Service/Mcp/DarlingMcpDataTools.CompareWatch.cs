/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    /// <summary>What a half of the web's Compare says about how much of its window was collected (<see cref="WithCompareWatchAsync"/>).</summary>
    internal const string CompareWatchKey = "compare_watch";

    /// <summary>
    /// #13633: <paramref name="answer"/>, one half of the web's Compare, with <see cref="CompareWatchKey"/>: the shared rule (<see cref="ComparisonWatch"/>)
    /// over the window the answer names. A window that the store holds only from a later start on is judged from there, because the answer names that
    /// start itself. An answer without rows or without a named window is unchanged.
    /// </summary>
    internal static async Task<string> WithCompareWatchAsync(
        Task<string> answer, NpgsqlDataSource postgres, string? serverName, string collector, int hoursBack, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var text = await answer;
        if (JsonNode.Parse(text) is not JsonObject reply || (reply["queries"] ?? reply["procedures"]) is not JsonArray || ReplyTime(reply, WindowEndKey) is not { } end)
        {
            return text;
        }

        var start = end.AddHours(-((int?)reply["compared_hours"] ?? hoursBack));
        var heldInPart = (bool?)reply["window_truncated"] == true;
        if ((ReplyTime(reply, "counted_from") ?? (heldInPart ? ReplyTime(reply, "effective_start") : null)) is { } held && held > start && held < end)
        {
            start = held;
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (error != null)
        {
            return text;
        }

        var rolledUp = (string?)reply["tier_used"] == "hourly" || (string?)reply["history_source"] == "interval_table";
        var judging = CollectorWatchReader.JudgeAsync(
            postgres, resolved.ServerId, null, collector, start, end, overRows: true, heldElsewhere: rolledUp,
            spokenName: ComparisonWatch.SpokenCollector(collector), cancellationToken: cancellationToken);
        var stopped = collector == "query_store" ? await StoppedDatabasesAsync(postgres, resolved.ServerId, start, end, databases, cancellationToken) : new JsonArray();
        var verdict = await judging;
        /* The log can name the first run some seconds after the rows it stored. */
        var from = heldInPart && verdict.FromUtc is { } first && first > start && first - start < TimeSpan.FromMinutes(5) ? first : start;
        var watch = ComparisonWatch.Of(verdict, collector, (from, end));
        var said = stopped is null ? string.Join(" ", new[] { verdict.Sentence, "Whether each Query Store was writing could not be read." }.OfType<string>()) : verdict.Sentence;
        reply[CompareWatchKey] = new JsonObject
        {
            ["whole"] = verdict.IsAllClear && stopped is not null,
            ["sentence"] = said,
            ["executions"] = watch.Executions switch
            {
                ComparedExecutions.Whole => "whole",
                ComparedExecutions.PerHour => "per_hour",
                ComparedExecutions.Counts => "counts",
                ComparedExecutions.Blank => "blank",
                _ => "not_judged",
            },
            ["hours"] = watch.Hours,
            ["stopped_databases"] = stopped ?? new JsonArray(),
        };
        return reply.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>The stops that <see cref="QueryStoreStopReader"/> found as the reply names them, or null when they could not be read.</summary>
    private static async Task<JsonArray?> StoppedDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, DatabaseFilter databases, CancellationToken cancellationToken) =>
        await QueryStoreStopReader.ReadAsync(postgres, serverId, start, end, databases.Names, commandTimeoutSeconds: McpCommandDeadlines.ReadSeconds, cancellationToken: cancellationToken) is { } stops
            ? new JsonArray(stops.Select(stop => (JsonNode)new JsonObject
            {
                ["database_name"] = stop.DatabaseName,
                ["state"] = stop.State,
                ["from"] = stop.From is { } from ? WindowEndText(from) : null,
                ["until"] = stop.Until is { } until ? WindowEndText(until) : null,
                ["times"] = stop.Times,
                ["counts_compare"] = stop.CountsCompare,
            }).ToArray())
            : null;
}
