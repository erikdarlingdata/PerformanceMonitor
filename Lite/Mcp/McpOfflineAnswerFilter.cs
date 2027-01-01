/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #14514: gives every read's <c>empty</c> or <c>unavailable</c> answer about one offline server the offline sentence
/// (<see cref="McpQueryTools.OfflineAnswerAsync"/>), so no tool has to ask for it. Darling's twin is <c>DarlingOfflineAnswerFilter</c>.
/// <para>A read is about collected data when a statement it ran reads a collector's table. A read of settings, registrations or the
/// store's own records reads none, and keeps its answer. An <c>unavailable</c> answer also counts when the read asked the collection log.</para>
/// </summary>
internal static partial class McpOfflineAnswerFilter
{
    private const string CollectionLog = "collection_log";

    /* The named tables are built from index_object_stats and agent_permission_snapshots. */
    private static readonly HashSet<string> s_collectedTables =
        DuckDbSchemaGenerator.StoredCollectors.Select(c => c.TargetTable)
            .Concat(["object_usage_deltas", "object_usage_runs", "object_usage_snapshots", "agent_permission_changes"])
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

    [GeneratedRegex(@"\b(?:FROM|JOIN)\s+""?(?:main\.)?(?:v_)?(\w+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex RelationRead();

    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Instance =>
        next => async (request, cancellationToken) =>
        {
            using var scope = StoreReadScope.Begin();
            var result = await next(request, cancellationToken);
            if (NothingFound(result) is not { } answer || McpWritePolicy.IsWrite(request.Params?.Name ?? string.Empty))
            {
                return result;
            }

            try
            {
                return await OfflineAsync(request, scope, answer) is { } offline
                    ? new CallToolResult
                    {
                        Content = new List<ContentBlock> { new TextContentBlock { Text = offline.ToJsonString(McpHelpers.JsonOptions) } },
                        StructuredContent = result.StructuredContent,
                        IsError = result.IsError,
                        Meta = result.Meta,
                    }
                    : result;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                AppLogger.Warn("MCP", $"Whether the server of {request.Params?.Name} is offline was not read, so its answer is unchanged: {ex.Message}");
                return result;
            }
        };

    private static async Task<JsonObject?> OfflineAsync(RequestContext<CallToolRequestParams> request, StoreReadScope scope, JsonObject answer)
    {
        var unavailable = StatusOf(answer) == "unavailable";
        if (scope.OnlyServerId is not { } serverId
            || scope.AnswersFromOwnRecords
            || !scope.RanStatement(sql => ReadsCollectedData(sql, unavailable))
            || request.Services?.GetService(typeof(LocalDataService)) is not LocalDataService dataService)
        {
            return null;
        }

        var (start, end) = WindowOf(request);
        return await McpQueryTools.OfflineAnswerAsync(dataService, serverId, answer, start, end);
    }

    /// <summary>Whether a statement reads a collected table or its archive view, or, with <paramref name="orCollectionLog"/>, the collection log.</summary>
    private static bool ReadsCollectedData(string sql, bool orCollectionLog) =>
        RelationRead().Matches(sql).Select(match => match.Groups[1].Value)
            .Any(relation => relation.Equals(CollectionLog, StringComparison.OrdinalIgnoreCase) ? orCollectionLog : s_collectedTables.Contains(relation));

    /// <summary>The range the call names, ending now when its arguments name no end. An end still to come is cut to now.</summary>
    private static (DateTime? Start, DateTime End) WindowOf(RequestContext<CallToolRequestParams> request)
    {
        var now = DateTime.UtcNow;
        var arguments = request.Params?.Arguments;
        if (TextOf(arguments, "summary_date") is { } date && McpHelpers.ParseSummaryDate(date, out var parsed) is null && parsed is { } day)
        {
            day = DateTime.SpecifyKind(day, DateTimeKind.Utc);
            return (day, Earlier(day.AddDays(1), now));
        }

        if (HotspotPayloads.TryParseUtcTimestamp(TextOf(arguments, "end_utc"), out var endUtc))
        {
            return (HotspotPayloads.TryParseUtcTimestamp(TextOf(arguments, "start_utc"), out var startUtc) ? startUtc : null, Earlier(endUtc, now));
        }

        var asOf = TextOf(arguments, "as_of");
        if (McpHelpers.ResolveAsOf(asOf, out var end) is not null)
        {
            end = now;
        }
        else if (TypesOf(request)?.TryGetDefault(request.Params?.Name ?? string.Empty, "days_back", out _) == true)
        {
            /* A read of whole days covers the whole day as_of falls on. */
            end = McpHelpers.DayAnchorClock(asOf, end);
        }

        end = Earlier(end, now);
        return (HoursOf(request, arguments) is { } hours and > 0 ? end.AddHours(-hours) : null, end);
    }

    private static DateTime Earlier(DateTime one, DateTime other) => one < other ? one : other;

    private static McpToolParameterTypes? TypesOf(RequestContext<CallToolRequestParams> request) =>
        request.Services?.GetService(typeof(McpToolParameterTypes)) as McpToolParameterTypes;

    private static double? HoursOf(RequestContext<CallToolRequestParams> request, IDictionary<string, JsonElement>? arguments)
    {
        if (McpCallTimingRecorder.WindowOf(arguments) is { } sent)
        {
            return sent;
        }

        return TypesOf(request) is { } types
            && request.Params?.Name is { } tool
            && (types.TryGetDefault(tool, "hours_back", out var value) || types.TryGetDefault(tool, "hours", out value))
            && value is int hours
                ? hours
                : null;
    }

    private static string? TextOf(IDictionary<string, JsonElement>? arguments, string name) =>
        arguments is not null && arguments.TryGetValue(name, out var value) && value.ValueKind == JsonValueKind.String
        && value.GetString() is { } text && !string.IsNullOrWhiteSpace(text)
            ? text
            : null;

    /// <summary>The answer as JSON when its status is <c>empty</c> or <c>unavailable</c>, else null. Any other answer is left unparsed.</summary>
    private static JsonObject? NothingFound(CallToolResult result)
    {
        if (result.IsError == true || result.Content is not { Count: 1 } content || content[0] is not TextContentBlock { Text: { } text }
            || (!text.Contains("\"empty\"", StringComparison.Ordinal) && !text.Contains("\"unavailable\"", StringComparison.Ordinal)))
        {
            return null;
        }

        try
        {
            return JsonNode.Parse(text) is JsonObject answer && StatusOf(answer) is "empty" or "unavailable" ? answer : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? StatusOf(JsonObject answer) =>
        answer["status"] is JsonValue status && status.TryGetValue<string>(out var word) ? word : null;
}
