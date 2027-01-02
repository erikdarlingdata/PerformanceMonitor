/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #14514: gives every read's <c>empty</c> or <c>unavailable</c> answer about one offline server the offline sentence
/// (<see cref="DarlingServerOfflineNote.OfflineAnswerAsync"/>), so no tool has to ask for it. #14517: an <c>empty</c> answer about an online
/// server gets the time of the newest collection its tables hold (<see cref="McpHelpers.WithNewestCollection"/>).
/// <para>A read is about collected data when a statement it ran reads a table in <see cref="CollectorCatalog"/>. A read of settings,
/// registrations or the store's own records reads none, and keeps its answer. An <c>unavailable</c> answer also counts when the read
/// asked the collection log.</para>
/// </summary>
internal static partial class DarlingOfflineAnswerFilter
{
    private const string CollectionLog = "collection_log";

    private static readonly ILookup<string, string> s_collectorsByTable =
        CollectorCatalog.All.ToLookup(c => c.TargetTable, c => c.Name, StringComparer.Ordinal);

    /// <summary>What a rollup's name starts with, to the collector of the data it is built from: a collector's table or name, or a name of its own.</summary>
    private static readonly ILookup<string, string> s_collectorsByRollupPrefix =
        CollectorCatalog.All.SelectMany(c => new[] { (Prefix: c.TargetTable, Collector: c.Name), (Prefix: c.Name, Collector: c.Name) })
            .Concat(new (string Prefix, string Collector)[]
            {
                ("object_executions", "query_store"),
                ("object_references", "query_store"),
                ("plan_regression", "query_store"),
                ("query_heatmap", "query_stats"),
                ("job_outcome", "job_history"),
                ("pg_statement_fingerprint", "pg_statement_stats"),
            })
            .Distinct()
            .ToLookup(p => p.Prefix, p => p.Collector, StringComparer.Ordinal);

    /// <summary>The app's own records, and the collectors their reads ask only whether the range was watched. A later record is in the
    /// answer, so those collectors do not date it.</summary>
    private static readonly HashSet<string> s_ownRecords = new(StringComparer.Ordinal) { "analysis_findings", "config_alert_log" };
    private static readonly string[] s_coverageCollectors = ["wait_stats", "pg_database_stats"];

    [GeneratedRegex(@"\b(?:FROM|JOIN)\s+(?:ONLY\s+)?(?:collect\.)?(?:v_)?(\w+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex RelationRead();

    /// <summary>The filter, with the statement listener it learns a read's tables from registered.</summary>
    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Create()
    {
        ReadStatementCapture.Register();
        return next => async (request, cancellationToken) =>
        {
            /* Kept from here on, so a lookup a filter outside this one ran is not taken for the tool's own read. */
            var scope = ReadScope.Current;
            scope?.KeepStatementTexts();
            var result = await next(request, cancellationToken);
            if (scope is null || NothingFound(result) is not { } answer || DarlingMcpWritePolicy.IsWrite(request.Params?.Name ?? string.Empty))
            {
                return result;
            }

            try
            {
                return await ChangedAsync(request, scope, answer, cancellationToken) is { } changed
                    ? new CallToolResult
                    {
                        Content = new List<ContentBlock> { new TextContentBlock { Text = changed.ToJsonString(McpHelpers.JsonOptions) } },
                        StructuredContent = result.StructuredContent,
                        IsError = result.IsError,
                        Meta = result.Meta,
                    }
                    : result;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                (request.Services?.GetService(typeof(ILoggerFactory)) as ILoggerFactory)?.CreateLogger(typeof(DarlingOfflineAnswerFilter).FullName!)
                    .LogWarning(ex, "Whether the server of {Tool} is offline, or when it was last collected, was not read, so the answer is unchanged.", request.Params?.Name);
                return result;
            }
        };
    }

    private static async Task<JsonObject?> ChangedAsync(
        RequestContext<CallToolRequestParams> request, ReadScope scope, JsonObject answer, CancellationToken cancellationToken)
    {
        if (scope.OnlyServer is not { } server || scope.AnswersFromSettings)
        {
            return null;
        }

        var (collectors, readLog, readOwnRecords) = SourcesOf(scope.KeptStatementTexts(), request.Params?.Name);
        if ((collectors.Count == 0 && !(readLog && StatusOf(answer) == "unavailable"))
            || request.Services?.GetService(typeof(NpgsqlDataSource)) is not NpgsqlDataSource postgres)
        {
            return null;
        }

        var hasLaterRecords = readOwnRecords && collectors.IsSubsetOf(s_coverageCollectors);
        var (start, end) = WindowOf(request, scope);
        if (await DarlingServerOfflineNote.OfflineAnswerAsync(postgres, server.ServerId, server.DisplayName, answer, hasLaterRecords ? null : start, end, cancellationToken) is { } offline)
        {
            return offline;
        }

        return StatusOf(answer) == "empty" && !hasLaterRecords && !DarlingServerOfflineNote.SaysOffline(answer, server.DisplayName)
            && await CollectorWatchReader.CompleteToAsync(postgres, server.ServerId, collectors, start, cancellationToken) is { } newest
                ? McpHelpers.WithNewestCollection(answer, newest, end)
                : null;
    }

    /// <summary>The collectors that hold the data the statements read, from their tables or rollups of them, and whether one read the collection log or the app's own records.</summary>
    private static (HashSet<string> Collectors, bool ReadLog, bool ReadOwnRecords) SourcesOf(IEnumerable<string> statements, string? toolName)
    {
        var collectors = new HashSet<string>(StringComparer.Ordinal);
        var readLog = false;
        var readOwnRecords = false;
        foreach (var relation in statements.SelectMany(sql => RelationRead().Matches(sql)).Select(match => match.Groups[1].Value))
        {
            readLog |= relation == CollectionLog;
            readOwnRecords |= s_ownRecords.Contains(relation);
            collectors.UnionWith(CollectorsOf(relation));
        }

        CollectorWatchRules.KeepDataCollectors(collectors, toolName);
        return (collectors, readLog, readOwnRecords);
    }

    /// <summary>The collectors whose data <paramref name="relation"/> holds: a collector's table by its exact name, a rollup by the longest prefix it starts with.</summary>
    internal static IEnumerable<string> CollectorsOf(string relation)
    {
        if (s_collectorsByTable.Contains(relation)
            || !(relation.Contains("_hourly", StringComparison.Ordinal) || relation.Contains("_daily", StringComparison.Ordinal)))
        {
            return s_collectorsByTable[relation];
        }

        return s_collectorsByRollupPrefix
            .Where(p => relation.StartsWith(p.Key + "_", StringComparison.Ordinal))
            .MaxBy(p => p.Key.Length) ?? Enumerable.Empty<string>();
    }

    /// <summary>
    /// The range the call read. An end its arguments name decides, because a tool can note a window ending now for one part of its answer
    /// (<c>get_pvs_stats</c>'s trend). The noted window is used when they name none. An end still to come is cut to now.
    /// </summary>
    private static (DateTime? Start, DateTime End) WindowOf(RequestContext<CallToolRequestParams> request, ReadScope scope)
    {
        var now = DateTime.UtcNow;
        var arguments = request.Params?.Arguments;
        if (DateTime.TryParseExact(TextOf(arguments, "summary_date"), "yyyy-MM-dd", CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var day))
        {
            return (day, Earlier(day.AddDays(1), now));
        }

        /* collection_time and event_time name one stored instant, and a read that takes one ignores as_of. */
        DateTime? named = (TextOf(arguments, "collection_time") ?? TextOf(arguments, "event_time") ?? TextOf(arguments, "as_of") ?? TextOf(arguments, "window_end") ?? TextOf(arguments, "end_utc")) is { } given
            && McpHelpers.ResolveAsOf(given, out var parsed) is null
                ? parsed
                : null;

        /* get_daily_summary_range reads the whole day as_of falls on, so its noted window ends at the end of that day. */
        if (scope.WindowEndUtc is { } notedEnd && (named is not { } at || notedEnd == at || notedEnd == at.Date.AddDays(1)))
        {
            return (scope.WindowStartUtc, Earlier(notedEnd, now));
        }

        var end = Earlier(named ?? now, now);
        var types = request.Services?.GetService(typeof(McpToolParameterTypes)) as McpToolParameterTypes;
        return (McpToolLatencyFilter.WindowHoursOf(request.Params?.Name, arguments, types) is { } hours and > 0 ? end.AddHours(-hours) : null, end);
    }

    private static DateTime Earlier(DateTime one, DateTime other) => one < other ? one : other;

    private static string? TextOf(IDictionary<string, JsonElement>? arguments, string name) =>
        arguments is not null && arguments.TryGetValue(name, out var value) && value.ValueKind == JsonValueKind.String
        && value.GetString() is { } text && !string.IsNullOrWhiteSpace(text)
            ? text.Trim()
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
