/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The core data-read MCP tools over Darling's Postgres store. Each body mirrors Lite's <c>Mcp*Tools</c> field for field (names,
/// parameters, response fields, the #1224 miss vocabulary via <see cref="McpHelpers.Status"/>), so a response-shape change lands in both.
/// </summary>
[McpServerToolType]
public sealed partial class DarlingMcpDataTools
{
    /// <summary>#5824: get_collection_log's status vocabulary on Darling: the shared set plus ANALYZED, the scheduled analysis
    /// pass's row (<see cref="AnalysisPassRow"/>), which only Darling writes.</summary>
    internal static readonly IReadOnlyList<string> CollectionLogStatuses =
        AnalysisPassRow.WithAnalysisPassStatuses(EnumeratedCollectorDriver.CollectionLogStatuses);

    /// <summary>
    /// #7010: the window-floor notice of a raw collector table for a tool that answers over [<paramref name="start"/>, <paramref name="end"/>].
    /// A failed probe answers <see cref="McpWindowNotice.Unavailable"/> (see <see cref="DarlingMcpWindowNotice.ReadAsync"/>).
    /// </summary>
    private static Task<McpWindowNotice> TableNoticeAsync(
        NpgsqlDataSource postgres, string table, string serverName, DateTime start, DateTime end, bool emptyAnswer,
        CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, table, serverName, start, end, cancellationToken),
            start, end, table, emptyAnswer: emptyAnswer, cancellationToken: cancellationToken,
            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, table, serverName, start, end, null, cancellationToken));

    /// <summary>
    /// #7010: a serialized data answer with the three window-floor keys right behind <c>hours_back</c> (first when it has none), for the
    /// payloads <see cref="TrendPayloads"/> builds, which Lite shares and which carry no notice. A failed probe adds nothing.
    /// </summary>
    private static string WithWindowNotice(string json, McpWindowNotice notice)
    {
        if (notice.IsUnavailable || JsonNode.Parse(json) is not JsonObject node)
        {
            return json;
        }

        var at = node.IndexOf("hours_back") + 1;
        node.Insert(at, "effective_start", notice.EffectiveStart);
        node.Insert(at + 1, "window_truncated", notice.WindowTruncated);
        node.Insert(at + 2, "truncation_note", notice.TruncationNote);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>#10959: <paramref name="statusJson"/> with <c>clock_ahead_note</c> when the read measured a clock running ahead of the store's, so an empty answer carries the note a populated one does.</summary>
    private static string WithClockAheadNote(string statusJson, TimeSpan? clockAhead, string serverName)
    {
        if (clockAhead is not { } ahead || JsonNode.Parse(statusJson) is not JsonObject node)
        {
            return statusJson;
        }

        node["clock_ahead_note"] = QueryStoreTopStartHours.ClockAheadNote(serverName, ahead);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }


    /// <summary>
    /// A filtered miss over a range nobody watched to its end (#12948), or null when the miss stands as it is. <paramref name="rolledUp"/>: a rollup
    /// answered, so raw rows that are gone take nothing from the miss and the collector's runs decide. <paramref name="heldFrom"/>: where that tier starts.
    /// </summary>
    private static async Task<string?> UnwatchedMissAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string table, DateTime start, DateTime end,
        Func<Task<string?>> whyNothingRan, bool rolledUp, string factual, string filterNote, CancellationToken cancellationToken, object? filterApplied = null, DateTime? heldFrom = null)
    {
        var notice = rolledUp
            ? DarlingMcpWindowNotice.Build(start, start, table, emptyAnswer: true).Judged(
                await DarlingMcpWindowNotice.JudgeHeldAsync(postgres, serverId, table == "query_store_stats" ? "query_store" : table, start, end, heldElsewhere: true, cancellationToken, heldFrom), end)
            : await TableNoticeAsync(postgres, table, serverName, start, end, emptyAnswer: true, cancellationToken);
        var nothingRan = notice.WindowState is "not_watched" or "every_run_failed";
        if (notice.WatchSentence is not { } unwatched)
        {
            return null;
        }

        /* #12948: an engine gap or a named skip says why nothing ran, so it answers before the range does. */
        if (nothingRan && await whyNothingRan() is { } cause)
        {
            return cause;
        }

        return McpHelpers.Status(
            "empty",
            $"{factual}. {unwatched} {filterNote}",
            filterApplied is null
                ? notice.AsHints()
                : new
                {
                    filter_applied = filterApplied,
                    effective_start = notice.EffectiveStart,
                    effective_end = notice.EffectiveEnd,
                    effective_hours_back = (double?)null,
                    window_truncated = notice.WindowTruncated,
                    window_state = notice.WindowState,
                    truncation_note = notice.TruncationNote
                });
    }

    /// <summary>
    /// An <c>empty</c> or <c>unavailable</c> answer with the window floor under <c>hints</c> (#7010). Other statuses, hints already
    /// saying <c>window_truncated</c>, and a failed probe are left alone.
    /// <para>An <c>empty</c> answer counting successful runs (<paramref name="ran"/>, <paramref name="requestedStart"/>,
    /// <paramref name="table"/>) must not say the store holds no collection, since a run that stored nothing leaves no row (#7442).
    /// Coverage starts at the earliest run: within <see cref="DurationTrendRouting.TruncationSlack"/> of the start is covered,
    /// later is truncated. <paramref name="watched"/>, judged to <paramref name="windowEnd"/>, then says whether the runs reached the
    /// range's end (#12948). The procedure tools pass none: their probe counts logged runs (#5449).</para>
    /// </summary>
    private static string WithWindowHints(string statusJson, McpWindowNotice notice, CollectorRunFacts? ran = null, DateTime requestedStart = default, string table = "",
        WatchVerdict? watched = null, DateTime windowEnd = default)
    {
        if (notice.IsUnavailable
            || JsonNode.Parse(statusJson) is not JsonObject node
            || node["status"]?.GetValue<string>() is not ("empty" or "unavailable")
            || node["hints"] is JsonObject { } existing && existing.ContainsKey("window_truncated"))
        {
            return statusJson;
        }

        if (node["status"]?.GetValue<string>() == "empty" && ran is { SuccessfulRunsInWindow: > 0, FirstSuccessInWindowUtc: { } firstRun }
            && node["hints"] is JsonObject { } runs && runs.ContainsKey("successful_runs_in_window"))
        {
            notice = DarlingMcpWindowNotice.Build(firstRun, requestedStart, table, emptyAnswer: false);
            if (watched is not null)
            {
                notice = notice.Judged(watched, windowEnd);
            }
        }
        else if (watched is not null && (node["status"]?.GetValue<string>() == "empty" || !watched.IsAllClear))
        {
            /* #13750: an unavailable answer says why its range is empty too. An all-clear would contradict it, so it keeps the row floor. */
            /* #12948: an answer without a run count is judged too. An all-clear holds the range from its start. */
            notice = (watched.IsAllClear ? DarlingMcpWindowNotice.Build(requestedStart, requestedStart, table, emptyAnswer: true) : notice).Judged(watched, windowEnd);
        }

        var hints = node["hints"] as JsonObject ?? new JsonObject();
        hints["effective_start"] = notice.EffectiveStart;
        hints["window_truncated"] = notice.WindowTruncated;
        hints["truncation_note"] = notice.TruncationNote;
        if (notice.WindowState is not null)
        {
            hints["effective_end"] = notice.EffectiveEnd;
            hints["window_state"] = notice.WindowState;
        }

        node["hints"] = hints;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #13308: the answer of an empty top read over a window the hourly rollup served without one bucket, when the collector stored rows
    /// in it, so nobody can say that nothing ran. Null when no run succeeded or the runs stored no row.
    /// </summary>
    private static string? RollupHoldsNoneAnswer(
        CollectorRunFacts ran, DateTime? ceiling, DateTime start, DateTime end, string collector, string ranked)
    {
        if (ran.SuccessfulRunsInWindow is not > 0 || ran.RowsCollectedInWindow == 0)
        {
            return null;
        }

        var firstHour = HourlyWindowEdges.ServedSpan(start, null, end, ceiling).Start;
        var why = ceiling < end
            ? $"The hourly rollup is built only to {RollupInstant(ceiling.Value)}, and it holds nothing of this range so far."
            : firstHour > start
                ? $"The rollup was read from this range's first whole hour, {RollupInstant(firstHour)}, and holds nothing in it."
                : "The hourly rollup holds no measured row of this range.";
        var stored = ran.RowsCollectedInWindow is { } rows
            ? $"the {collector} collector stored {CountText.Plural(rows, "row")} in it"
            : $"the {collector} collector ran in it, and its log does not say how many rows it stored";
        return McpHelpers.Status(
            "unavailable",
            $"No {ranked} can be ranked for this window, but this is not a report that nothing ran: {stored}. {why}",
            (default(McpWindowNotice) with { WindowTruncated = true, WindowState = "not_held", TruncationNote = why }).AsHints());
    }

    /// <summary>An instant as the watched-range sentences print it, which the web page turns into the viewer's clock.</summary>
    private static string RollupInstant(DateTime utc) => utc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>
    /// #12963: the answer of an empty top read that landed on the raw tier when that tier's rows of the window were stored and purged,
    /// else null. Asked before the filters' own sentences, which would speak for rows nobody read, and returned without the offline
    /// sentence. <paramref name="setup"/> is the read's engine and precondition answer, which still comes first.
    /// <paramref name="otherFinding"/> gives the sentence when a second tier may still hold the window, or null.
    /// </summary>
    private static async Task<string?> PurgedRawAnswerAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, string collector, string table,
        DateTime start, DateTime end, CollectorRunFacts facts, string rowsName, string unknown, Func<Task<string?>> setup, CancellationToken cancellationToken,
        Func<Task<string?>>? otherFinding = null)
    {
        if (await DarlingMcpWindowNotice.NotHeldAsync(
            postgres, resolved.ServerId, collector, start, end,
            () => DarlingMcpWindowNotice.ReadForCollectorTableAsync(postgres, table, resolved.ServerName, start, end, emptyAnswer: true, null, cancellationToken),
            rowsName, unknown, cancellationToken, facts) is not { } found)
        {
            return null;
        }

        if (await setup() is { } unmet)
        {
            return unmet;
        }

        /* The web page shows the note in place of the message, so the note carries the same sentence. */
        return otherFinding is not null && await otherFinding() is { } other
            ? McpHelpers.Status("unavailable", other, (found.Notice with { TruncationNote = other }).AsHints())
            : McpHelpers.Status("unavailable", found.Finding, found.Notice.AsHints());
    }

    private static readonly DataWindowFloor.Source[] BlockingStatsBlockingSources =
        [DataWindowFloor.Source.ForCollectorTable("blocked_process_reports"), DataWindowFloor.Source.ForCollectorTable("dmv_blocking_snapshots")];
}
