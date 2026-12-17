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
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The automatic plan correction MCP surface (#2028) — until this, <c>plan_correction</c> was the one
/// collected table with NO agent-readable path at all: no reader tool, and absent from the custom-view
/// MeasureCatalog. An agent asking "did automatic plan correction flip or unforce a plan on this server last
/// night?" — a first-class explanation for sudden plan-shape changes — had no way to answer even though both
/// desktop apps render the data. One tool returns both layers the collector captures: the windowed
/// recommendation/action rows, and the newest per-database FORCE_LAST_GOOD_PLAN enablement snapshot.
/// Registered in both hosts by the same twin convention as the blocking tools.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPlanCorrectionTools
{
    /// <summary>
    /// #4198: the default page's <c>query_text</c> preview length. Cutting the old 2,000-character truncation
    /// alone is not enough here: this row carries 20+ named fields (four lifecycle timestamps, several
    /// free-text reason columns), and <see cref="PlanCorrectionBudgetLiveTests"/> measured that shape alone
    /// at roughly 900 bytes/row before query_text — so the row LIMIT below is cut too, the way #4198 cut
    /// get_query_store_regressions' default from 20 rows to about 5 for the same reason (a wide row, not
    /// just a wide field). 150 matches the order of magnitude <c>get_store_query_stats</c> uses for the same
    /// preview-then-opt-in shape.
    /// </summary>
    private const int QueryTextPreviewLength = 150;

    /// <summary>
    /// #5644 W21, the web read only: each collapsed recommendation row gains <c>first_seen</c> (its oldest capture in the
    /// window), <c>last_seen</c> (its newest, the same instant as <c>collection_time</c>) and <c>capture_count</c>. Added to
    /// the serialized row rather than to the anonymous shape above, so the MCP tool's payload keys do not move.
    /// </summary>
    internal static JsonArray WithSeenKeys(IEnumerable<object> projected, List<DarlingPlanCorrectionReader.PlanCorrectionRow> page)
    {
        var array = new JsonArray();
        var index = 0;
        foreach (var row in projected)
        {
            var node = JsonSerializer.SerializeToNode(row, McpHelpers.JsonOptions)!.AsObject();
            var source = page[index++];
            node["first_seen"] = McpHelpers.FormatUtcInstant(source.FirstSeen ?? source.CollectionTime);
            node["last_seen"] = McpHelpers.FormatUtcInstant(source.CollectionTime);
            node["capture_count"] = source.CaptureCount ?? 1;
            array.Add(node);
        }

        return array;
    }

    /// <summary>#10845: the answer's sentence when a query_id matched no recommendation row in the window.</summary>
    internal static string NoQueryIdRowsMessage(long queryId, DatabaseFilter databaseFilter) =>
        FormattableString.Invariant($"No plan correction rows matched query_id {queryId}{(databaseFilter.IsAll ? "" : DarlingMcpBlockingTools.ForChosenDatabases(databaseFilter))} in the window.");

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_plan_corrections"), Description(
        "Automatic plan correction (APC): FORCE_LAST_GOOD_PLAN recommendations/actions in the window ending at as_of, newest capture first, plus each database's tuning state. Rows recur per capture, not per distinct recommendation. THE PAGE IS BOUNDED BY limit, NOT hours_back: truncated means more rows existed; oldest/newest_returned_collection_time bound the page. budget_truncated: the 32 KB budget cut the page. automatic_tuning ignores the window: the latest snapshot; each row's as_of says when. All timestamps are UTC. No rows and no automatic_tuning: empty (not_collected checked first). <<GUIDE>> Gets SQL Server automatic plan correction (APC) activity: the engine's FORCE_LAST_GOOD_PLAN recommendations and actions over the window, NEWEST CAPTURE FIRST, plus each database's current automatic-tuning enablement state. Use when a query's plan changed suddenly - APC forcing or unforcing a plan is a first-class explanation - or to check whether automatic tuning is on and actually working (desired vs actual state). Rows come from sys.dm_db_tuning_recommendations captured on a schedule, and the collector RE-CAPTURES every open recommendation on every cycle, so the same recommendation appears once per capture and a few open recommendations fill a page fast. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: recommendations_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_collection_time / newest_returned_collection_time bound the page - under newest-first ordering the oldest stamp IS how far back this read reached, and on a server with open recommendations a week-long request at the default limit reaches back hours, not days. Raise limit or narrow hours_back when truncated is true. query_id narrows the rows to one Query Store query before limit and the budget cut, and the payload echoes it. A query_id is per database, so pass database_name with it: without it the rows of every database that uses that id come back, each naming its database_name. automatic_tuning is a latest-snapshot read that ignores the window entirely; its as_of stamps say when. A recommendation's state moves through Active/Verifying/Success/Reverted as the engine acts. query_text is a preview by default, capped at 150 characters with query_text_truncated marking whichever rows were actually cut - pass full_text=true for the whole regressed statement on every row instead, the same opt-in get_query_store_top uses. Every timestamp here is UTC, including valid_since / last_refresh / execute_action_initiated_time / revert_action_initiated_time - sys.dm_db_tuning_recommendations reports those four in UTC and they are stored and returned unconverted - so they order correctly against collection_time and against get_query_store_regressions.")]
    public static Task<string> GetPlanCorrections(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum recommendation rows to return, newest capture first. Default 25. This is what bounds the page - read truncated to know whether the window held more.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each row's full query_text instead of a 150-character preview. Default false.")] bool full_text = false,
        [Description("Only the recommendations of this Query Store query_id. Omit for all. A query_id is per database: pass database_name with it, or every database using it answers. automatic_tuning stays per database.")] long? query_id = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetPlanCorrections(postgres, server_name, hours_back, limit, as_of, full_text, DatabaseFilter.One(database_name), logger, cancellationToken,
            responseByteBudget: McpResponseBudget.DefaultBytes, queryId: query_id);

    /// <summary>
    /// #5244: the get_plan_corrections read over a LIST of databases. The MCP tool passes <c>DatabaseFilter.One(database_name)</c>
    /// and the web dispatch passes the repeated keys. BOTH layers narrow to the chosen databases: the recommendation
    /// rows (before the cap) and the automatic-tuning snapshot (its rows only; the newest-capture anchor stays the
    /// server's). The one-name consumer on the empty path (its message) is list-aware: with a filter it says "for the database X"
    /// (one name) or "for the chosen databases" (two or more) and gives no verdict about the server's collection.
    /// <paramref name="responseByteBudget"/> is the byte target the page is cut to, rows left off the end whole (the MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/>); null keeps every row, as the web viewer's mirror does. <paramref name="queryId"/>
    /// (#10845) narrows the recommendation rows to that Query Store query id before the cap and the budget cut; the automatic-tuning
    /// snapshot stays per database.
    /// </summary>
    internal static async Task<string> GetPlanCorrections(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int limit,
        string? as_of,
        bool full_text,
        DatabaseFilter databaseFilter,
        ILogger? logger,
        CancellationToken cancellationToken,
        bool collapse = false,
        int? responseByteBudget = McpResponseBudget.DefaultBytes,
        long? queryId = null)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateQueryId(queryId);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var tuning = await DarlingPlanCorrectionReader.GetLatestAutomaticTuningAsync(postgres, resolved.ServerId, databaseFilter, now, cancellationToken);
            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The reader's LIMIT 200 over per-cycle re-captures gave every window the same ~16-hour
               reach, and `total_recommendations` published that page as the window's count. */
            var rows = collapse
                ? await DarlingPlanCorrectionReader.GetCollapsedPlanCorrectionsAsync(
                    postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, databaseFilter, queryId, cancellationToken)
                : await DarlingPlanCorrectionReader.GetPlanCorrectionsAsync(
                    postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, databaseFilter, queryId, cancellationToken);
            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: where the store's coverage of the window starts, in the three keys every window-floor tool writes. Rows are windowed
               on collection_time, the probe's own column. An answer with recommendation rows over a window of 90 minutes or less needs no
               probe; an answer without them is always probed, and that includes one the automatic-tuning snapshot alone answers: that is a
               data answer (the snapshot is the newest capture whatever the window), so it names where the window's coverage starts. */
            var windowStart = now.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "plan_correction", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "plan_correction", emptyAnswer: false, listOnly: rows.Count == 0,
                logger: logger, cancellationToken: cancellationToken);

            if (tuning.Count == 0 && rows.Count == 0)
            {
                return McpHelpers.WithDatabase(
                           await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "plan_correction", cancellationToken)
                           /* #10204: the collector's newest run recorded a named precondition: say what to fix instead of an empty or unavailable answer. */
                           ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "plan_correction", cancellationToken),
                           databaseFilter.Describe())
                    ?? await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.StatusForDatabase("empty",
                        /* #10845: under a query_id the empty answer names the filter, whatever the tuning snapshot holds. */
                        queryId is long emptyQueryId
                            ? !databaseFilter.IsAll
                                ? NoQueryIdRowsMessage(emptyQueryId, databaseFilter)
                                /* With every database chosen the server-wide sentence follows, as it does without a query_id. */
                                : NoQueryIdRowsMessage(emptyQueryId, databaseFilter) + " " + PerformanceMonitor.Collectors.PlanCorrectionCollector.NoRowsMessage(await DarlingMcpPvsTools.ReadTargetAsync(postgres, resolved.ServerId, cancellationToken))
                        : !databaseFilter.IsAll
                            ? $"No plan correction data found{DarlingMcpBlockingTools.ForChosenDatabases(databaseFilter)}."
                            /* #7813: the version decides the sentence, read from the registry the way the PVS tool reads it. */
                            : PerformanceMonitor.Collectors.PlanCorrectionCollector.NoRowsMessage(await DarlingMcpPvsTools.ReadTargetAsync(postgres, resolved.ServerId, cancellationToken)),
                        databaseFilter.Describe(), /* #5244 review L2: the echo rides on an empty answer too */
                        notice.AsHints()), cancellationToken, windowStart);
            }

            /* The plan_correction collector's effective schedule on the server, for the automatic-tuning snapshot's staleness note. */
            var tuningSchedule = tuning.Count > 0
                ? await DarlingGatedCollectorRows.CollectorScheduleAsync(postgres, resolved.ServerId, "plan_correction", cancellationToken)
                : default;

            var recommendations = page.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                database_name = r.DatabaseName,
                query_id = r.QueryId,
                regressed_plan_id = r.RegressedPlanId,
                last_good_plan_id = r.LastGoodPlanId,
                recommendation_state = r.RecommendationState,
                recommendation_state_reason = r.RecommendationStateReason,
                recommendation_reason = r.RecommendationReason,
                score = r.Score,
                estimated_gain_seconds = McpHelpers.RoundTo(r.EstimatedGainSeconds, 2), // #8815: two places, as the neighbouring reads write seconds
                last_good_plan_forcing_type = r.LastGoodPlanForcingType,
                last_good_plan_is_forced = r.LastGoodPlanIsForced,
                last_good_plan_force_failure_reason = r.LastGoodPlanForceFailureReason,
                regressed_plan_execution_count = r.RegressedPlanExecutionCount,
                regressed_plan_cpu_time_average_ms = McpHelpers.RoundTo(r.RegressedPlanCpuTimeAverageMs, 2),
                last_good_plan_execution_count = r.LastGoodPlanExecutionCount,
                last_good_plan_cpu_time_average_ms = McpHelpers.RoundTo(r.LastGoodPlanCpuTimeAverageMs, 2),
                valid_since = McpHelpers.FormatUtcInstant(r.ValidSinceUtc),
                last_refresh = McpHelpers.FormatUtcInstant(r.LastRefreshUtc),
                execute_action_initiated_by = r.ExecuteActionInitiatedBy,
                execute_action_initiated_time = McpHelpers.FormatUtcInstant(r.ExecuteActionInitiatedTimeUtc),
                revert_action_initiated_by = r.RevertActionInitiatedBy,
                revert_action_initiated_time = McpHelpers.FormatUtcInstant(r.RevertActionInitiatedTimeUtc),
                query_text = full_text ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, QueryTextPreviewLength),
                query_text_truncated = !full_text && r.QueryText != null && r.QueryText.Length > QueryTextPreviewLength,
            });

            /* The latest snapshot whatever its age: on a readable secondary the collector no longer writes one, so the rows are
               the last primary-role capture, and the note says so and how old they are. The age is measured at the window's
               end (as_of when given), so a read of a past instant is not graded against the present. */
            var automaticTuningNote = QueryStoreSnapshotStaleness.Join(
                tuning.Count > 0 ? await DarlingRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken) : null,
                tuning.Count > 0
                    ? QueryStoreSnapshotStaleness.Note(
                        DateTime.SpecifyKind(tuning.Max(t => t.CollectionTime), DateTimeKind.Utc), now, "plan_correction",
                        tuningSchedule.Enabled, tuningSchedule.IntervalMinutes, "the as_of on each automatic_tuning row")
                    : null);

            var recommendationRows = (collapse ? WithSeenKeys(recommendations, page).Cast<object?>() : recommendations.Cast<object?>()).ToList();

            /* The newest capture rows that fit the response budget: rows are left off the end whole, never cut, and every field that
               describes the page (the count and the span) is that of the rows it kept. `truncated` is true for either cut, the row limit or
               the budget; budget_truncated is the budget alone. */
            string Reply(int kept)
            {
                var payload = new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* #4966: the window floor. No effective_hours_back: this payload carries a page `truncated`, and the census holds that key
                       apart from the window floor, so the reach is the instant. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    /* #5244: which databases the page is limited to: the name for one, "the chosen databases" for two or more, null for all. */
                    database_name = databaseFilter.Describe(),
                    /* #10845: the Query Store query id the recommendation rows are limited to, null for every query. */
                    query_id = queryId,
                    /* #10845: null unless a query_id matched no recommendation row, so an empty list under the filter says so. */
                    query_id_note = queryId is long noteQueryId && rows.Count == 0 ? NoQueryIdRowsMessage(noteQueryId, databaseFilter) : null,
                    automatic_tuning = tuning.Select(t => new
                    {
                        database_name = t.DatabaseName,
                        force_last_good_plan_desired_state = t.DesiredState,
                        force_last_good_plan_actual_state = t.ActualState,
                        force_last_good_plan_reason = t.Reason,
                        as_of = McpHelpers.FormatUtcInstant(t.CollectionTime),
                    }),
                    automatic_tuning_note = automaticTuningNote,
                    /* #3541 A3: the page described as a page. Newest-capture-first makes it a contiguous slice of
                       the window's tail, so the oldest stamp IS the reach; null when the window held no
                       recommendation rows and only the tuning snapshot answered. */
                    recommendations_returned = kept,
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "newest capture first", "recommendation rows",
                            queryId is null
                                ? "Pass as_of at oldest_returned_collection_time to read on from there, or narrow the page with database_name or query_id."
                                : FormattableString.Invariant($"Pass as_of at oldest_returned_collection_time to read on from there, or narrow the page with database_name (the page holds query_id {queryId} only)."))
                        : null,
                    /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                    oldest_returned_collection_time = kept == 0 ? null : McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.CollectionTime)),
                    newest_returned_collection_time = kept == 0 ? null : McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.CollectionTime)),
                    order = "collection_time_desc",
                    recommendations = recommendationRows.Take(kept),
                };
                var json = JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
                return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_plan_corrections", ex);
        }
    }
}
