/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The automatic plan correction MCP tool (#2028), Lite's twin of Darling's <c>DarlingMcpPlanCorrectionTools</c>, over the
/// <see cref="LocalDataService"/> plan-correction reads: the windowed recommendation and action rows and the newest per-database
/// FORCE_LAST_GOOD_PLAN enablement snapshot.
/// </summary>
[McpServerToolType]
public sealed class McpPlanCorrectionTools
{
    /// <summary>
    /// #4198: the default page's <c>query_text</c> preview length, in lockstep with Darling's
    /// <c>DarlingMcpPlanCorrectionTools.QueryTextPreviewLength</c>, whose remarks say why the row LIMIT is cut too.
    /// </summary>
    private const int QueryTextPreviewLength = 150;

    /// <summary>#10845: the answer's sentence when a query_id matched no recommendation row in the window, the words of Darling's twin.</summary>
    internal static string NoQueryIdRowsMessage(long queryId, string? database) =>
        FormattableString.Invariant($"No plan correction rows matched query_id {queryId}{(database == null ? "" : McpBlockingTools.ForChosenDatabase(database))} in the window.");

    [McpServerTool(Name = "get_plan_corrections"), Description(
        "Automatic plan correction (APC): FORCE_LAST_GOOD_PLAN recommendations/actions in the window ending at as_of, newest capture first, plus each database's tuning state. Rows recur per capture, not per distinct recommendation. THE PAGE IS BOUNDED BY limit, NOT hours_back: truncated means more rows existed; oldest/newest_returned_collection_time bound the page. budget_truncated: the 32 KB budget cut the page. automatic_tuning ignores the window: the latest snapshot; each row's as_of says when. All timestamps are UTC. No rows and no automatic_tuning: empty (not_collected checked first). <<GUIDE>> Gets SQL Server automatic plan correction (APC) activity: the engine's FORCE_LAST_GOOD_PLAN recommendations and actions over the window, NEWEST CAPTURE FIRST, plus each database's current automatic-tuning enablement state. Use when a query's plan changed suddenly - APC forcing or unforcing a plan is a first-class explanation - or to check whether automatic tuning is on and actually working (desired vs actual state). Rows come from sys.dm_db_tuning_recommendations captured on a schedule, and the collector RE-CAPTURES every open recommendation on every cycle, so the same recommendation appears once per capture and a few open recommendations fill a page fast. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: recommendations_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_collection_time / newest_returned_collection_time bound the page - under newest-first ordering the oldest stamp IS how far back this read reached, and on a server with open recommendations a week-long request at the default limit reaches back hours, not days. Raise limit or narrow hours_back when truncated is true. query_id narrows the rows to one Query Store query before limit and the budget cut, and the payload echoes it. A query_id is per database, so pass database_name with it: without it the rows of every database that uses that id come back, each naming its database_name. automatic_tuning is a latest-snapshot read that ignores the window entirely; its as_of stamps say when. A recommendation's state moves through Active/Verifying/Success/Reverted as the engine acts. query_text is a preview by default, capped at 150 characters with query_text_truncated marking whichever rows were actually cut - pass full_text=true for the whole regressed statement on every row instead, the same opt-in get_query_store_top uses. Every timestamp here is UTC, including valid_since / last_refresh / execute_action_initiated_time / revert_action_initiated_time - sys.dm_db_tuning_recommendations reports those four in UTC and they are stored and returned unconverted - so they order correctly against collection_time and against get_query_store_regressions.")]
    public static async Task<string> GetPlanCorrections(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum recommendation rows to return, newest capture first. Default 25. This is what bounds the page - read truncated to know whether the window held more.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each row's full query_text instead of a 150-character preview. Default false.")] bool full_text = false,
        [Description("Only the recommendations of this Query Store query_id. Omit for all. A query_id is per database: pass database_name with it, or every database using it answers. automatic_tuning stays per database.")] long? query_id = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        McpCollectorRunTimes? runTimes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            var queryIdError = McpHelpers.ValidateQueryId(query_id);
            if (queryIdError != null) return queryIdError;

            /* #5244: database_name appended LAST (H1); blank or whitespace is every database. BOTH layers narrow to it, as Darling's
               twin does: the recommendation rows before the page cut (so limit counts the chosen database's rows) and the
               automatic-tuning snapshot, whose MAX(collection_time) anchor stays whole in the reader. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var databaseNames = database == null ? null : new[] { database };
            var tuning = await dataService.GetLatestAutomaticTuningAsync(resolved.ServerId, databaseNames, asOfUtc: windowEnd);
            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The reader's LIMIT 200 over per-cycle re-captures gave every window the same ~16-hour
               reach, and `total_recommendations` published that page as the window's count. */
            /* #10845: query_id narrows the recommendation rows in the reader, before the cap and the budget cut; the snapshot above
               stays per database. */
            var rows = await dataService.GetPlanCorrectionsAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, limit: limit + 1, databaseNames: databaseNames, queryId: query_id);
            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            if (tuning.Count == 0 && rows.Count == 0)
            {
                /* #13036: "has not stored a cycle" is true only of a server with no row at all. */
                var neverStored = database == null
                    && !(McpEngineCapability.VersionHasAutomaticTuning(serverManager, resolved.ServerId) && await dataService.HasPlanCorrectionRowsAsync(resolved.ServerId));

                return McpHelpers.WithDatabase(
                           await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "plan_correction")
                           /* #10204: the collector's newest run recorded a named precondition: say what to fix instead of an empty or unavailable answer. */
                           ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "plan_correction", range: (windowEnd.AddHours(-hours_back), windowEnd)),
                           database)
                    ?? await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.StatusForDatabase("empty",
                        /* #5244: a filtered empty is a verdict about the chosen database only, the same words as Darling's twin. */
                        /* #10845: under a query_id the empty answer names the filter, whatever the tuning snapshot holds, as on Darling's twin. */
                        query_id is long emptyQueryId
                            ? database != null
                                ? NoQueryIdRowsMessage(emptyQueryId, database)
                                /* #13036: with every database chosen the server-wide sentence follows only where no cycle was ever stored. */
                                : NoQueryIdRowsMessage(emptyQueryId, database)
                                  + (neverStored ? " " + McpEngineCapability.PlanCorrectionNoRowsMessage(serverManager, resolved.ServerId) : "")
                        : database != null
                            ? $"No plan correction data found{McpBlockingTools.ForChosenDatabase(database)}."
                            : neverStored
                                ? McpEngineCapability.PlanCorrectionNoRowsMessage(serverManager, resolved.ServerId)
                                : $"No plan correction data was collected for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}.",
                        database, /* #5244 review L2: the echo rides on an empty answer too */
                        (await McpQueryTools.WindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.PlanCorrection, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                            windowEnd.AddHours(-hours_back), windowEnd, "plan_correction", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back), watchedBy: ["plan_correction"], keepOpening: neverStored);
            }

            /* #4966: where this server's plan_correction data starts for the window. The rows are re-captures stamped with the
               run's own collection_time, which is the column the probe reads, so the plain notice fits (no event-time form). A
               page of recommendations that is empty beside an automatic-tuning snapshot is still an empty list: it is probed
               whatever the window's length, so it cannot be read as "nothing was recommended" over a window nothing covered. The
               page cut (limit, newest first) is `truncated`; this is the separate window floor. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notice = await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.PlanCorrection, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "plan_correction", emptyAnswer: false, listOnly: rows.Count == 0);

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
                /* Emitted as stored: sys.dm_db_tuning_recommendations reports these four in UTC, which is
                   the frame every other field on this payload is in, so there is no offset to apply. The
                   frame is measured against the collector-written UTC collection_time rather than inferred
                   from the collector shipping the DMV verbatim; DarlingPlanCorrectionReader's remarks carry
                   the measurement, and the twelve stamps that DO need a per-server offset are listed
                   beside it. */
                valid_since = McpHelpers.FormatUtcInstant(r.ValidSince),
                last_refresh = McpHelpers.FormatUtcInstant(r.LastRefresh),
                execute_action_initiated_by = r.ExecuteActionInitiatedBy,
                execute_action_initiated_time = McpHelpers.FormatUtcInstant(r.ExecuteActionInitiatedTime),
                revert_action_initiated_by = r.RevertActionInitiatedBy,
                revert_action_initiated_time = McpHelpers.FormatUtcInstant(r.RevertActionInitiatedTime),
                query_text = full_text ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, QueryTextPreviewLength),
                query_text_truncated = !full_text && r.QueryText != null && r.QueryText.Length > QueryTextPreviewLength,
            }).ToList();

            /* #10488: the automatic-tuning snapshot is the latest capture whatever its age, so the note says when it is old, as Darling's
               twin does: a readable secondary's reason first, then the staleness against the plan_correction collector's schedule on this
               server (the shipped one when the schedules cannot say). The age is measured at the window's end (as_of when given), so a
               read of a past instant is not graded against the present. */
            string? automaticTuningNote = null;
            if (tuning.Count > 0)
            {
                automaticTuningNote = QueryStoreSnapshotStaleness.Join(
                    await McpRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(dataService, resolved.ServerId, resolved.DisplayName),
                    QueryStoreSnapshotStaleness.Note(
                        DateTime.SpecifyKind(tuning.Max(t => t.CollectionTime), DateTimeKind.Utc), windowEnd, "plan_correction",
                        runTimes?.IsCollectorEnabled(resolved.ServerId, "plan_correction") ?? true,
                        runTimes?.CollectorIntervalMinutes(resolved.ServerId, "plan_correction")
                            ?? CollectorScheduleDefaults.All["plan_correction"].FrequencyMinutes,
                        "the as_of on each automatic_tuning row"));
            }

            /* The newest capture rows that fit the response budget: rows are left off the end whole, never cut, and every field that describes
               the page (the count and the span) is that of the rows it kept. `truncated` is true for either cut, the row limit or the
               budget; budget_truncated is the budget alone, as on Darling's twin. */
            string Reply(int kept)
            {
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* #4966: always present (false and null when the store covered the window). No effective_hours_back: this payload
                       carries a page `truncated`, and the census holds that key apart for the window floor. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    /* #5244: which database the page is limited to: the name for one, null for all (the twin of Darling's database_name echo). */
                    database_name = database,
                    /* #10845: the Query Store query id the recommendation rows are limited to, null for every query, as on Darling's twin. */
                    query_id,
                    /* #10845: null unless a query_id matched no recommendation row, so an empty list under the filter says so, as on Darling's twin. */
                    query_id_note = query_id is long noteQueryId && rows.Count == 0 ? NoQueryIdRowsMessage(noteQueryId, database) : null,
                    automatic_tuning = tuning.Select(t => new
                    {
                        database_name = t.DatabaseName,
                        force_last_good_plan_desired_state = t.DesiredState,
                        force_last_good_plan_actual_state = t.ActualState,
                        force_last_good_plan_reason = t.Reason,
                        as_of = McpHelpers.FormatUtcInstant(t.CollectionTime),
                    }),
                    /* #10488: null while the snapshot is fresh, the key always present, as on Darling's twin. */
                    automatic_tuning_note = automaticTuningNote,
                    /* #3541 A3: the page described as a page, on Darling's names. Newest-capture-first makes it a
                       contiguous slice of the window's tail, so the oldest stamp IS the reach; null when the window
                       held no recommendation rows and only the tuning snapshot answered. */
                    recommendations_returned = kept,
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "newest capture first", "recommendation rows",
                            query_id is null
                                ? "Pass as_of at oldest_returned_collection_time to read on from there, or narrow the page with database_name or query_id."
                                : FormattableString.Invariant($"Pass as_of at oldest_returned_collection_time to read on from there, or narrow the page with database_name (the page holds query_id {query_id} only)."))
                        : null,
                    /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                    oldest_returned_collection_time = kept == 0 ? null : McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.CollectionTime)),
                    newest_returned_collection_time = kept == 0 ? null : McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.CollectionTime)),
                    order = "collection_time_desc",
                    recommendations = recommendations.Take(kept),
                }, McpHelpers.JsonOptions);
            }

            return McpResponseBudget.FitPrefix(page.Count, Reply).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_plan_corrections", ex);
        }
    }
}
