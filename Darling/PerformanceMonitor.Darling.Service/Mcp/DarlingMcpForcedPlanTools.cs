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
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #5632: <c>get_forced_plans</c>, whether each Query Store force works. The collector (<c>query_store_forced_plans</c>) reads
/// <c>sys.query_store_plan</c> itself, so a forced plan that never runs, or that the engine ignores, is still stored. This read joins that
/// capture to the per-plan runs in <c>query_store_stats</c> (<see cref="DarlingForcedPlanStateReader"/>). Store-only and read-only.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpForcedPlanTools
{
    /// <summary>The most forces one answer lists, FAILING first, then the forces still in the newest capture, then REMOVED, then database, plan id and query id order; <c>truncated</c> marks a cut.</summary>
    internal const int MaxListed = 200;

    /// <summary>The most other plans one force lists (the busiest first).</summary>
    internal const int MaxOtherPlans = 5;

    /// <summary>
    /// #7010: the window-floor notice of one of the two raw capture tables. Both reads take the newest capture of each database IN the window, so
    /// hours_back is a data window. A failed probe answers <see cref="McpWindowNotice.Unavailable"/>, costing the notice and never the rows.
    /// </summary>
    private static Task<McpWindowNotice> NoticeAsync(
        NpgsqlDataSource postgres, string serverName, string table, DateTime start, DateTime end, bool emptyAnswer, CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, table, serverName, start, end, cancellationToken),
            start, end, table, emptyAnswer: emptyAnswer, cancellationToken: cancellationToken);

    /// <summary>
    /// #7010: the answer for a window with no capture in it, once the engine-capability and Query Store checks have each said nothing. That is
    /// "could have it, does not now" (<c>unavailable</c>, #6753), not a true negative when the store does not reach back to the window, so it
    /// carries the notice under <c>hints</c>. Built here so the notice probe runs only when those two checks did not answer.
    /// </summary>
    private static async Task<string> NoCaptureAnswerAsync(
        NpgsqlDataSource postgres, string serverName, string table, string captureName, string where, int hoursBack, DateTime start, DateTime end,
        CancellationToken cancellationToken)
    {
        var noCapture = await NoticeAsync(postgres, serverName, table, start, end, emptyAnswer: true, cancellationToken);
        return DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status("unavailable",
            $"No {captureName}{where} in the {hoursBack}-hour window ending {Format(end)}. Either the {table} collector has not run in it, " +
            "or Query Store is off, in error or a readable secondary in every database (such a database writes no capture).", noCapture.AsHints()), noCapture);
    }

    internal static string StateName(ForcedPlanState state) => state switch
    {
        ForcedPlanState.Failing => "FAILING",
        ForcedPlanState.Ignored => "IGNORED",
        ForcedPlanState.Removed => "REMOVED",
        ForcedPlanState.NotExercised => "NOT_EXERCISED",
        ForcedPlanState.UnknownPlanNotCollected => "UNKNOWN_PLAN_NOT_COLLECTED",
        _ => "WORKING",
    };

    private static string? Format(DateTime? t) => McpHelpers.FormatUtcInstant(t);

    internal const string FirstSeenNote =
        "first_seen is the first capture in the window that shows the force. Query Store keeps no force time, so the real force can be up to one collector pass earlier (5 minutes by default). " +
        "Runs are counted from first_seen, and only from the Query Store intervals the collector stored.";

    /// <summary>#13642: what an answer says when a listed plan has a <c>mixed_interval</c>, in the words of the force check's interval caveat.</summary>
    internal const string MixedIntervalNote =
        "Stored Query Store stats are per interval (60 minutes by default), and the interval first_seen falls in can hold executions from before and after it. " +
        "The stored numbers cannot split them, so execution_count counts only intervals whose first execution is not before first_seen, and the executions of the other one are apart, under mixed_interval. " +
        "execution_count is null for a plan that ran only in that one. last_execution_time and state use both, because the interval's last execution is after first_seen.";

    /// <summary><see cref="MixedIntervalNote"/> when a plan <see cref="ForceNode"/> lists for one of the forces ran in a mixed interval, else null.</summary>
    internal static string? MixedNote(IEnumerable<ForcedPlanFact> forces) =>
        forces.Any(f => f.ForcedMixed is not null
            || new[] { f.VariantPlans, f.OtherPlans, f.UnknownPlans }.Any(plans => plans.Take(MaxOtherPlans).Any(o => o.Mixed is not null)))
            ? MixedIntervalNote : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_forced_plans"), Description(
        "Whether each Query Store force works: one entry per plan forced in its database's newest capture in the window, with a state and the evidence. " +
        "States: FAILING (the engine counts a force failure or names a reason), IGNORED (another plan of the query ran after the force was first seen), WORKING (the forced plan ran, or a variant of it did, and no other plan did), " +
        "NOT_EXERCISED (no plan of the query ran after the force was first seen), UNKNOWN_PLAN_NOT_COLLECTED (a later plan's XML not stored), REMOVED (forced in an earlier capture in the window, absent from the database's newest). <<GUIDE>> " +
        "UNKNOWN_PLAN_NOT_COLLECTED: a later plan of the query ran after the force, but its plan XML is not in the store yet (the Query Store collector has not fetched it, or more later plans ran than one read looks up), so it is not known whether it is a variant of the force (WORKING) or another plan (IGNORED); unknown_plans and unknown_reason say which, and the state resolves on its own once the XML is stored. " +
        "Reads the forced-plan collector (every 5 minutes) and the stored Query Store runs; never a monitored server. A database is judged by its own newest capture. " +
        "first_seen is the first capture that shows the force, so the real force can be up to one pass (5 minutes by default) earlier. " +
        "Evidence per force: forced_plan executions and last run since first_seen, the other plans' executions and last run since first_seen, failure count and reason. " +
        "The Query Store interval that began before first_seen and ran after it is apart, under mixed_interval, because its executions can be from before first_seen; execution_count is null for a plan that ran only in it. " +
        "A REMOVED force is no longer in the newest capture, so its runs are not read: runs_read is false and forced_plan, variant_plans, other_plans and unknown_plans (with their totals) are null, which means not measured, not zero runs. " +
        "variant_plans lists plans of the query whose stored plan (read from the plan XML the Query Store collector stored, never from the monitored server) carries UsePlan=\"1\" and no plan guide name: SQL Server recompiled the force under a new plan id, so their runs count as the forced plan running, not as another plan " +
        "(an OPTION (USE PLAN ...) hint in the query's own text also sets UsePlan, which is rare on a forced query). " +
        "plan_guide names a plan guide that covers the forced query (name, enabled, scope), found from the query's object (an OBJECT-scoped guide) or a guide name in the stored XML of a later plan of the query; " +
        "it sits beside the state and never changes it: a FAILING force with a guide may still be running fine. " +
        "Status words: empty (databases were captured and none has a forced plan), unavailable (no capture in the window: the collector has not run in it, or Query Store is a readable secondary in every database), " +
        "precondition (no capture and Query Store is off or in error in every database in scope; the message says what to run), not_collected (a readable secondary, or an engine without Query Store). " +
        "forced_plans lists FAILING forces first, then the forces still in the database's newest capture, then REMOVED, then database, plan id and query id order, at most limit (default and most 200) per call: when has_more is true, call again with offset = next_offset. The runs evidence that decides the other states is read for the listed forces only, so the other states (IGNORED, NOT_EXERCISED, WORKING, UNKNOWN_PLAN_NOT_COLLECTED) are not ranked among themselves, and state_counts_returned counts the states of the listed forces, while total_forces, matched_forces, failing_forces and removed_forces count every matching force from the capture rows. " +
        "query_id and plan_id narrow the read itself, so a force is found even on a server with more forces than one read holds (2000); with either, matched_forces and total_forces count only the forces that match. Without them total_forces is capped at 2000: read_capped is then true (and truncated with it), the read keeps failing forces first when it cuts, and the rest are not listed or counted in total_forces (captures[].forced_plan_count still counts every force of that database's newest capture). " +
        "plan_forcing_type AUTO means SQL Server forced the plan itself (automatic plan correction), so force and unforce churn on it is normal; MANUAL is a person or a tool. " +
        "The page is also held to the 32,768-byte response budget, whole forces only: forces_returned is how many it lists, budget_truncated = true says forces were left off the end for the budget, budget_note says how many of how many fit, and has_more and next_offset then page on from the first force left out.")]
    public static async Task<string> GetForcedPlans(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 24).")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Only the force(s) of this Query Store query_id. Omit for all.")] long? query_id = null,
        [Description("Only the force of this Query Store plan_id (it names one plan per database). Omit for all.")] long? plan_id = null,
        [Description("Forces to list per call, default and most 200. Order: FAILING, then forces in effect (IGNORED, NOT_EXERCISED, WORKING, UNKNOWN_PLAN_NOT_COLLECTED, not ranked by state), then REMOVED, then database, plan id, query id.")] int limit = MaxListed,
        [Description("Forces to skip before listing (a page start). Default 0; use next_offset when has_more is true.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => await GetForcedPlans(postgres, server_name, hours_back, as_of, DatabaseFilter.One(database_name), query_id, plan_id, limit, offset, cancellationToken, McpResponseBudget.DefaultBytes);

    /// <summary>The read over a LIST of databases: the MCP tool passes <c>DatabaseFilter.One</c>, the web route the repeated keys.</summary>
    internal static Task<string> GetForcedPlans(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases, CancellationToken cancellationToken) =>
        GetForcedPlans(postgres, server_name, hours_back, as_of, databases, null, null, MaxListed, 0, cancellationToken, responseByteBudget: null);

    /// <summary>
    /// #6560: the same read with a page and a plan filter. <paramref name="queryId"/> and <paramref name="planId"/> narrow the READ before the
    /// <see cref="DarlingForcedPlanStateReader.MaxForces"/> cap, so a force past it is still found, and <c>total_forces</c> describes
    /// the matching forces and <c>state_counts_returned</c> the listed ones (#12395). <paramref name="limit"/> (1 to <see cref="MaxListed"/>) and <paramref name="offset"/> page the list.
    /// #8568: under a <paramref name="responseByteBudget"/> the page also ends at the last force that fits, and <c>next_offset</c> starts at the first left out.
    /// </summary>
    internal static async Task<string> GetForcedPlans(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases,
        long? queryId, long? planId, int limit, int offset, CancellationToken cancellationToken, int? responseByteBudget = null)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");
        if (offset < 0)
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            /* #12395: the page is cut from the capture rows before the runs evidence is read, so the evidence read pays for the listed forces only. */
            var read = await DarlingForcedPlanStateReader.ReadAsync(
                postgres, resolved.ServerId, databases, queryId, start, windowEnd, null, McpCommandDeadlines.ReadSeconds, planId,
                new ForcedPlanPage(offset, limit), cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var scope = databases.Describe();
            var where = scope is null ? "" : $" for {(databases.Names.Count == 1 ? "database '" + scope + "'" : scope)}";
            if (read.Captures.Count == 0)
            {
                /* #6753: no capture in the window is "could have it, does not now" (unavailable), as get_query_store_hints says for
                   the same state. Query Store OFF or in ERROR in every database in scope is a setup step, so it answers precondition. */
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store_forced_plans", cancellationToken)
                    ?? await DarlingRuntimePrecondition.QueryStoreStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, databases, windowEnd, cancellationToken)
                    ?? await NoCaptureAnswerAsync(postgres, resolved.ServerName, "query_store_forced_plans", "forced-plan capture", where, hours_back, start, windowEnd, cancellationToken);
            }

            /* #7010: a capture exists in the window, so the table holds rows; the notice says where its coverage of the window starts. */
            var notice = await NoticeAsync(postgres, resolved.ServerName, "query_store_forced_plans", start, windowEnd, emptyAnswer: false, cancellationToken);

            if (read.ForceCount == 0)
            {
                return DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new Dictionary<string, object?>
                {
                    ["server"] = resolved.DisplayName,
                    ["status"] = "empty",
                    ["message"] = queryId is not null || planId is not null
                        ? $"No force{where} in the newest captures matches query_id/plan_id. Captured databases are listed."
                        : $"No plan is forced{where} in the newest capture of each database in the window. Captured databases are listed.",
                    ["as_of"] = Format(windowEnd),
                    ["hours_back"] = hours_back,
                    ["hints"] = notice.AsHints(),
                    ["captures"] = read.Captures.Select(CaptureNode),
                }, McpHelpers.JsonOptions), notice);
            }

            var narrowed = queryId is not null || planId is not null;
            /* #12395, #12554: read.Plans is the limit's page already (FAILING, forces still in effect, REMOVED, then database, plan id, query id order), and the counts come from the capture rows. The
               reader applied query_id and plan_id before its cap, so the forces it holds are the matching forces. */
            var matchedCount = read.ForceCount;
            var page = read.Plans.ToList();
            var readCapped = read.ReadCapped;

            /* #8568: the page is the first `kept` forces of the limit's page. Under a response budget that is as many as
               fit it, so has_more, next_offset and page_note are all worked out from the forces the answer really lists. */
            string Reply(int kept)
            {
                var listed = page.Take(kept).ToList();
                var budgetCut = kept < page.Count;
                var hasMore = offset + listed.Count < matchedCount;
                string? pageNote = null;
                if (hasMore)
                    pageNote = $"Listed {listed.Count} of {matchedCount} forces from offset {offset}. Call again with offset {offset + listed.Count} for the next page, or filter by database_name, query_id or plan_id.";
                else if (narrowed && matchedCount == 0)
                    pageNote = "No force in the newest captures matches query_id/plan_id.";
                else if (offset >= matchedCount && matchedCount > 0)
                    pageNote = $"offset {offset} is past the {matchedCount} matching forces.";
                /* #6753: the reader holds at most MaxForces forces (failing ones first, then the rest of each database's newest capture, then removed ones); say so when it cut. */
                if (readCapped)
                    pageNote = (pageNote is null ? "" : pageNote + " ") +
                        $"The read holds at most {DarlingForcedPlanStateReader.MaxForces} forces, failing ones first, and the window has more: the rest are not listed or counted. Pass query_id or plan_id to reach them.";
                return JsonSerializer.Serialize(new Dictionary<string, object?>
                {
                    ["server"] = resolved.DisplayName,
                    ["as_of"] = Format(windowEnd),
                    ["hours_back"] = hours_back,
                    ["effective_start"] = notice.EffectiveStart,
                    ["window_truncated"] = notice.WindowTruncated,
                    ["truncation_note"] = notice.TruncationNote,
                    ["total_forces"] = matchedCount,
                    ["failing_forces"] = read.FailingForces,
                    ["removed_forces"] = read.RemovedForces,
                    ["state_counts_returned"] = listed.GroupBy(p => StateName(p.State)).OrderBy(g => g.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count()),
                    ["matched_forces"] = matchedCount,
                    ["offset"] = offset,
                    ["limit"] = limit,
                    ["forced_plans"] = listed.Select(ForceNode),
                    ["read_capped"] = readCapped,
                    ["forces_returned"] = listed.Count,
                    ["truncated"] = hasMore || readCapped,
                    ["budget_truncated"] = budgetCut,
                    ["budget_note"] = budgetCut
                        ? McpResponseBudget.PageCutNote(page.Count, listed.Count, "FAILING first, then forces still in effect, then REMOVED, then database, plan id and query id order", "forces",
                            $"Call again with offset {offset + listed.Count} for the next page, or filter by database_name, query_id or plan_id.")
                        : null,
                    ["has_more"] = hasMore,
                    ["next_offset"] = hasMore ? offset + listed.Count : null,
                    ["page_note"] = pageNote,
                    ["captures"] = read.Captures.Select(CaptureNode),
                    ["stats_complete"] = read.StatsComplete,
                    ["note"] = FirstSeenNote + (MixedNote(listed) is { } mixed ? " " + mixed : "") + (read.StatsComplete
                        ? ""
                        : " The stored Query Store runs start after the oldest first_seen here (or are absent), so NOT_EXERCISED and WORKING say what the store holds, not what the server ran."),
                }, McpHelpers.JsonOptions);
            }

            return DarlingMcpWindowNotice.Finish(
                responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_forced_plans", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_hints"), Description(
        "Which Query Store hints are in place: one entry per hint in its database's newest capture in the window, with the query, the hint text, where it came from, whether the engine records a failure, and the query's text. <<GUIDE>> " +
        "A Query Store hint (sys.sp_query_store_set_hints, SQL Server 2022 and later, Azure SQL) changes a query's plan as a forced plan does, and nothing else Darling reads shows one set or cleared. " +
        "state: FAILING (the engine names a failure reason or counts a failure, last_query_hint_failure_reason and query_hint_failure_count say which) or NO_FAILURE (the engine records no failure; the view has no applied column, so this is the absence of a failure, not proof the hint took effect). " +
        "Reads the query_store_hints collector (every 5 minutes), never a monitored server. A database is judged by its own newest capture, and a hint absent from it was cleared and is not listed. " +
        "first_seen is the first capture in the window that shows the hint, so the real set time can be up to one pass (5 minutes by default) earlier, and a hint set before the window reads as first seen at the window's first capture. " +
        "query_text is the query's stored text cut to 1000 characters (query_text_truncated says when it was cut); it is null when the Query Store collector has not stored that query. " +
        "Status words: empty (databases were captured and none has a hint), unavailable (no capture in the window: the collector has not run in it, or Query Store is a readable secondary in every database), " +
        "precondition (no capture and Query Store is off or in error in every database in scope; the message says what to run), not_collected (the server is older than SQL Server 2022, which has no hints view, or is not a SQL Server). " +
        "query_store_hints lists FAILING hints first, at most limit (default and most 200) per call: when has_more is true, call again with offset = next_offset. query_id and database_name narrow the read itself, so a hint is found even on a server with more hints than one read holds (2000). " +
        "total_hints and failing_hints count every hint in the newest captures (and captures[].hint_count every hint of that database); hints_returned is how many this page lists, at most limit. The read behind the pages holds at most 2000, failing ones first, and read_capped is true when the rest are not listed (truncated is then true too, with has_more false once the list's end is reached).")]
    public static async Task<string> GetQueryStoreHints(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 24).")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Only the hints of this Query Store query_id. Omit for all.")] long? query_id = null,
        [Description("Maximum hints to list per call, failing first. Default and most 200.")] int limit = MaxListed,
        [Description("Hints to skip before listing (a page start). Default 0; use next_offset when has_more is true.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => await GetQueryStoreHints(postgres, server_name, hours_back, as_of, DatabaseFilter.One(database_name), query_id, limit, offset, cancellationToken);

    /// <summary>The read over a LIST of databases: the MCP tool passes <c>DatabaseFilter.One</c>, the web route the repeated keys.</summary>
    internal static Task<string> GetQueryStoreHints(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases, CancellationToken cancellationToken) =>
        GetQueryStoreHints(postgres, server_name, hours_back, as_of, databases, null, MaxListed, 0, cancellationToken);

    internal static async Task<string> GetQueryStoreHints(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases,
        long? queryId, int limit, int offset, CancellationToken cancellationToken)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");
        if (offset < 0)
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var read = await DarlingQueryStoreHintReader.ReadAsync(
                postgres, resolved.ServerId, databases, queryId, start, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var scope = databases.Describe();
            var where = scope is null ? "" : $" for {(databases.Names.Count == 1 ? "database '" + scope + "'" : scope)}";
            if (read.Captures.Count == 0)
            {
                return await HintsNotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken)
                    ?? await DarlingRuntimePrecondition.QueryStoreStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, databases, windowEnd, cancellationToken)
                    ?? await NoCaptureAnswerAsync(postgres, resolved.ServerName, "query_store_hints", "Query Store hint capture", where, hours_back, start, windowEnd, cancellationToken);
            }

            var notice = await NoticeAsync(postgres, resolved.ServerName, "query_store_hints", start, windowEnd, emptyAnswer: false, cancellationToken);

            if (read.Hints.Count == 0)
            {
                return DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new Dictionary<string, object?>
                {
                    ["server"] = resolved.DisplayName,
                    ["status"] = "empty",
                    ["message"] = queryId is not null
                        ? $"No hint{where} in the newest captures is on query_id {queryId}. Captured databases are listed."
                        : $"No Query Store hint is in place{where} in the newest capture of each database in the window. Captured databases are listed.",
                    ["as_of"] = Format(windowEnd),
                    ["hours_back"] = hours_back,
                    ["hints"] = notice.AsHints(),
                    ["captures"] = read.Captures.Select(HintCaptureNode),
                }, McpHelpers.JsonOptions), notice);
            }

            var listed = read.Hints.Skip(offset).Take(limit).ToList();
            var hasMore = offset + listed.Count < read.Hints.Count;
            var readCapped = read.ReadCapped;
            var withText = await DarlingQueryStoreHintReader.WithQueryTextAsync(
                postgres, resolved.ServerId, listed, start, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken);
            string? pageNote = null;
            if (hasMore)
                pageNote = $"Listed {listed.Count} of {read.Hints.Count} hints from offset {offset}. Call again with offset {offset + listed.Count} for the next page, or filter by database_name or query_id.";
            else if (offset >= read.Hints.Count)
                pageNote = $"offset {offset} is past the {read.Hints.Count} hints.";
            if (readCapped)
                pageNote = (pageNote is null ? "" : pageNote + " ") +
                    $"The read holds at most {DarlingQueryStoreHintReader.MaxHints} hints, failing ones first, and this answer has {read.TotalHints}: the last {read.TotalHints - read.Hints.Count} (healthy ones, since failing hints sort first) are not listed. Filter by database_name or query_id to reach them.";
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["as_of"] = Format(windowEnd),
                ["hours_back"] = hours_back,
                ["effective_start"] = notice.EffectiveStart,
                ["window_truncated"] = notice.WindowTruncated,
                ["truncation_note"] = notice.TruncationNote,
                ["total_hints"] = read.TotalHints,
                ["failing_hints"] = read.FailingHints,
                ["hints_returned"] = listed.Count,
                ["read_capped"] = readCapped,
                ["offset"] = offset,
                ["limit"] = limit,
                ["query_store_hints"] = withText.Select(HintNode),
                ["truncated"] = hasMore || readCapped,
                ["has_more"] = hasMore,
                ["next_offset"] = hasMore ? offset + listed.Count : null,
                ["page_note"] = pageNote,
                ["captures"] = read.Captures.Select(HintCaptureNode),
                ["note"] = "first_seen is the first capture in the window that shows the hint. Query Store keeps no set time, so the real one can be up to one collector pass earlier (5 minutes by default).",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_hints", ex);
        }
    }

    /// <summary>
    /// $1 server_id. The registry facts the hints collector's gate asks about: edition, SQL major, engine kind, and the PostgreSQL major
    /// (EngineAwareVersionLabelTests: a SQL major of 0 on a PostgreSQL target or 12 on an Azure SQL Database must never be read without the engine).
    /// </summary>
    internal const string HintsTargetFactsSql = "SELECT sql_engine_edition, sql_major_version, engine_kind, postgres_major_version FROM servers WHERE server_id = $1";

    /// <summary>
    /// The <c>not_collected</c> envelope when the hints collector does not run on this server, or <c>null</c> when it does (or the registry
    /// cannot be read). The engine and readable-secondary reasons come from <see cref="DarlingEngineCapability.NotCollectedStatusAsync"/>; the
    /// version floor is asked of <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>, the gate that stops it running.
    /// </summary>
    internal static async Task<string?> HintsNotCollectedStatusAsync(NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        var engine = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "query_store_hints", cancellationToken);
        if (engine is not null)
            return engine;

        try
        {
            await using var command = postgres.CreateCommand(HintsTargetFactsSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
                return null;
            var edition = reader.IsDBNull(0) ? 0 : reader.GetInt32(0);
            var major = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            var kind = reader.IsDBNull(2) ? null : reader.GetString(2);
            var postgresMajor = reader.IsDBNull(3) ? 0 : reader.GetInt32(3);
            var target = new CollectorTargetInfo
            {
                Engine = MonitoredEngineKind.EngineOf(kind) ?? CollectorTargetEngine.SqlServer,
                IsAzureSqlDb = edition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
                IsAzureManagedInstance = edition == CollectorEngineCapability.AzureManagedInstanceEngineEdition,
                SqlMajorVersion = major,
                PostgresMajorVersion = postgresMajor,
            };
            /* The SQL Server version floor says nothing about another engine: its reason is the engine one asked above, never "version too old". */
            if (target.Engine != CollectorTargetEngine.SqlServer || CollectorCatalog.AppliesTo(QueryStoreHintsCollector.Instance, target))
                return null;

            return McpHelpers.Status("not_collected",
                $"{serverName} runs SQL Server major version {major}, and Query Store hints need SQL Server 2022 (major version {QueryStoreHintsCollector.FirstMajorVersion}) or later. " +
                "The view sys.query_store_query_hints does not exist before that, so the query_store_hints collector does not run on this server, and no hint can be set or read there. " +
                "This is a permanent version gap until the server is upgraded, not a collection outage: checking collection health or enabling a collector cannot change it.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    private static object HintCaptureNode(QueryStoreHintCapture c) => new
    {
        database_name = c.DatabaseName,
        newest_capture = Format(c.NewestCapture),
        hint_count = c.HintCount,
    };

    internal static object HintNode(QueryStoreHintFact h) => new
    {
        database_name = h.DatabaseName,
        query_id = h.QueryId,
        query_hint_id = h.HintId,
        state = h.Failing ? "FAILING" : "NO_FAILURE",
        query_hint_text = h.HintText,
        source = h.Source,
        last_query_hint_failure_reason = h.FailureReason,
        query_hint_failure_count = h.FailureCount,
        first_seen = Format(h.FirstSeen),
        last_seen = Format(h.LastSeen),
        query_text = h.QueryText,
        query_text_truncated = h.QueryTextTruncated,
    };

    private static object CaptureNode(ForcedPlanCapture c) => new
    {
        database_name = c.DatabaseName,
        newest_capture = Format(c.NewestCapture),
        forced_plan_count = c.ForcedPlanCount,
    };

    /// <summary>
    /// One plan's runs since the force was first seen (#13642). <c>mixed_interval</c> is there only for a plan that ran in it, and a plan that ran
    /// only there has a null <c>execution_count</c>, never 0.
    /// </summary>
    private static Dictionary<string, object?> RunNode(
        long? planId, long executions, DateTime? lastExecution, DarlingForcedPlanStateReader.Ran? after, DarlingForcedPlanStateReader.Ran? mixed)
    {
        var node = new Dictionary<string, object?>();
        if (planId is { } id) node["plan_id"] = id;
        node["execution_count"] = after is null && mixed is not null ? null : executions;
        node["last_execution_time"] = Format(lastExecution);
        if (mixed is { } held)
            node["mixed_interval"] = new { execution_count = held.Executions, last_execution_time = Format(held.LastExecution) };
        return node;
    }

    /// <summary>
    /// One force and its evidence. A REMOVED force has no run evidence (#6598): the reader reads runs only for the forces in a database's newest
    /// capture, so its run fields are null and <c>runs_read</c> is false, never the zeros and empty lists of a force that was measured and did not run.
    /// </summary>
    internal static object ForceNode(ForcedPlanFact p)
    {
        var read = p.State != ForcedPlanState.Removed;
        object? Runs(IReadOnlyList<ForcedPlanOtherPlan> plans) =>
            read ? plans.Take(MaxOtherPlans).Select(o => RunNode(o.PlanId, o.Executions, o.LastExecution, o.Run, o.Mixed)) : null;
        return new
        {
            database_name = p.DatabaseName,
            query_id = p.QueryId,
            plan_id = p.PlanId,
            state = StateName(p.State),
            first_seen = Format(p.FirstSeen),
            last_seen = Format(p.LastSeen),
            forced_at = Format(p.ForcedAt),
            plan_forcing_type = p.PlanForcingType,
            force_failure_count = p.FailureCount,
            last_force_failure_reason = p.FailureReason,
            runs_read = read,
            forced_plan = read ? RunNode(null, p.ForcedExecutions, p.ForcedLastExecution, p.ForcedRun, p.ForcedMixed) : null,
            variant_plans = Runs(p.VariantPlans),
            variant_plans_total = read ? p.VariantPlans.Count : (int?)null,
            other_plans = Runs(p.OtherPlans),
            other_plans_total = read ? p.OtherPlans.Count : (int?)null,
            unknown_plans = Runs(p.UnknownPlans),
            unknown_plans_total = read ? p.UnknownPlans.Count : (int?)null,
            unknown_reason = p.UnknownReason,
            plan_guide = p.PlanGuide is { } guide ? new { name = guide.Name, enabled = guide.Enabled, scope = guide.Scope } : null,
        };
    }
}
