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

public sealed partial class DarlingMcpDataTools
{
    /// <summary>
    /// #6181: the <c>unavailable</c> answer for a Query Store top read that found nothing when no Query Store sample was ever stored, Query Store
    /// is on in the latest health snapshot and the collector's last run succeeded. Null otherwise, so the caller keeps its own text.
    /// </summary>
    private static async Task<string?> FirstIntervalStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        try
        {
            if (await DarlingTrendReader.HasAnyQueryStoreHistoryAsync(postgres, serverId, cancellationToken))
            {
                return null;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        var message = await DarlingRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(postgres, serverId, serverName, databases, cancellationToken);
        return message is null ? null : McpHelpers.Status("unavailable", message);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_top"), Description("Cost-ranked top Query Store queries (heaviest first), not time-ordered. Requires Query Store enabled on target databases. window_truncated marks a window floor, not a page cut (no limit changes it), because stored history can be shorter than asked; effective_start / effective_hours_back give the reach actually served. truncated says top or the 32 KB budget cut rows, budget_truncated the budget alone. <<GUIDE>> effective_start is where complete history begins. A window takes every interval that starts in it, whole, so the last interval counts its runs after as_of too. Long windows may read whole days from a daily summary; approximate: true says so. Such a window takes rows by collection time, so it and get_query_store_query_history can differ by the intervals at the window's two edges. approximation_note says what the summary can miss; summary_days names the days it covered. Gets expensive queries from Query Store (persistent, survives restarts). Best for: historical analysis, queries no longer in plan cache. Requires Query Store enabled on target databases. Supports database and module filtering. Reads the raw tier, or the per-interval table for a long window or one raw no longer holds (the corrected rollups carry no query_id or plan_id); history_source says which served. Rows are per Query Store execution outcome (execution_type: Regular, Aborted, Exception): a plan with aborted executions returns one row per outcome, each with its own counts and averages. The execution_type filter keeps one outcome, and module_name keeps one module: the exact, case-sensitive schema-qualified name the collector records (get_top_procedures_by_cpu's full_name; Adhoc for ad-hoc statements, Unknown for an object it could not resolve), applied after interval deduplication and before ranking. When a filter matches nothing but the same read without the filters has rows, the answer is empty (a measured zero), not a Query Store precondition; a module_name miss also carries the window read (effective_start, effective_hours_back, window_truncated) as hints. query_text is a 400-character preview by default (query_text_truncated marks a cut row); full_text=true returns each row's whole statement. The page is also capped at the shared ~32 KB response budget, heaviest rows kept. truncated says rows were left out, by the top cap or by the budget; budget_truncated and budget_note are the budget cut alone, and budget_note says how many fit (window_truncated stays the window floor)." + McpHelpers.WindowTruncatedDescription)]
    public static Task<string> GetQueryStoreTop(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of top queries. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Filter by Query Store execution outcome: Regular, Aborted, or Exception.")] string? execution_type = null,
        [Description("Exact schema-qualified module name, as get_top_procedures_by_cpu returns it in full_name (e.g. dbo.usp_ProcessOrder). Case-sensitive; applied before ranking. Ad-hoc statements are Adhoc.")] string? module_name = null,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        [Description(QueryTagReadJoin.TagParameterDescription)] string? tag = null,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreTop(postgres, server_name, hours_back, top, database_name, as_of, execution_type, module_name, full_text, QueryTextPreviewLength, cancellationToken, tag, McpResponseBudget.DefaultBytes);

    /// <summary>The sentence beside <c>approximate: true</c> on get_query_store_top (#5094): whole days of the window came from the
    /// daily summary, which is built after each day ends.</summary>
    internal const string QueryStoreApproximationNote =
        "Whole days in this window came from a daily summary built after each day ends. A row changed after its day was "
        + "summarized is missed, or for about a day can be counted twice, and rows from a server whose clock runs more than an hour "
        + "ahead are left out. Rows count by when they were collected, so the intervals at the window's two edges can differ from "
        + "a query's own Query Store history. Treat totals and the ranking as close, not exact.";

    /// <summary>
    /// get_query_store_top under an explicit <paramref name="previewLength"/> (#4198): the MCP tool passes <see cref="QueryTextPreviewLength"/>,
    /// the web <c>/api/read</c> mirror passes 2000.
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    internal static Task<string> GetQueryStoreTop(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, string? database_name, string? as_of,
        string? execution_type, string? module_name, bool full_text, int previewLength, CancellationToken cancellationToken = default, string? tag = null,
        int? responseByteBudget = McpResponseBudget.DefaultBytes, bool roundAverages = true) =>
    #pragma warning restore CA1068
        GetQueryStoreTop(
            postgres, server_name, hours_back, top, DatabaseFilter.One(database_name), as_of, execution_type, module_name, full_text, previewLength, cancellationToken, tag, responseByteBudget, roundAverages);

    /// <summary>
    /// #5245: <see cref="GetQueryStoreTop(NpgsqlDataSource,string,int,int,string,string,string,string,bool,int,CancellationToken)"/> over a SET
    /// of databases. The empty answer is list-aware: <c>scopeText</c> says "for the chosen databases" for two or more names, and the Query
    /// Store precondition stays silent while any database in scope is READ_WRITE.
    /// <para>#13200: <paramref name="byQuery"/> (the web Compare grid) answers one row per database and query hash, with null in the fields
    /// that name one plan, outcome or replica.</para>
    /// <para>#13236: <paramref name="keys"/> (the same grid) answers the rows of those keys only, and an empty list when none of them ran.
    /// <paramref name="withWindowEnd"/> puts the window's end on the reply, so a second read can name the same window.</para>
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    internal static async Task<string> GetQueryStoreTop(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, DatabaseFilter databases, string? as_of,
        string? execution_type, string? module_name, bool full_text, int previewLength, CancellationToken cancellationToken = default, string? tag = null,
        int? responseByteBudget = McpResponseBudget.DefaultBytes, bool roundAverages = true, bool byQuery = false, TopKeyFilter? keys = null, bool withWindowEnd = false, bool listWhenEmpty = false)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(top, "top");
        if (validation != null) return validation;
        /* A closed set, refused by name rather than applied (#3541 A13): an unknown outcome can never match, and
           the empty answer under it would read as "no such executions". Downstream filters on the canonical
           spelling, which is how the collector stores it. */
        validation = McpHelpers.ValidateChoice(execution_type, McpHelpers.QueryStoreExecutionTypes, "execution_type");
        if (validation != null) return validation;
        execution_type = string.IsNullOrWhiteSpace(execution_type)
            ? null
            : McpHelpers.QueryStoreExecutionTypes.First(t => string.Equals(t, execution_type.Trim(), StringComparison.OrdinalIgnoreCase));
        module_name = string.IsNullOrWhiteSpace(module_name) ? null : module_name;

        try
        {
            /* #5984: the query tag filter. A name no tag carries is an empty answer that says so; it never reads the store. */
            var tagFilter = await QueryTagReadJoin.ResolveAsync(postgres, tag, cancellationToken);
            if (tagFilter.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadJoin.UnknownTagMessage(tagFilter.Requested!));
            }

            var now = windowEnd;
            var requestedStart = now.AddHours(-hours_back);
            /* Read for top + 1 queries: the extra row is the observed signal that the window held more queries than top, and the first top
               are the same rows in the same order. */
            var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(postgres, resolved.ServerId, requestedStart, now, top + 1, databases, execution_type, module_name, cancellationToken, tagFilter, byQuery, keys);
            var moreThanTop = read.Rows.Count > top;
            var rows = moreThanTop ? read.Rows.Take(top).ToList() : read.Rows;
            var tablePlan = read.Table;

            /* #2364: what the window ACTUALLY holds. The rows above are the top N by COST, so their timestamps
               say nothing about how far back the read reached -- the most expensive query in a month may have
               run this morning. raw query_store_stats is dropped at 4 days on a store with the rollups armed,
               and this tool has no rollup to fall back to (the corrected CAGGs carry no query_id or plan_id,
               and plan identity is the whole point of this tool). So the honest move is to report the window
               that was served rather than echo the one that was asked for. */
            /* When the interval table served, its own plan says how far back the answer reaches, and the raw
               floor probe is not asked: raw's floor describes a tier that did not answer. */
            DateTime effectiveStart;
            bool truncated;
            DateTime? coverageFloor;
            if (tablePlan is { } plan)
            {
                effectiveStart = plan.ReadStart;
                /* #12963: a read start at or after the window's end reached none of the window, so no start is named. */
                coverageFloor = plan.ReadStart < now ? plan.ReadStart : null;
                /* The table's proven-complete history starts at its read bound. */
                truncated = RawWindowFloor.IsTruncated(effectiveStart, requestedStart);
            }
            else
            {
                var floor = await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, resolved.ServerId, requestedStart, now, cancellationToken);
                coverageFloor = floor;
                /* The floor can sit before the requested start when the rows reach back past the window; the
                   shared helper never reports a served start earlier than the one asked for. */
                effectiveStart = RawWindowFloor.EffectiveStart(floor, requestedStart);
                /* #4231: the shared helper's own boundary, not a bare 90-minute literal restated here. */
                /* #13236: an answer to keys from a tier that holds nothing of the window measured none of it. */
                truncated = RawWindowFloor.IsTruncated(floor, requestedStart) || ((keys is not null || listWhenEmpty) && floor is null);
            }

            /* #6074: every empty answer below is also read against the database's newest query_store_health row: when Query
               Store is not READ_WRITE there, the answer says so and names get_query_store_health, because an empty page from a
               read-only Query Store looks like a tool error or a quiet database. The ladder is unchanged; its answer gets one
               more sentence when it is an empty or unavailable status. */
            CollectorRunFacts? ranFacts = null;
            WatchVerdict? watched = null;
            /* #12948: the tier that answered decides what is held. The daily summary is read only beside the interval table, inside its plan. */
            Task<WatchVerdict> JudgeServedAsync() => DarlingMcpWindowNotice.JudgeQueryStoreAsync(
                postgres, resolved.ServerId, requestedStart, now, heldElsewhere: tablePlan is not null, cancellationToken, tablePlan?.ReadStart);
            async Task<string> EmptyAnswerAsync()
            {
                /* #5984: a tag that matched nothing is an answer, not a missing collection. */
                if (tagFilter.Active)
                {
                    return await UnwatchedMissAsync(
                        postgres, resolved.ServerId, resolved.ServerName, "query_store_stats", requestedStart, now,
                        async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", (requestedStart, windowEnd), cancellationToken),
                        rolledUp: tablePlan is not null,
                        $"No Query Store query on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'",
                        $"The tag filter was applied in SQL before the top-{top} ranking.", cancellationToken, heldFrom: tablePlan?.ReadStart)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No Query Store query on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'. The tag filter was applied in SQL before the top-{top} ranking.");
                }

                /* A filter that matched nothing is an answer, not a missing collection. Most queries never abort,
                   so an Aborted or Exception filter is empty far more often than not, and falling through to the
                   chain below ended at "Query Store may not be enabled" -- false, whenever the same read without
                   the filter has rows. One existence probe of the unfiltered window tells the two apart
                   (QueryStoreWindowHasRowsAsync: the top read's tier, bounds and exclusions, no ranking); it runs
                   only on this path.
                   module_name (#4057) is the same case and takes the same test: a module that did not run in the
                   window is a measured zero whenever the read without the filters has rows. */
                /* #5245: one name keeps today's "in database 'X'" text; two or more have no one name to say, so the
                   helpers get the phrase for the whole set. */
                var scopeName = databases.Names.Count == 1 ? databases.Names[0] : null;
                var scopeText = databases.Names.Count > 1 ? " for " + DatabaseFilter.ManyDatabasesDescription : null;
                if ((execution_type != null || module_name != null)
                    && await DarlingDataReader.QueryStoreWindowHasRowsAsync(postgres, resolved.ServerId, requestedStart, now, databases, cancellationToken))
                {
                    /* #12948: rows in part of the range do not make the filter's zero true for the part nobody watched. */
                    var overRuns = await JudgeServedAsync();
                    return module_name is null
                        /* #5094: whole days from the daily summary make a zero here "close, not exact" (a late write the
                           summary missed), so the empty answer carries the same flag as a populated one. */
                        ? McpHelpers.QueryStoreExecutionTypeEmpty(execution_type!, hours_back, scopeName,
                            read.DailyDaysUsed > 0 ? new { approximate = true, approximation_note = QueryStoreApproximationNote } : null, scopeText, overRuns, now)
                        /* The module miss hands back the window it read: "did not run" is a claim about that window,
                           and the raw tier may not reach the whole of the one asked for. */
                        : McpHelpers.QueryStoreModuleEmpty(module_name, execution_type, hours_back, scopeName, truncated, read.DailyDaysUsed > 0
                            ? new
                            {
                                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                                effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                                window_truncated = truncated,
                                approximate = true,
                                approximation_note = QueryStoreApproximationNote
                            }
                            : (object)new
                            {
                                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                                effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                                window_truncated = truncated
                            }, scopeText, overRuns, now);
                }

                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    /* #2546: the sentence below GUESSES ("may not be enabled"), and it has to, because the
                       read had no way to find out. The store has known all along -- query_store_health
                       records actual_state per database every hour for exactly this purpose. Asking it turns
                       a hedge into a fact plus the ALTER DATABASE that fixes it, and it answers for the
                       database this read was scoped to rather than for the server's most flattering one. */
                    ?? await DarlingRuntimePrecondition.QueryStoreStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, databases, windowEnd, cancellationToken)
                    /* And the collector's own last run, for the case Query Store is on and the collector is
                       the thing that cannot read it. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", (requestedStart, windowEnd), cancellationToken)
                    /* #6181: a server just added stores no Query Store row until its first interval closes. When none was
                       ever stored but Query Store is READ_WRITE and the collector's last run succeeded, say that instead of
                       "may not be enabled". */
                    ?? await FirstIntervalStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, databases, cancellationToken)
                    /* #6226: the collector ran in the window and stored nothing, so nothing executed: empty, not a gap. Only when the
                       raw tier answered and the window is inside what it keeps (raw is dropped at RawRetentionSpan on a store with the
                       rollups armed, and collection_log outlives it, so a longer window's runs prove nothing about the dropped part). The
                       span is the window's length: an old window whose rows were all dropped was answered before this ladder (#12963). */
                    /* #9341: the interval table that answered (a database filter has no minimum window, so it asks the gate and often lands
                       on the table) is a tier of its own: its proven-complete history starts at the plan's read start, so the runs counted
                       are the ones inside what it reached, and the raw tier's retention test does not apply to it. */
                    /* #13018: a longer range on the raw tier is answered here too when the judge, which checks the rows still held, found it watched. */
                    ?? ((watched = await JudgeServedAsync()) is { Kind: WatchKind.AllClear or WatchKind.PartlyWatched }
                        || tablePlan is not null || now - requestedStart <= TimescaleSupport.RawRetentionSpan
                        ? EmptyCollectorRan(
                            ranFacts ??= await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "query_store", tablePlan is null || effectiveStart <= requestedStart ? requestedStart : effectiveStart, now, cancellationToken),
                            "query_store", hours_back, "Query Store intervals", databases, storedRowsExplanation: McpHelpers.QueryStoreNoIntervalInWindow,
                            watched: watched)
                        : null)
                    /* #13018: the sentence below is for a server that has stored nothing at all. */
                    ?? (await RetentionCause.OutsideHistoryAsync(
                            postgres, resolved.ServerId, resolved.DisplayName, requestedStart, now, tablePlan?.ReadStart, fromRaw: tablePlan is null, watched, cancellationToken)
                        is { } outside ? McpHelpers.Status(watched.IsAllClear ? "empty" : "unavailable", outside) : null)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No Query Store rows for this server in the {hours_back}-hour window searched. Query Store " +
                        "may not be enabled on the target databases -- or the window reaches past what the raw tier " +
                        "retains (query_store_stats is dropped at 4 days when the rollups are armed), in which case " +
                        "nothing was read for the older part of it. Try a shorter window before concluding the " +
                        "queries did not run.");
            }

            /* #12963: a floor means the tier that answered holds something of the window, so only an answer without one can be a purged window. */
            if (rows.Count == 0 && keys is null && !listWhenEmpty && coverageFloor is null && read.DailyDaysUsed == 0)
            {
                ranFacts = await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "query_store", requestedStart, now, cancellationToken);
                if (await PurgedRawAnswerAsync(
                    postgres, resolved, "query_store", "query_store_stats", requestedStart, now, ranFacts, "Query Store", "no query can be ranked",
                    async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                        ?? await DarlingRuntimePrecondition.QueryStoreStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, databases, windowEnd, cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", (requestedStart, windowEnd), cancellationToken),
                    cancellationToken,
                    () => Task.FromResult(IntervalTableFinding(tablePlan, now, ranFacts.SuccessfulRunsInWindow ?? 0))) is { } purged)
                {
                    return purged;
                }
            }

            if (rows.Count == 0 && keys is null && !listWhenEmpty)
            {
                /* #10959: an empty answer from a server whose clock runs ahead still says so: a read that did not move its floor would have
                   dropped the rows that clock puts later than their collection, so a caller reading "nothing" sees why that may be wrong. */
                var emptyAnswer = await EmptyAnswerAsync();
                return WithClockAheadNote(await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, await DarlingRuntimePrecondition.WithQueryStoreNotWritingHintAsync(
                    /* #7010: the empty answer carries the window floor under hints (a null floor: the store holds no row in the window). */
                    WithWindowHints(emptyAnswer, DarlingMcpWindowNotice.Build(coverageFloor, requestedStart, "query_store_stats", emptyAnswer: true), ranFacts, requestedStart, "query_store_stats", watched, now), postgres, resolved.ServerId, resolved.DisplayName, databases, cancellationToken: cancellationToken), cancellationToken, requestedStart), read.ClockAhead, resolved.DisplayName);
            }

            var approximate = read.DailyDaysUsed > 0 && read.DailySpan is not null;
            double Average(double value) => roundAverages ? TrendPayloads.RoundRate(value, 2) : value;
            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                query_id = byQuery ? (long?)null : r.QueryId,
                plan_id = byQuery ? (long?)null : r.PlanId,
                query_hash = r.QueryHash,
                query_plan_hash = byQuery ? null : r.QueryPlanHash,
                execution_type = byQuery ? null : r.ExecutionTypeDesc,
                module_name = r.ModuleName,
                execution_count = r.TotalExecutions,
                avg_duration_ms = Average(r.AvgDurationMs), // #8902: two places for the MCP reply; the web route keeps full precision (roundAverages false)
                avg_cpu_ms = Average(r.AvgCpuTimeMs),
                avg_logical_reads = Average(r.AvgLogicalReads),
                avg_logical_writes = Average(r.AvgLogicalWrites),
                avg_physical_reads = Average(r.AvgPhysicalReads),
                avg_rowcount = Average(r.AvgRowcount),
                last_execution_time = McpHelpers.FormatUtcInstant(r.LastExecutionTime),
                query_text = full_text ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, previewLength),
                query_text_truncated = !full_text && r.QueryText != null && r.QueryText.Length > previewLength,
                /* Emitted because it is a grouping key: on a 2022+ AG the same query can appear once per
                   replica role, and without this the caller would see duplicate-looking rows with no way
                   to tell them apart. NULL when the server did not attribute the row. */
                replica_role = r.ReplicaRole
            });

            var storePayload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #2364: what was served, beside what was asked for. hours_back alone was a request echoed
                   back as though it described the data. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                /* Which tier answered. */
                history_source = tablePlan is null ? "raw" : "interval_table",
                /* #3653 item 17: the WINDOW floor under its own key, apart from the page's `truncated` (written onto the payload
                   node below, which is true when the window held more queries than top or the response budget left rows off
                   the end, so a larger top or a narrower page reaches them). Nothing the caller sends changes this flag: the raw
                   tier is where the rows were, and it stops where it stops. The trend family spells the same fact the same way
                   (DarlingMcpTrendTools, Lite's WriteDisclosure), and the census fails a bare `truncated` beside
                   `effective_hours_back`. The note beside it keeps its name: it is the prose for THIS flag, and `*_note` is the
                   house idiom. */
                window_truncated = truncated,
                /* #5094: the daily summary answered whole days of this window, so the totals and the ranking are close,
                   not exact. Always present, so a caller reads the flag rather than inferring it from a missing key. */
                approximate = approximate,
                approximation_note = approximate ? QueryStoreApproximationNote : null,
                summary_days = approximate
                    ? new
                    {
                        from = read.DailySpan!.Value.Start.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                        to_exclusive = read.DailySpan!.Value.EndExclusive.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
                    }
                    : null,
                truncation_note = !truncated
                    ? null
                    : tablePlan is null
                        ? "The window reaches further back than this server's raw query_store_stats retains, so the "
                          + "older part of it was not read. The raw rows answered this read, not the per-interval table, and the "
                          + "corrected rollups cannot fill the gap: they carry no query_id or plan_id."
                        : QueryStoreTableNote(effectiveStart, tablePlan.Value.StartBound),
                queries = result
            }, McpHelpers.JsonOptions)!.AsObject();

            /* #5984: the row's query tag, by its query_hash; an unmapped hash carries no `tag` member. */
            if (storePayload["queries"] is JsonArray storeRows)
            {
                await QueryTagReadJoin.AttachAsync(postgres, resolved.ServerId, QueryTagReadJoin.HashKind, storeRows.OfType<JsonObject>(),
                    row => row["query_hash"]?.GetValue<string>(), cancellationToken);
            }

            /* #10959: this server's clock runs more than an hour ahead of the store's, so its part of the window took the split statement
               and not the interval-start-hour summary. The rows are the same ones; the answer says why the read was slower. */
            if (read.ClockAhead is { } clockAhead)
            {
                storePayload["clock_ahead_note"] = QueryStoreTopStartHours.ClockAheadNote(resolved.DisplayName, clockAhead);
            }

            /* #5984 round 1: the answer names the tag that cut its population (present only when a tag was sent). */
            if (tagFilter.Named is { } storeTagName)
            {
                storePayload["tag_filter"] = storeTagName;
            }

            /* #7675: rows read from a Query Store in the ERROR state are old and nothing says so; the answer names the database. */
            if (await DarlingRuntimePrecondition.QueryStoreErrorNoteAsync(postgres, resolved.ServerId, databases,
                    rows.Select(r => r.DatabaseName).Where(n => n is not null).Select(n => n!), cancellationToken) is { } storeErrorNote)
            {
                storePayload[DarlingRuntimePrecondition.QueryStoreErrorNoteKey] = storeErrorNote;
            }

            /* `truncated` is true when the window held more queries than top. #6131: the page is also capped under the shared response
               budget, as the other read tools' pages are (top 200 measured 177 KB). The rows are heaviest first, so the cut drops the
               lightest; budget_truncated and budget_note are that cut alone, and `truncated` is true for either. The window floor
               keeps its own flag, window_truncated, and its own note. The web viewer's mirror passes a null budget and keeps its
               page exactly. */
            if (withWindowEnd)
            {
                storePayload[WindowEndKey] = WindowEndText(now);
            }

            storePayload["truncated"] = moreThanTop;
            if (responseByteBudget is int budget)
            {
                return McpResponseBudget.CapArray(
                    storePayload, "queries", "heaviest first", "queries", null, budget, "budget_truncated", "budget_note",
                    (kept, count) => kept["truncated"] = moreThanTop || count < rows.Count);
            }

            return storePayload.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_top", ex);
        }
    }

    /// <summary>
    /// #13342: <see cref="GetQueryStoreTop(NpgsqlDataSource,string,int,int,DatabaseFilter,string,string,string,bool,int,CancellationToken,string,int?,bool,bool,TopKeyFilter,bool)"/>
    /// for one half of the web's Compare: finished intervals only (<see cref="QueryStoreFinishedIntervals"/>). <paramref name="asOf"/> is the half's picked
    /// end and <paramref name="shiftDays"/> how far that is before the current half's, so both halves resolve one border.
    /// <paramref name="compareShiftDays"/> is how far the two halves are apart, so each half knows the interval lengths of both (#13437).
    /// <paramref name="read"/> is that read over the databases, the hours and the end it is given. An empty answer names the end under <c>hints.compared_through</c>.
    /// <c>left_out_databases</c> and <c>left_out_note</c>, in the answer or its hints, name the databases that are not compared or are compared up to an
    /// earlier end. The note also counts the databases with a skipped time range in either half (#13931), which stay compared and are not named.
    /// <c>no_data_note</c> says which databases are not compared because this half has no data of them, and <c>compared_databases</c> names the
    /// only compared ones when the others have no names here. <c>counted_from</c> is where the counted intervals start when the store holds only a part of the window. <c>compared_hours</c> is the
    /// window's length when that is not <paramref name="hoursBack"/>, and on a row the length its own database was read over when that is another one.
    /// The window's own facts are the first read's: <paramref name="listRead"/> is that read answering a list also without rows (#13437).
    /// <paramref name="cutTop"/> is how many rows the merged list keeps, null for a read by keys.
    /// </summary>
    internal static async Task<string> GetQueryStoreTopOfFinishedIntervals(
        NpgsqlDataSource postgres, string? serverName, int hoursBack, DatabaseFilter databases, string? asOf, int shiftDays, int compareShiftDays,
        Func<DatabaseFilter, int, string?, Task<string>> read, Func<DatabaseFilter, int, string?, Task<string>>? listRead, int? cutTop,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (error != null) return error;
        if (DarlingReadWindow.Validate(hoursBack, asOf, out var halfEnd) is { } refusal) return refusal;

        string end;
        QueryStoreFinishedIntervals.Window window;
        try
        {
            var picked = halfEnd.AddDays(shiftDays);
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            window = await QueryStoreFinishedIntervalReader.ResolveAsync(
                connection, resolved.ServerId, picked.AddHours(-hoursBack), picked, Math.Max(compareShiftDays, 0), databases.Names, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (!window.HasInterval)
            {
                return McpHelpers.Status("empty", window.Describe(_ => ""), new { no_finished_interval = true });
            }

            end = WindowEndText(window.End.AddDays(-shiftDays));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_top", ex);
        }

        /* The databases that are not compared leave before the rows are ranked. A database the newest run did not read has a window of its own. */
        var answers = new List<string>();
        var noData = new List<string>();
        string? noDataAnswer = null;
        var othersHaveNoData = false;
        void Add(string answer, IReadOnlyList<string> names)
        {
            /* The other half can hold rows of a database that has no data here, so the page drops it from both. */
            if (HasNoData(answer))
            {
                noData.AddRange(names);
                othersHaveNoData |= names.Count == 0;
                noDataAnswer ??= answer;
                return;
            }

            answers.Add(answer);
        }

        var compared = databases.Without(window.Excluded);
        string? first = null;
        if (compared is { } kept)
        {
            first = await read(kept, HoursOf(window.Start, window.End), end);
            Add(first, kept.Names);
        }

        foreach (var group in window.Late)
        {
            Add(await read(DatabaseFilter.Of(group.Databases), HoursOf(group.Start, group.End), WindowEndText(group.End.AddDays(-shiftDays))), group.Databases);
        }

        /* The first read has no list and a later one has rows: its window's facts are still the ones the page reads, unless the store holds nothing
           of that window. A read by keys always has the list, so it takes the same step. */
        var windowStart = window.Start.AddDays(-shiftDays);
        if (first is not null && compared is { } listed)
        {
            if (listRead is not null && !HasList(first) && answers.Any(HasRows))
            {
                var list = await listRead(listed, HoursOf(window.Start, window.End), end);
                if (!HoldsNothing(list, windowStart))
                {
                    answers.Remove(first);
                    answers.Insert(0, list);
                }
            }
            else if (answers.Count > 1 && answers[0] == first && HoldsNothing(first, windowStart))
            {
                answers.RemoveAt(0);
                answers.Add(first);
            }
        }

        if (answers.Count == 0 && noDataAnswer is not null)
        {
            answers.Add(noDataAnswer);
            noData.Clear();
            othersHaveNoData = false;
        }

        if (answers.Count == 0)
        {
            return McpHelpers.Status("empty", window.LateNote, new { no_finished_interval = true });
        }

        /* A read that failed says nothing about its databases, so the half is not compared without it. */
        if (answers.FirstOrDefault(answer => !HasRowsOrIsEmpty(answer)) is { } failed)
        {
            answers = [failed];
        }

        if (MergeFinished(answers, cutTop) is not { } reply)
        {
            return answers[0];
        }

        if (reply["queries"] is not null && (answers.Count > 1 || noData.Count > 0 || othersHaveNoData))
        {
            reply[WindowEndKey] = end;
        }

        try
        {
            await AddCountedFromAsync(postgres, resolved.ServerId, reply, window, databases, windowStart, cancellationToken);
            AddComparedHours(reply, window, hoursBack, shiftDays);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_top", ex);
        }

        /* A database without data has no figures that a skipped range could make too low. */
        var late = window.Late.SelectMany(group => group.Databases).ToHashSet(StringComparer.Ordinal);
        var withFigures = window with { Skipped = [.. window.Skipped.Where(name => !noData.Contains(name) && (!othersHaveNoData || late.Contains(name)))] };
        var note = string.Join(" ", new[] { window.LeftOutNote, window.LateNote, withFigures.SkippedNote }.Where(text => text.Length > 0));
        var holder = reply;
        if ((string?)reply["status"] is "empty" or "unavailable")
        {
            if (reply["hints"] is not JsonObject hints)
            {
                reply["hints"] = hints = new JsonObject();
            }

            hints["compared_through"] = end;
            holder = hints;
        }
        else if (reply["queries"] is null)
        {
            return answers[0];
        }

        if (noData.Count > 0 || othersHaveNoData)
        {
            var (subject, verb) = othersHaveNoData ? ("The other databases have", "are") : noData.Count == 1 ? ("1 database has", "is") : ($"{noData.Count} databases have", "are");
            holder["no_data_note"] = $"{subject} no Query Store data for {(shiftDays == 0 ? "this window" : "the earlier window")} and {verb} not compared.";
        }

        if (othersHaveNoData)
        {
            holder["compared_databases"] = new JsonArray(late.Except(noData).Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
        }

        if (note.Length > 0 || noData.Count > 0)
        {
            holder["left_out_databases"] = new JsonArray(window.LeftOut.Concat(window.NotRead).Concat(noData).Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
            if (note.Length > 0)
            {
                holder["left_out_note"] = note;
            }
        }

        return reply.ToJsonString(McpHelpers.JsonOptions);
    }

    private static int HoursOf(DateTime start, DateTime end) => (int)Math.Ceiling((end - start).TotalHours);

    /// <summary>The words that say the store has no data of the databases asked for: an answer, and no failed read.</summary>
    private static bool HasNoData(string answer) =>
        JsonNode.Parse(answer) is JsonObject reply && (string?)reply["status"] is "precondition" or "not_collected" or "unavailable";

    private static bool HasList(string answer) => JsonNode.Parse(answer) is JsonObject reply && reply["queries"] is JsonArray;

    private static bool HasRows(string answer) => JsonNode.Parse(answer) is JsonObject reply && reply["queries"] is JsonArray { Count: > 0 };

    /// <summary>#13437: a list without rows over a window of which the store holds no row of any database. It is marked as held in part from its own start on.</summary>
    private static bool HoldsNothing(string answer, DateTime start) =>
        JsonNode.Parse(answer) is JsonObject reply && reply["queries"] is JsonArray { Count: 0 } && (bool?)reply["window_truncated"] == true
        && ReplyTime(reply, "effective_start") <= start;

    private static bool HasRowsOrIsEmpty(string answer) =>
        JsonNode.Parse(answer) is JsonObject reply && (reply["queries"] is JsonArray || (string?)reply["status"] == "empty");

    /// <summary>
    /// #13437: names the length of the window when it is not the asked one, and on the rows of a database with a window of its own that window's length
    /// when it is another one. A half held in part counts from the same start for all of them, but a window that ends before that start counts whole.
    /// </summary>
    private static void AddComparedHours(JsonObject reply, QueryStoreFinishedIntervals.Window window, int hoursBack, int shiftDays)
    {
        if (reply["queries"] is not JsonArray rows)
        {
            return;
        }

        if (HoursOf(window.Start, window.End) is var hours && hours != hoursBack)
        {
            reply["compared_hours"] = hours;
        }

        var heldFrom = ReplyTime(reply, "counted_from") ?? ((bool?)reply["window_truncated"] == true ? ReplyTime(reply, "effective_start") : null);
        double Held(DateTime start, DateTime end) =>
            (end.AddDays(-shiftDays) - (heldFrom > start.AddDays(-shiftDays) && heldFrom < end.AddDays(-shiftDays) ? heldFrom.Value : start.AddDays(-shiftDays))).TotalHours;
        var held = Held(window.Start, window.End);
        foreach (var group in window.Late.Where(group => Math.Abs(Held(group.Start, group.End) - held) > 1e-9))
        {
            foreach (var row in rows.OfType<JsonObject>().Where(row => group.Databases.Contains((string?)row["database_name"] ?? "")))
            {
                row["compared_hours"] = Held(group.Start, group.End);
            }
        }
    }

    private static DateTime? ReplyTime(JsonObject reply, string key) =>
        DateTime.TryParse((string?)reply[key], CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var time)
            ? DateTime.SpecifyKind(time, DateTimeKind.Unspecified)
            : null;

    /// <summary>
    /// #13437: one reply for the windows of a half: the first list, holding the rows of all, ranked as the read ranks them and cut to
    /// <paramref name="cutTop"/>. Each list is the top of its own databases, so the cut is exact. Null when the first is no object.
    /// </summary>
    private static JsonObject? MergeFinished(List<string> answers, int? cutTop)
    {
        var replies = answers.Select(answer => JsonNode.Parse(answer) as JsonObject).ToList();
        var merged = replies.FirstOrDefault(reply => reply?["queries"] is JsonArray) ?? replies[0];
        if (merged?["queries"] is not JsonArray rows)
        {
            return merged;
        }

        foreach (var reply in replies.Where(reply => !ReferenceEquals(reply, merged)))
        {
            foreach (var row in reply?["queries"] as JsonArray ?? [])
            {
                rows.Add(row?.DeepClone());
            }

            if ((bool?)reply?["truncated"] == true)
            {
                merged["truncated"] = true;
            }

            merged["approximation_note"] ??= reply?["approximation_note"]?.DeepClone();
        }

        if (cutTop is { } top && replies.Count > 1)
        {
            var ranked = rows.OfType<JsonObject>()
                .OrderByDescending(row => ((double?)row["execution_count"] ?? 0) * ((double?)row["avg_duration_ms"] ?? 0))
                .ThenBy(row => (string?)row["database_name"], StringComparer.Ordinal)
                .ThenBy(row => (string?)row["query_hash"], StringComparer.Ordinal)
                .ToList();
            if (ranked.Count > top)
            {
                merged["truncated"] = true;
            }

            rows.Clear();
            foreach (var row in ranked.Take(top))
            {
                rows.Add((JsonNode)row);
            }
        }

        return merged;
    }

    /// <summary>
    /// #13437: names the start of the first counted interval when the source's data starts inside the window. The first collection stored intervals that
    /// began before it, and the interval table is read from its own start on. A window whose first interval is counted is held whole. A server that was
    /// collected before the window keeps its reply: its quiet start is no late one.
    /// </summary>
    private static async Task AddCountedFromAsync(
        NpgsqlDataSource postgres, int serverId, JsonObject reply, QueryStoreFinishedIntervals.Window window, DatabaseFilter databases, DateTime windowStart, CancellationToken cancellationToken)
    {
        if (reply["queries"] is null || ReplyTime(reply, "effective_start") is not { } from || from <= windowStart)
        {
            return;
        }

        DateTime? counted = window.NextStart(from);
        if ((string?)reply["history_source"] == "raw")
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            (var began, counted) = await QueryStoreFinishedIntervalReader.CountedFromAsync(
                connection, serverId, from, windowStart, window, databases.Names, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (!began)
            {
                return;
            }
        }

        if (counted is { } first)
        {
            reply["counted_from"] = McpHelpers.FormatEffectiveStart(first);
        }
        else
        {
            reply["window_truncated"] = false;
            reply.Remove("truncation_note");
        }
    }

    /// <summary>
    /// #12963: the finding for a window whose raw rows are gone when the interval table was read and its proven history starts after the window,
    /// or null when the table cannot hold the window's rows either. <paramref name="served"/> is null when the gate said raw.
    /// </summary>
    private static string? IntervalTableFinding(QueryStoreIntervalWide.WideReadPlan? served, DateTime end, long captures)
    {
        if (served is not { } plan)
        {
            return null;
        }

        /* The read start is not the table's oldest row in two cases: a slow cadence or an unsettled log holds it at raw's floor, and the purge
           edge keeps a margin above that row. */
        var mayHoldRows = plan.StartBound switch
        {
            QueryStoreIntervalWide.WideStartBound.RawFloorSlowCadence or QueryStoreIntervalWide.WideStartBound.RawFloorLogNotYetCovering => true,
            QueryStoreIntervalWide.WideStartBound.TablePurgeEdge => end > plan.ReadStart - QueryStoreIntervalWide.PurgeEdgeMargin,
            _ => false,
        };
        return mayHoldRows
            ? $"The raw Query Store rows of this window are gone, and the interval table is read for this server only from {McpHelpers.FormatEffectiveStart(plan.ReadStart)}, "
                + $"after the window ends, so no query can be ranked. The collection log counts {CountText.Plural(captures, "successful capture")} in it."
            : null;
    }

    /// <summary>
    /// #4966: <c>get_query_store_top</c>'s interval-table note. The window start is formatted once (<see cref="McpHelpers.FormatEffectiveStart"/>)
    /// so it matches <c>effective_start</c>, and the web finds that exact text to localize it.
    /// </summary>
    internal static string QueryStoreTableNote(DateTime effectiveStart, QueryStoreIntervalWide.WideStartBound bound) =>
        QueryStoreIntervalWide.HistoryNote(McpHelpers.FormatEffectiveStart(effectiveStart), bound, manyServers: false);
}
