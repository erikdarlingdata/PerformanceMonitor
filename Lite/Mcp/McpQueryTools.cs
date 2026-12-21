using System.ComponentModel;
using System.Text.Json;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpQueryTools
{
    /// <summary>The most characters of <c>query_text</c> a get_top_queries_by_cpu row carries, what <c>full_text</c>
    /// gets; the default is <see cref="QueryTextPreviewLength"/> (#8568).</summary>
    internal const int TopQueryTextFullLength = 2000;

    /// <summary>
    /// The way on from a get_top_queries_by_cpu page cut for the budget (#8568), as Darling's twin words it. The page
    /// is heaviest first, so the queries left out are lighter ones and a smaller top returns the heaviest again: a
    /// filter lists them, and so do the previews when the page carries the longer text.
    /// </summary>
    internal static string TopQueriesCutRemedy(bool fullText) => fullText
        ? "Omit full_text to fit more queries as 400-character previews, or narrow the page with database_name or tag to read the ones left out."
        : "Narrow the page with database_name or tag to read the queries left out.";

    [McpServerTool(Name = "get_top_queries_by_cpu"), Description("Cached queries (sys.dm_exec_query_stats) ranked by CPU in a window ending at as_of. Filters (database_name, parallel_only, min_dop) apply before top: filter_applied names the floor; an empty page under it is the window's real answer, not a miss. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes, not windowed; cpu_attribution's ratio is omitted when inputs are missing. window_truncated marks a window floor, not a page cut; effective_start is where it begins. Row cap is top, not limit; truncated if top or the 32 KB budget cut rows, budget_truncated the budget alone. <<GUIDE>> Gets expensive queries from sys.dm_exec_query_stats (plan cache). Best for: currently cached queries with detailed per-execution stats, DOP, spilled pages (total_spills counts 8 KB pages written to tempdb, not spill events), and query_hash for trending. Returns query_hash, query_plan_hash, sql_handle, plan_handle, and host_object (the hosting procedure/function for proc-hosted statements, null for ad-hoc): groups key on (database, query_hash, host_object), so INSERT...EXEC callers in different procedures report separately with their own text. distinct_texts counts statement texts merged into a group (>1 = ad-hoc literal variants or pre-upgrade history; query_text is one representative, 0 means no stored text for the group). Supports database and parallelism filtering; every filter is applied IN the query before the ranking and the cap, so the page is the top-N of the FILTERED population (filter_applied names the parallelism floor in force, null when none), and an empty page under parallel_only/min_dop is the window's answer rather than a page artefact. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes for the plan's time in cache (same semantics as max_dop), not windowed: totals and avgs are windowed deltas; rows where an extreme provably predates the window carry extremes_note. max_dop comes from sys.dm_exec_query_stats and is a lifetime-max for the plan's time in cache, so a plan compiled before MAXDOP was lowered keeps reporting the old higher value until it is evicted or recompiled; confirm current parallelism when Query Store is on: find the statement in get_query_store_top (filter by database_name, match on query_hash) and pass that row's database_name and plan_id to analyze_query_store_plan, which fetches the compiled plan from the monitored server's Query Store (Lite keeps no plans, so analyze_query_plan cannot answer). Reads the raw tier only, which can be shorter than hours_back when the store holds less history than the window (a young install, or a window older than the archive keeps): window_truncated is the store's retention floor, not a page cut, and effective_start / effective_hours_back say where the answer begins. With no database_name, rows from a database the server no longer lists rank after the listed ones and carry database_dropped: true. query_text is a 400-character preview (query_text_truncated says it was cut); full_text = true returns up to 2,000 characters. The page is held to the 32,768-byte response budget, heaviest first, whole rows only. truncated = true says rows were left out, by the top cap or by the budget; budget_truncated = true and budget_note are the budget cut alone, and budget_note says how many of how many fit." + McpHelpers.WindowTruncatedDescription + " " + McpToolGuideTopics.CpuTimeExtremesAndAttribution)]
    public static async Task<string> GetTopQueriesByCpu(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of rows to return. The parameter is top, not limit. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description("If true, only return queries whose cached plan has EVER run at DOP > 1 (a LIFETIME max_dop; can read stale after a MAXDOP change). See the tool's reading guide.")] bool parallel_only = false,
        [Description("Minimum DOP to filter on. Implies parallel filtering. Filters the same lifetime-max value as parallel_only, not current parallelism.")] int min_dop = 0,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadScope.ParameterDescription)] string? tag = null,
        [Description("Return each row's query_text up to 2,000 characters instead of a 400-character preview. Default false.")] bool full_text = false)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #8568: the row's query_text is a preview unless the caller asks for the longer cut, as Darling's twin prints it. */
        var queryTextLength = full_text ? TopQueryTextFullLength : QueryTextPreviewLength;

        try
        {
            /* #5992: the query tag filter. A name no tag carries is an empty answer that says so. */
            var tagScope = await dataService.GetQueryTagReadScopeAsync(resolved.ServerId, tag);
            if (tagScope.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadScope.UnknownTagMessage(tagScope.Requested!));
            }

            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var topError = McpHelpers.ValidateTop(top, "top");
            if (topError != null) return topError;

            /* Captured BEFORE the ranking read, whose window is its own internal UtcNow — hoisting
               shrinks the numerator/denominator window skew from the ranking query's full duration to
               call-entry overhead (review catch; threading one instant INTO the shared ranking read's
               signature is the only way to zero it, and sub-microsecond against an hours window does
               not buy that churn). */
            var nowUtc = windowEnd;

            /* #3541 A13: the parallelism filter goes INTO the read as a lifetime max_dop floor on the grouped
               population, before the CPU ranking and the cap (Darling's twin: TopQueriesSql's HAVING note). It
               used to be a .Where over the returned top-N page, so parallel_only=true on a box whose hottest
               plans were serial came back EMPTY while the window held parallel plans. 2 for parallel_only,
               min_dop when set above that (min_dop implies parallel filtering, as its description says), 0
               (admit all) otherwise. */
            var minMaxDop = min_dop > 1 ? min_dop : parallel_only ? 2 : 0;
            var filterApplied = minMaxDop > 0
                ? $"lifetime max_dop >= {minMaxDop} (applied in SQL before the top-{top} ranking; the page is the top-{top} of the parallel population)"
                : null;

            /* #5984 round 1 (Darling's twin): a tag that cut the population is named in filter_applied beside the parallel floor, so a
               tag-only call never publishes null over a population the tag shaped. A call without a tag is unchanged. */
            if (tagScope.Named is { } queryTagName)
            {
                var tagText = $"query tag '{queryTagName}' (applied in SQL before the top-{top} ranking)";
                filterApplied = filterApplied is null ? tagText : filterApplied + "; " + tagText;
            }

            /* #4793: the ranking read floors last_execution_time, a stamp on THIS server's wall clock, at the
               window's start, so the floor needs THIS server's clock. It used to get none and floored at the
               UTC number: west of UTC a query last run early in the window was dropped, east of UTC one from
               before the window was kept. See McpServerLocalWindow. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            var requestedStart = nowUtc.AddHours(-hours_back);
            /* #7725 (Darling's twin): the databases the server dropped rank AFTER the ones it still lists, and carry database_dropped. This read did
               not narrow before, so a dropped database's rows ranked among the rest; now the listed databases rank first and what the limit leaves
               is filled from the dropped ones, ranked the same way. A named database is read as asked. */
            var droppedDatabases = string.IsNullOrEmpty(database_name)
                ? await dataService.GetDroppedDatabasesAsync(resolved.ServerId, asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : nowUtc, windowStartUtc: requestedStart)
                : null;
            /* The ranking is read for top + 1 rows, listed databases first and the fill from the dropped ones after: the extra row is the
               observed signal that the window held more queries than top, and the first top rows are the same rows in the same order. */
            var rows = await dataService.GetTopQueriesByCpuAsync(resolved.ServerId, hours_back, top + 1, serverClock: serverClock, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name }, asOfUtc: windowEnd, minMaxDop: minMaxDop, tags: tagScope, excludeDatabaseNames: droppedDatabases);
            if (droppedDatabases is { Count: > 0 } && rows.Count < top + 1)
            {
                var fill = await dataService.GetTopQueriesByCpuAsync(resolved.ServerId, hours_back, top + 1 - rows.Count, serverClock: serverClock, databaseNames: droppedDatabases, asOfUtc: windowEnd, minMaxDop: minMaxDop, tags: tagScope);
                rows = [.. rows, .. fill];
            }

            var moreThanTop = rows.Count > top;
            if (moreThanTop) rows = rows.GetRange(0, top);

            /* #7005: every empty answer below also says whether the store holds the window (the notice rides it by WithEmptyWindowNoticeAsync). */
            async Task<string> EmptyAnswerAsync()
            {
                if (tagScope.Active)
                {
                    return McpHelpers.Status("empty", $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'. The tag filter was applied in SQL before the top-{top} ranking.");
                }

                /* A filtered miss is not a collection miss — same words as Darling's twin. */
                if (minMaxDop > 0)
                {
                    return McpHelpers.Status(
                        "empty",
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} has a cached plan with lifetime max_dop >= {minMaxDop}. The filter was applied in SQL over the whole window, so this is the window's answer rather than a page artefact: drop parallel_only / min_dop to see the unfiltered ranking, or confirm current parallelism when Query Store is on: find the statement in get_query_store_top (filter by database_name, match on query_hash) and pass that row's database_name and plan_id to analyze_query_store_plan (Lite keeps no plans, so analyze_query_plan cannot answer).",
                        new { filter_applied = filterApplied });
                }

                /* #6127 (Darling's twin): a window that stored snapshots but none with a measured delta is not a collection miss. */
                var (snapshots, newestMeasured) = await dataService.GetQueryStatsSnapshotProbeAsync(
                    resolved.ServerId, hours_back, asOfUtc: windowEnd, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name });
                if (snapshots > 0)
                {
                    return McpHelpers.Status(
                        "empty",
                        McpHelpers.SnapshotsWithoutDeltaMessage(resolved.DisplayName, hours_back, snapshots, newestMeasured, windowEnd),
                        new
                        {
                            snapshots_in_window = snapshots,
                            snapshots_with_measured_delta = 0,
                            newest_measured_delta_at = McpHelpers.FormatEffectiveStart(newestMeasured),
                            suggested_hours_back = newestMeasured is { } at ? McpHelpers.SuggestedHoursBack(at, windowEnd) : (int?)null
                        });
                }

                /* #6226 (Darling's twin): the collector looked and nothing ran. query_stats stores only what executed since its
                   watermark, so a window in which it ran successfully and stored no row is a measurement (empty), not a gap
                   (unavailable). After not_collected, which names an engine that never runs the collector. */
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_stats")
                    ?? EmptyCollectorRan(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "query_stats", hours_back, asOfUtc: windowEnd),
                        "query_stats", hours_back, "executed statements", database_name)
                    ?? McpHelpers.Status("unavailable", "No query stats available for the specified time range.");
            }

            if (rows.Count == 0)
                return await WithEmptyWindowNoticeAsync(await EmptyAnswerAsync(), dataService, QueryWindowRelation.QueryStats, resolved.ServerId, requestedStart, nowUtc, "query_stats");

            /* #4231: what the window ACTUALLY reached, from the SAME relation (v_query_stats) the ranking read
               above just used — a raw-only table with no rollup fallback, so a young install or a window older than
               the archive keeps can cut a "Last 7 days" ask well short of 7 days with nothing on the page saying
               so. One probe, shared with the Queries-tab grid (LocalDataService.GetQueryWindowFloorAsync). */
            var floor = await dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStats, resolved.ServerId, requestedStart, nowUtc);
            var effectiveStart = EffectiveWindowStart(floor, requestedStart);
            var truncated = IsWindowTruncated(floor, requestedStart);

            /* #2320: what fraction of the box's measured CPU the RETURNED rows explain — numerator is
               the caller-visible ranking (post top-N, post filters), denominator is measured, and the
               ratio is omitted rather than invented when a denominator piece is missing. One nowUtc
               backs the aggregate read AND the ratio math, and the two independent reads run
               concurrently (review catches; Darling has both by construction). */
            var cpuAggregateTask = dataService.GetCpuWindowAggregateAsync(resolved.ServerId, requestedStart, nowUtc);
            var propertiesTask = dataService.GetLatestServerPropertiesAsync(resolved.ServerId);
            await Task.WhenAll(cpuAggregateTask, propertiesTask);
            var cpuAggregate = await cpuAggregateTask;
            var properties = await propertiesTask;
            /* The core count is what the server is given: on an Azure SQL Database the stored cpu_count is the schedulers it can see,
               which can be more than its vCores, so this divides by its vcore_count, or omits the ratio for a DTU-model objective or
               an elastic pool (see CpuAttribution). */
            var attribution = CpuAttribution.Compute(
                rows.Sum(r => r.TotalCpuMs) / 1000.0,
                requestedStart, nowUtc,
                cpuAggregate.SampleCount, cpuAggregate.FirstSample, cpuAggregate.LastSample, cpuAggregate.AvgSqlCpuPercent,
                properties?.EngineEdition, properties?.CpuCount ?? 0, properties?.VcoreCount);

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                query_hash = r.QueryHash,
                tag = tagScope.TagOfHash(r.QueryHash),
                query_plan_hash = r.QueryPlanHash,
                sql_handle = r.SqlHandle,
                plan_handle = r.PlanHandle,
                execution_count = r.TotalExecutions,
                total_cpu_ms = r.TotalCpuMs,
                total_elapsed_ms = r.TotalElapsedMs,
                avg_cpu_ms = Math.Round(r.AvgCpuMs, 2), // #8572
                avg_elapsed_ms = Math.Round(r.AvgElapsedMs, 2),
                min_cpu_ms = r.MinCpuMs,
                max_cpu_ms = r.MaxCpuMs,
                min_elapsed_ms = r.MinElapsedMs,
                max_elapsed_ms = r.MaxElapsedMs,
                /* #2235: min/max are lifetime extremes (see QueryStatExtremes) — flagged only on
                   the provable case, an extreme exceeding the whole window's total. */
                extremes_note = QueryStatExtremes.LifetimeExtremeNote(
                    r.TotalCpuMs, r.MaxCpuMs, r.TotalElapsedMs, r.MaxElapsedMs),
                min_dop = r.MinDop,
                max_dop = r.MaxDop,
                is_parallel = r.MaxDop > 1,
                total_logical_reads = r.TotalLogicalReads,
                total_logical_writes = r.TotalLogicalWrites,
                total_physical_reads = r.TotalPhysicalReads,
                total_rows = r.TotalRows,
                total_spills = r.TotalSpills,
                avg_reads = Math.Round(r.AvgReads, 2),
                // #2012 stage 2: same annotations as Darling's twin — the host object joins the
                // grouping key, so proc-hosted INSERT...EXEC callers sharing a hash land in
                // separate, correctly-labeled rows; null = ad-hoc/prepared text (or pre-upgrade
                // history, which ages out with retention).
                host_object = r.HostObjectName,
                query_text = McpHelpers.TruncateStatement(r.QueryText, queryTextLength),
                query_text_truncated = (SensitiveStatements.Text(r.QueryText)?.Length ?? 0) > queryTextLength,
                distinct_texts = r.DistinctTexts,
                text_note = r.DistinctTexts > 1
                    ? $"this group blends {r.DistinctTexts} distinct statement texts (ad-hoc literal variants; or history predating the host-object split for INSERT...EXEC callers); query_text is one representative"
                    : null
            });

            var droppedWithoutRows = DroppedDatabaseMark.WithoutRows(DatabasesLeftOut.Distinct(droppedDatabases), rows.Select(r => (string?)r.DatabaseName));
            var payload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4231: what was served, beside what was asked for — query_stats is raw-only (no rollup
                   fallback), so a young install or a window older than the archive keeps can serve less than hours_back
                   with nothing else on the payload saying so. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((nowUtc - effectiveStart).TotalHours, 1),
                window_truncated = truncated,
                truncation_note = truncated
                    ? "The window reaches further back than this server's raw query_stats retains (or this server has been monitored for less time than that), so the older part of it was not read."
                    : null,
                /* #3541 A13: the filter that shaped the population, stated on the payload; null when none. */
                filter_applied = filterApplied,
                cpu_attribution = new
                {
                    ranked_cpu_seconds = attribution.RankedCpuSeconds,
                    sql_cpu_seconds_in_window = attribution.SqlCpuSecondsInWindow,
                    attributed_cpu_ratio = attribution.AttributedCpuRatio,
                    note = attribution.Note
                },
                /* #7725: disclosed, never silent (get_top_procedures_by_cpu's rule, Darling's twin): the dropped databases this read left out
                   and that have no row in the reply. Null when every one of them got rows, or the read left none out. */
                databases_left_out = DatabasesLeftOut.Named(droppedWithoutRows),
                databases_left_out_count = DatabasesLeftOut.Count(droppedWithoutRows),
                databases_left_out_note = DatabasesLeftOut.Note(droppedWithoutRows),
                queries = result
            }, McpHelpers.JsonOptions)!.AsObject();
            if (payload["queries"] is JsonArray queryRows)
            {
                DroppedDatabaseMark.Mark(queryRows, rows.Select(r => (string?)r.DatabaseName).ToList(), droppedDatabases);
            }

            /* `truncated` is true when the window held more queries than top. #8568: the page also ends at the last whole row that
               fits the response budget, heaviest first, and says so (budget_truncated, budget_note), and `truncated` is then true for
               either cut, as Darling's twin does. */
            payload["truncated"] = moreThanTop;
            return McpResponseBudget.CapArray(
                payload, "queries", "heaviest first", "queries", _ => TopQueriesCutRemedy(full_text), McpResponseBudget.DefaultBytes,
                "budget_truncated", "budget_note", (kept, count) => kept["truncated"] = moreThanTop || count < rows.Count);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_top_queries_by_cpu", ex);
        }
    }

    /// <summary>#6226: the <c>empty</c> envelope for a ranking over a window the collector ran in and stored nothing, with
    /// <c>successful_runs_in_window</c> beside the sentence; null when it has no successful run in the window. Twin of
    /// <c>DarlingMcpDataTools.EmptyCollectorRan</c>; the words are shared in <see cref="CollectorRunFacts.RanFoundNothing"/>.</summary>
    internal static string? EmptyCollectorRan(
        CollectorRunFacts facts, string collectorName, int hoursBack, string found, string? databaseName, string? storedRowsExplanation = null)
    {
        var message = facts.RanFoundNothing(collectorName, hoursBack, found,
            string.IsNullOrEmpty(databaseName) ? null : McpDatabaseSelection.Scope(new[] { databaseName }), storedRowsExplanation: storedRowsExplanation);
        /* #9341: when the runs stored rows, the count beside the run count says what the sentence rests on. */
        return message is null ? null : McpHelpers.Status("empty", message, new { successful_runs_in_window = facts.SuccessfulRunsInWindow, rows_collected_in_window = facts.RowsCollectedInWindow });
    }

    /// <summary>#5633 item 3: the empty-page envelope of get_top_procedures_by_cpu, from the collector's own run history. Two cycles only while
    /// the collector is new; <c>empty</c> once it has run and found no procedure in the window. Words in <see cref="CollectorRunFacts"/>,
    /// shared with Darling's twin.</summary>
    internal static string EmptyProcedureStatsStatus(CollectorRunFacts facts, int hoursBack, int databasesLeftOut = 0)
    {
        var (status, message) = facts.ProcedureStatsEmpty(hoursBack, databasesLeftOut);
        return McpHelpers.Status(status, message);
    }

    [McpServerTool(Name = "get_top_procedures_by_cpu"), Description("Gets the most expensive stored procedures ranked by total CPU time over a window ending at as_of. Delta-based: requires ~30 minutes after adding a new server before data appears. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes, not windowed (extremes_note flags a provably stale one); cpu_attribution's ratio is omitted, not invented, when its inputs are missing. window_truncated marks a window floor, not a page cut; effective_start / effective_hours_back give the reach actually served. <<GUIDE>> Shows execution counts, CPU/elapsed times, and I/O metrics. Delta-based: requires ~30 minutes after adding a new server before data appears. Reads the raw tier only, which can be shorter than hours_back when the store holds less history than the window (a young install, or a window older than the archive keeps). With no database_name, rows from a database the server no longer lists rank after the listed ones and carry database_dropped: true." + McpHelpers.WindowTruncatedDescription + " " + McpToolGuideTopics.CpuTimeExtremesAndAttribution)]
    public static async Task<string> GetTopProceduresByCpu(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of top procedures. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadScope.ParameterDescription)] string? tag = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            /* #5992: the query tag filter. A name no tag carries is an empty answer that says so. */
            var tagScope = await dataService.GetQueryTagReadScopeAsync(resolved.ServerId, tag);
            if (tagScope.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadScope.UnknownTagMessage(tagScope.Requested!));
            }

            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var topError = McpHelpers.ValidateTop(top, "top");
            if (topError != null) return topError;

            /* Same pre-read capture as the queries tool — the skew shrinks to call-entry overhead. */
            var nowUtc = windowEnd;
            /* #4793: the same last_execution_time floor as get_top_queries_by_cpu, on this server's clock. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            var requestedStart = nowUtc.AddHours(-hours_back);
            /* #5633 item 4: with no database named, rank without the databases the server DROPPED (named by an earlier database_states
               snapshot and absent from the newest), not those dropped since: their rows would fill the page. A database no snapshot ever
               listed (created after the newest one) is still read. Unknown (no snapshot) leaves out nothing. A named database is read as asked. */
            var droppedDatabases = string.IsNullOrEmpty(database_name)
                ? await dataService.GetDroppedDatabasesAsync(resolved.ServerId, asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : nowUtc, windowStartUtc: requestedStart)
                : null;
            /* Read for top + 1 rows: the extra row is the observed signal that the window held more procedures than top, and the first top
               rows are the same rows in the same order (Darling's twin reads the same way). */
            var rows = await dataService.GetTopProceduresByCpuAsync(resolved.ServerId, hours_back, top + 1, serverClock: serverClock, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name }, asOfUtc: windowEnd, excludeDatabaseNames: droppedDatabases, tags: tagScope);
            /* #7725: the databases the server still lists rank first, as above. What the limit leaves is filled from the left-out databases,
               ranked the same way and marked database_dropped (Darling twin does the same), so a dropped database rows never push out a
               listed row and the grid is not empty while the work is on record. databases_left_out then names only the databases with no row. */
            if (droppedDatabases is { Count: > 0 } && rows.Count < top + 1)
            {
                var fill = await dataService.GetTopProceduresByCpuAsync(resolved.ServerId, hours_back, top + 1 - rows.Count, serverClock: serverClock, databaseNames: droppedDatabases, asOfUtc: windowEnd, tags: tagScope);
                rows = [.. rows, .. fill];
            }

            var moreThanTop = rows.Count > top;
            if (moreThanTop) rows = rows.GetRange(0, top);

            /* #5633 review (finding D): the narrowing is disclosed, never silent (Darling's twin does the same, in the same words). The names
               it left out ride the envelope of an empty page and of a page with rows, and an empty page's sentence claims only the databases
               the server still has, so "the collector recorded nothing" is never said over a window with rows in a dropped database. */
            var leftOut = DatabasesLeftOut.Distinct(droppedDatabases);
            if (rows.Count == 0 && tagScope.Active)
            {
                return await OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.WithDatabasesLeftOut(McpHelpers.Status("empty", $"No procedure on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'. The tag filter was applied in SQL before the top-{top} ranking."), leftOut)!, requestedStart);
            }

            if (rows.Count == 0)
            {
                /* #7724: the collector's no-run answers are unavailable, which WithEmptyWindowNoticeAsync leaves alone. For a server that is offline
                   by the SUCCESS-run rule the offline lead goes in front of them (Darling's twin does the same). */
                var emptyPage = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "procedure_stats")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats")
                    ?? EmptyProcedureStatsStatus(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "procedure_stats", hours_back, asOfUtc: windowEnd),
                        hours_back, leftOut?.Count ?? 0);
                emptyPage = await WithOfflineLeadAsync(dataService, resolved.ServerId, windowEnd, emptyPage);
                return await WithEmptyWindowNoticeAsync(McpHelpers.WithDatabasesLeftOut(emptyPage, leftOut)!,
                    dataService, QueryWindowRelation.ProcedureStats, resolved.ServerId, requestedStart, nowUtc, "procedure_stats");
            }

            /* #4231: what the window ACTUALLY reached, from the SAME relation (v_procedure_stats) the ranking
               read above just used. One probe, shared with the Queries-tab grid. */
            var floor = await dataService.GetQueryWindowFloorAsync(QueryWindowRelation.ProcedureStats, resolved.ServerId, requestedStart, nowUtc);
            var effectiveStart = EffectiveWindowStart(floor, requestedStart);
            var truncated = IsWindowTruncated(floor, requestedStart);

            /* #2320: same attributed-CPU disclosure as the queries tool — one shared computation, one
               nowUtc backing aggregate and ratio, same concurrent independent reads. */
            var cpuAggregateTask = dataService.GetCpuWindowAggregateAsync(resolved.ServerId, requestedStart, nowUtc);
            var propertiesTask = dataService.GetLatestServerPropertiesAsync(resolved.ServerId);
            await Task.WhenAll(cpuAggregateTask, propertiesTask);
            var cpuAggregate = await cpuAggregateTask;
            var properties = await propertiesTask;
            /* The core count is what the server is given: on an Azure SQL Database the stored cpu_count is the schedulers it can see,
               which can be more than its vCores, so this divides by its vcore_count, or omits the ratio for a DTU-model objective or
               an elastic pool (see CpuAttribution). */
            var attribution = CpuAttribution.Compute(
                rows.Sum(r => r.TotalCpuMs) / 1000.0,
                requestedStart, nowUtc,
                cpuAggregate.SampleCount, cpuAggregate.FirstSample, cpuAggregate.LastSample, cpuAggregate.AvgSqlCpuPercent,
                properties?.EngineEdition, properties?.CpuCount ?? 0, properties?.VcoreCount);

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                full_name = r.FullName,
                tag = tagScope.TagOfObject(r.DatabaseName, r.SchemaName, r.ObjectName),
                object_type = r.ObjectType,
                sql_handle = r.SqlHandle,
                plan_handle = r.PlanHandle,
                execution_count = r.TotalExecutions,
                total_cpu_ms = r.TotalCpuMs,
                total_elapsed_ms = r.TotalElapsedMs,
                avg_cpu_ms = Math.Round(r.AvgCpuMs, 2), // #8572
                avg_elapsed_ms = Math.Round(r.AvgElapsedMs, 2),
                min_cpu_ms = r.MinCpuMs,
                max_cpu_ms = r.MaxCpuMs,
                min_elapsed_ms = r.MinElapsedMs,
                max_elapsed_ms = r.MaxElapsedMs,
                /* #2235: same lifetime-extremes flag as the queries tool. Mirrors Darling. */
                extremes_note = QueryStatExtremes.LifetimeExtremeNote(
                    r.TotalCpuMs, r.MaxCpuMs, r.TotalElapsedMs, r.MaxElapsedMs),
                avg_reads = Math.Round(r.AvgReads, 2),
                total_logical_reads = r.TotalLogicalReads,
                total_logical_writes = r.TotalLogicalWrites,
                total_physical_reads = r.TotalPhysicalReads,
                total_spills = r.TotalSpills
            });

            var leftOutWithoutRows = DroppedDatabaseMark.WithoutRows(leftOut, rows.Select(r => (string?)r.DatabaseName));
            return WithTagFilter(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4231: what was served, beside what was asked for — procedure_stats is raw-only (no rollup
                   fallback), so a young install or a window older than the archive keeps can serve less than hours_back
                   with nothing else on the payload saying so. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((nowUtc - effectiveStart).TotalHours, 1),
                window_truncated = truncated,
                truncation_note = truncated
                    ? "The window reaches further back than this server's raw procedure_stats retains (or this server has been monitored for less time than that), so the older part of it was not read."
                    : null,
                cpu_attribution = new
                {
                    ranked_cpu_seconds = attribution.RankedCpuSeconds,
                    sql_cpu_seconds_in_window = attribution.SqlCpuSecondsInWindow,
                    attributed_cpu_ratio = attribution.AttributedCpuRatio,
                    note = attribution.Note
                },
                /* #5633 review (finding D): null when the read left no database out. */
                databases_left_out = DatabasesLeftOut.Named(leftOutWithoutRows),
                databases_left_out_count = DatabasesLeftOut.Count(leftOutWithoutRows),
                databases_left_out_note = DatabasesLeftOut.Note(leftOutWithoutRows),
                procedures = result
            }, tagScope.Named, node =>
            {
                if (node["procedures"] is JsonArray procedureRows)
                {
                    DroppedDatabaseMark.Mark(procedureRows, rows.Select(r => (string?)r.DatabaseName).ToList(), droppedDatabases);
                }

                /* True when the window held more procedures than top; the page is the heaviest top of them. */
                node["truncated"] = moreThanTop;
            });
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_top_procedures_by_cpu", ex);
        }
    }

    /// <summary>
    /// Serializes a payload and, only when a tag shaped the read, adds a <c>tag_filter</c> member naming it: the tag as the caller gave it,
    /// or <c>untagged</c> (the twin of Darling's #5984 payload member). A call without a tag is unchanged.
    /// </summary>
    internal static string WithTagFilter(object payload, string? tagName, Action<JsonObject>? shape = null)
    {
        if (tagName is null && shape is null)
        {
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
        }

        var node = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        /* #7725: a caller shaping of the object (the dropped-database mark on the rows) before the tag member is added. */
        shape?.Invoke(node);
        if (tagName is not null)
        {
            node["tag_filter"] = tagName;
        }

        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #4198: the default page's <c>query_text</c> preview length. Mirrors
    /// <c>DarlingMcpDataTools.QueryTextPreviewLength</c> -- see that constant's remarks for why 400.
    /// </summary>
    private const int QueryTextPreviewLength = 400;

    /// <summary>
    /// #6181: Lite's twin of Darling's first-interval answer for a Query Store top read that found nothing; null when a Query Store
    /// sample was ever stored or the health state is unknown or off, so the caller keeps its own text.
    /// </summary>
    private static async Task<string?> FirstIntervalStatusAsync(
        LocalDataService dataService, int serverId, string serverName, string? databaseName)
    {
        try
        {
            if (await dataService.HasAnyQueryStoreStatAsync(serverId))
            {
                return null;
            }
        }
        catch (Exception)
        {
            return null;
        }

        var message = await McpRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(dataService, serverId, serverName, databaseName);
        return message is null ? null : McpHelpers.Status("unavailable", message);
    }

    [McpServerTool(Name = "get_query_store_top"), Description("Cost-ranked top Query Store queries (heaviest first), not time-ordered. Requires Query Store enabled on target databases. window_truncated marks a window floor, not a page cut (no limit changes it), because stored history can be shorter than asked; effective_start / effective_hours_back give the reach actually served. truncated says top or the 32 KB budget cut rows, budget_truncated the budget alone. <<GUIDE>> Gets expensive queries from Query Store (persistent, survives restarts). Best for: historical analysis, queries no longer in plan cache. Requires Query Store enabled on target databases. Supports database and module filtering. Rows are per Query Store execution outcome (execution_type: Regular, Aborted, Exception): a plan with aborted executions returns one row per outcome, each with its own counts and averages. The execution_type filter keeps one outcome, and module_name keeps one module: the exact, case-sensitive schema-qualified name the collector records (get_top_procedures_by_cpu's full_name; Adhoc for ad-hoc statements, Unknown for an object it could not resolve), applied after interval deduplication and before ranking. When a filter matches nothing but the same read without the filters has rows, the answer is empty (a measured zero), not a Query Store precondition; a module_name miss also carries the window read (effective_start, effective_hours_back, window_truncated) as hints. query_text is a 400-character preview by default (query_text_truncated marks a cut row); full_text=true returns each row's whole statement. The page is also capped at the shared ~32 KB response budget, heaviest rows kept. truncated says rows were left out, by the top cap or by the budget; budget_truncated and budget_note are the budget cut alone, and budget_note says how many fit (window_truncated stays the window floor)." + McpHelpers.WindowTruncatedDescription)]
    public static async Task<string> GetQueryStoreTop(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of top queries. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Filter by Query Store execution outcome: Regular, Aborted, or Exception.")] string? execution_type = null,
        [Description("Exact schema-qualified module name, as get_top_procedures_by_cpu returns it in full_name (e.g. dbo.usp_ProcessOrder). Case-sensitive; applied before ranking. Ad-hoc statements are Adhoc.")] string? module_name = null,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        [Description(QueryTagReadScope.ParameterDescription)] string? tag = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #9195: the call's read lock wait and phases, for the slow-read line the finally block writes. */
        using var lockWaits = ReadLockWaitTally.Begin();
        /* #9195: the profile files this call writes when DuckDbReadProfile is on, named on the slow-read line. */
        using var profiles = DuckDbProfileTrail.Begin();
        var phases = new ReadPhaseSplit();
        /* #9423: this read keeps a phase split, so the slow-call row stores its hot against archive figures. */
        lockWaits.MarkSplitKept();
        try
        {
            /* #5992: the query tag filter. A name no tag carries is an empty answer that says so. */
            var tagScope = await phases.TimeAsync("tag scope", () => dataService.GetQueryTagReadScopeAsync(resolved.ServerId, tag));
            if (tagScope.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadScope.UnknownTagMessage(tagScope.Requested!));
            }

            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var topError = McpHelpers.ValidateTop(top, "top");
            if (topError != null) return topError;
            /* A closed set, refused by name rather than applied (#3541 A13): an unknown outcome can never match,
               and the empty answer under it would read as "no such executions". Downstream filters on the
               canonical spelling, which is how the collector stores it. */
            var executionTypeError = McpHelpers.ValidateChoice(execution_type, McpHelpers.QueryStoreExecutionTypes, "execution_type");
            if (executionTypeError != null) return executionTypeError;
            execution_type = string.IsNullOrWhiteSpace(execution_type)
                ? null
                : McpHelpers.QueryStoreExecutionTypes.First(t => string.Equals(t, execution_type.Trim(), StringComparison.OrdinalIgnoreCase));

            module_name = string.IsNullOrWhiteSpace(module_name) ? null : module_name;

            var nowUtc = windowEnd;
            var requestedStart = nowUtc.AddHours(-hours_back);
            /* Read for top + 1 queries: the extra row is the observed signal that the window held more queries than top, and the first
               top are the same rows in the same order. */
            /* #10959: how far this server's clock runs ahead when that sent the read past its collection-time floor. */
            TimeSpan? clockAhead = null;
            var rows = await phases.TimeAsync("top read", () => dataService.GetQueryStoreTopQueriesAsync(
                resolved.ServerId, hours_back, top + 1,
                databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name },
                asOfUtc: windowEnd,
                executionType: execution_type,
                moduleName: module_name,
                tags: tagScope,
                onClockAhead: ahead => clockAhead = ahead));
            var moreThanTop = rows.Count > top;
            if (moreThanTop) rows = rows.GetRange(0, top);

            /* #4231 (Lite's twin of Darling's #2364): what the window ACTUALLY reached. rows above are the top
               N by COST, so their timestamps say nothing about how far back the read went. query_store_stats
               has no rollup fallback (the only one that keeps query_id/plan_id would approach raw's own size),
               so the honest move is to report what was served rather than echo what was asked for. Deliberately
               unfiltered: the floor is a property of the tier, not narrowed by database/execution_type/module. */
            var floor = await phases.TimeAsync("window floor", () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, resolved.ServerId, requestedStart, nowUtc));
            var effectiveStart = EffectiveWindowStart(floor, requestedStart);
            var truncated = IsWindowTruncated(floor, requestedStart);

            /* #6074: every empty answer below is also read against the database's newest query_store_health row: when Query
               Store is not READ_WRITE there, the answer says so and names get_query_store_health. The ladder is unchanged. */
            async Task<string> EmptyAnswerAsync()
            {
                if (tagScope.Active)
                {
                    return McpHelpers.Status("empty", $"No Query Store query on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'. The tag filter was applied in SQL before the top-{top} ranking.");
                }

                /* A filter that matched nothing is an answer, not a missing collection. Most queries never abort,
                   so an Aborted or Exception filter is empty far more often than not, and falling through to the
                   chain below ended at "Query Store may not be enabled" -- false, whenever the same read without
                   the filter has rows. One existence test of the unfiltered window tells the two apart
                   (QueryStoreWindowHasRowsAsync: the top read at top 1 with a fill that ranks until it finds a
                   showable group, since a bounded top-1 page is empty under enough WAITFOR groups); it runs only
                   on this path.
                   module_name (#4057) is the same case and takes the same test: a module that did not run in the
                   window is a measured zero whenever the read without the filters has rows. */
                if ((execution_type != null || module_name != null)
                    && await dataService.QueryStoreWindowHasRowsAsync(resolved.ServerId, hours_back, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name }, asOfUtc: windowEnd))
                    return module_name is null
                        ? McpHelpers.QueryStoreExecutionTypeEmpty(execution_type!, hours_back, database_name)
                        /* The module miss hands back the window it read: "did not run" is a claim about that
                           window, and the raw tier may not reach the whole of the one asked for. */
                        : McpHelpers.QueryStoreModuleEmpty(module_name, execution_type, hours_back, database_name, truncated, new
                        {
                            effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                            effective_hours_back = Math.Round((nowUtc - effectiveStart).TotalHours, 1),
                            window_truncated = truncated
                        });

                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_store")
                    /* #2546: the sentence below GUESSES ("may not be enabled"), and it had to, because the
                       read had no way to find out. The store has known all along — query_store_health
                       records actual_state per database every hour for exactly this purpose. Asking it turns
                       a hedge into a fact plus the ALTER DATABASE that fixes it, and it answers for the
                       database this read was scoped to rather than for the server's most flattering one. */
                    ?? await McpRuntimePrecondition.QueryStoreStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, database_name)
                    /* And the collector's own last run, for the case Query Store is on and the collector is
                       the thing that cannot read it. */

                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_store")
                    /* #6181: a server just added stores no Query Store row until its first interval closes. When none was
                       ever stored but Query Store is READ_WRITE and the collector's last run succeeded, say that instead of
                       "may not be enabled". */
                    ?? await FirstIntervalStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, database_name)
                    /* #6226 (Darling's twin): the collector ran in the window and stored nothing, so nothing executed: empty, not a gap. */
                    ?? EmptyCollectorRan(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "query_store", hours_back, asOfUtc: windowEnd),
                        "query_store", hours_back, "Query Store intervals", database_name, McpHelpers.QueryStoreNoIntervalInWindow)
                    ?? McpHelpers.Status("unavailable", "No Query Store data available. Query Store may not be enabled on target databases.");
            }

            /* #10959: an empty answer from a server whose clock runs ahead still says so: a read that did not move its floor would have dropped the
               rows that clock puts later than their collection, so a caller reading "nothing" sees why that may be wrong. */
            if (rows.Count == 0)
                return WithClockAheadNote(await WithEmptyWindowNoticeAsync(
                    await McpRuntimePrecondition.WithQueryStoreNotWritingHintAsync(
                        await EmptyAnswerAsync(), dataService, resolved.ServerId, resolved.DisplayName, database_name),
                    dataService, QueryWindowRelation.QueryStoreStats, resolved.ServerId, requestedStart, nowUtc, "query_store_stats"), resolved.DisplayName, clockAhead);

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                query_id = r.QueryId,
                plan_id = r.PlanId,
                query_hash = r.QueryHash,
                tag = tagScope.TagOfHash(r.QueryHash),
                query_plan_hash = r.QueryPlanHash,
                execution_type = r.ExecutionTypeDesc,
                module_name = r.ModuleName,
                execution_count = r.TotalExecutions,
                avg_duration_ms = Math.Round(r.AvgDurationMs, 2), // #8902: two places, as get_top_queries_by_cpu writes it
                avg_cpu_ms = Math.Round(r.AvgCpuTimeMs, 2),
                avg_logical_reads = Math.Round(r.AvgLogicalReads, 2),
                avg_logical_writes = Math.Round(r.AvgLogicalWrites, 2),
                avg_physical_reads = Math.Round(r.AvgPhysicalReads, 2),
                avg_rowcount = Math.Round(r.AvgRowcount, 2),
                last_execution_time = McpHelpers.FormatUtcInstant(r.LastExecutionTime),
                query_text = full_text ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, QueryTextPreviewLength),
                query_text_truncated = !full_text && r.QueryText != null && r.QueryText.Length > QueryTextPreviewLength
            });

            var topJson = WithTagFilter(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4231: what was served, beside what was asked for — hours_back alone is a request echoed
                   back as though it described the data. Same keys, same meaning as Darling's get_query_store_top. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((nowUtc - effectiveStart).TotalHours, 1),
                window_truncated = truncated,
                truncation_note = truncated
                    ? "The window reaches further back than this server's raw query_store_stats retains (or this server has been monitored for less time than that), so the older part of it was not read. This tool reads the raw tier only: no rollup carries query_id or plan_id, and plan identity is what it exists to return."
                    : null,
                queries = result
            }, tagScope.Named);

            /* `truncated` is true when the window held more queries than top. #6131: the page is also capped under the shared
               response budget (top 200 measured 177 KB on the Darling twin, which has the same shape). The rows are heaviest first,
               so the cut drops the lightest; budget_truncated and budget_note are that cut alone, and `truncated` is true for either.
               The window floor keeps window_truncated and its own note. */
            var topPayload = System.Text.Json.Nodes.JsonNode.Parse(topJson)!.AsObject();

            /* #7675: rows read from a Query Store in the ERROR state are old and nothing says so; the answer names the database. */
            if (await phases.TimeAsync("database state", () => McpRuntimePrecondition.QueryStoreErrorNoteAsync(
                    dataService, resolved.ServerId, database_name, rows.Select(r => r.DatabaseName))) is { } storeErrorNote)
            {
                topPayload[McpRuntimePrecondition.QueryStoreErrorNoteKey] = storeErrorNote;
            }

            /* #10959 (Darling's twin): the server's clock runs more than a day ahead of the store's, so its read's collection-time floor moved down by that skew. */
            if (clockAhead is { } clockAheadBy)
            {
                topPayload["clock_ahead_note"] = LocalDataService.QueryStoreClockAheadNote(resolved.DisplayName, clockAheadBy);
            }

            topPayload["truncated"] = moreThanTop;
            return McpResponseBudget.CapArray(
                topPayload, "queries", "heaviest first", "queries", null, McpResponseBudget.DefaultBytes, "budget_truncated", "budget_note",
                (kept, count) => kept["truncated"] = moreThanTop || count < rows.Count);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_store_top", ex);
        }
        finally
        {
            ReportSlowQueryStoreTopRead(resolved.DisplayName, resolved.ServerId, phases, lockWaits, profiles);
        }
    }

    /// <summary>
    /// #9195: one Information line when a <c>get_query_store_top</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>,
    /// the way the facts read says it. The line gives the time of each phase in the order it ran, the wait for the store's read
    /// lock added up over every connection the call opened, and the time the archive span reads took. The lock wait and the
    /// archive span are inside the phases, not beside them, and "other" is what no phase accounts for (the empty-answer checks).
    /// </summary>
    private static void ReportSlowQueryStoreTopRead(string serverName, int serverId, ReadPhaseSplit phases, ReadLockWaitTally lockWaits, DuckDbProfileTrail profiles)
    {
        var total = phases.Total;
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        AppLogger.Info("McpQueryTools",
            $"Query Store top read took {(long)total.TotalMilliseconds} ms for {serverName} (server {serverId}): " +
            $"{lockWaits.DescribeLockWait()}, archive span {(long)lockWaits.ArchiveSpan.TotalMilliseconds} ms (both inside the phases), {phases.Describe(total)}{profiles.Describe()}");
    }

    /// <summary>
    /// #4198: query_text is this tool's own wide field - up to 50 rows of numeric columns plus a full,
    /// unbounded Query Store text each measured 211 KB at default arguments on a busy production store (the
    /// Darling twin's own measurement; the read and its payload shape are identical). Previewed to this
    /// length per row at default (<c>full_text: true</c> opts back in), the same preview-plus-opt-in shape
    /// <c>get_store_query_stats</c> uses for its own <c>full_text</c>. Named apart from get_query_store_top's
    /// preview constant in this class; the Darling twin is
    /// <c>DarlingMcpQueryStoreRegressionTools.QueryTextPreviewLength</c>.
    /// </summary>
    private const int RegressionsQueryTextPreviewLength = 240;

    /// <summary>#10848 review: the <c>compiled_parameters_note</c> of a call whose recent-plan read threw. No exception text: it goes to the log.</summary>
    internal const string RecentPlanReadFailedNote = "compiled_parameters is null on every row: the recent-plan read failed. See the application log.";

    [McpServerTool(Name = "get_query_store_regressions"), Description("Finds queries whose Query Store performance got WORSE: recent window (hours_back) vs a fixed 7-day baseline before it. get_query_store_top ranks EXPENSIVE, this ranks CHANGED. Gated: average CPU regressed over 25%. Timeouts or errors that rose also qualify (regression_reason). duration_regression_percent and severity are null, not 0%, when their baseline is 0. additional_duration_ms is the ranking key. empty: no regression, or nothing yet in the baseline window. unavailable: no baseline exists yet. not_collected: this server's engine cannot run Query Store. <<GUIDE>> Finds queries whose Query Store performance got WORSE, by comparing each (database, query_id) group's per-execution cost inside a recent window against its baseline - a FIXED 7-day lookback ending at that window's start (before this it was every capture EVER collected before the window, so its cost tracked how much history the store still retained rather than the window asked for, and the comparison period silently grew on a server with more retention). baseline_start and baseline_end name the period the baseline asks for, and effective_start with truncation_note say where the store's data really starts, so read them to know what was compared. A store that starts inside the baseline holds only part of it, and one that starts at or after baseline_end has a baseline with no hours, so timeouts and errors are flagged on recent runs alone, and cost only against an interval that ran before baseline_end and was collected after it. A regression against something older than the baseline lookback is not caught. Returns baseline vs recent duration and CPU with the regression percent for each (logical reads are not reported), and beside them the Aborted (timeouts, cancels) and Exception (errors) runs of the same query: for each group the run count, the CPU and duration per execution, and the count per hour, for the baseline and the recent window (the two differ in length, so compare the per-hour figures), the execution-count-weighted extra duration (the ranking key: a 5 ms regression executed a million times outranks a 5-second one executed twice), the plan counts on both sides, and a duration-driven severity band. get_query_store_top answers what is EXPENSIVE; the most expensive query is usually the one that always was. This answers what CHANGED. Rows are kept where Regular average CPU regressed by more than 25% and the query added at least 1 s of CPU over the recent window (its recent runs times the rise in its CPU per run), so a few runs of a cheap query are not listed while one run of a job that got much more expensive is (regression_reason cost), or where the Aborted rate per hour (timeouts) or the Exception rate per hour (errors) in the recent window is at least twice the baseline's, or nonzero where the baseline had none, with at least 3 such runs in the recent window - so a query whose timeouts rose is listed even if its Regular CPU fell, and one 30 s timeout among a thousand fast runs, which barely moves an average, is not hidden. regression_reason is cost, timeouts, errors or a comma-separated combination. Failure-only rows are listed after the cost rows and take at most a third of the limit (more only if cost rows leave room), so a flood of errors cannot push the cost rows out; their severity is HIGH when the rate is at least five times the baseline's (or the baseline had none) and MEDIUM otherwise, never CRITICAL. Cost compares Regular runs only: blending Aborted runs in would hide them. A regression percent whose BASELINE side is 0 has no denominator and is returned as null, with the reason under undefined_percents - never as 0, which would read as no change when the truth is the largest possible one; compare the two absolute figures instead. The ranking key is the absolute, execution-weighted duration delta, which exists whether or not a ratio does, so a null percent never sorts as 0. severity is banded from the duration percent (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW) and is null when that percent is. A cost row that added under 1 minute of duration over the window (additional_duration_ms) AND under 1 second per run (recent_duration_ms minus baseline_duration_ms) reads LOW whatever its percent, and stays listed. Both sides are WEIGHTED per execution (the summed cost divided by the summed executions, so a busy interval counts for what it ran, not an average of the interval averages), over Regular executions only. Each row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue text exactly as SQL Server writes it, such as (42) or N'abc', never converted) and compiled_parameters_plan_id, taken from the plan that (database, query_id) group ran under last in the recent window (a tie goes to the higher plan_id), so the query can be run with those values. compiled_parameters is null when that plan has no parameter list, is not stored or is withheld, or gives one parameter two values, and compiled_parameters_plan_id still names the plan then. A null compiled_parameters_plan_id means no plan for the group was in reach of the window. It is also null on every row when the recent-plan read failed, and then compiled_parameters_note says the read failed. A local variable of a procedure is in the query text's list but not in the plan's ParameterList, so it has no entry and no value. mcp.dataDetail applies: maskLiterals replaces the values, metadataOnly withholds them, and the names stay. Lite keeps no plan text of its own, so the values come from that recent plan, fetched live from the monitored instance (one connection, one query per database, one 3 s budget for the whole call). compiled_parameters is null when the fetch is not possible: the budget ran out, the server is unreachable, Query Store is off in a database or the plan was purged, or mcp.dataDetail is metadataOnly, which withholds the values and so makes no fetch. Then compiled_parameters_plan_id still names the plan and compiled_parameters_note says why. The regression rows always return.")]
    public static Task<string> GetQueryStoreRegressions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Size of the RECENT window, in hours back from now. Everything collected before it is the baseline. Default 24.")] int hours_back = 24,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum rows to return, worst first. Default 30, sized to keep a default call under the shared response budget. Read truncated to know whether the window held more.")] int limit = 30,
        [Description("Return each row's full query text instead of a 240-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        McpDataDetailSetting? dataDetail = null) =>
        GetQueryStoreRegressionsAsync(
            dataService, serverManager, server_name, hours_back, database_name, limit, full_text, as_of,
            dataDetail?.Mode ?? McpDataDetail.Full, fetch: null, McpQueryStoreLivePlans.Budget);

    /// <summary>
    /// The body of <c>get_query_store_regressions</c>. <paramref name="fetch"/> is the live Query Store plan fetch (null: the one for the
    /// resolved server) and <paramref name="liveBudget"/> its one budget for the whole call (#10842). <paramref name="livePlanCache"/> is
    /// the cache of fetched plans' values (#11245): null means the process-wide one when the call fetches from its own server, and a
    /// private empty one when a caller passes its own <paramref name="fetch"/>, so a test's fetch never reads another test's values.
    /// </summary>
    internal static async Task<string> GetQueryStoreRegressionsAsync(
        LocalDataService dataService, ServerManager serverManager, string? server_name, int hours_back, string? database_name, int limit,
        bool full_text, string? as_of, McpDataDetail dataDetail, LiveQueryStorePlanFetch? fetch, TimeSpan liveBudget,
        Func<Task<Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>>>? readRecentPlans = null,
        LivePlanValueCache? livePlanCache = null, Func<EarlyLivePlanFetch?>? startEarlyFetch = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #11245: the call's read lock wait and phases, for the slow-read line the finally block writes, as get_query_store_top keeps them. */
        using var lockWaits = ReadLockWaitTally.Begin();
        var phases = new ReadPhaseSplit();
        EarlyLivePlanFetch? earlyFetch = null;
        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit);
            if (validation != null) return validation;

            /* #11245: the live fetch's first connection opens now, beside the store reads below, so its cold login (an empty pool on the
               first call after start) is not added to the call after them. The field's cold live plan fetch phase took 1,774 ms,
               and the open is part of it. Not for metadataOnly, which makes no
               fetch, and not when a test's own fetch answers it. A call that needs no fetch (no rows, or every plan cached) disposes it
               unused in the finally block, and a connection that cannot open fails the fetch later, as it always did. */
            if (dataDetail != McpDataDetail.MetadataOnly && fetch is null)
                earlyFetch = startEarlyFetch is not null ? startEarlyFetch() : McpQueryStoreLivePlans.StartForServer(serverManager, resolved.ServerName);

            /*
                Over-fetch by one. Comparing the row count to the cap reports truncation for a server that
                happens to have exactly `limit` regressions and nothing more, which is a false positive in
                the one field whose whole reason for existing is that the cap should not have to be inferred.
            */
            var databases = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            var windowStart = windowEnd.AddHours(-hours_back);
            var baselineStart = windowStart.AddDays(-LocalDataService.BaselineLookbackDays);
            /* #6654: with no database named, the read leaves out the databases the server DROPPED (named by an earlier database_states
               snapshot, absent from the newest), as get_top_procedures_by_cpu does (#5633 item 4); the names ride the payload. */
            var droppedDatabases = databases is null
                ? await phases.TimeAsync("dropped databases", () => dataService.GetDroppedDatabasesAsync(resolved.ServerId, asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : windowEnd, windowStartUtc: baselineStart))
                : null;
            var leftOut = DatabasesLeftOut.Distinct(droppedDatabases);
            /* #6750: the store's data start, probed once. The window notice below reports it as effective_start, and the read divides
               each per-hour rate by the hours from it, so the two cannot disagree. */
            var floor = await phases.TimeAsync("window floor", () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, resolved.ServerId, baselineStart, windowEnd));
            /* #9362: the read also answers the coverage facts the empty answer needs (for database_name when one is named), so an
               empty answer makes no second pass over the archive for them. */
            var (rows, readHasBaseline, readHasRecent) = await phases.TimeAsync("regressions read", () => dataService.GetQueryStoreRegressionsWithCoverageAsync(
                resolved.ServerId, hours_back, limit + 1, databases, asOfUtc: windowEnd, excludedDatabases: droppedDatabases?.ToList(),
                dataStartUtc: EffectiveWindowStart(floor, baselineStart)));

            /* #4966: where this server's query_store_stats start, checked against the EARLIER of the two windows this
               tool compares — the baseline's start, not the recent window's: a store that began inside the baseline
               compares against a shorter baseline than baseline_is names, and nothing else on the payload says so.
               The probe reads v_query_store_stats, the view both sides of the comparison read, and is unfiltered by
               database_name (the floor is a property of the table). Read ahead of the empty answers, which carry it
               too: "no query regressed" over a baseline the store only partly holds is not a true negative. */
            var notice = await phases.TimeAsync("window notice", () => WindowNoticeAsync(
                () => Task.FromResult(floor),
                baselineStart, windowEnd, "query_store_stats",
                tailFor: effectiveStart => QueryStoreRegressionRules.GapSentence(effectiveStart, baselineStart) + " " + QueryStoreRegressionRules.TailFor(effectiveStart, windowStart),
                emptyAnswer: rows.Count == 0,
                /* #11924: one slack for every window length, live and as_of, as Darling's twin reads. */
                slack: QueryStoreRegressionRules.WindowFloorSlack));

            if (rows.Count == 0)
                return McpHelpers.WithDatabasesLeftOut(
                    await EmptyRegressionsAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, notice, databases, floor, baselineStart, !string.IsNullOrWhiteSpace(as_of), readHasBaseline, readHasRecent), leftOut)!;

            var truncated = rows.Count > limit;
            var shownRows = rows.Take(limit).ToList();

            /* #10842: each shown row's compiled parameters, from the plan its group ran under last in the recent window. One store read for
               the page. A failed read costs the field, never the rows: the field is null, and compiled_parameters_note says the read failed
               (#10848 review), so a null is not read as "the plan has no parameter list". */
            Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>? recentPlans = null;
            string? compiledParametersNote = null;
            try
            {
                recentPlans = await phases.TimeAsync("recent plans", () => readRecentPlans?.Invoke() ?? dataService.GetQueryStoreRecentPlansAsync(
                    resolved.ServerId, shownRows.Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList(), hours_back, windowEnd));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                AppLogger.Warn("McpQueryTools", $"#10842 the recent-plan read failed; compiled_parameters is null on every row: {ex.Message}");
                compiledParametersNote = RecentPlanReadFailedNote;
            }

            /* #10842: Lite's store holds no Query Store plan text, so a row whose recent plan has none gets it live from the monitored
               instance: one connection, one query per database, one budget for the call. A failed or late fetch costs those rows their
               values (the note says why), never the rows. metadataOnly withholds the values, so it makes no round trip for them. */
            if (recentPlans is { Count: > 0 })
            {
                if (dataDetail == McpDataDetail.MetadataOnly)
                {
                    if (recentPlans.Values.Any(p => string.IsNullOrEmpty(p.PlanXml)))
                        compiledParametersNote = McpQueryStoreLivePlans.SkippedNote;
                }
                else
                {
                    compiledParametersNote = await phases.TimeAsync("live plan fetch", () => McpQueryStoreLivePlans.FillMissingAsync(
                        recentPlans, fetch ?? earlyFetch?.Fetch ?? McpQueryStoreLivePlans.ForServer(serverManager, resolved.ServerName), liveBudget,
                        livePlanCache ?? (fetch is null ? LivePlanValueCache.Shared : new LivePlanValueCache(LivePlanValueCache.MaxBytes)), resolved.ServerName));
                }
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* The window floor, always present (false and null when the store covered the baseline). No
                   effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                   for the window floor (McpPayloadContractCensusTests), so the reach is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                database_name,
                /* A fixed lookback ending at the recent window's start, not "every capture ever collected
                   before it" - the baseline no longer grows with retention (Lite's twin of Darling's #4195). */
                baseline_start = baselineStart.ToString("o"),
                baseline_end = windowStart.ToString("o"),
                baseline_is = $"Query Store captures from baseline_start to the recent window's start ({LocalDataService.BaselineLookbackDays} days)",
                gate = "Regular average CPU regressed by more than 25% and the rise in CPU per run times the recent runs added at least 1 s of CPU over the window (cost), or the recent Aborted (timeouts) or Exception (errors) rate per hour is at least twice the baseline's (or nonzero where the baseline had none) with at least 3 such runs",
                /* #6128: every regression that passed the gate, whatever limit asked for; returned_count is this page. */
                regression_count = Math.Max(rows[0].TotalCount, rows.Count),
                returned_count = Math.Min(rows.Count, limit),
                truncated,
                regressions = shownRows.Select(r => RegressionRowJson(r, full_text, recentPlans)),
                /* #10842: why a row's compiled_parameters is null when the live fetch could not give it; null when nothing needs saying. */
                compiled_parameters_note = compiledParametersNote,
                /* #6654: the dropped databases this read left out, in the words get_top_procedures_by_cpu uses. */
                databases_left_out = DatabasesLeftOut.Named(leftOut),
                databases_left_out_count = DatabasesLeftOut.Count(leftOut),
                databases_left_out_note = DatabasesLeftOut.Note(leftOut),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_store_regressions", ex);
        }
        finally
        {
            earlyFetch?.Dispose();
            ReportSlowQueryStoreRegressionsRead(resolved.DisplayName, resolved.ServerId, hours_back, phases, lockWaits, earlyFetch);
        }
    }

    /// <summary>
    /// #11245: one Information line when a <c>get_query_store_regressions</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>,
    /// the way <c>get_query_store_top</c> writes its own: the time of each phase in the order it ran (the dropped-database and window
    /// floor probes, the regressions read with its per-query compare and text, the window notice, the recent-plan lookup of the page's
    /// rows and the live plan fetch) and the store's read lock wait added up over the call. When the live fetch's first connection was opened
    /// early, the line ends with how long that open took and how long the fetch waited for it, so the open is seen apart from the reads. "other" is what no phase accounts for.
    /// </summary>
    private static void ReportSlowQueryStoreRegressionsRead(string serverName, int serverId, int hoursBack, ReadPhaseSplit phases, ReadLockWaitTally lockWaits, EarlyLivePlanFetch? earlyFetch)
    {
        var total = phases.Total;
        if (total <= ReadLockWaitTally.SlowReadThreshold) return;

        AppLogger.Info("McpQueryTools",
            $"Query Store regressions read took {(long)total.TotalMilliseconds} ms for {serverName} (server {serverId}, {hoursBack} hours): " +
            $"{lockWaits.DescribeLockWait()}, {phases.Describe(total)}{(earlyFetch is null ? "" : ", " + earlyFetch.Describe())}");
    }

    /// <summary>
    /// #4198: the reader's ms/percent/read figures come straight off an <c>AVG()</c> over microsecond
    /// integers, so most rows serialize with a long, meaningless decimal tail (a double's round-trip
    /// representation, not a display one) - real weight across ten numeric fields on up to 30 rows. Rounded
    /// to 2 decimal places here, at the JSON edge only; every existing pin uses whole-number fixtures that
    /// round trip unchanged.
    /// </summary>
    private static double Round(double value) => Math.Round(value, 2);

    private static double? Round(double? value) => value is null ? null : Math.Round(value.Value, 2);

    /// <summary>One regression row. The Regular figures are always there. Each of the Aborted and Exception groups always carries its
    /// counts, so a 0 reads as none; its CPU and duration per execution are left out of a side with no runs (there is no figure to
    /// show), and its runs per hour only on a row whose reason names it, where they are the figure the reason was judged on (#6268,
    /// Darling's #5506). Logical reads are not reported. Darling's twin builds the same row.</summary>
    private static Dictionary<string, object?> RegressionRowJson(
        QueryStoreRegressionRow r, bool full_text,
        Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>? recentPlans = null)
    {
        var row = new Dictionary<string, object?>
        {
            ["database_name"] = r.DatabaseName,
            ["query_id"] = r.QueryId,
            /* Banded from the duration percent by the SQL's CASE, whose ELSE is 'LOW' - which for a cost row with NO duration
               ratio is a verdict about a number that does not exist. Null there (#3541 A12). */
            ["severity"] = r.DurationRegressionPercent is null && r.RegressionReason == "cost" ? null : r.Severity,
            /* #6268: why the row is listed: cost, timeouts, errors or a comma-separated combination. */
            ["regression_reason"] = r.RegressionReason,
            ["baseline_duration_ms"] = Round(r.BaselineDurationMs),
            ["recent_duration_ms"] = Round(r.RecentDurationMs),
            ["duration_regression_percent"] = Round(r.DurationRegressionPercent),
            ["baseline_cpu_ms"] = Round(r.BaselineCpuMs),
            ["recent_cpu_ms"] = Round(r.RecentCpuMs),
            ["cpu_regression_percent"] = Round(r.CpuRegressionPercent),
            /* Null percents, and why (#3541 A12): a 0 baseline has no ratio, and the reader used to
               publish that as 0 - "no change" - for the row that changed the most. */
            ["undefined_percents"] = UndefinedPercentNotes(r),
            /* The ranking key, and the one number that says whether this regression MATTERS. It is
               an absolute delta, so it exists for every row and a null ratio never sorts as 0. */
            ["additional_duration_ms"] = Round(r.AdditionalDurationMs),
            ["baseline_exec_count"] = r.BaselineExecCount,
            ["recent_exec_count"] = r.RecentExecCount,
            /* A plan count that moved between the two sides is the first thing to check: a query
               that regressed while gaining a plan is usually a plan-choice problem, not a data one. */
            ["baseline_plan_count"] = r.BaselinePlanCount,
            ["recent_plan_count"] = r.RecentPlanCount,
            ["baseline_regular_per_hour"] = Round(r.BaselineRegularPerHour),
            ["recent_regular_per_hour"] = Round(r.RecentRegularPerHour),
        };
        AddGroup(row, "aborted", r.Aborted, r.RegressionReason.Contains("timeouts", StringComparison.Ordinal));
        AddGroup(row, "exception", r.Exception, r.RegressionReason.Contains("errors", StringComparison.Ordinal));
        row["last_execution_time"] = McpHelpers.FormatUtcInstant(r.LastExecutionTime);
        row["query_text"] = full_text ? r.QueryTextSample : McpHelpers.TruncateStatement(r.QueryTextSample, RegressionsQueryTextPreviewLength);
        row["query_text_truncated"] = !full_text && r.QueryTextSample.Length > RegressionsQueryTextPreviewLength;
        /* #10861 item A: a group that HAS a recent plan names it whether or not values came out of it (Lite stores no plan text, and the
           live fetch can fail or be skipped, or the plan can hold no parameter list). A null plan id means only "no plan for the group
           in reach of the window". */
        LocalDataService.RecentQueryStorePlan? recent = null;
        var hasRecent = recentPlans is not null && recentPlans.TryGetValue((r.DatabaseName, r.QueryId), out recent);
        var compiled = hasRecent ? CompiledParameters(recent!) : null;
        row["compiled_parameters"] = compiled?.Values;
        row["compiled_parameters_plan_id"] = hasRecent ? recent!.PlanId : null;
        return row;
    }

    /// <summary>
    /// #10842: the compiled parameter values of a group's recent plan (<c>PlanInputComparison.CompiledValues</c>, the reader every plan
    /// compare uses), as parameter name to the <c>ParameterCompiledValue</c> text exactly as the plan writes it, with the plan's id.
    /// Null for a plan that is not stored or was withheld by the statement filter, one with no parameter list, and one that gives a
    /// parameter two values. A procedure's local variable is not in a plan's <c>ParameterList</c>, so it has no entry. Darling's twin
    /// answers the same way.
    /// </summary>
    internal static (Dictionary<string, string?> Values, long PlanId)? CompiledParameters(LocalDataService.RecentQueryStorePlan plan)
    {
        var values = plan.CompiledValues ?? PerformanceMonitor.Analysis.PlanInputComparison.CompiledValues(plan.PlanXml);
        if (values is not { Count: > 0 })
            return null;
        return (values.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal), plan.PlanId);
    }

    private static void AddGroup(Dictionary<string, object?> row, string name, QueryStoreRunGroup g, bool reasonNamesIt)
    {
        row["baseline_" + name + "_count"] = g.BaselineCount;
        row["recent_" + name + "_count"] = g.RecentCount;
        if (g.BaselineCount > 0)
        {
            row["baseline_" + name + "_cpu_ms"] = Round(g.BaselineCpuMs);
            row["baseline_" + name + "_duration_ms"] = Round(g.BaselineDurationMs);
        }
        if (g.RecentCount > 0)
        {
            row["recent_" + name + "_cpu_ms"] = Round(g.RecentCpuMs);
            row["recent_" + name + "_duration_ms"] = Round(g.RecentDurationMs);
        }
        if (reasonNamesIt)
        {
            row["baseline_" + name + "_per_hour"] = Round(g.BaselinePerHour);
            row["recent_" + name + "_per_hour"] = Round(g.RecentPerHour);
        }
    }

    /// <summary>
    /// Which of a row's two regression percents are undefined, and why (#3541 A12, contract rule 5). Each
    /// percent divides through <c>NULLIF(baseline, 0)</c>, so a NULL means the baseline side was 0 - there is
    /// no denominator, not no change - and the caller is pointed at the absolute pair it can still compare.
    /// Null when every percent is defined, so the common row carries no noise. Darling's twin builds the same
    /// sentences.
    /// </summary>
    private static List<string>? UndefinedPercentNotes(QueryStoreRegressionRow r)
    {
        List<string>? notes = null;
        /* #6268: a row listed only for timeouts or errors can have no Regular runs on one side, so there is no cost comparison:
           say so once instead of calling a missing side a zero baseline. */
        if (r.BaselineExecCount == 0 || r.RecentExecCount == 0)
        {
            return r.DurationRegressionPercent is null || r.CpuRegressionPercent is null
                ? new List<string> { "duration_regression_percent and cpu_regression_percent are null: there are no Regular runs in the " + (r.BaselineExecCount == 0 ? "baseline" : "recent") + " window, so this row has no cost comparison; it is listed for regression_reason." }
                : null;
        }

        void Note(string field, string baseline, string recent)
            => (notes ??= new List<string>()).Add(
                $"{field} is null: no_baseline, {baseline} is 0, so the ratio has no denominator; this is NOT 0% change. Compare {baseline} to {recent} directly.");

        if (r.DurationRegressionPercent is null) Note("duration_regression_percent", "baseline_duration_ms", "recent_duration_ms");
        if (r.CpuRegressionPercent is null) Note("cpu_regression_percent", "baseline_cpu_ms", "recent_cpu_ms");
        return notes;
    }

    /// <summary>
    /// What zero regressions actually means, which is four different things — word for word with Darling.
    /// <para>Only ONE of them is good news, and the other three look identical to it in a bare empty array.
    /// The dangerous one is a server whose entire collected history sits INSIDE the requested window: it has
    /// no BEFORE, so it can never show a regression however badly it regressed, and answering "no
    /// regressions" there is a confident wrong answer rather than a missing one.</para>
    /// <para>#5015: with a <c>database_name</c> filter, the server passing those questions is not enough. The same two
    /// questions are then asked of the filtered database alone, so a database with only one side collected gets the
    /// matching no-baseline or missing-window answer, naming it, and only a database with both sides is the all-clear.</para>
    /// </summary>
    private static async Task<string> EmptyRegressionsAsync(
        LocalDataService dataService, int serverId, string serverName, int hours_back, DateTime windowEnd, McpWindowNotice notice,
        string[]? databases, DateTime? floor, DateTime baselineStart, bool replay, bool readHasBaseline, bool readHasRecent) =>
        /* #7167: the all-clear rungs below are true negatives only while the server is being collected. */
        await OfflineInsteadOfEmptyAsync(
            dataService, serverId, windowEnd,
            await EmptyRegressionRungsAsync(dataService, serverId, serverName, hours_back, windowEnd, notice, databases, floor, baselineStart, replay, readHasBaseline, readHasRecent), windowEnd.AddHours(-hours_back));

    private static async Task<string> EmptyRegressionRungsAsync(
        LocalDataService dataService, int serverId, string serverName, int hours_back, DateTime windowEnd, McpWindowNotice notice,
        string[]? databases, DateTime? floor, DateTime baselineStart, bool replay, bool readHasBaseline, bool readHasRecent)
    {
        /* #10212: the engine gate first (permanent outranks fixable). The collector's newest run comes later, only where the window holds no
           measured answer: an all-clear or a missing side read from the window's rows is not replaced by today's run. Darling's twin does the same. */
        if (await McpEngineCapability.NotCollectedStatusAsync(dataService, serverId, serverName, "query_store", awsRdsKind: AwsRdsKind.None) is { } engineGap)
        {
            return engineGap;
        }

        /* The anchor is threaded in rather than resolved again: the coverage probe answers "does a BEFORE
           exist for this window", and a window it computed for itself would be a different one.
           #9362: with no database named, the read's own facts are the server-wide answer (the read folds them from the rows the
           probe reads), so there is no probe. With one named they are that database's, and the server-wide question is still
           asked once. */
        var (hasBaseline, hasRecent) = databases is null
            ? (readHasBaseline, readHasRecent)
            : await dataService.GetQueryStoreRegressionCoverageAsync(serverId, hours_back, asOfUtc: windowEnd);

        if (!hasBaseline && !hasRecent)
        {
            /* #10212: the window holds no measured answer, so the collector's newest run speaks first: a named skip (Query Store off, a refused
               grant) is asked before the window notice or the healthy-empty message. A replay skips it, as it skips the healthy-empty answer
               below, because the newest run describes the server now and not the window. Darling's twin. */
            if (!replay && await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, "query_store") is { } precondition)
            {
                return precondition;
            }

            /* #6877: a window that ENDS before the kept data starts (an as_of replay) is not a server that has stored nothing yet: when
               Query Store rows were being stored before the window, the window's data may have aged out. Say that, with the window-floor hints,
               and leave out the first-interval answer, which describes the server now and not the window. Twin of Darling's. */
            /* The window-floor probe is null for a window that ends before the data starts, so the oldest row is read here, as Darling's does. */
            floor = await dataService.GetOldestQueryStoreRowAsync(serverId);
            if (floor is DateTime kept && kept + TruncationSlack >= windowEnd
                && await dataService.CollectorStoredRowsAtOrBeforeAsync(serverId, "query_store", baselineStart + TruncationSlack))
            {
                notice = WindowNotice(kept, baselineStart, "query_store_stats");
                var inv = System.Globalization.CultureInfo.InvariantCulture;
                return McpHelpers.Status(
                    "unavailable",
                    $"This window ({baselineStart.ToString("MMM d", inv)} to {windowEnd.ToString("MMM d", inv)}) is older than this server's raw Query Store data, which starts {kept.ToString("MMM d", inv)}, so there is nothing to compare. This server was already being monitored before this window began, so the window's data may have been dropped by retention. "
                    + "get_collection_health shows whether the collector was running then.",
                    notice.AsHints());
            }

            /* #6181: Query Store on, collector healthy, first interval not closed yet: say so instead of "may be OFF". */
            return (await McpRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(
                        dataService, serverId, serverName, databases is { Length: 1 } ? databases[0] : null)
                    is { } firstInterval ? McpHelpers.Status("unavailable", firstInterval + (replay ? $" That is this server's state now, not as of {windowEnd:yyyy-MM-dd HH:mm}Z, the end of the requested window, which holds no Query Store sample." : "") + " There is nothing to compare yet, so this is not a report of zero regressions.") : null)
                /* #10212: query_store can finish a run with nothing to store, so a newest run that succeeded and a window with no rows is a true
                   negative: empty, as get_query_store_top answers it. Darling's twin. */
                ?? (!replay && await McpRuntimePrecondition.HealthyEmptyMessageAsync(dataService, serverId, serverName, "query_store", "Query Store intervals")
                    is { } healthyEmpty ? McpHelpers.Status("empty", healthyEmpty) : null)
                ?? McpHelpers.Status(
                    "unavailable",
                    $"No Query Store data has EVER been collected for {serverName}, so this is NOT a report of zero regressions: there is nothing to compare. Query Store may be OFF on this server's databases, which get_query_store_health will say; otherwise check that collection is running for this server.");
        }

        if (!hasBaseline)
        {
            return McpHelpers.Status(
                "unavailable",
                $"{serverName} has no Query Store capture in the {LocalDataService.BaselineLookbackDays}-day baseline window before this window, so there is no baseline to compare against and no regression can be detected however badly one regressed. This is NOT a clean bill of health. Either this server's whole collected history falls inside the last {CountText.Plural(hours_back, "hour")}, or it has none older than the baseline lookback yet.",
                notice.AsHints());
        }

        if (!hasRecent)
        {
            return McpHelpers.Status(
                "empty",
                $"{serverName} has Query Store history from before this window but nothing collected IN the last {CountText.Plural(hours_back, "hour")}, so there is a recent side missing rather than nothing to report. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                notice.AsHints());
        }

        /* #5015: the probe above is the SERVER's, so it answers a database_name filter the same whether the database was
           compared or not, and only a database with BOTH sides collected can be the all-clear. The filter reads the same
           databases the read was asked for, and the answer is decided from that pair with the server-wide answers' own
           statuses: neither side means the filter matched nothing, no baseline is the server-wide no-baseline answer and
           no capture in the window the server-wide missing-window answer, each naming the database. Darling's twin words
           it the same. */
        if (databases is not null)
        {
            var (filteredBaseline, filteredRecent) = (readHasBaseline, readHasRecent);

            if (!filteredBaseline && !filteredRecent)
            {
                return McpHelpers.Status(
                    "empty",
                    $"No Query Store capture on {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} or in the {LocalDataService.BaselineLookbackDays}-day baseline before it matched database_name '{databases[0]}', so the filter matched nothing and this is NOT the all-clear: no query in that database was compared. Check the database name, or drop the filter to read every database.",
                    notice.AsHints());
            }

            if (!filteredBaseline)
            {
                return McpHelpers.Status(
                    "unavailable",
                    $"{serverName} has no Query Store capture of database_name '{databases[0]}' in the {LocalDataService.BaselineLookbackDays}-day baseline window before this window, so there is no baseline for that database to compare against and no regression of its queries can be detected however badly one regressed. This is NOT a clean bill of health: no query in that database was compared. Either that database's whole collected history falls inside the last {CountText.Plural(hours_back, "hour")}, or it has none older than the baseline lookback yet.",
                    notice.AsHints());
            }

            if (!filteredRecent)
            {
                return McpHelpers.Status(
                    "empty",
                    $"{serverName} has Query Store history of database_name '{databases[0]}' from before this window but nothing of it collected IN the last {CountText.Plural(hours_back, "hour")}, so that database's recent side is missing rather than nothing to report, and this is NOT the all-clear: no query in that database was compared. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                    notice.AsHints());
            }
        }

        return McpHelpers.Status(
            "empty",
            McpHelpers.QuietUnlessCut(
                notice.WindowTruncated, notice.EffectiveStart,
                factual: $"No query on {serverName} regressed {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. Both a baseline and this window were collected and no query's Regular average CPU is more than 25% worse than its baseline with at least 1 s of added CPU, and none of their timeouts or errors rose",
                coveredClaim: ": this is the all-clear for this read."),
            notice.AsHints());
    }

    [McpServerTool(Name = "get_query_heatmap"), Description("Draws the desktop viewer's Query Heatmap as a table: how many distinct queries fell into each (time bin x log-magnitude bucket) cell over a window, plus the most-executed query in each cell. It answers when a server was slow and how slow at the same time - get_top_queries_by_cpu ranks queries over a whole window and cannot show that the window had two very different halves. Bins are 5 minutes wide by default because that is exactly what the desktop viewer uses, so a browser, an agent and a desktop pointed at the same server draw the same picture; raise bucket_minutes for a longer window, which is also the lever that fits more of the window inside the cell cap. Magnitude buckets are the viewer's seven, in the metric's own unit: under 1, 1-10, 10-100, 100-1K, 1K-10K, 10K-100K and over 100K." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetQueryHeatmap(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("How far back to look, in hours. Default 24.")] int hours_back = 24,
        [Description("Which per-execution metric to bucket by: duration, cpu, logical_reads, logical_writes or execution_count. Default duration.")] string? metric = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Width of each time bin, in minutes. Default 5 - the desktop viewer's own bin width, so the two surfaces agree. Raise it to cover a longer window in fewer cells.")] int bucket_minutes = LocalDataService.ViewerHeatmapBucketMinutes,
        [Description("Maximum CELLS to return, most recent bins first. Default 100, at most 2016 (a day of 5-minute bins by the seven magnitude buckets). A full day of 5-minute bins can reach 2,016 cells on a busy server, and a reply past the 32 KB response budget keeps the newest whole bins and says so (budget_truncated, budget_note; truncated is true for the cell cap or the budget, budget_truncated is the budget alone), unless full_text is true: raise bucket_minutes rather than the cap to see the whole window in a small reply.")] int limit = DefaultHeatmapCellLimit,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each cell's top query at full length instead of an 80-character preview. Default false.")] bool full_text = false)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            /*
                #2495: the anchor, and it earns its place here more than on most reads. A heatmap IS a time
                axis, so "the 4 hours ending Tuesday 03:00" is the shape of every question anyone brings to
                it — and widening hours_back until an old incident falls inside is not the same question,
                because the extra hours land as extra COLUMNS that push the incident's own columns past the
                cell cap.
            */
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd)
                ?? McpHelpers.ValidateTop(limit, MaxHeatmapCellLimit);
            if (validation != null) return validation;

            /* The bin-width bound, refused rather than clamped, and built where the sentence is — Darling's
               twin's rule (#3897: it was a bare sentence behind a `??` chain). */
            if (bucket_minutes < 1 || bucket_minutes > LocalDataService.MaxHeatmapBucketMinutes)
                return McpHelpers.Refusal("bucket_minutes", $"Invalid bucket_minutes value '{bucket_minutes}'. Must be between 1 and 1440 (one day). The desktop viewer's Query Heatmap uses 5, which is this read's default.");

            /* A metric we do not know is REFUSED, not quietly turned into duration: a caller who asked for
               CPU and silently got elapsed time would read the wrong grid with nothing to tell them so. */
            if (!LocalDataService.TryParseHeatmapMetric(metric, out var parsedMetric))
                return McpHelpers.Refusal("metric", $"Invalid metric '{metric}'. Valid values: duration, cpu, logical_reads, logical_writes, execution_count.");

            /*
                Over-fetch by one. Comparing the row count to the cap reports truncation for a server that
                happens to have exactly `limit` cells and nothing more, which is a false positive in the one
                field whose whole reason for existing is that the cap should not have to be inferred.
            */
            /* The resolved anchor is threaded INTO the read rather than left to it. Before #2495 this
               call let the service compute its own window from UtcNow and the reported window was taken
               after the call returned, so the two disagreed by however long the read took — on the one
               read whose entire output is a time axis (review catch). One instant now decides both. */
            var databases = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            var previewLength = full_text ? FullTextHeatmapPreviewLength : DefaultHeatmapPreviewLength;
            var rows = await dataService.GetQueryHeatmapCellsAsync(
                resolved.ServerId, parsedMetric, hours_back, bucket_minutes, limit + 1, databases, asOfUtc: windowEnd, previewLength);

            /* #4966: where this server's query_stats start for the window, beside the cell cap's `truncated` below —
               that one says the grid held more cells than limit, this one says the store did not hold the window's
               head, so the grid's empty left edge is a retention cut or a young install rather than a quiet server.
               The probe reads v_query_stats, the view the cells came from, and is unfiltered by database_name (the
               floor is a property of the table). Read ahead of the empty answers, which carry it too: an empty grid
               over a window the store does not reach back to is not a true negative. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notice = await WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStats, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "query_stats", emptyAnswer: rows.Count == 0);

            if (rows.Count == 0)
                /* #7005: the never-collected rungs carry the same emptyAnswer notice the in-window rungs carry (WithWindowNotice leaves hints already there). */
                return WithWindowNotice(
                    await OfflineInsteadOfEmptyAsync(
                        dataService, resolved.ServerId, windowEnd,
                        await EmptyHeatmapAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, notice, filtered: databases is not null), requestedStart),
                    notice, requestedStart, windowEnd);

            var truncated = rows.Count > limit;
            var cells = rows.Take(limit).ToList();

            if (truncated)
            {
                /*
                    The rows arrive newest-bin-first so the cap keeps the RECENT end of the window, which is
                    what anyone looking at an incident wants. The cost is that the cap can land in the middle
                    of the oldest bin it reached, handing back a column missing its low buckets — and a column
                    with holes reads as "nothing fast ran then" rather than "we stopped looking", which is the
                    kind of quiet wrong answer a grid makes very easy to believe. So the partial column goes.
                    Kept when it is the ONLY column (a cap below one bin's seven cells has nothing to fall
                    back to); `truncated` and last_time_bin still say what happened.
                */
                var oldestReached = cells[^1].TimeBucket;
                var wholeColumns = cells.Where(c => c.TimeBucket > oldestReached).ToList();
                if (wholeColumns.Count > 0) cells = wholeColumns;
            }

            /*
                Back into reading order: time ascending, and buckets ascending WITHIN each bin. A plain
                Reverse() would hand back the bins in the right order with each bin's buckets upside down,
                because the SQL sorts time DESC and bucket ASC. The DESC exists only so the cap cuts the
                right end of the window; it should not leak into the shape of the grid.
            */
            cells = cells.OrderBy(c => c.TimeBucket).ThenBy(c => c.BucketIndex).ToList();

            var labels = LocalDataService.HeatmapBucketLabelsFor(parsedMetric);

            string Reply(IReadOnlyList<QueryHeatmapCellRow> shown) => JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* The window floor, always present (false and null when the store covered the window). No
                   effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                   for the window floor (McpPayloadContractCensusTests), so the reach is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                metric = LocalDataService.HeatmapMetricName(parsedMetric),
                metric_unit = LocalDataService.HeatmapMetricUnit(parsedMetric),
                database_name,
                window_start = McpHelpers.FormatUtcInstant(windowEnd.AddHours(-hours_back)),
                window_end = McpHelpers.FormatUtcInstant(windowEnd),
                bucket_minutes,
                /* The same bin width the desktop viewer hardcodes, so the two surfaces cannot disagree
                   about the same server over the same window. */
                bucket_minutes_matches_desktop_viewer = bucket_minutes == LocalDataService.ViewerHeatmapBucketMinutes,
                /* Echoed rather than left implicit in the cell-level flags alone (#4198): a caller who never
                   looks at an individual cell still learns, from this one field, that a second call with
                   full_text=true gets more than what came back. */
                full_text,
                /* A bare bucket_index is unreadable, and the labels differ by metric family: duration and
                   CPU are milliseconds, the other three are counts. */
                magnitude_buckets = labels.Select((label, index) => new { bucket_index = index, label }),
                coverage_note = QueryStatsCoverage.StoredRowsNote,
                time_bin_count = shown.Select(c => c.TimeBucket).Distinct().Count(),
                cell_count = shown.Count,
                /* Which slice of [window_start, window_end] actually came back. When truncated is true the
                   read dropped the OLDEST bins, not the least interesting cells, so these two are the only
                   way to see how much of the window is missing. */
                first_time_bin = McpHelpers.FormatUtcInstant(shown[0].TimeBucket),
                last_time_bin = McpHelpers.FormatUtcInstant(shown[^1].TimeBucket),
                truncated,
                cells = shown.Select(c => new
                {
                    time_bucket = McpHelpers.FormatUtcInstant(c.TimeBucket),
                    bucket_index = c.BucketIndex,
                    bucket_label = labels[Math.Clamp(c.BucketIndex, 0, HeatmapBucketCount - 1)],
                    /* Distinct queries in the cell, NOT executions — a cell of 40 is forty different queries
                       that ran at that speed, which is a different finding from one query running 40 times. */
                    query_count = c.QueryCount,
                    top_query_hash = c.TopQueryHash,
                    top_query_text = c.TopQueryText,
                    /* #4198: honest about the preview it just spent bytes on. True whenever the stored
                       statement is longer than this call's preview width, at either preview length. */
                    top_query_text_truncated = c.TopQueryTextTruncated,
                }),
            }, McpHelpers.JsonOptions);

            /* #11910: a raised limit (up to 2,016 cells) answered about 400 KB with no word of the response budget every other read keeps.
               The newest whole bins that fit the budget are kept and the reply says so (budget_truncated, budget_note, with the bucket_minutes that
               fits the window). A reply inside the budget carries neither key. full_text opts out of the budget, as on Darling's twin, because
               it is the caller's explicit ask for the whole statement and a cut grid would not hold the text it was asked for. */
            return full_text
                ? Reply(cells)
                : McpResponseBudget.CapBinnedGrid(cells, c => c.TimeBucket, Reply, hours_back);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_heatmap", ex);
        }
    }

    /// <summary>This tool's default cell cap (#4198, down from the web panel's own 500): at 500 cells the
    /// fixed per-cell fields alone (time bin, bucket, count, hash) ran to roughly 75 KB before one byte of
    /// query text, already more than double the shared 32 KB response budget
    /// (<see cref="McpResponseBudget.DefaultBytes"/>) — so the cap had to fall regardless of the text width
    /// chosen. Darling twin: <c>DarlingMcpQueryHeatmapTools.DefaultCellLimit</c>.</summary>
    private const int DefaultHeatmapCellLimit = 100;

    /// <summary>#11775: the most cells a read may ask for, a whole day of 5-minute bins (288) by the viewer's seven magnitude rows (2,016). It is
    /// above the shared row ceiling (<see cref="McpHelpers.MaxTop"/>, 1,000), which cannot hold that grid. Darling twin:
    /// <c>DarlingMcpQueryHeatmapTools.MaxCellLimit</c>.</summary>
    private const int MaxHeatmapCellLimit = 1440 / LocalDataService.ViewerHeatmapBucketMinutes * HeatmapBucketCount;

    /// <summary>The default <c>top_query_text</c> preview width, in characters (#4198). Darling twin:
    /// <c>DarlingMcpQueryHeatmapTools.DefaultPreviewLength</c>.</summary>
    private const int DefaultHeatmapPreviewLength = 80;

    /// <summary>What <c>full_text = true</c> asks for: a generous bound, not a literally unbounded fetch.
    /// Darling twin: <c>DarlingMcpQueryHeatmapTools.FullTextPreviewLength</c>.</summary>
    private const int FullTextHeatmapPreviewLength = 32_000;

    /// <summary>The seven log-magnitude rows of the grid — the viewer's, not a new banding.</summary>
    private const int HeatmapBucketCount = 7;

    /// <summary>
    /// What an empty grid means, which is three different things — word for word with Darling.
    /// <para>The probe reads the DATA rather than counting SUCCESS runs in the collection log, and that is a
    /// judgement about which kind of table this is. <c>query_stats</c> is PERIODIC: the collector writes rows
    /// every cycle for whatever is in the plan cache, so an empty history really does mean nobody looked. An
    /// edge table — blocking, deadlocks — would need the opposite treatment, because there zero rows is the
    /// healthy answer and a data probe sends someone to fix collection that works.</para>
    /// <para>The third branch is the one only this read has: collection ran, the window has captures, and
    /// every one of them recorded zero executions. That is an IDLE server, not a broken one, and telling a
    /// caller to widen the window there would be advice pointed at the wrong problem.</para>
    /// </summary>
    private static async Task<string> EmptyHeatmapAsync(
        LocalDataService dataService, int serverId, string serverName, int hours_back, DateTime windowEnd, McpWindowNotice notice,
        bool filtered)
    {
        /* #10212: the engine gate first (permanent outranks fixable). Darling's twin does the same. */
        if (await McpEngineCapability.NotCollectedStatusAsync(dataService, serverId, serverName, "query_stats", awsRdsKind: AwsRdsKind.None) is { } engineGap)
        {
            return engineGap;
        }

        /* The anchor is threaded in rather than resolved again: the probe answers "was anything collected
           in THIS window", and a window it computed for itself would be a different one. */
        var (hasAny, hasInWindow) = await dataService.GetQueryHeatmapCoverageAsync(serverId, hours_back, asOfUtc: windowEnd);

        /* #10212: the collector's newest run speaks only where the window holds no measured answer. A window with captures, all of them idle,
           is measured (the answer at the end), so today's run does not replace it. The rest says nothing was measured: a named skip is
           asked before the window notice, the healthy-empty message and the unavailable text. Darling's twin. */
        if (!(hasAny && hasInWindow) && await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, "query_stats") is { } precondition)
        {
            return precondition;
        }

        if (!hasAny)
        {
            /* #6453: nothing ever stored, but the query_stats collector's newest run completed clean: the plan cache had
               nothing to read, which collection health calls HEALTHY, so this is a true negative and not "unavailable".
               Darling's twin does the same. */
            var healthyEmpty = await McpRuntimePrecondition.HealthyEmptyMessageAsync(
                dataService, serverId, serverName, "query_stats", "query stats");
            if (healthyEmpty != null)
            {
                return McpHelpers.Status("empty", healthyEmpty);
            }

            return McpHelpers.Status(
                    "unavailable",
                    $"No query stats have EVER been collected for {serverName}, so this is NOT a report of a quiet server: there is nothing to draw. query_stats is a PERIODIC table rather than an edge table: the collector writes rows every cycle for whatever is in the plan cache, so an empty history means nobody looked. Check get_collection_health for this server.");
        }

        if (!hasInWindow)
        {
            /* #7459: this answer says unavailable now, which the caller's OfflineInsteadOfEmptyAsync leaves as it is, so the offline check is asked here. */
            var offline = await OfflineAnswerOrNullAsync(dataService, serverId, windowEnd);
            if (offline != null)
            {
                return offline;
            }

            return McpHelpers.Status(
                "unavailable",
                $"{serverName} has query stats from outside this window but nothing collected IN the last {CountText.Plural(hours_back, "hour")}, so the grid has no columns rather than no hot cells. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                notice.AsHints());
        }

        return McpHelpers.Status(
            "empty",
            McpHelpers.QuietUnlessCut(
                /* A database_name filter is exempt: the coverage probe is unfiltered, so a filtered empty grid may be the filter and
                   not the window, and the covered sentence is the one that says so. */
                notice.WindowTruncated && !filtered, notice.EffectiveStart,
                factual: $"Query stats WERE collected for {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, but no capture recorded an execution: every row carried a zero execution delta, so nothing lands on the grid",
                coveredClaim: ". A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected.",
                tail: " Delta-based collection also needs a SECOND cycle before the first non-zero row exists."),
            notice.AsHints());
    }

    [McpServerTool(Name = "get_query_duration_trend"), Description("Gets elapsed_ms_per_second and executions_per_second across ALL queries, points ending at as_of. Not CPU. One query_hash: get_query_trend. A collection whose interval was unknowable is excluded, not counted as 0: unrated_collections counts it, and a point left with nothing else carries null rates (unrated_points), never zero. No points: unavailable means query_stats was never collected here; empty means it was (the message says quiet window or rollup coverage gap). window_truncated is the store's retention floor, not a page cut: effective_start says where the answer begins. <<GUIDE>> Gets a time-series of average query duration over time. Useful for spotting overall performance degradation or improvement trends across all queries. Points are time buckets (bucket, aggregate_note); rates are over each collection's STORED sample interval, and a collection whose interval was unknowable - a restart or counter reset, or the window's first collection when none was stored - is left out rather than counted as 0 (unrated_collections counts them; a point with nothing else carries null rates, unrated_points). Lite has one tier - nothing is rolled up. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or a shorter hours_back or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetQueryDurationTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            /* #5244: database_name appended LAST (H1). Blank or whitespace is every database. The bucketed read takes a
               database list, the way the rest of the trend family does. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var grain = Bucketed(bucketMinutes, bucket_minutes is not null, budget.AutoPoints);
            var startUtc = windowEnd.AddHours(-hours_back);
            var points = await dataService.GetBucketedQueryDurationTrendAsync(
                resolved.ServerId, hours_back, asOfUtc: windowEnd, bucketMinutes, database == null ? null : new[] { database });

            /* #7005: the empty answer says whether the store holds the window, as the other two trends do. */
            async Task<string> EmptyAnswerAsync()
            {
                /* Same two states again, same words as Darling's twin. The probe reads v_query_stats
                   because THIS trend does; Darling's probes the base table because ITS trend does. Each
                   probe follows its own read — what the caller sees is one sentence, not two. */
                var gated = McpHelpers.WithDatabase(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats"), database);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the healthy-empty and window
                   messages. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_stats") is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                var everSampled = await dataService.HasAnyQueryStatAsync(resolved.ServerId);

                /* #6453: no row EVER stored is a true negative, not "unavailable", when the collector's newest run completed
                   clean. Darling's twin. */
                var healthyEmpty = everSampled
                    ? null
                    : await McpRuntimePrecondition.HealthyEmptyMessageAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "query_stats", "query samples");
                if (healthyEmpty != null)
                {
                    return EmptyStatus("empty", healthyEmpty, startUtc, windowEnd, grain, database);
                }

                /* #7167: a window the store does not reach back to says nothing was read instead of claiming to be quiet. */
                return everSampled
                    ? EmptyStatus(
                        "empty",
                        await QuietWindowMessageAsync(
                            dataService, QueryWindowRelation.QueryStats, resolved.ServerId, startUtc, windowEnd, "query_stats",
                            $"No query samples recorded for {ScopedServer(resolved.DisplayName, database)} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            ". This server HAS collected query stats before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."),
                        startUtc, windowEnd, grain, database)
                    : EmptyStatus(
                        "unavailable",
                        $"No query stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the query_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_top_queries_by_cpu will be equally empty until it does.",
                        startUtc, windowEnd, grain, database);
            }

            if (points.Count == 0)
                return await WithEmptyWindowNoticeAsync(await EmptyAnswerAsync(), dataService, QueryWindowRelation.QueryStats, resolved.ServerId, startUtc, windowEnd, "query_stats");

            /* The two siblings below serialize through the SAME helper, so the three Performance-Trends
               reads cannot advertise three different field sets for one shape. */
            var trendReply = SerializeTrend(resolved.DisplayName, hours_back, startUtc, windowEnd, points, grain,
                await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd), database);

            /* #11243: a week of one-minute points ran past the 32,768-byte response budget with no word of it. The newest whole points that fit
               are kept, oldest first, and the reply says so (budget_truncated, budget_note with the first point returned, the bucket width that
               fits the window and the as_of that reads the points before it), as Darling's twin does. The bucket is never widened here. */
            return McpResponseBudget.CapArrayInReply(
                trendReply, "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, points[points.Count - kept].CollectionTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes, keepNewest: true);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_duration_trend", ex);
        }
    }

    [McpServerTool(Name = "get_procedure_duration_trend"), Description("Gets a time-series of stored-procedure elapsed_ms_per_second and executions_per_second, summed across every procedure and charged to the whole call rather than smeared across its statements the way query_stats attributes work. Points end at as_of. unrated_points, unrated_collections, the empty/unavailable split and window_truncated (a retention floor, not a page cut) all follow get_query_duration_trend exactly. <<GUIDE>> Gets a time-series of stored-procedure elapsed time per second and executions per second over time, summed across every procedure. The sibling of get_query_duration_trend, and NOT a duplicate of it: query_stats attributes a procedure's work to the individual statements inside it, so a procedure that got slower is smeared across however many statements it runs. This charges the whole call to the procedure. Read the two together to tell an ad-hoc SQL regression from a procedure regression. Points, rates and unrated collections (unrated_points, unrated_collections) follow get_query_duration_trend exactly. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or a shorter hours_back or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetProcedureDurationTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            /* #5244: database_name appended LAST (H1); blank is every database. See get_query_duration_trend. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var grain = Bucketed(bucketMinutes, bucket_minutes is not null, budget.AutoPoints);
            var startUtc = windowEnd.AddHours(-hours_back);
            var points = await dataService.GetBucketedProcedureDurationTrendAsync(
                resolved.ServerId, hours_back, asOfUtc: windowEnd, bucketMinutes, database == null ? null : new[] { database });
            /* #7498: with no database filter the read plots each idle run as a 0, so a window with no stored row is
               asked about here, the question Darling's read answers itself. A filtered read already returns no points. */
            if (points.Count == 0 || (database == null && !await dataService.HasProcedureStatInWindowAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd)))
            {
                var gated = McpHelpers.WithDatabase(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "procedure_stats"), database);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the healthy-empty and window
                   messages. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats") is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                return await WithEmptyWindowNoticeAsync(await EmptyTrendAsync(
                    dataService.HasAnyProcedureStatAsync(resolved.ServerId), resolved.DisplayName, database, hours_back,
                    startUtc, windowEnd, grain,
                    "stored-procedure",
                    "Check that collection is running and that the server is enabled. A server that genuinely runs no stored procedures also lands here, and that is a real answer rather than a fault.",
                    dataService, QueryWindowRelation.ProcedureStats, resolved.ServerId, "procedure_stats",
                    healthyEmptyProbe: () => McpRuntimePrecondition.HealthyEmptyMessageAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats", "stored-procedure samples")),
                    dataService, QueryWindowRelation.ProcedureStats, resolved.ServerId, startUtc, windowEnd, "procedure_stats");
            }

            var trendReply = SerializeTrend(resolved.DisplayName, hours_back, startUtc, windowEnd, points, grain,
                await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd), database);

            /* #11243: a week of one-minute points ran past the 32,768-byte response budget with no word of it. The newest whole points that fit
               are kept, oldest first, and the reply says so (budget_truncated, budget_note with the first point returned, the bucket width that
               fits the window and the as_of that reads the points before it), as Darling's twin does. The bucket is never widened here. */
            return McpResponseBudget.CapArrayInReply(
                trendReply, "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, points[points.Count - kept].CollectionTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes, keepNewest: true);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_procedure_duration_trend", ex);
        }
    }

    [McpServerTool(Name = "get_query_store_duration_trend"), Description("Gets a time-series of Query Store duration and executions per second, summed across every query, each interval counted once, at the hour it ran. not_collected: engine cannot run Query Store. unavailable: never sampled here. empty: quiet on Lite always; on Darling, empty can also be a rollup coverage gap (window predates the corrected rollup, run --backfill-rollups). Only a point that stored no interval end and has no earlier point to rate against has null rates, never 0 (unrated_points, unrated_note says why). window_truncated marks the retention floor, not a page cut. <<GUIDE>> Gets a time-series of Query Store duration per second and executions per second over time, summed across every query. Where get_query_duration_trend reads the plan cache and loses everything an eviction or a restart takes with it, this reads Query Store, which persists per interval - so it is the series that survives a failover and the one to reach for when a regression is older than the cache. Each interval is counted once, at the hour the work ran. Each point is a rate over its own stored interval, its end minus its start. Each point carries interval_end, that end (the latest end when databases sharing the start have different interval lengths, null when it stored none). A point with no stored end (a row collected before the end was recorded) falls back to the gap since the PREVIOUS point, so only such a point, when it is the window's first collection and has no previous one to difference against, carries null rates: unknowable, never reported as 0 (unrated_points counts them, unrated_note says why). The newest point is usually the Query Store interval still OPEN: it is rated over the time it has covered so far (the newest snapshot that stored one of its rows, less the interval's start), not over its whole length, and it carries partial: true and covered_seconds; a closed interval carries neither. An open interval that had run under 60 seconds when last captured has null rates and counts in unrated_points. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit and the time of the first point returned (set as_of to that time to read the points before it, or narrow hours_back); the bucket is never widened." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetQueryStoreDurationTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #5244: database_name appended LAST (H1); blank is every database. The reader already took a database list
               (the Query Store tab's filter), on both of its arms. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var startUtc = windowEnd.AddHours(-hours_back);
            var points = await dataService.GetQueryStoreDurationTrendAsync(
                resolved.ServerId, hours_back, databaseNames: database == null ? null : new[] { database }, asOfUtc: windowEnd);
            if (points.Count == 0)
            {
                /*
                    The one empty answer here that is NOT about the collector: Query Store can be off on
                    every database on the instance. A server with no Query Store data is not a server with
                    no slow queries, so the message names that cause first.
                */
                var gated = McpHelpers.WithDatabase(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_store"), database);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the healthy-empty and window
                   messages. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_store") is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                return await WithEmptyWindowNoticeAsync(await EmptyTrendAsync(
                    dataService.HasAnyQueryStoreStatAsync(resolved.ServerId), resolved.DisplayName, database, hours_back,
                    startUtc, windowEnd, PerInterval,
                    "Query Store",
                    "Query Store may be OFF on this server's databases, that, not an absence of slow queries, is the usual cause. Check QUERY_STORE = ON per database, then that collection is running for this server.",
                    dataService, QueryWindowRelation.QueryStoreStats, resolved.ServerId, "query_store_stats",
                    () => McpRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(dataService, resolved.ServerId, resolved.DisplayName, database),
                    /* #10212: query_store can finish a run with nothing to store, so a succeeded newest run and no row ever stored is a true
                       negative: empty, as get_query_store_top answers it. Darling's twin. */
                    healthyEmptyProbe: () => McpRuntimePrecondition.HealthyEmptyMessageAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "query_store", "Query Store intervals")),
                    dataService, QueryWindowRelation.QueryStoreStats, resolved.ServerId, startUtc, windowEnd, "query_store_stats");
            }

            var trendReply = SerializeTrend(resolved.DisplayName, hours_back, startUtc, windowEnd, points, PerInterval,
                await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd), database, queryStoreIntervals: true);

            /* #11223: a week of hourly points ran past the 32,768-byte response budget with no word of it. The newest points that fit are kept,
               whole points only, and the reply says so (budget_truncated, budget_note with how many of how many fit and the first point
               returned), as Darling's twin does. The bucket is not widened: this read takes no bucket_minutes. Lite's Query Store points are
               all per-interval, so none is a rollup point and no key is left out of a point. */
            return McpResponseBudget.CapArrayInReply(
                trendReply, "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedyWithoutBucket(points[points.Count - kept].CollectionTime),
                "budget_truncated", "budget_note", McpResponseBudget.DefaultBytes, keepNewest: true);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_store_duration_trend", ex);
        }
    }

    /// <summary>
    /// What one point of a Performance-Trends answer is (#3897): the <c>bucket</c> word, the width in minutes, and
    /// the prose a rolled-up point owes its reader — null on a series that is not time-bucketed. Darling's
    /// <c>TrendDisclosure</c> carries the same three facts under the same keys.
    /// </summary>
    internal sealed record TrendGrain(string Bucket, int? Minutes, string? AggregateNote);

    /// <summary>The grain of a bucketed plan-cache trend (#3897).</summary>
    private static TrendGrain Bucketed(int bucketMinutes, bool requested, int autoPoints) =>
        new(TrendBuckets.Word(bucketMinutes), bucketMinutes, TrendBuckets.AggregateNote(bucketMinutes, requested, autoPoints));

    /// <summary>The grain of the Query Store series, whose points sit at runtime-interval starts: not bucketed.</summary>
    private static readonly TrendGrain PerInterval = new("per-interval", null, null);

    /// <summary>
    /// The grain of get_query_trend's bucketed points (#7907): what each figure of a point is once a point holds the
    /// collections of one bucket, in the sentence <see cref="TrendBuckets.QueryTrendNote"/> both SKUs write (#8063).
    /// </summary>
    private static TrendGrain QueryTrendBucketed(int bucketMinutes, bool requested, int autoPoints) =>
        new(TrendBuckets.Word(bucketMinutes), bucketMinutes, TrendBuckets.QueryTrendNote(bucketMinutes, requested, autoPoints));

    /// <summary>
    /// How far past the requested start the first served point may sit before the answer calls itself
    /// <c>window_truncated</c>. Twin of Darling's <c>DarlingTrendReader.TruncationSlack</c> (#2353, #3541 A2) and
    /// must stay equal to it: the two SKUs' payloads are one contract, and a window that one SKU calls
    /// truncated and the other does not is a divergence about the same data. Ninety minutes: a raw series
    /// legitimately opens a collection cadence or two late; anything past that means the store did not hold
    /// the window's head (a window older than the archive keeps, or a server added mid-window).
    /// </summary>
    internal static readonly TimeSpan TruncationSlack = TimeSpan.FromMinutes(90);

    /// <summary>
    /// #4231: whether a <see cref="LocalDataService.GetQueryWindowFloorAsync"/> probe found the store's raw
    /// data starting LATER than the window asked for, by more than <see cref="TruncationSlack"/> — the window
    /// floor, not a page cut; no <c>top</c>/<c>limit</c> changes it. Shared so <c>get_top_queries_by_cpu</c>,
    /// <c>get_top_procedures_by_cpu</c>, <c>get_query_store_top</c> and the Queries-tab grids that read the
    /// same three tables all compute the same verdict from the same probe instead of drifting apart. A null floor
    /// is never truncated: the probe answers null only when the window holds nothing to report (no row, and for
    /// the Active Queries and Current Waits relations, which the probe reads by coverage, no logged run of the
    /// collector either), and an empty panel already says so. The slack belongs to this probe verdict alone (#4966): a
    /// grid that filled its row cap dropped rows for certain, so its banner is not judged here (it shows whenever the
    /// oldest row it shows is later than the window's start).
    /// </summary>
    internal static bool IsWindowTruncated(DateTime? floor, DateTime requestedStart, TimeSpan? slack = null) =>
        floor is DateTime f && f > requestedStart + (slack ?? TruncationSlack);

    /// <summary>
    /// #4966: whether a window can ever get a coverage note from the probe at all. The probe's answer is null, the
    /// window's start, or a row or run INSIDE the window (<see cref="LocalDataService.GetQueryWindowFloorAsync"/> bounds
    /// its first read on both sides), so a window no longer than <see cref="TruncationSlack"/> never has a floor later
    /// than the start by more than the slack: <see cref="IsWindowTruncated"/> answers false for every floor it can
    /// give. The banner step and the Query Heatmap's column start skip the probe for such a window, which is every
    /// range of 90 minutes or less and a narrow slicer drag.
    /// </summary>
    internal static bool CanWindowBeTruncated(DateTime startUtc, DateTime endUtc) =>
        endUtc - startUtc > TruncationSlack;

    /// <summary>
    /// The instant the served window really starts: the probe's floor, but never earlier than the start that was
    /// asked for. The probe (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>) answers the requested start
    /// itself when the server also holds a row before the window (the window's start is covered), and the
    /// server's first row inside the window when its data starts late, so only a floor AFTER the requested start
    /// moves the served window. The clamp stays so that a floor at or before the start can never read as the window
    /// having begun earlier. A null floor leaves the requested start in place, as it always did. Null means the
    /// window holds nothing: no row, and for the Active Queries and Current Waits relations no logged run of the
    /// collector either (a window the collector ran in, with nothing to record, answers the start, not null).
    /// </summary>
    internal static DateTime EffectiveWindowStart(DateTime? floor, DateTime requestedStart) =>
        floor is DateTime f && f > requestedStart ? f : requestedStart;

    /// <summary>
    /// #4966: the window floor of a tool whose payload also carries a PAGE cut (<c>truncated</c>), in the three keys
    /// that tool writes after <c>hours_back</c>: <c>effective_start</c>, <c>window_truncated</c> and
    /// <c>truncation_note</c>, with the Queries tools' verdict (<see cref="IsWindowTruncated"/>), clamp
    /// (<see cref="EffectiveWindowStart"/>) and wording, and the table the tool read named in the note. Always
    /// present on the payload: a covered window says <c>window_truncated: false</c> and a null note, as the
    /// Queries tools do. <c>effective_hours_back</c> is NOT written here: Darling's
    /// <c>McpPayloadContractCensusTests</c> holds that key apart for the window floor and fails it beside a bare
    /// <c>truncated</c>, and every tool this serves carries one (a limit, a cell cap), so a caller reads the reach
    /// off <c>effective_start</c> instead. <paramref name="requestedStart"/> is the start of the EARLIEST window the
    /// tool compares (a tool that sets two windows against each other passes the older one's start), and
    /// <paramref name="floor"/> the probe's answer for that start (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>).
    /// <paramref name="tail"/> is one more sentence for a tool whose reading of the window needs it.
    /// <para><paramref name="emptyAnswer"/> (#5015): the answer this notice rides on holds no rows. A null floor then
    /// means the store holds no collection for this server in the window at all, and an empty answer over a window
    /// nothing was read from is not a true negative, so the notice says NOT covered: <c>window_truncated</c> true,
    /// no <c>effective_start</c> (there is no start to name) and a note that the store holds no collection in the
    /// window. On an answer WITH rows a null floor keeps its old meaning (covered, at the start that was asked for).</para>
    /// </summary>
    internal static McpWindowNotice WindowNotice(
        DateTime? floor, DateTime requestedStart, string table, string? tail = null, bool emptyAnswer = false, bool listOnly = false,
        Func<DateTime, string?>? tailFor = null, TimeSpan? slack = null)
    {
        if (floor is null && listOnly)
        {
            /* The windowed list is empty but the answer carries other data (a latest-snapshot block), so it is not an empty answer. */
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for this server in this window, so no windowed rows were read, and a list with no rows is not a report that nothing happened. "
                    + "The window may reach further back than the store retains, this server may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which.");
        }

        if (floor is null && emptyAnswer)
        {
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for this server in this window, so nothing was read, and this empty answer is not a report that nothing happened. "
                    + "The window may reach further back than the store retains, this server may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which.");
        }

        var truncated = IsWindowTruncated(floor, requestedStart, slack);
        var effectiveStart = EffectiveWindowStart(floor, requestedStart);
        tail = tailFor?.Invoke(effectiveStart) ?? tail;
        return new McpWindowNotice(
            McpHelpers.FormatEffectiveStart(effectiveStart),
            truncated,
            truncated
                ? $"The window reaches further back than this server's raw {table} retains (or this server has been monitored for less time than that), so the older part of it was not read."
                    + (tail is null ? "" : " " + tail)
                : null);
    }

    /// <summary>
    /// #4966: <see cref="WindowNotice"/> with its coverage probe, which a window no longer than <see cref="TruncationSlack"/>
    /// never needs (<see cref="CanWindowBeTruncated"/>: the probe cannot find a floor later than the start by more than
    /// the slack, so the answer is covered whatever it would read). The four tools that carry the three window-floor
    /// keys all go through here, so a read of an hour or less makes no probe call, as the Lite tabs' banner step does.
    /// The probe is passed as a delegate and is not started for a short window. A short window's
    /// <c>effective_start</c> is the start that was asked for, because no floor was read.
    /// <para>#5015: an EMPTY answer (<paramref name="emptyAnswer"/>) is always probed, whatever the window's length. The skip
    /// answers "covered" without reading anything, which is right beside rows (the page itself shows the data) but is a
    /// claim an empty answer cannot make: nothing was read, so nothing says the store held the window at all. A probe
    /// that finds no row and no run in the window then reads as NOT covered (<see cref="WindowNotice"/>).</para>
    /// </summary>
    internal static async Task<McpWindowNotice> WindowNoticeAsync(
        Func<Task<DateTime?>> probe, DateTime requestedStart, DateTime windowEnd, string table, string? tail = null, bool emptyAnswer = false, bool listOnly = false,
        Func<DateTime, string?>? tailFor = null, TimeSpan? slack = null) =>
        WindowNotice(
            emptyAnswer || listOnly || windowEnd - requestedStart > (slack ?? TruncationSlack) ? await probe() : null,
            requestedStart, table, tail, emptyAnswer, listOnly, tailFor, slack);

    /// <summary>
    /// #4966: <see cref="WindowNoticeAsync"/> for an EVENT list (deadlocks, blocked process reports, long query
    /// completions), where a first run of the collector can store events from before itself: the coverage probe
    /// reads the collector's runs and the rows' own time column, but where that column is collection_time
    /// (long query completions) a page can still show an event older than the probe's floor (the deadlock and
    /// blocked-process probes already read the event column), and a notice that names a start later than a row it shows is wrong on its face. On a data
    /// answer the floor is the EARLIER of the probe's and <paramref name="oldestEventShown"/> (the oldest event
    /// time on the page; null when the page holds none, as on an empty answer). The comparison runs inside the
    /// probe delegate, so a window the probe is skipped for (90 minutes or less, with rows) stays covered at the
    /// start that was asked for, as every other window-floor tool does.
    /// </summary>
    internal static Task<McpWindowNotice> EventWindowNoticeAsync(
        Func<Task<DateTime?>> probe, DateTime? oldestEventShown, DateTime requestedStart, DateTime windowEnd, string table, bool emptyAnswer = false) =>
        WindowNoticeAsync(
            async () => LocalDataService.EarlierCoverageFloor(await probe(), oldestEventShown),
            requestedStart, windowEnd, table, emptyAnswer: emptyAnswer);

    /// <summary>
    /// <see cref="EventWindowNoticeAsync"/> for every length a page of events can be cut to for the response budget: element <c>n</c> is
    /// the notice for the page's first <c>n</c> events (element 0 is unused), so a cut page names the floor of the events it kept. The
    /// whole page reads the coverage probe. Lite's probe also reads the stored event times, so on its own it names the store's oldest
    /// event in the window, which a cut can have left out: a shorter page of a newest-first list (<paramref name="newestFirst"/>) probes
    /// with its newest event as the only event side, an event every cut of the page keeps, and the earlier-of with the oldest event kept
    /// then names that event when nothing proves more. Each probe is read once, however many lengths there are.
    /// </summary>
    internal static async Task<McpWindowNotice[]> EventWindowNoticePrefixesAsync(
        LocalDataService dataService, QueryWindowRelation relation, int serverId, IReadOnlyList<DateTime?> eventTimes,
        DateTime requestedStart, DateTime windowEnd, string table, bool newestFirst = true)
    {
        var coverageProbe = new Lazy<Task<DateTime?>>(() => dataService.GetQueryWindowFloorAsync(relation, serverId, requestedStart, windowEnd));
        var newest = eventTimes.Max();
        var servedProbe = newestFirst && newest != null
            ? new Lazy<Task<DateTime?>>(() => dataService.GetQueryWindowFloorAsync(relation, serverId, requestedStart, windowEnd, rowsNotBeforeUtc: newest))
            : coverageProbe;
        var notices = new McpWindowNotice[eventTimes.Count + 1];
        DateTime? oldest = null;
        for (var shown = 1; shown <= eventTimes.Count; shown++)
        {
            oldest = LocalDataService.EarlierCoverageFloor(oldest, eventTimes[shown - 1]);
            var probe = shown < eventTimes.Count ? servedProbe : coverageProbe;
            notices[shown] = await EventWindowNoticeAsync(() => probe.Value, oldest, requestedStart, windowEnd, table);
        }

        return notices;
    }

    /// <summary>
    /// #7005: the window notice of an EMPTY answer over one window-floor relation, including the aged-out case. The probe's floor
    /// is the first row or logged run of the relation's collector inside the window; null means the store holds neither there.
    /// Null is then one of two things: the window ENDS before the first row the store kept and the collector was storing rows
    /// at or before the window's start (the data aged out: <c>window_truncated</c> true and <c>effective_start</c> the first kept
    /// row, the #6877 / #6885 answer of get_query_store_regressions), or nothing was collected in the window at all (the #5015
    /// answer: <c>window_truncated</c> true, no <c>effective_start</c>). A window the collector ran in is covered at its first
    /// run, as everywhere else.
    /// </summary>
    internal static async Task<McpWindowNotice?> EmptyWindowNoticeAsync(
        LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table)
    {
        /* A server never collected for this relation answers bare, so it stays apart from a quiet window (the rule the never-collected rungs and
           their tests keep). Never collected is no row ever stored; for a relation that stores a row only when something happens (the event
           and snapshot tables), a logged run of its collector also counts as collected, since a quiet start is covered by the runs. */
        var oldest = await dataService.GetOldestWindowRowAsync(relation, serverId);
        if (oldest is null
            && (LocalDataService.QueryWindowRelationStoresEveryCycle(relation)
                || LocalDataService.QueryWindowRelationCollector(relation) is not { } ranCollector
                || !await dataService.HasCollectorRunAsync(serverId, ranCollector)))
        {
            return null;
        }

        var floor = await dataService.GetQueryWindowFloorAsync(relation, serverId, requestedStart, windowEnd);
        if (floor is null
            /* The two Queries relations that store a row every cycle have no collector in the probe's map (it reads their rows only), but the log still names it. */
            && LoggedCollectorOf(relation) is { } collector
            && oldest is DateTime kept
            && kept + TruncationSlack >= windowEnd
            && await dataService.CollectorStoredRowsAtOrBeforeAsync(serverId, collector, requestedStart + TruncationSlack))
        {
            return WindowNotice(kept, requestedStart, table, "This window ends before the first row this server's store kept, so the data may have aged out.");
        }

        /* Rows sit before the window's start and none inside it: the store holds the window and nothing happened in it (a quiet window, not a cut one). */
        if (floor is null && oldest <= requestedStart)
        {
            return WindowNotice(requestedStart, requestedStart, table, emptyAnswer: true);
        }

        return WindowNotice(floor, requestedStart, table, emptyAnswer: true);
    }

    /// <summary>The collector a window relation's runs are logged under: the probe's map, plus the two Queries relations that store a row every cycle (the probe reads their rows only, but the log still names the collector).</summary>
    private static string? LoggedCollectorOf(QueryWindowRelation relation) =>
        LocalDataService.QueryWindowRelationCollector(relation)
        ?? (relation == QueryWindowRelation.QueryStats ? "query_stats" : relation == QueryWindowRelation.QueryStoreStats ? "query_store" : null);

    /// <summary>
    /// #7442 (Darling's twin is <c>DarlingMcpDataTools.WithWindowHints</c>): the notice of an <c>empty</c> answer that COUNTS the collector's
    /// successful runs in the window (<c>hints.successful_runs_in_window</c>, written by <see cref="EmptyCollectorRan"/>), or null when the
    /// answer does not. Such an answer is not a window the store "holds no collection" for: a collector that ran and stored nothing leaves no
    /// row for the row probe to find, and a note that says the store holds none beside a sentence that counts the runs contradicts it. The
    /// reply measures coverage from the earliest of those runs, as an answer with rows measures it from its floor: a first run within
    /// <see cref="TruncationSlack"/> of the start is a covered window at the start that was asked for, a later one is a truncated window that
    /// begins at that run. It decides before the row probe, so it also holds when that probe has a floor (a <c>database_name</c> filter that
    /// emptied the page while other databases had rows) or an all-time oldest row that sits after an <c>as_of</c> window: the run-based start is
    /// never later than such a floor.
    /// </summary>
    private static async Task<McpWindowNotice?> RanEmptyWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table)
    {
        if (!ReadStatus(answer).IsEmpty
            || LoggedCollectorOf(relation) is not { } collector
            || System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node
            || node["hints"] is not System.Text.Json.Nodes.JsonObject hints
            || !hints.ContainsKey("successful_runs_in_window"))
        {
            return null;
        }

        var facts = await dataService.GetCollectorRunFactsAsync(serverId, collector, asOfUtc: windowEnd, window: (requestedStart, windowEnd));
        return facts is { SuccessfulRunsInWindow: > 0, FirstSuccessInWindowUtc: { } firstRun }
            ? WindowNotice(firstRun, requestedStart, table)
            : null;
    }

    /// <summary><see cref="RanEmptyWindowNoticeAsync"/> when the answer counts runs, otherwise <see cref="EmptyWindowNoticeAsync"/>.</summary>
    private static async Task<McpWindowNotice?> EmptyAnswerWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table) =>
        await RanEmptyWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table)
        ?? await EmptyWindowNoticeAsync(dataService, relation, serverId, requestedStart, windowEnd, table);

    /// <summary>
    /// #7005: <paramref name="answer"/>, when it is an empty or unavailable status, with <paramref name="notice"/> written in: a payload
    /// that already carries the disclosure keys at its top level (the Performance-Trends envelope) gets its <c>effective_start</c>,
    /// <c>window_truncated</c> and <c>effective_hours_back</c> replaced, any other status carries the three keys under <c>hints</c>
    /// (merged into hints that are already there). Any other status (<c>not_collected</c>, <c>precondition</c>, an error) is
    /// returned as it was: those say their own cause.
    /// </summary>
    internal static string WithWindowNotice(string answer, McpWindowNotice notice, DateTime requestedStart, DateTime windowEnd)
    {
        var status = ReadStatus(answer);
        if (!status.IsEmptyOrUnavailable || status.IsOffline)
        {
            return answer;
        }

        var node = System.Text.Json.Nodes.JsonNode.Parse(answer)!.AsObject();
        if (node.ContainsKey("window_truncated"))
        {
            node["window_truncated"] = notice.WindowTruncated;
            if (node.ContainsKey("effective_start"))
            {
                node["effective_start"] = notice.EffectiveStart ?? McpHelpers.FormatEffectiveStart(requestedStart);
            }

            /* Written in the block that writes window_truncated (the payload census reads the floor's spelling by block); the instant is read back with the invariant round-trip form FormatEffectiveStart writes. */
            if (node.ContainsKey("effective_hours_back"))
                node["effective_hours_back"] = Math.Round((windowEnd - (DateTime.TryParseExact(notice.EffectiveStart, "o", System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind, out var parsed) ? parsed : requestedStart)).TotalHours, 1);

            return node.ToJsonString(McpHelpers.JsonOptions);
        }

        var hints = node["hints"] as System.Text.Json.Nodes.JsonObject ?? new System.Text.Json.Nodes.JsonObject();
        if (hints.ContainsKey("window_truncated"))
        {
            /* The tool's own rung already said it, from its own probe and in step with its message. */
            return answer;
        }

        hints["effective_start"] = notice.EffectiveStart;
        hints["window_truncated"] = notice.WindowTruncated;
        hints["truncation_note"] = notice.TruncationNote;
        node["hints"] = hints;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #7005: a DATA answer (no <c>status</c> key) that carries no window notice yet, with the three keys written in after the tool's own keys: the verdict of <see cref="WindowNoticeAsync"/> over the relation's probe,
    /// the one every windowed tool shares, so a window that starts before the store's data says so. An answer that already
    /// carries <c>window_truncated</c>, or a status of any word, is returned as it was.
    /// </summary>
    internal static Task<string> WithDataWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table) =>
        WithDataWindowNoticeAsync(answer, () => dataService.GetQueryWindowFloorAsync(relation, serverId, requestedStart, windowEnd), requestedStart, windowEnd, table);

    /// <summary>
    /// #7005: the relation form of this method, over a
    /// floor the caller works out itself: a read that spans servers or tables (<c>get_alert_history</c>, <c>get_resource_use_by_tag</c>) or
    /// reads a store that is not a collector table (the analysis findings). The probe is not started for a window no longer than the slack.
    /// </summary>
    internal static async Task<string> WithDataWindowNoticeAsync(
        string answer, Func<Task<DateTime?>> floorProbe, DateTime requestedStart, DateTime windowEnd, string table)
    {
        if (System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node
            || node.ContainsKey("status") || node.ContainsKey("window_truncated"))
        {
            return answer;
        }

        var notice = await WindowNoticeAsync(floorProbe, requestedStart, windowEnd, table);
        /* After the tool's own keys, the place Darling's twin writes them: a payload's key order is part of its shape. Two blocks stay
           last when the payload has them: discontinuities (every trend payload on both SKUs ends with it, BaselineDiscontinuities.PayloadKey)
           and collection_caveats (get_analysis_facts: the caveat block closes the payload), so the notice goes in front of them. */
        var trailing = new List<KeyValuePair<string, System.Text.Json.Nodes.JsonNode?>>();
        foreach (var key in new[] { BaselineDiscontinuities.PayloadKey, "collection_caveats" })
        {
            if (node.ContainsKey(key))
            {
                trailing.Add(new KeyValuePair<string, System.Text.Json.Nodes.JsonNode?>(key, node[key]));
                node.Remove(key);
            }
        }

        AddNoticeKeys(node, notice);
        foreach (var pair in trailing)
        {
            node[pair.Key] = pair.Value;
        }

        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    private static void AddNoticeKeys(System.Text.Json.Nodes.JsonObject node, McpWindowNotice notice)
    {
        node["effective_start"] = notice.EffectiveStart;
        node["window_truncated"] = notice.WindowTruncated;
        /* A payload that already has its own truncation_note (get_analysis_findings: the read-cap cut) keeps it: the window sentence is
           appended when the window is truncated, and a covered window leaves the tool's own value (null when nothing was cut) as it was. */
        if (node.ContainsKey("truncation_note"))
        {
            if (notice.TruncationNote is not null)
            {
                var own = node["truncation_note"]?.GetValue<string>();
                node["truncation_note"] = own is null ? notice.TruncationNote : own + " " + notice.TruncationNote;
            }

            return;
        }

        node["truncation_note"] = notice.TruncationNote;
    }

    /// <summary>
    /// #7005: <see cref="WithEmptyWindowNoticeAsync"/> for an empty or unavailable answer, <see cref="WithDataWindowNoticeAsync"/> for a
    /// data answer, nothing for any other status: the one call a windowed tool wraps its answer in.
    /// </summary>
    internal static async Task<string> WithWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table)
    {
        (answer, var status) = await OfflineInsteadOfEmptyAsync(dataService, serverId, windowEnd, answer, ReadStatus(answer), requestedStart);
        if (status.IsOffline)
        {
            return answer;
        }

        return status.IsEmptyOrUnavailable
            ? (await EmptyAnswerWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table) is { } emptyNotice
                ? WithWindowNotice(answer, emptyNotice, requestedStart, windowEnd)
                : answer)
            : await WithDataWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table);
    }

    /// <summary>
    /// #7167: <paramref name="answer"/>, when it says <c>empty</c> for a server with no successful collection up to the window's end, as an
    /// <c>unavailable</c> answer that says so first. Darling's twin is <c>DarlingServerOfflineNote.EmptyAsync</c>, and the rule is the
    /// same: a server is offline when its newest collection is older than <see cref="ServerHealthThresholds.OfflineThreshold"/> as of the
    /// read's anchor (<paramref name="windowEnd"/>: its <c>as_of</c>, or now), and an empty read is a true negative only when nothing was
    /// missing. Lite reads "newest collection" as the newest SUCCESS run (<see cref="LocalDataService.GetLastSuccessfulCollectionAsync"/>),
    /// since a server it cannot reach still logs failed runs. That is a deliberate second rule beside the Overview band, which reads
    /// every non-skip row (<c>GetServerSummaryAsync</c>): a server logging only ERROR rows shows Fresh there while its reads say nothing is
    /// arriving, and Darling's <c>list_servers</c> splits the same way. Any other status, a server that is not offline, a window that ends at or before
    /// the newest success (an <c>as_of</c> inside collected history stays <c>empty</c>), a server with no success on record that was added
    /// inside the retention horizon (never collected: the tools' own "ever recorded" answers speak for it) and a failed read all return <paramref name="answer"/> unchanged.
    /// A server with no success on record that was added BEFORE <see cref="RetentionService.OldestRetainedInstant"/> (as of the anchor) is offline
    /// too, as Darling reads it through the registration: it had time to collect and never once did. Its registration is
    /// <see cref="LocalDataService.RegisteredAtUtcLookup"/>; none wired keeps the never-collected reading. The sentence names the server
    /// (<see cref="LocalDataService.ServerDisplayNameLookup"/>), as Darling's does. The original answer's wording and hints are dropped with its
    /// word, and the window wrappers add none (<see cref="AnswerStatus.IsOffline"/>).
    /// </summary>
    internal static async Task<string> OfflineInsteadOfEmptyAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, string answer, DateTime? windowStart = null, string? snapshotCollector = null) =>
        (await OfflineInsteadOfEmptyAsync(dataService, serverId, windowEnd, answer, ReadStatus(answer), windowStart, snapshotCollector)).Answer;

    /// <summary>
    /// <see cref="OfflineInsteadOfEmptyAsync(LocalDataService, int, DateTime, string)"/> over a status the caller has already read, so a
    /// window wrapper parses a data page once for its status instead of once per question it asks of it. Returns the answer and its status
    /// (read again only when the answer changed, which only an <c>empty</c> one does).
    /// </summary>
    private static async Task<(string Answer, AnswerStatus Status)> OfflineInsteadOfEmptyAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, string answer, AnswerStatus status, DateTime? windowStart = null,
        string? snapshotCollector = null)
    {
        if (!status.IsEmpty)
        {
            return (answer, status);
        }

        var offline = await OfflineAnswerOrNullAsync(dataService, serverId, windowEnd, windowStart);
        if (offline is not null)
        {
            return (offline, ReadStatus(offline));
        }

        /* #9339: a server that is online now can still have skipped or failed collection inside the window (a THREADPOOL episode starves
           the collector's own connection). A snapshot read that passes its collector says so, with the count and the span, so an empty
           answer does not read as "nothing was waiting". Darling's twin is DarlingServerOfflineNote.EmptyAsync. */
        if (snapshotCollector is not null && windowStart is { } start)
        {
            var gaps = await dataService.GetCollectionGapsAsync(serverId, snapshotCollector, start, windowEnd);
            var noted = CollectionGapNote.Apply(answer, snapshotCollector, gaps);
            return ReferenceEquals(noted, answer) ? (answer, status) : (noted, ReadStatus(noted));
        }

        return (answer, status);
    }

    /// <summary>The offline answer for the server as of <paramref name="windowEnd"/>, or null when it is not offline (or the read failed).</summary>
    private static async Task<string?> OfflineAnswerOrNullAsync(LocalDataService dataService, int serverId, DateTime windowEnd, DateTime? windowStart = null)
    {
        var (lead, newest) = await OfflineLeadOrNullAsync(dataService, serverId, windowEnd);
        if (lead is null)
        {
            return null;
        }

        /* #7724: the window holds a collection (the server went quiet partway through it), so say what was collected through, as Darling does,
           after the offline lead. A caller that does not pass its window start keeps the offline sentence. */
        var offlineOnly = McpHelpers.Status("unavailable", lead + " " + OfflineAnswerEnd);
        return newest is { } last
            ? McpHelpers.OfflineEmptyAnswer(lead, last, windowEnd, windowStart, offlineOnly)
            : offlineOnly;
    }

    /// <summary>
    /// #7724: <paramref name="answer"/>, when it is an <c>unavailable</c> envelope for a server that is offline as of <paramref name="windowEnd"/>,
    /// with the offline sentence (<see cref="OfflineLeadOrNullAsync"/>, the one <see cref="OfflineAnswerOrNullAsync"/> opens with) in front of its
    /// <c>message</c>, as Darling's <c>DarlingServerOfflineNote.WithLeadAsync</c> does. Any other answer, and any answer for a server that is not offline,
    /// comes back unchanged.
    /// </summary>
    internal static async Task<string> WithOfflineLeadAsync(LocalDataService dataService, int serverId, DateTime windowEnd, string answer)
    {
        if (ReadStatus(answer) is not { Word: "unavailable" } || await OfflineLeadOrNullAsync(dataService, serverId, windowEnd) is not ({ } lead, _))
        {
            return answer;
        }

        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject node
                && node["message"] is System.Text.Json.Nodes.JsonValue message && message.TryGetValue<string>(out var text))
            {
                node["message"] = lead + " " + text;
                return node.ToJsonString(McpHelpers.JsonOptions);
            }
        }
        catch (System.Text.Json.JsonException)
        {
        }

        return answer;
    }

    /// <summary>The sentence that opens an offline answer, and the newest SUCCESS collection it judged by (null when the log holds none), or a null lead when the server is not offline as of <paramref name="windowEnd"/> (or the read failed).</summary>
    private static async Task<(string? Lead, DateTime? Newest)> OfflineLeadOrNullAsync(LocalDataService dataService, int serverId, DateTime windowEnd)
    {
        DateTime? last;
        bool attempted;
        try
        {
            last = await dataService.GetLastSuccessfulCollectionAsync(serverId);
            attempted = last.HasValue || await dataService.HasAnyCollectorRowAsync(serverId);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, null);
        }

        if (last is not { } newest)
        {
            /* No SUCCESS row in what the log retains. Darling's rule (ServerHealthClassifier.ClassifyFreshness over the retention horizon):
               a server registered before that horizon has had time to collect and has nothing to show for it, so it is offline, which is
               what a server whose credentials have been wrong since it was added looks like. One registered inside the horizon, or with no
               registration known, keeps the tools' own "never collected" answers. */
            var registered = dataService.RegisteredAtUtcLookup?.Invoke(serverId);
            if (ServerHealthClassifier.ClassifyFreshness(null, registered, RetentionService.OldestRetainedInstant(windowEnd), windowEnd, attempted)
                != ServerFreshness.Offline)
            {
                return (null, null);
            }

            /* #8464: a server the collectors reach and are refused by on every attempt is told from one whose history retention dropped,
               so the sentence sends the reader to the collectors' errors (get_collection_health) and not to retention. */
            return (attempted
                ? $"{OfflineSubject(dataService, serverId)} is offline: its collectors run and every collection fails, so the store holds no successful "
                    + "collection from it and nothing is arriving to read; get_collection_health names the failing collectors and their errors."
                : $"{OfflineSubject(dataService, serverId)} is offline: the store holds no successful collection from it within its retained history, "
                    + "so nothing is arriving to read, whatever the collectors would otherwise report.", null);
        }

        if (windowEnd <= newest
            || ServerHealthClassifier.ClassifyFreshness(newest, windowEnd) != ServerFreshness.Offline)
        {
            return (null, newest);
        }

        var lead = $"{OfflineSubject(dataService, serverId)} is offline: the store has had no successful collection from it since {newest.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture)} UTC, "
            + "so nothing is arriving to read, whatever the collectors would otherwise report.";

        return (lead, newest);
    }

    private const string OfflineAnswerEnd = "An empty result here is missing data, not a finding.";

    /// <summary>The server's display name, as Darling's offline sentence opens with it, or "This server" when no lookup is wired.</summary>
    private static string OfflineSubject(LocalDataService dataService, int serverId) =>
        dataService.ServerDisplayNameLookup?.Invoke(serverId) is { Length: > 0 } name ? name : "This server";

    /// <summary>An answer's <c>status</c> word and <c>message</c>, read with one parse (null when the answer is not a status envelope).</summary>
    private readonly record struct AnswerStatus(string? Word, string? Message)
    {
        public bool IsEmpty => Word == "empty";

        public bool IsEmptyOrUnavailable => Word is "empty" or "unavailable";

        /// <summary>The answer <see cref="OfflineInsteadOfEmptyAsync(LocalDataService, int, DateTime, string)"/> builds.</summary>
        public bool IsOffline => Word == "unavailable" && Message is { } text
            && ((text.Contains(" is offline: ", StringComparison.Ordinal) && text.EndsWith(OfflineAnswerEnd, StringComparison.Ordinal))
                || (text.Contains(" is offline: ", StringComparison.Ordinal) && text.Contains(McpHelpers.CollectedThroughOpening, StringComparison.Ordinal)));
    }

    private static AnswerStatus ReadStatus(string answer)
    {
        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject node
                && node["status"] is System.Text.Json.Nodes.JsonValue status && status.TryGetValue<string>(out var word))
            {
                return new AnswerStatus(word, node["message"] is System.Text.Json.Nodes.JsonValue message && message.TryGetValue<string>(out var text) ? text : null);
            }

            return default;
        }
        catch (JsonException)
        {
            return default;
        }
    }

    /// <summary>
    /// #7167: the message of a quiet-window <c>empty</c> answer, built from the same probe that writes the window notice under it: a window the
    /// store does not reach back to says nothing was read (<see cref="McpHelpers.QuietUnlessCut"/>) instead of claiming it was genuinely quiet.
    /// A failed or absent probe keeps the covered claim.
    /// </summary>
    internal static async Task<string> QuietWindowMessageAsync(
        LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table,
        string factual, string coveredClaim) =>
        await EmptyWindowNoticeAsync(dataService, relation, serverId, requestedStart, windowEnd, table) is { } notice
            ? McpHelpers.QuietUnlessCut(notice.WindowTruncated, notice.EffectiveStart, factual, coveredClaim)
            : factual + coveredClaim;

    /// <summary>#10959: <paramref name="answer"/> with <c>clock_ahead_note</c> when the read measured a clock running ahead of the store's.</summary>
    private static string WithClockAheadNote(string answer, string serverName, TimeSpan? clockAhead)
    {
        if (clockAhead is not { } ahead || System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node)
        {
            return answer;
        }

        node["clock_ahead_note"] = LocalDataService.QueryStoreClockAheadNote(serverName, ahead);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary><see cref="WithWindowNotice"/> over <see cref="EmptyWindowNoticeAsync"/>: the probe runs only for an empty or unavailable answer.</summary>
    internal static async Task<string> WithEmptyWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table)
    {
        (answer, var status) = await OfflineInsteadOfEmptyAsync(dataService, serverId, windowEnd, answer, ReadStatus(answer), requestedStart);
        if (status.IsOffline)
        {
            return answer;
        }

        return status.IsEmptyOrUnavailable
            ? (await EmptyAnswerWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table) is { } emptyNotice
                ? WithWindowNotice(answer, emptyNotice, requestedStart, windowEnd)
                : answer)
            : answer;
    }

    /// <summary>
    /// #7005: the one call for a windowed read whose floor is not one collector table's (<c>get_alert_history</c> over the whole store,
    /// the analysis findings, <c>get_resource_use_by_tag</c> over several tables): an empty or unavailable answer gets the #5015 notice
    /// over <paramref name="floorProbe"/> (null: the store holds nothing in the window), or, when the window ENDS before the oldest
    /// row the store kept (<paramref name="oldestKeptProbe"/>, within the slack), the aged-out answer: <c>window_truncated</c> true and
    /// <c>effective_start</c> that oldest row. A data answer gets the three keys from the same probe.
    /// Any other status is left as it was. When the store holds no row at all, an empty answer says the #5015 no-collection answer.
    /// </summary>
    internal static async Task<string> WithProbedWindowNoticeAsync(
        string answer, Func<Task<DateTime?>> floorProbe, Func<Task<DateTime?>> oldestKeptProbe, DateTime requestedStart, DateTime windowEnd, string table)
    {
        if (!McpHelpers.IsEmptyOrUnavailableStatus(answer))
        {
            return await WithDataWindowNoticeAsync(answer, floorProbe, requestedStart, windowEnd, table);
        }

        var floor = await floorProbe();
        var notice = floor is null && await oldestKeptProbe() is DateTime kept && kept + TruncationSlack >= windowEnd
            ? WindowNotice(kept, requestedStart, table, "This window ends before the first row this server's store kept, so the data may have aged out.")
            : WindowNotice(floor, requestedStart, table, emptyAnswer: true);
        return WithWindowNotice(answer, notice, requestedStart, windowEnd);
    }

    /// <summary>
    /// The three window-floor keys <see cref="WindowNotice"/> answers, as the values a tool writes into its payload.
    /// <see cref="EffectiveStart"/> is null only for an empty answer over a window the store holds nothing in
    /// (#5015): there is no start to name.
    /// </summary>
    internal readonly record struct McpWindowNotice(string? EffectiveStart, bool WindowTruncated, string? TruncationNote)
    {
        /// <summary>
        /// #4966: the same three keys, with the same values and wording, for an <c>empty</c> status, which carries them under
        /// <c>hints</c> (the shape <c>get_query_store_top</c>'s module miss uses): an empty answer over a window the store does
        /// not reach back to is not a true negative, and without them it read as one. A status that says the collector never ran
        /// (<c>not_collected</c>) does not carry them.
        /// </summary>
        internal object AsHints() => new { effective_start = EffectiveStart, window_truncated = WindowTruncated, truncation_note = TruncationNote };
    }

    /// <summary>
    /// #7416 item 21: whether a late first point can be put down to retention. Lite has one store, whose archive keeps
    /// <see cref="RetentionService.ArchiveRetentionMonths"/> months, so the answer is yes only for a truncated window whose requested
    /// start is older than that; a query first run later, or a server added mid-window, gives the same late head with nothing aged out.
    /// Twin of Darling's <c>DurationTrendRouting.DescribeCoverage</c> three-argument form and its <c>tier_keeps_days</c>.
    /// </summary>
    internal static (bool StartOlderThanStore, int StoreKeepsDays) DescribeStoreReach(bool windowTruncated, DateTime startUtc, DateTime nowUtc) =>
        (windowTruncated && startUtc < nowUtc.AddMonths(-RetentionService.ArchiveRetentionMonths), RetentionService.ArchiveRetentionMonths * 30);

    /// <summary>
    /// The disclosure block every Performance-Trends payload carries (#3541 A2), written in the same key order
    /// on both SKUs and on both branches. Lite has ONE tier — DuckDB keeps raw rows (hot rows, then archive files, up to
    /// <see cref="RetentionService.ArchiveRetentionMonths"/>), nothing rolls them up — so <c>source</c> is always <c>raw</c> and
    /// <c>aggregate_note</c> is always null here; what varies is <c>effective_start</c>, the first point the
    /// store actually held for the window, and <c>window_truncated</c>, true when that head sits more than
    /// <see cref="TruncationSlack"/> after what was asked for — the WINDOW floor, spelled apart from the page
    /// dialect's <c>truncated</c> since #3653 item 17 (this file's paged tools mean "limit bit" by that word;
    /// this block means "the store did not hold the head", and no limit changes it). Darling's twin publishes the same keys with
    /// Darling's truth (<c>raw</c>, <c>hourly</c> or <c>rollup+raw</c>), so a client reads one shape across
    /// SKUs even though the depth behind it differs. Emitted as an ordered dictionary rather than an
    /// anonymous type so the data envelope and the empty envelope are built by the same code.
    /// </summary>
    private static void WriteDisclosure(
        Dictionary<string, object?> envelope, DateTime? firstPointUtc, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain)
    {
        var effectiveStart = firstPointUtc ?? startUtc;
        envelope["source"] = "raw";
        /* #11487: UTC with the trailing Z on both paths (the first stored point arrives Kind=Unspecified, the requested start
           Kind=Utc), like every other effective_start and like the points' `time` beside it. */
        envelope["effective_start"] = McpHelpers.FormatEffectiveStart(effectiveStart);
        envelope["effective_hours_back"] = Math.Round((windowEndUtc - effectiveStart).TotalHours, 1);
        /* #3653 item 17: the window floor under its own key, at the same position Darling's TrendDisclosure.WriteTo
           writes it. Darling.Tests' McpPayloadContractCensusTests sweeps this file too and fails a bare
           `truncated` beside `effective_hours_back`; the literal stays a literal so that sweep can see it. */
        var windowTruncated = firstPointUtc is DateTime first && first > startUtc + TruncationSlack;
        envelope["window_truncated"] = windowTruncated;
        /* #7416 item 21: the one reason a late head can be named, at the position Darling's TrendDisclosure.WriteTo writes it. Measured from the window's own
           end (the as_of anchor when one is given), never from the clock, so an anchored read answers as of its anchor. */
        var (startOlderThanStore, storeKeepsDays) = DescribeStoreReach(windowTruncated, startUtc, windowEndUtc);
        envelope["start_older_than_tier"] = startOlderThanStore;
        envelope["tier_keeps_days"] = storeKeepsDays;
        envelope["bucket"] = grain.Bucket;
        /* #3897: the width beside its word, at the position Darling's TrendDisclosure.WriteTo writes it; null on the
           Query Store series, which is not time-bucketed. */
        envelope["bucket_minutes"] = grain.Minutes;
        envelope["aggregate_note"] = grain.AggregateNote;
    }

    /// <summary>
    /// The one payload shape the three Performance-Trends siblings share, so a caller can chart them on one
    /// axis without learning three field names. Darling serializes the same fields.
    /// <para><c>execution_count</c> is the point's summed executions (#8073), the numerator
    /// <c>executions_per_second</c> was built from, so the two agree and a caller summing the count over a
    /// window gets the executions that ran, as <c>aggregate_note</c> says. The rate is the one to chart, and
    /// it is a double: a server running under one execution a second is quiet, not idle, and only the double
    /// can say so.</para>
    /// <para><c>value</c> and <c>elapsed_ms_per_second</c> are the same quantity (#3541): a bare
    /// <c>value</c> named no unit, and a reasoning agent charted it as whatever it guessed. The named field is
    /// the one to read; <c>value</c> stays for the consumer already reading it.</para>
    /// </summary>
    /// <summary>#8575: a Query Store interval still open is rated over the time it has covered, and left unrated (null rates, counted in
    /// <c>unrated_points</c>) when that is under this many seconds, since a rate over a few seconds is noise. The same 60 is written into
    /// the SQL. Darling's twin is <c>DarlingMcpTrendTools.PartialIntervalMinSeconds</c>.</summary>
    internal const int PartialIntervalMinSeconds = 60;

    /// <summary>#8575: a Query Store point whose interval was still open when last captured, with the two keys that say so after its own:
    /// <c>partial</c> is true and <c>covered_seconds</c> is how long the interval had run. A closed interval's point never carries them.</summary>
    private static JsonObject MarkPartial(object point, double coveredSeconds)
    {
        var node = JsonSerializer.SerializeToNode(point, McpHelpers.JsonOptions)!.AsObject();
        node["partial"] = true;
        node["covered_seconds"] = coveredSeconds;
        return node;
    }

    /// <summary>#11187: a Query Store point's interval end, written after the point's own keys (ISO-8601 "o", null when the point
    /// stored no end), so the span is read from the point rather than guessed from the gap to the next one. The other trends'
    /// points have no interval end and never get the key.</summary>
    private static JsonObject WithIntervalEnd(object point, DateTime? intervalEnd)
    {
        var node = JsonSerializer.SerializeToNode(point, McpHelpers.JsonOptions)!.AsObject();
        node["interval_end"] = McpHelpers.FormatUtcInstant(intervalEnd);
        return node;
    }

    internal static string SerializeTrend(
        string serverName, int hours_back, DateTime startUtc, DateTime windowEndUtc, List<QueryTrendPoint> points, TrendGrain grain,
        IReadOnlyList<BaselineDiscontinuity> discontinuities, string? database, bool queryStoreIntervals = false)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hours_back,
            /* #5244: which database the series is limited to: the name for one, null for all (the twin of Darling's database_name echo). */
            ["database_name"] = database,
        };
        /* effective_start is the first COLLECTION the store held — on a bucketed point its first collection, not the
           bucket's start (#3897). */
        WriteDisclosure(envelope, points.Count > 0 ? points[0].FirstCollectionTime ?? points[0].CollectionTime : null, startUtc, windowEndUtc, grain);
        /* #3541 A12: a point with no rate is published as null, never as 0, and the envelope says how many
           and why. Two whys since #3695 / v61 (#3653 A11): the plan-cache trends read the STORED interval,
           so a restart collection (stored 0) is unrated beside the first-in-window LAG case; the Query Store trend stores no sample interval and only hits the second arm, and only for a point that
           stored no end (#4765, a rate over its own stored interval otherwise); the sentence stays true there. Same keys
           and the same sentence as Darling's twin, byte-identical — pinned by McpMissMessageParityPinTests. */
        var unrated = points.Count(p => !p.HasRate);
        var unratedCollections = points.Sum(p => p.UnratedInBucket ?? (p.HasRate ? 0 : 1));
        /* #8575: an open Query Store interval captured for under PartialIntervalMinSeconds is one of the unrated points. */
        var unratedOpenIntervals = points.Count(p => p.PartialCoveredSeconds.HasValue && !p.HasRate);
        envelope["unrated_points"] = unrated;
        /* #3897: a bucket leaves an unknowable collection out of its rates, so the collections are counted apart
           from the points — a restart inside a rated bucket is still reported. Darling's key, at Darling's position. */
        envelope["unrated_collections"] = unratedCollections;
        envelope["unrated_note"] = unratedCollections == 0
            ? null
            : $"{CountText.Plural(unratedCollections, "collection")} had no knowable rate: a rate is a collection's work divided by the seconds it accrued over, and that denominator is unknowable two ways, the collection's STORED sample interval is 0 (a restart or counter reset: the collector could not difference its two snapshots, so the zeros beside it were never measured), or the collection is rated against the PREVIOUS one and has none inside the window (the window's first collection where no interval was stored, or one landing in the same second as its predecessor). Unknowable is not 0: such a collection is left out of its point's rates rather than counted as zero, and a point that held nothing else carries null rates ({unrated} here)."
              + (unratedOpenIntervals == 0
                  ? ""
                  : $" Of those, {unratedOpenIntervals} {(unratedOpenIntervals == 1 ? "is a Query Store interval" : "are Query Store intervals")} still open that had run under {PartialIntervalMinSeconds} seconds when last captured: a rate over so few seconds is noise, so the rates are null (covered_seconds says how long each had run).");
        envelope["trend"] = points.Select(p =>
        {
            var point = new
            {
                time = McpHelpers.FormatUtcInstant(p.CollectionTime),
                /* #8572: the rates go through the one rate rounding rule the perfmon trends use (13 decimals of float noise otherwise). */
                value = TrendPayloads.RoundRate(p.Value, 6),
                elapsed_ms_per_second = TrendPayloads.RoundRate(p.Value, 6),
                execution_count = p.ExecutionCount,
                executions_per_second = TrendPayloads.RoundRate(p.ExecutionsPerSecond, 6),
                /* #3897: the bucket's worst single collection; null where a point is not a bucket of collections. */
                peak_elapsed_ms_per_second = TrendPayloads.RoundRate(p.PeakElapsedMsPerSecond, 6),
            };
            /* #11187: the Query Store trend adds interval_end to every point, before the open-interval keys MarkPartial appends. */
            object shaped = queryStoreIntervals ? WithIntervalEnd(point, p.IntervalEnd) : point;
            return p.PartialCoveredSeconds is double covered ? MarkPartial(shaped, covered) : shaped;
        });
        /* #3653 A5: trailing, after the points, on the data envelope only — the window's baseline
           discontinuities, the same key and shape Darling's SerializeTrend writes (BaselineDiscontinuities). */
        envelope[BaselineDiscontinuities.PayloadKey] = BaselineDiscontinuities.ToPayload(discontinuities);

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <see cref="McpHelpers.Status"/> with the disclosure block beside <c>status</c> and <c>message</c>, so
    /// an empty Performance-Trends answer carries the same six keys the data envelope does (#3541 A2) — a
    /// caller reads <c>source</c> without first checking whether it got data.
    /// </summary>
    private static string EmptyStatus(string status, string message, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain, string? database)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["status"] = status,
            ["message"] = message,
            /* #5244 review L2: the echo the data envelope writes (the name for one database, null for all), so an empty
               answer says which database it was limited to; Darling's twin writes Describe() here. */
            ["database_name"] = McpDatabaseSelection.Describe(database == null ? null : new[] { database }),
        };
        WriteDisclosure(envelope, null, startUtc, windowEndUtc, grain);
        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The server's name with the database an answer covered (#5244), Darling's <c>DarlingMcpTrendTools.ScopedServer</c>
    /// for one database: with a filter the read looked at that database only, so "nothing recorded for the server" would
    /// be a verdict about a database it never read. No filter leaves the name as it was. The never-sampled answer stays
    /// on the bare name, because its probe is server-wide and its verdict is too.
    /// </summary>
    private static string ScopedServer(string serverName, string? database) =>
        serverName + McpBlockingTools.ForChosenDatabase(database);

    /// <summary>
    /// The two-branch empty answer the two new Performance-Trends siblings share (#2484), word for word with
    /// Darling's <c>DarlingMcpTrendTools.QuietWindowMessage</c> / <c>NeverSampledMessage</c> and phrased like
    /// the get_query_duration_trend answer that already ships -- a user moving between the SKUs, or between
    /// the three trends, must not be told a different story about the same state. Lite has no third state:
    /// nothing here drops a window's head behind a tier boundary, so "quiet, widen hours_back" is always
    /// true of a sampled server with nothing in the window (Darling's routed twins add the dropped-or-
    /// unmaterialized state, which only a tiered store can be in).
    /// </summary>
    private static async Task<string> EmptyTrendAsync(
        Task<bool> probe, string serverName, string? database, int hours_back, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain,
        string what, string checkThis, LocalDataService dataService, QueryWindowRelation relation, int serverId, string table,
        Func<Task<string?>>? neverSampledOverride = null, Func<Task<string?>>? healthyEmptyProbe = null)
    {
        var everSampled = await probe;

        /* #6181: a caller that can tell "no sample yet, but the source is healthy" supplies the whole answer for the
           never-sampled state; null keeps the standard text. #10212: asked before the healthy-empty answer below, so the first-interval
           sentence (Query Store on, interval not closed yet) still wins for the caller that supplies both. */
        if (!everSampled && neverSampledOverride != null && await neverSampledOverride() is { } overrideText)
        {
            return EmptyStatus("unavailable", overrideText, startUtc, windowEndUtc, grain, database);
        }

        /* #6453: no row EVER stored is a true negative, not "unavailable", when the collector's newest run completed clean:
           it looked and the server had nothing to report, which collection health calls HEALTHY. Darling's twin. */
        if (!everSampled && healthyEmptyProbe != null && await healthyEmptyProbe() is { } healthyEmpty)
        {
            return EmptyStatus("empty", healthyEmpty, startUtc, windowEndUtc, grain, database);
        }

        /* #7167: a window the store does not reach back to says nothing was read instead of claiming to be quiet. */
        return everSampled
            ? EmptyStatus(
                "empty",
                await QuietWindowMessageAsync(
                    dataService, relation, serverId, startUtc, windowEndUtc, table,
                    $"No {what} samples were recorded for {ScopedServer(serverName, database)} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                    ". This server HAS been sampled before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."),
                startUtc, windowEndUtc, grain, database)
            : EmptyStatus(
                "unavailable",
                $"No {what} samples have EVER been recorded for {serverName}. This is not an empty window: nothing at all has been stored for this server, so it is NOT a quiet server. {checkThis}",
                startUtc, windowEndUtc, grain, database);
    }

    /// <summary>
    /// One point of get_query_trend (#7907): the bucket it is stamped at, the first collection it holds (the store's
    /// <c>effective_start</c> when it is the first point), how many collections it holds, and their folded figures.
    /// </summary>
    internal sealed record QueryTrendBucket(DateTime BucketStart, DateTime FirstCollectionTime, int CollectionCount, QueryStatsHistoryRow Figures);

    /// <summary>
    /// #7608: folds the history rows to one point per <c>collection_time</c>, the rule Darling's raw tier applies in SQL.
    /// Deltas are summed over every row. <c>MinDop</c>, <c>MaxDop</c>, <c>QueryPlanHash</c> and <c>PlanCount</c> come only
    /// from the rows that ran in the interval (<c>DeltaExecutions &gt; 0</c>), so a stale plan's lifetime DOP does not
    /// ride along. When none ran, the hash and count come from all the rows and the DOP pair is null: the DOP describes
    /// an execution and there was none. <c>QueryPlanHash</c> is the hash when every such row carries the
    /// same one and empty (null in the payload) otherwise. <c>PlanCount</c> is the number of distinct non-empty hashes.
    /// The points come back oldest first. <see cref="BucketPoints"/> applies the same rule at bucket grain.
    /// </summary>
    internal static List<QueryStatsHistoryRow> OnePointPerCollection(List<QueryStatsHistoryRow> rows) =>
        Fold(rows, r => r.CollectionTime).Select(p => p.Figures).ToList();

    /// <summary>
    /// #7907: folds the history rows to one point per <paramref name="bucketMinutes"/>-wide bucket from the window's
    /// start, by the <see cref="OnePointPerCollection"/> rule over every row the bucket holds: deltas summed across
    /// its collections and handles, the DOP pair and plan facts from the rows that ran in it. Each point carries its
    /// first collection and how many collections it holds.
    /// </summary>
    internal static List<QueryTrendBucket> BucketPoints(List<QueryStatsHistoryRow> rows, int bucketMinutes, DateTime windowStart) =>
        Fold(rows, r => TrendBuckets.BucketStart(r.CollectionTime, bucketMinutes, windowStart));

    private static List<QueryTrendBucket> Fold(List<QueryStatsHistoryRow> rows, Func<QueryStatsHistoryRow, DateTime> pointOf)
    {
        var points = new List<QueryTrendBucket>();
        foreach (var group in rows.GroupBy(pointOf))
        {
            var members = group.ToList();
            var ran = members.Where(m => m.DeltaExecutions > 0).ToList();
            var anyRan = ran.Count > 0;
            if (!anyRan) ran = members;
            var hashes = ran.Select(m => m.QueryPlanHash).Distinct(StringComparer.Ordinal).ToList();
            var planCount = ran.Select(m => m.QueryPlanHash).Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).Count();
            var firstCollection = members.Min(m => m.CollectionTime);
            var collectionCount = members.Select(m => m.CollectionTime).Distinct().Count();
            if (members.Count == 1)
            {
                members[0].PlanCount = planCount;
                if (!anyRan) { members[0].MinDop = null; members[0].MaxDop = null; }
                points.Add(new QueryTrendBucket(group.Key, firstCollection, collectionCount, members[0]));
                continue;
            }

            points.Add(new QueryTrendBucket(group.Key, firstCollection, collectionCount, new QueryStatsHistoryRow
            {
                CollectionTime = group.Key,
                DeltaExecutions = members.Sum(m => m.DeltaExecutions),
                DeltaCpuUs = members.Sum(m => m.DeltaCpuUs),
                DeltaElapsedUs = members.Sum(m => m.DeltaElapsedUs),
                DeltaLogicalReads = members.Sum(m => m.DeltaLogicalReads),
                DeltaLogicalWrites = members.Sum(m => m.DeltaLogicalWrites),
                DeltaPhysicalReads = members.Sum(m => m.DeltaPhysicalReads),
                DeltaRows = members.Sum(m => m.DeltaRows),
                DeltaSpills = members.Sum(m => m.DeltaSpills),
                MinDop = anyRan ? ran.Min(m => m.MinDop) : null,
                MaxDop = anyRan ? ran.Max(m => m.MaxDop) : null,
                QueryPlanHash = hashes.Count == 1 ? hashes[0] : "",
                PlanCount = planCount,
            }));
        }

        return points.OrderBy(p => p.BucketStart).ToList();
    }

    [McpServerTool(Name = "get_query_trend"), Description("Gets a time-series of performance metrics for a specific query identified by its query_hash. Use this after identifying a problematic query from get_top_queries_by_cpu or get_query_store_top to see how it has changed over time. Points are time buckets (bucket, bucket_minutes, aggregate_note) sized to the window unless bucket_minutes names a width: each point sums the collections it holds across the query's plans and handles, collection_count says how many, and avg_cpu_ms and avg_elapsed_ms are weighted by executions. min_dop and max_dop are each plan's cached extremes across the plans that ran in the bucket (a bucket where nothing ran leaves both blank), plan_count says how many plans, and query_plan_hash is null when that is more than one or no hash was captured. The answer is held to the 32,768-byte response budget: when points were left off the start (the oldest, so the newest are kept and the points stay oldest first), budget_truncated is true and budget_note says how many fit, which bucket_minutes reads the whole window, and the as_of that reads the points before the first one returned. When the query_hash belongs to a host object (a procedure or function) in the window, host_object names it, and host_object_note says dynamic SQL can split one statement across many hashes and where to read the procedure's whole CPU; the keys are absent for an ad-hoc hash." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetQueryTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The query_hash value from get_top_queries_by_cpu or get_query_store_top.")] string query_hash,
        [Description("The database name the query belongs to.")] string database_name,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #7907: bucketed and capped like the sibling trends. Lite collects query_stats every minute, so a point per
               collection is about 1,440 points over the default day and about 10,000 over a week. */
            var budget = TrendBudget.Mcp(TrendBuckets.QueryTrendMcpAutoPoints, TrendBuckets.QueryTrendMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            /* #7608: one query_hash runs under several sql_handles and plans, and the store keeps a row per handle per
               collection, so the rows are folded to one point per bucket (one per collection_time at a one-minute width).
               The window start is in the store's frame (naive UTC) so a clamped first point prints like the others. */
            var windowStart = DateTime.SpecifyKind(windowEnd.AddHours(-hours_back), DateTimeKind.Unspecified);
            var points = BucketPoints(
                await dataService.GetQueryStatsHistoryAsync(resolved.ServerId, database_name, query_hash, hours_back, asOfUtc: windowEnd),
                bucketMinutes, windowStart);
            if (points.Count == 0)
            {
                /* #7005: the empty answer says whether the store holds the window. */
                return await WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                        ?? McpHelpers.Status("empty", $"No history found for query_hash '{query_hash}' in database '{database_name}' with{McpHelpers.InTheLast($"{hours_back} hours")}."),
                    dataService, QueryWindowRelation.QueryStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "query_stats");
            }

            var result = points.Select(p =>
            {
                var r = p.Figures;
                return new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.BucketStart),
                    execution_count = r.DeltaExecutions,
                    cpu_ms = Math.Round(r.DeltaCpuMs, 2),
                    elapsed_ms = Math.Round(r.DeltaElapsedMs, 2),
                    avg_cpu_ms = Math.Round(r.AvgCpuMs, 2),
                    avg_elapsed_ms = Math.Round(r.AvgElapsedMs, 2),
                    logical_reads = r.DeltaLogicalReads,
                    logical_writes = r.DeltaLogicalWrites,
                    physical_reads = r.DeltaPhysicalReads,
                    rows = r.DeltaRows,
                    spills = r.DeltaSpills,
                    min_dop = r.MinDop,
                    max_dop = r.MaxDop,
                    query_plan_hash = string.IsNullOrEmpty(r.QueryPlanHash) ? null : r.QueryPlanHash,
                    plan_count = r.PlanCount,
                    collection_count = p.CollectionCount,
                };
            });

            /* The same disclosure block Darling's get_query_trend has carried since #2353 and the
               duration-trend trio carries on both SKUs since #3541 A2 — with Lite's truth: one raw tier,
               bucketed, the first collection the store held as effective_start (not its bucket's start). */
            var envelope = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["database_name"] = database_name,
                ["query_hash"] = query_hash,
                ["hours_back"] = hours_back,
            };
            WriteDisclosure(envelope, points[0].FirstCollectionTime, windowEnd.AddHours(-hours_back), windowEnd,
                QueryTrendBucketed(bucketMinutes, bucket_minutes is not null, budget.AutoPoints));
            envelope["data_points"] = points.Count;
            envelope["trend"] = result;
            /* #3653 A5: the window's baseline discontinuities as the trailing key — see BaselineDiscontinuities. */
            envelope[BaselineDiscontinuities.PayloadKey] = BaselineDiscontinuities.ToPayload(
                await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd));

            /* #11325: Darling's twin, same keys. A hash that dynamic SQL splits across many hashes shows only its own share here, so a
               hash that belongs to a host object says which one. Lite has no read that ranks a host object's hashes together:
               get_top_queries_by_cpu ranks per (database, query_hash, host_object) with no host-object filter or grouping, so the
               fragments usually fall below its cutoff. get_top_procedures_by_cpu reads procedure_stats, which is keyed on the procedure,
               so a stored procedure's row is its whole CPU in one row (a function or trigger host has no row there). The note
               says exactly that and nothing more. The read has no try/catch: it is an index-sized read, and an error there is an
               error, not an answer without the keys. A hash with no host object adds nothing. */
            var hostObject = await dataService.GetHostObjectAsync(resolved.ServerId, database_name, query_hash, hours_back, asOfUtc: windowEnd);
            if (hostObject is not null)
            {
                envelope["host_object"] = hostObject;
                envelope["host_object_note"] =
                    $"This query_hash belongs to {hostObject}. "
                    + "Dynamic SQL with per-value literals splits one statement across many hashes, so this trend shows only this hash's share. "
                    + "Lite has no read that ranks a host object's hashes together. If the host object is a stored procedure, get_top_procedures_by_cpu "
                    + "(database_name, then find full_name) has the procedure's whole CPU in one row, not split by hash.";
            }


            /* #8812: an answer over the response budget keeps the NEWEST points that fit it, still oldest first, and says so
               (budget_truncated, budget_note, with the first point returned, the bucket width that fits the window and the as_of
               that reads the points before it), as Darling's twin does. */
            return McpResponseBudget.CapArray(
                JsonSerializer.SerializeToNode(envelope, McpHelpers.JsonOptions)!.AsObject(), "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, points[points.Count - kept].BucketStart), McpResponseBudget.DefaultBytes,
                "budget_truncated", "budget_note", (node, kept) => node["data_points"] = kept, keepNewest: true);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_query_trend", ex);
        }
    }
}
