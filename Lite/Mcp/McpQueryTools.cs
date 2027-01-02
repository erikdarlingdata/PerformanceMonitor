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
    /// The way on from a get_top_queries_by_cpu page cut for the budget (#8568), as Darling's twin words it. The page is heaviest
    /// first, so a smaller top returns the heaviest again and a filter or the longer text lists the lighter ones left out.
    /// </summary>
    internal static string TopQueriesCutRemedy(bool fullText, int kept, IReadOnlyList<string?> databases)
    {
        var rest = McpResponseBudget.RestRemedy(kept, databases.Count, null, new McpResponseBudget.ReadOnFilter("database_name", i => databases[i]));
        return fullText ? "Omit full_text to fit more queries as 400-character previews. " + rest : rest;
    }

    /// <summary>The <c>cpu_attribution</c> of a reply, for the ranked CPU (ms) of the rows it holds. A failed read of the server's CPU or cores
    /// leaves the ratio not known and never costs the rows (#13660).</summary>
    private static async Task<Func<double, object>> CpuAttributionAsync(
        LocalDataService dataService, int serverId, DateTime startUtc, DateTime endUtc, bool truncated, string tool)
    {
        var attributionOf = await ExplainingRead.OrElseAsync<Func<double, CpuAttribution.Result>>(async _ =>
        {
            var cpuAggregateTask = dataService.GetCpuWindowAggregateAsync(serverId, startUtc, endUtc);
            var propertiesTask = dataService.GetLatestServerPropertiesAsync(serverId);
            await Task.WhenAll(cpuAggregateTask, propertiesTask);
            var cpuAggregate = await cpuAggregateTask;
            var properties = await propertiesTask;
            /* The core count is what the server is given: on an Azure SQL Database the stored cpu_count is the schedulers it can see,
               which can be more than its vCores, so this divides by its vcore_count, or omits the ratio for a DTU-model objective or
               an elastic pool (see CpuAttribution). */
            return rankedCpuSeconds => CpuAttribution.Compute(
                rankedCpuSeconds, startUtc, endUtc,
                cpuAggregate.SampleCount, cpuAggregate.FirstSample, cpuAggregate.LastSample, cpuAggregate.AvgSqlCpuPercent,
                properties?.EngineEdition, properties?.CpuCount ?? 0, properties?.VcoreCount);
        },
        CpuAttribution.NotRead,
        ex => AppLogger.Warn("McpQueryTools", $"{tool}: the server's CPU could not be read, so cpu_attribution has no ratio: {ex.Message}"),
        CancellationToken.None);
        var spanNote = truncated
            ? $"The raw data starts at {McpHelpers.FormatEffectiveStart(startUtc)}: cpu_attribution covers the time from there."
            : null;
        return rankedCpuMs =>
        {
            var attribution = attributionOf(rankedCpuMs / 1000.0);
            return new
            {
                ranked_cpu_seconds = attribution.RankedCpuSeconds,
                sql_cpu_seconds_in_window = attribution.SqlCpuSecondsInWindow,
                attributed_cpu_ratio = attribution.AttributedCpuRatio,
                note = spanNote is null ? attribution.Note : (attribution.Note is null ? spanNote : attribution.Note + " " + spanNote)
            };
        };
    }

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
            string FilteredMiss(McpWindowNotice? notice)
            {
                if (tagScope.Active)
                {
                    return McpHelpers.Status("empty", MissUnlessNothingCollected(
                        notice,
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'",
                        $". The tag filter was applied in SQL before the top-{top} ranking."));
                }

                /* A filtered miss is not a collection miss — same words as Darling's twin. */
                return McpHelpers.Status(
                    "empty",
                    MissUnlessNothingCollected(
                        notice,
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} has a cached plan with lifetime max_dop >= {minMaxDop}",
                        $". The filter was applied in SQL over the whole window, so this is the window's answer rather than a page artefact: drop parallel_only / min_dop to see the unfiltered ranking, or confirm current parallelism when Query Store is on: find the statement in get_query_store_top (filter by database_name, match on query_hash) and pass that row's database_name and plan_id to analyze_query_store_plan (Lite keeps no plans, so analyze_query_plan cannot answer)."),
                    new { filter_applied = filterApplied });
            }

            async Task<string> EmptyAnswerAsync()
            {
                /* #6127 (Darling's twin): a window that stored snapshots but none with a measured delta is not a collection miss. */
                var (snapshots, newestMeasured) = await dataService.GetQueryStatsSnapshotProbeAsync(
                    resolved.ServerId, hours_back, asOfUtc: windowEnd, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name });
                if (snapshots > 0)
                {
                    /* #12948: snapshots in one part of the range say nothing for the part nobody watched. */
                    var watched = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "query_stats", windowEnd.AddHours(-hours_back), windowEnd);
                    return McpHelpers.Status(
                        "empty",
                        McpHelpers.SnapshotsWithoutDeltaMessage(resolved.DisplayName, hours_back, snapshots, newestMeasured, windowEnd, watched),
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
                WatchVerdict judged;
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_stats", range: (requestedStart, windowEnd))
                    ?? EmptyCollectorRan(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "query_stats", hours_back, asOfUtc: windowEnd),
                        "query_stats", hours_back, "executed statements", database_name,
                        watched: judged = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "query_stats", windowEnd.AddHours(-hours_back), windowEnd))
                    /* #13308: the reason nothing was watched goes in the hints, as in Darling. */
                    ?? McpHelpers.Status(
                        "unavailable", "No query stats available for the specified time range.",
                        judged.IsAllClear ? null : default(McpWindowNotice).Judged(judged, windowEnd).AsHints());
            }

            if (rows.Count == 0 && (tagScope.Active || minMaxDop > 0))
            {
                var missNotice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.QueryStats, resolved.ServerId, requestedStart, nowUtc, "query_stats");
                return await WithEmptyWindowNoticeAsync(FilteredMiss(missNotice), dataService, missNotice, resolved.ServerId, requestedStart, nowUtc);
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
            /* #13457: the share starts where the list does, also inside the slack that calls the window truncated. */
            var attributionOf = await CpuAttributionAsync(dataService, resolved.ServerId, effectiveStart, nowUtc, truncated, "get_top_queries_by_cpu");

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                query_hash = r.QueryHash,
                tag = tagScope.TagOfHash(r.QueryHash),
                query_plan_hash = QueryHashIdentity.OwnValue(r.QueryHash, r.QueryPlanHash),
                sql_handle = QueryHashIdentity.OwnValue(r.QueryHash, r.SqlHandle),
                plan_handle = QueryHashIdentity.OwnValue(r.QueryHash, r.PlanHandle),
                execution_count = r.TotalExecutions,
                total_cpu_ms = r.TotalCpuMs,
                total_elapsed_ms = r.TotalElapsedMs,
                avg_cpu_ms = TrendPayloads.RoundRate(r.AvgCpuMs, 2), // #8572
                avg_elapsed_ms = TrendPayloads.RoundRate(r.AvgElapsedMs, 2),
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
                avg_reads = TrendPayloads.RoundRate(r.AvgReads, 2),
                // #2012 stage 2: same annotations as Darling's twin — the host object joins the
                // grouping key, so proc-hosted INSERT...EXEC callers sharing a hash land in
                // separate, correctly-labeled rows; null = ad-hoc/prepared text (or pre-upgrade
                // history, which ages out with retention).
                host_object = r.HostObjectName,
                query_text = McpHelpers.TruncateStatement(r.QueryText, queryTextLength),
                query_text_truncated = (SensitiveStatements.Text(r.QueryText)?.Length ?? 0) > queryTextLength,
                distinct_texts = r.DistinctTexts,
                text_note = r.DistinctTexts > 1 && r.QueryText != PerformanceMonitor.Common.QueryHashIdentity.SharedText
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
                cpu_attribution = attributionOf(rows.Sum(r => r.TotalCpuMs)),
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
                payload, "queries", "heaviest first", "queries", kept => TopQueriesCutRemedy(full_text, kept, rows.Select(r => (string?)r.DatabaseName).ToList()), McpResponseBudget.DefaultBytes,
                "budget_truncated", "budget_note", (kept, count) =>
                {
                    kept["truncated"] = moreThanTop || count < rows.Count;
                    /* #13490: the CPU share is that of the rows the cut leaves. */
                    kept["cpu_attribution"] = JsonSerializer.SerializeToNode(attributionOf(rows.Take(count).Sum(r => r.TotalCpuMs)), McpHelpers.JsonOptions);
                });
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
        CollectorRunFacts facts, string collectorName, int hoursBack, string found, string? databaseName, string? storedRowsExplanation = null,
        WatchVerdict? watched = null)
    {
        var message = facts.RanFoundNothing(collectorName, hoursBack, found,
            string.IsNullOrEmpty(databaseName) ? null : McpDatabaseSelection.Scope(new[] { databaseName }), storedRowsExplanation: storedRowsExplanation, watched: watched);
        /* #9341: when the runs stored rows, the count beside the run count says what the sentence rests on. */
        return message is null ? null : McpHelpers.Status("empty", message, new { successful_runs_in_window = facts.SuccessfulRunsInWindow, rows_collected_in_window = facts.RowsCollectedInWindow });
    }

    /// <summary>#5633 item 3: the empty-page envelope of get_top_procedures_by_cpu, from the collector's own run history. Two cycles only while
    /// the collector is new; <c>empty</c> once it has run and found no procedure in the window. Words in <see cref="CollectorRunFacts"/>,
    /// shared with Darling's twin.</summary>
    internal static string EmptyProcedureStatsStatus(CollectorRunFacts facts, int hoursBack, int databasesLeftOut = 0, WatchVerdict? watched = null)
    {
        var (status, message) = facts.ProcedureStatsEmpty(hoursBack, databasesLeftOut, watched);
        return McpHelpers.Status(status, message);
    }

    [McpServerTool(Name = "get_top_procedures_by_cpu"), Description("Gets the most expensive stored procedures ranked by total CPU time over a window ending at as_of. Delta-based: requires ~30 minutes after adding a new server before data appears. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes, not windowed (extremes_note flags a provably stale one); cpu_attribution's ratio is omitted, not invented, when its inputs are missing. window_truncated marks a window floor, not a page cut; effective_start / effective_hours_back give the reach actually served. <<GUIDE>> Shows execution counts, CPU/elapsed times, and I/O metrics. Delta-based: requires ~30 minutes after adding a new server before data appears. Reads the raw tier only, which can be shorter than hours_back when the store holds less history than the window (a young install, or a window older than the archive keeps). With no database_name, rows from a database the server no longer lists rank after the listed ones and carry database_dropped: true. The page is held to the 32,768-byte response budget, heaviest first, whole rows only: budget_truncated and budget_note appear only on a cut page, and budget_note names the offset that reads on." + McpHelpers.WindowTruncatedDescription + " " + McpToolGuideTopics.CpuTimeExtremesAndAttribution)]
    public static async Task<string> GetTopProceduresByCpu(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of top procedures. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadScope.ParameterDescription)] string? tag = null,
        [Description("Procedures to skip before the page, heaviest first (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0)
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
            var offsetError = McpHelpers.ValidateOffset(offset, top);
            if (offsetError != null) return offsetError;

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
            /* Read for offset + top + 1 rows: the extra row is the observed signal that the window held more procedures than the page reaches,
               and the leading rows are the same rows in the same order (Darling's twin reads the same way). */
            var fetch = offset + top + 1;
            var rows = await dataService.GetTopProceduresByCpuAsync(resolved.ServerId, hours_back, fetch, serverClock: serverClock, databaseNames: string.IsNullOrEmpty(database_name) ? null : new[] { database_name }, asOfUtc: windowEnd, excludeDatabaseNames: droppedDatabases, tags: tagScope);
            /* #7725: the databases the server still lists rank first, as above. What the limit leaves is filled from the left-out databases,
               ranked the same way and marked database_dropped (Darling twin does the same), so a dropped database rows never push out a
               listed row and the grid is not empty while the work is on record. databases_left_out then names only the databases with no row up to the page's end. */
            if (droppedDatabases is { Count: > 0 } && rows.Count < fetch)
            {
                var fill = await dataService.GetTopProceduresByCpuAsync(resolved.ServerId, hours_back, fetch - rows.Count, serverClock: serverClock, databaseNames: droppedDatabases, asOfUtc: windowEnd, tags: tagScope);
                rows = [.. rows, .. fill];
            }

            var fetchedCount = rows.Count;
            var moreThanTop = fetchedCount > offset + top;
            /* The rows up to the page's end, so a later page does not name a database an earlier page showed (#12909). */
            var shownDatabases = rows.Take(offset + top).Select(r => (string?)r.DatabaseName).ToList();
            rows = rows.Skip(offset).Take(top).ToList();
            if (rows.Count == 0 && offset > 0 && fetchedCount > 0)
                return McpHelpers.Status("empty", $"No procedures past offset {offset}: the window holds {fetchedCount}.");

            /* #5633 review (finding D): the narrowing is disclosed, never silent (Darling's twin does the same, in the same words). The names
               it left out ride the envelope of an empty page and of a page with rows, and an empty page's sentence claims only the databases
               the server still has, so "the collector recorded nothing" is never said over a window with rows in a dropped database. */
            var leftOut = DatabasesLeftOut.Distinct(droppedDatabases);
            if (rows.Count == 0 && tagScope.Active)
            {
                var missNotice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.ProcedureStats, resolved.ServerId, requestedStart, nowUtc, "procedure_stats");
                return await WithEmptyWindowNoticeAsync(McpHelpers.WithDatabasesLeftOut(McpHelpers.Status("empty", MissUnlessNothingCollected(
                        missNotice,
                        $"No procedure on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'",
                        $". The tag filter was applied in SQL before the top-{top} ranking.")), leftOut)!,
                    dataService, missNotice, resolved.ServerId, requestedStart, nowUtc);
            }

            if (rows.Count == 0)
            {
                /* #7724: the collector's no-run answers are unavailable, which WithEmptyWindowNoticeAsync leaves alone. For a server that is offline
                   by the SUCCESS-run rule the offline lead goes in front of them (Darling's twin does the same). */
                var emptyPage = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "procedure_stats")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats", range: (requestedStart, windowEnd))
                    ?? EmptyProcedureStatsStatus(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "procedure_stats", hours_back, asOfUtc: windowEnd),
                        hours_back, leftOut?.Count ?? 0,
                        await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "procedure_stats", windowEnd.AddHours(-hours_back), windowEnd));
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
            /* #13457: the share starts where the list does, also inside the slack that calls the window truncated. */
            var attributionOf = await CpuAttributionAsync(dataService, resolved.ServerId, effectiveStart, nowUtc, truncated, "get_top_procedures_by_cpu");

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
                avg_cpu_ms = TrendPayloads.RoundRate(r.AvgCpuMs, 2), // #8572
                avg_elapsed_ms = TrendPayloads.RoundRate(r.AvgElapsedMs, 2),
                min_cpu_ms = r.MinCpuMs,
                max_cpu_ms = r.MaxCpuMs,
                min_elapsed_ms = r.MinElapsedMs,
                max_elapsed_ms = r.MaxElapsedMs,
                /* #2235: same lifetime-extremes flag as the queries tool. Mirrors Darling. */
                extremes_note = QueryStatExtremes.LifetimeExtremeNote(
                    r.TotalCpuMs, r.MaxCpuMs, r.TotalElapsedMs, r.MaxElapsedMs),
                avg_reads = TrendPayloads.RoundRate(r.AvgReads, 2),
                total_logical_reads = r.TotalLogicalReads,
                total_logical_writes = r.TotalLogicalWrites,
                total_physical_reads = r.TotalPhysicalReads,
                total_spills = r.TotalSpills
            });

            var leftOutWithoutRows = DroppedDatabaseMark.WithoutRows(leftOut, shownDatabases);
            var reply = WithTagFilter(new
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
                cpu_attribution = attributionOf(rows.Sum(r => r.TotalCpuMs)),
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

                /* True when the window held more procedures than the page reaches. */
                node["truncated"] = moreThanTop;
            });
            /* #12909: the page ends at the last whole row that fits the response budget. */
            /* #13490: the CPU share is that of the rows the cut leaves. */
            return McpResponseBudget.CapProceduresReply(reply, offset, windowEnd, moreThanTop, onKept: (kept, count) =>
                kept["cpu_attribution"] = JsonSerializer.SerializeToNode(attributionOf(rows.Take(count).Sum(r => r.TotalCpuMs)), McpHelpers.JsonOptions));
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

    /// <summary>#13018: the message of a plain Query Store read that found nothing, for a server with history outside the range, or null when the
    /// store holds none. Twin of Darling's <c>RetentionCause.OutsideHistoryAsync</c>.</summary>
    private static async Task<string?> OutsideQueryStoreHistoryAsync(
        LocalDataService dataService, int serverId, string serverName, DateTime start, DateTime end, WatchVerdict watched) =>
        await dataService.GetOldestQueryStoreRowAsync(serverId) is { } historyStart
            ? CollectorRuntimePrecondition.QueryStoreOutsideHistoryMessage(serverName, start, end, historyStart, "raw Query Store data", watched.Sentence)
            : null;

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
                {
                    /* #12948: rows in part of the range do not make the filter's zero true for the part nobody watched. */
                    var overRuns = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "query_store", requestedStart, nowUtc);
                    return module_name is null
                        ? McpHelpers.QueryStoreExecutionTypeEmpty(execution_type!, hours_back, database_name, null, null, overRuns, nowUtc)
                        /* The module miss hands back the window it read: "did not run" is a claim about that
                           window, and the raw tier may not reach the whole of the one asked for. */
                        : McpHelpers.QueryStoreModuleEmpty(module_name, execution_type, hours_back, database_name, truncated, new
                        {
                            effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                            effective_hours_back = Math.Round((nowUtc - effectiveStart).TotalHours, 1),
                            window_truncated = truncated
                        }, null, overRuns, nowUtc);
                }

                var watched = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "query_store", requestedStart, nowUtc);
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_store")
                    /* #2546: the sentence below GUESSES ("may not be enabled"), and it had to, because the
                       read had no way to find out. The store has known all along — query_store_health
                       records actual_state per database every hour for exactly this purpose. Asking it turns
                       a hedge into a fact plus the ALTER DATABASE that fixes it, and it answers for the
                       database this read was scoped to rather than for the server's most flattering one. */
                    ?? await McpRuntimePrecondition.QueryStoreStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, database_name, windowEnd)
                    /* And the collector's own last run, for the case Query Store is on and the collector is
                       the thing that cannot read it. */

                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_store", range: (requestedStart, windowEnd))
                    /* #6181: a server just added stores no Query Store row until its first interval closes. When none was
                       ever stored but Query Store is READ_WRITE and the collector's last run succeeded, say that instead of
                       "may not be enabled". */
                    ?? await FirstIntervalStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, database_name)
                    /* #6226 (Darling's twin): the collector ran in the window and stored nothing, so nothing executed: empty, not a gap. */
                    ?? EmptyCollectorRan(
                        await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "query_store", hours_back, asOfUtc: windowEnd),
                        "query_store", hours_back, "Query Store intervals", database_name, McpHelpers.QueryStoreNoIntervalInWindow, watched)
                    /* #13018 (Darling's twin): the sentence below is for a server that has stored nothing at all. */
                    ?? (await OutsideQueryStoreHistoryAsync(dataService, resolved.ServerId, resolved.DisplayName, requestedStart, nowUtc, watched) is { } outside
                        ? McpHelpers.Status(watched.IsAllClear ? "empty" : "unavailable", outside)
                        : null)
                    ?? McpHelpers.Status("unavailable", "No Query Store data available. Query Store may not be enabled on target databases.");
            }

            if (rows.Count == 0 && tagScope.Active)
            {
                var missNotice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.QueryStoreStats, resolved.ServerId, requestedStart, nowUtc, "query_store_stats");
                var miss = McpHelpers.Status("empty", MissUnlessNothingCollected(
                    missNotice,
                    $"No Query Store query on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagScope.Requested}'",
                    $". The tag filter was applied in SQL before the top-{top} ranking."));
                return WithClockAheadNote(await WithEmptyWindowNoticeAsync(
                    await McpRuntimePrecondition.WithQueryStoreNotWritingHintAsync(miss, dataService, resolved.ServerId, resolved.DisplayName, database_name),
                    dataService, missNotice, resolved.ServerId, requestedStart, nowUtc), resolved.DisplayName, clockAhead);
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
                avg_duration_ms = TrendPayloads.RoundRate(r.AvgDurationMs, 2), // #8902: two places, as get_top_queries_by_cpu writes it
                avg_cpu_ms = TrendPayloads.RoundRate(r.AvgCpuTimeMs, 2),
                avg_logical_reads = TrendPayloads.RoundRate(r.AvgLogicalReads, 2),
                avg_logical_writes = TrendPayloads.RoundRate(r.AvgLogicalWrites, 2),
                avg_physical_reads = TrendPayloads.RoundRate(r.AvgPhysicalReads, 2),
                avg_rowcount = TrendPayloads.RoundRate(r.AvgRowcount, 2),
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
    /// #9195: one Information line when a <c>get_query_store_top</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>:
    /// each phase in order, the store read-lock wait summed over every connection, and the archive span read time. The lock wait and
    /// archive span are inside the phases, and "other" is what no phase accounts for.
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
    /// #4198: query_text is this tool's wide field. Up to 50 rows of full, unbounded Query Store text exceeded the response budget
    /// at default arguments, so it is previewed to this length per row (<c>full_text: true</c> opts back in), as
    /// <c>get_store_query_stats</c> does. Darling twin: <c>DarlingMcpQueryStoreRegressionTools.QueryTextPreviewLength</c>.
    /// </summary>
    private const int RegressionsQueryTextPreviewLength = 240;

    /// <summary>#10848 review: the <c>compiled_parameters_note</c> of a call whose recent-plan read threw. No exception text: it goes to the log.</summary>
    internal const string RecentPlanReadFailedNote = "compiled_parameters is null on every row: the recent-plan read failed. See the application log.";

    [McpServerTool(Name = "get_query_store_regressions"), Description("Finds queries whose Query Store performance got WORSE: recent window (hours_back) vs a fixed 7-day baseline before it. get_query_store_top ranks EXPENSIVE, this ranks CHANGED. Gated: average CPU regressed over 25%. Timeouts or errors that rose also qualify (regression_reason). duration_regression_percent and severity are null, not 0%, when their baseline is 0. additional_duration_ms is the ranking key. empty: no regression, or nothing yet in the baseline window. unavailable: no baseline exists yet. not_collected: this server's engine cannot run Query Store. <<GUIDE>> Finds queries whose Query Store performance got WORSE, by comparing each (database, query_id) group's per-execution cost inside a recent window against its baseline - a FIXED 7-day lookback ending at that window's start (before this it was every capture EVER collected before the window, so its cost tracked how much history the store still retained rather than the window asked for, and the comparison period silently grew on a server with more retention). baseline_start and baseline_end name the period the baseline asks for, and effective_start with truncation_note say where the store's data really starts, so read them to know what was compared. A store that starts inside the baseline holds only part of it, and one that starts at or after baseline_end has a baseline with no hours, so timeouts and errors are flagged on recent runs alone, and cost only against an interval that ran before baseline_end and was collected after it. A regression against something older than the baseline lookback is not caught. Returns baseline vs recent duration and CPU with the regression percent for each (logical reads are not reported), and beside them the Aborted (timeouts, cancels) and Exception (errors) runs of the same query: for each group the run count, the CPU and duration per execution, and the count per hour, for the baseline and the recent window (the two differ in length, so compare the per-hour figures), the execution-count-weighted extra duration (the ranking key: a 5 ms regression executed a million times outranks a 5-second one executed twice), the plan counts on both sides, and a duration-driven severity band. get_query_store_top answers what is EXPENSIVE; the most expensive query is usually the one that always was. This answers what CHANGED. Rows are kept where Regular average CPU regressed by more than 25% and the query added at least 1 s of CPU over the recent window (its recent runs times the rise in its CPU per run), so a few runs of a cheap query are not listed while one run of a job that got much more expensive is (regression_reason cost), or where the Aborted rate per hour (timeouts) or the Exception rate per hour (errors) in the recent window is at least twice the baseline's, or nonzero where the baseline had none, with at least 3 such runs in the recent window - so a query whose timeouts rose is listed even if its Regular CPU fell, and one 30 s timeout among a thousand fast runs, which barely moves an average, is not hidden. regression_reason is cost, timeouts, errors or a comma-separated combination. Failure-only rows are listed after the cost rows and take at most a third of the limit (more only if cost rows leave room), so a flood of errors cannot push the cost rows out; their severity is HIGH when the rate is at least five times the baseline's (or the baseline had none) and MEDIUM otherwise, never CRITICAL. Cost compares Regular runs only: blending Aborted runs in would hide them. A regression percent whose BASELINE side is 0 has no denominator and is returned as null, with the reason under undefined_percents - never as 0, which would read as no change when the truth is the largest possible one; compare the two absolute figures instead. The ranking key is the absolute, execution-weighted duration delta, which exists whether or not a ratio does, so a null percent never sorts as 0. severity is banded from the duration percent (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW) and is null when that percent is. A cost row that added under 1 minute of duration over the window (additional_duration_ms) AND under 1 second per run (recent_duration_ms minus baseline_duration_ms) reads LOW whatever its percent, and stays listed. Both sides are WEIGHTED per execution (the summed cost divided by the summed executions, so a busy interval counts for what it ran, not an average of the interval averages), over Regular executions only. Each row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue text exactly as SQL Server writes it, such as (42) or N'abc', never converted) and compiled_parameters_plan_id, taken from the plan that (database, query_id) group ran under last in the recent window (a tie goes to the higher plan_id), so the query can be run with those values. compiled_parameters is null when that plan has no parameter list, is not stored or is withheld, or gives one parameter two values, and compiled_parameters_plan_id still names the plan then. A null compiled_parameters_plan_id means no plan for the group was in reach of the window. It is also null on every row when the recent-plan read failed, and then compiled_parameters_note says the read failed. A local variable of a procedure is in the query text's list but not in the plan's ParameterList, so it has no entry and no value. mcp.dataDetail applies: maskLiterals replaces the values, metadataOnly withholds them, and the names stay. Lite keeps no plan text of its own, so the values come from that recent plan, fetched live from the monitored instance (one connection, one query per database, one 3 s budget for the whole call). compiled_parameters is null when the fetch is not possible: the budget ran out, the server is unreachable, Query Store is off in a database or the plan was purged, or mcp.dataDetail is metadataOnly, which withholds the values and so makes no fetch. Then compiled_parameters_plan_id still names the plan and compiled_parameters_note says why. A database that did not answer in time is not asked again for 10 minutes unless database_name names it, and the note says when it was last tried and when the next try is. The regression rows always return.")]
    public static Task<string> GetQueryStoreRegressions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Size of the RECENT window, in hours back from now. Everything collected before it is the baseline. Default 24.")] int hours_back = 24,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum rows to return, worst first. Default 30, sized to keep a default call under the shared response budget. Read truncated to know whether the window held more.")] int limit = 30,
        [Description("Return each row's full query text instead of a 240-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        McpDataDetailSetting? dataDetail = null,
        [Description("Rows to skip. Default 0. Take offset and limit together from budget_note: another pair can skip or repeat rows.")] int offset = 0) =>
        GetQueryStoreRegressionsAsync(
            dataService, serverManager, server_name, hours_back, database_name, limit, full_text, as_of,
            dataDetail?.Mode ?? McpDataDetail.Full, fetch: null, McpQueryStoreLivePlans.Budget,
            offset: offset, responseByteBudget: McpResponseBudget.DefaultBytes);

    /// <summary>
    /// The body of <c>get_query_store_regressions</c>. <paramref name="fetch"/> is the live Query Store plan fetch (null: the one for the
    /// resolved server) and <paramref name="liveBudget"/> its one budget for the whole call (#10842). <paramref name="livePlanCache"/>
    /// (#11245) is the process-wide cache when the call fetches from its own server, and a private empty one when a caller passes its
    /// own <paramref name="fetch"/>, so a test's fetch never reads another test's values. <paramref name="livePlanHoldOff"/> (#12908)
    /// follows the same rule. A null <paramref name="responseByteBudget"/> returns every row of the page (#12930).
    /// </summary>
    internal static async Task<string> GetQueryStoreRegressionsAsync(
        LocalDataService dataService, ServerManager serverManager, string? server_name, int hours_back, string? database_name, int limit,
        bool full_text, string? as_of, McpDataDetail dataDetail, LiveQueryStorePlanFetch? fetch, TimeSpan liveBudget,
        Func<Task<Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>>>? readRecentPlans = null,
        LivePlanValueCache? livePlanCache = null, Func<EarlyLivePlanFetch?>? startEarlyFetch = null, LivePlanHoldOff? livePlanHoldOff = null,
        int offset = 0, int? responseByteBudget = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #11245: the call's read lock wait and phases, for the slow-read line the finally block writes, as get_query_store_top keeps them. */
        using var lockWaits = ReadLockWaitTally.Begin();
        var phases = new ReadPhaseSplit();
        EarlyLivePlanFetch? earlyFetch = null;
        Task<int> StoredEdition() => McpEngineCapability.EngineEditionAsync(dataService, resolved.ServerId);
        try
        {
            var validation = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit)
                ?? McpHelpers.ValidateOffset(offset, limit, "limit");
            if (validation != null) return validation;

            /* #11245: the live fetch's first connection opens now, beside the store reads below, so its cold login (an empty pool on the
               first call after start) is not added to the call after them. The field's cold live plan fetch phase took 1,774 ms,
               and the open is part of it. Not for metadataOnly, which makes no
               fetch, and not when a test's own fetch answers it. A call that needs no fetch (no rows, or every plan cached) disposes it
               unused in the finally block, and a connection that cannot open fails the fetch later, as it always did. */
            if (dataDetail != McpDataDetail.MetadataOnly && fetch is null)
                earlyFetch = startEarlyFetch is not null ? startEarlyFetch() : McpQueryStoreLivePlans.StartForServer(serverManager, resolved.ServerName, StoredEdition);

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
                resolved.ServerId, hours_back, offset + limit + 1, databases, asOfUtc: windowEnd, excludedDatabases: droppedDatabases?.ToList(),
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
                    await EmptyRegressionsAsync(dataService, resolved.ServerId, resolved.DisplayName, hours_back, windowEnd, notice, databases, floor, baselineStart, !string.IsNullOrWhiteSpace(as_of), readHasBaseline, readHasRecent, droppedDatabases?.ToList()), leftOut)!;

            if (offset > 0 && rows.Count <= offset)
                return McpHelpers.Status("empty", $"No query regressions past offset {offset}: the window holds {rows.Count}.");

            var fromOffset = rows.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            var shownRows = fromOffset.Take(limit).ToList();

            string Reply(IEnumerable<Dictionary<string, object?>> regressionRows, string? note) => JsonSerializer.Serialize(new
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
                returned_count = shownRows.Count,
                truncated,
                regressions = regressionRows,
                /* #10842: why a row's compiled_parameters is null when the live fetch could not give it; null when nothing needs saying. */
                compiled_parameters_note = note,
                /* #6654: the dropped databases this read left out, in the words get_top_procedures_by_cpu uses. */
                databases_left_out = DatabasesLeftOut.Named(leftOut),
                databases_left_out_count = DatabasesLeftOut.Count(leftOut),
                databases_left_out_note = DatabasesLeftOut.Note(leftOut),
            }, McpHelpers.JsonOptions);

            string Cap(string reply, int budget, Func<int, string?>? noteForKept) => McpResponseBudget.CapOffsetReply(
                reply, "regressions", "worst first", "regressions", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                (payload, kept, inScope) =>
                {
                    payload["returned_count"] = kept;
                    payload["truncated"] = truncated || kept < inScope;
                    if (noteForKept is not null)
                        payload["compiled_parameters_note"] = noteForKept(kept);
                }, budget, "");

            /* #12930: a row the budget cuts must not cost a live fetch, so the plans are read for the rows that can fit. Each measured
               row carries the smallest values a row can have, so the finished page never keeps more rows than this. */
            var planRows = shownRows;
            if (responseByteBudget is int probeBudget)
            {
                var smallest = Reply(shownRows.Select(r =>
                {
                    var row = RegressionRowJson(r, full_text);
                    row["compiled_parameters"] = new Dictionary<string, string?>();
                    row["compiled_parameters_plan_id"] = 0;
                    return row;
                }), note: null);
                var fit = System.Text.Json.Nodes.JsonNode.Parse(Cap(smallest, probeBudget, noteForKept: null))!["regressions"]!.AsArray().Count;
                planRows = shownRows.Take(fit).ToList();
            }

            /* #10842: each shown row's compiled parameters, from the plan its group ran under last in the recent window. One store read for
               the page. A failed read costs the field, never the rows: the field is null, and compiled_parameters_note says the read failed
               (#10848 review), so a null is not read as "the plan has no parameter list". */
            Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>? recentPlans = null;
            string? compiledParametersNote = null;
            try
            {
                recentPlans = await phases.TimeAsync("recent plans", () => readRecentPlans?.Invoke() ?? dataService.GetQueryStoreRecentPlansAsync(
                    resolved.ServerId, planRows.Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList(), hours_back, windowEnd));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                AppLogger.Warn("McpQueryTools", $"#10842 the recent-plan read failed; compiled_parameters is null on every row: {ex.Message}");
                compiledParametersNote = RecentPlanReadFailedNote;
            }

            /* #10842: Lite's store holds no Query Store plan text, so a row whose recent plan has none gets it live from the monitored
               instance: one query per database, one budget for the call. A failed or late fetch costs those rows their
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
                        recentPlans, fetch ?? earlyFetch?.Fetch ?? McpQueryStoreLivePlans.ForServer(serverManager, resolved.ServerName, StoredEdition), liveBudget,
                        livePlanCache ?? (fetch is null ? LivePlanValueCache.Shared : new LivePlanValueCache(LivePlanValueCache.MaxBytes)), resolved.ServerName,
                        livePlanHoldOff ?? (fetch is null ? LivePlanHoldOff.Shared : new LivePlanHoldOff(TimeProvider.System)), database_name));
                }
            }

            var reply = Reply(shownRows.Select(r => RegressionRowJson(r, full_text, recentPlans)), compiledParametersNote);
            /* #12930: the MCP page is held to the response budget, the last rows left off. */
            return responseByteBudget is int budget
                ? Cap(reply, budget, kept => McpQueryStoreLivePlans.NoteFor(compiledParametersNote, shownRows.Take(kept), recentPlans))
                : reply;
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
    /// #11245: one Information line when a <c>get_query_store_regressions</c> call took over <see cref="ReadLockWaitTally.SlowReadThreshold"/>:
    /// each phase in order and the store read-lock wait summed over the call. When the live fetch's first connection was opened early,
    /// the line ends with how long that open took and how long the fetch waited for it. "other" is what no phase accounts for.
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
    /// #4198: the reader's figures come off an <c>AVG()</c> over microsecond integers and serialize with a long decimal tail, so they
    /// are rounded to 2 places at the JSON edge only.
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
    /// #10842: the compiled parameter values of a group's recent plan (<c>PlanInputComparison.CompiledValues</c>) as parameter name to
    /// the <c>ParameterCompiledValue</c> text exactly as the plan writes it, with the plan's id. Null for a plan that is not stored or
    /// was withheld, one with no parameter list, and one that gives a parameter two values. A procedure's local variable is not in a
    /// plan's <c>ParameterList</c>. Darling's twin answers the same way.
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
    /// Which of a row's two regression percents are undefined, and why (#3541 A12). Each percent divides through
    /// <c>NULLIF(baseline, 0)</c>, so a NULL means the baseline side was 0, and the caller is pointed at the absolute pair. Null when
    /// every percent is defined. Darling's twin builds the same sentences.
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
    /// What zero regressions means, word for word with Darling. A history that sits wholly inside the window has no baseline
    /// and can never show a regression. #5015: with a <c>database_name</c> filter both checks run on that database alone.
    /// </summary>
    private static async Task<string> EmptyRegressionsAsync(
        LocalDataService dataService, int serverId, string serverName, int hours_back, DateTime windowEnd, McpWindowNotice notice,
        string[]? databases, DateTime? floor, DateTime baselineStart, bool replay, bool readHasBaseline, bool readHasRecent, IReadOnlyList<string>? droppedDatabases) =>
        /* #7167: the all-clear rungs below are true negatives only while the server is being collected. */
        await OfflineInsteadOfEmptyAsync(
            dataService, serverId, windowEnd,
            await EmptyRegressionRungsAsync(dataService, serverId, serverName, hours_back, windowEnd, notice, databases, floor, baselineStart, replay, readHasBaseline, readHasRecent, droppedDatabases), windowEnd.AddHours(-hours_back));

    private static async Task<string> EmptyRegressionRungsAsync(
        LocalDataService dataService, int serverId, string serverName, int hours_back, DateTime windowEnd, McpWindowNotice notice,
        string[]? databases, DateTime? floor, DateTime baselineStart, bool replay, bool readHasBaseline, bool readHasRecent, IReadOnlyList<string>? droppedDatabases)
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
               grant) is asked before the window notice or the healthy-empty message. Darling's twin. */
            if (await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, "query_store", range: (baselineStart, windowEnd)) is { } precondition)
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

            /* #13018: the answers below are for a server that has stored nothing at all. One with history outside the range is told that. Darling's twin. */
            if (floor is DateTime historyStart)
            {
                return historyStart + TruncationSlack >= windowEnd
                    ? McpHelpers.Status(
                        "unavailable",
                        CollectorRuntimePrecondition.QueryStoreRangeBeforeHistoryMessage(baselineStart, windowEnd, historyStart, "raw Query Store data"),
                        WindowNotice(historyStart, baselineStart, "query_store_stats").AsHints())
                    : McpHelpers.Status("unavailable", CollectorRuntimePrecondition.QueryStoreNothingInRangeMessage(serverName, baselineStart, windowEnd), notice.AsHints());
            }

            /* #6181: Query Store on, collector healthy, first interval not closed yet: say so instead of "may be OFF". */
            return (await McpRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(
                        dataService, serverId, serverName, databases is { Length: 1 } ? databases[0] : null)
                    is { } firstInterval ? McpHelpers.Status("unavailable", firstInterval + (replay ? $" That is this server's state now, not as of {windowEnd:yyyy-MM-dd HH:mm}Z, the end of the requested window, which holds no Query Store sample." : "") + " There is nothing to compare yet, so this is not a report of zero regressions.") : null)
                /* #10212: query_store can finish a run with nothing to store, so a newest run that succeeded and a window with no rows is a true
                   negative: empty, as get_query_store_top answers it. Darling's twin. */
                ?? (!replay && await McpRuntimePrecondition.HealthyEmptyAsync(dataService, serverId, serverName, "query_store", "Query Store intervals", (baselineStart, windowEnd))
                    is { } healthyEmpty ? healthyEmpty.Envelope() : null)
                ?? McpHelpers.Status(
                    "unavailable",
                    $"No Query Store data has EVER been collected for {serverName}, so this is NOT a report of zero regressions: there is nothing to compare. Query Store may be OFF on this server's databases, which get_query_store_health will say; otherwise check that collection is running for this server.");
        }

        if (!hasBaseline)
        {
            return McpHelpers.Status(
                "unavailable",
                $"{serverName} has no Query Store capture in the {LocalDataService.BaselineLookbackDays}-day baseline window before this window, so there is no baseline to compare against and no regression can be detected however badly one regressed. This is NOT a clean bill of health. Either this server's whole collected history falls {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, or it has none older than the baseline lookback yet.",
                notice.AsHints());
        }

        if (!hasRecent)
        {
            return McpHelpers.Status(
                "empty",
                $"{serverName} has Query Store history from before this window but nothing collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so there is a recent side missing rather than nothing to report. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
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
                    $"{serverName} has no Query Store capture of database_name '{databases[0]}' in the {LocalDataService.BaselineLookbackDays}-day baseline window before this window, so there is no baseline for that database to compare against and no regression of its queries can be detected however badly one regressed. This is NOT a clean bill of health: no query in that database was compared. Either that database's whole collected history falls {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, or it has none older than the baseline lookback yet.",
                    notice.AsHints());
            }

            if (!filteredRecent)
            {
                return McpHelpers.Status(
                    "empty",
                    $"{serverName} has Query Store history of database_name '{databases[0]}' from before this window but nothing of it collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so that database's recent side is missing rather than nothing to report, and this is NOT the all-clear: no query in that database was compared. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                    notice.AsHints());
            }
        }

        /* #13021: "no query regressed" is a claim about the recent window, so that is the range judged. Darling's twin does the same. */
        notice = notice.Judged(await dataService.JudgeWatchedRangeAsync(serverId, "query_store", windowEnd.AddHours(-hours_back), windowEnd), windowEnd);

        (long Queries, List<string> Databases, bool AnyCompared)? notCompared = null;
        try
        {
            notCompared = await dataService.GetQueryStoreNotComparedAsync(serverId, hours_back, databases, asOfUtc: windowEnd, droppedDatabases);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Error("MCP", "get_query_store_regressions: which queries and databases had no baseline was not read, so the all-clear does not name them.", ex);
        }

        var (queriesWithoutBaseline, databasesNotCompared, anyCompared) = notCompared ?? (0, [], true);
        var nothingCompared = databasesNotCompared.Count > 0 && !anyCompared;
        var answer = System.Text.Json.Nodes.JsonNode.Parse(McpHelpers.Status(
            nothingCompared ? "unavailable" : "empty",
            nothingCompared ? QueryStoreRegressionRules.NothingComparedMessage(serverName, databasesNotCompared, queriesWithoutBaseline) : notice.QuietUnlessCut(
                factual: $"No query on {serverName} regressed {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. Both a baseline and this window were collected and no query's Regular average CPU is more than 25% worse than its baseline with at least 1 s of added CPU, and none of their timeouts or errors rose",
                coveredClaim: databasesNotCompared.Count > 0 ? QueryStoreRegressionRules.LimitedAllClearClaim : ": this is the all-clear for this read.",
                tail: notCompared is null
                    ? QueryStoreRegressionRules.UnreadAllClearTail(LocalDataService.BaselineLookbackDays, plansRead: null)
                    : QueryStoreRegressionRules.AllClearTail(databasesNotCompared, queriesWithoutBaseline, LocalDataService.BaselineLookbackDays, plansRead: null)),
            notice.AsHints()))!.AsObject();
        var hints = answer["hints"] as System.Text.Json.Nodes.JsonObject ?? new System.Text.Json.Nodes.JsonObject();
        if (notCompared is null)
        {
            hints[QueryStoreRegressionRules.NotComparedUnreadHint] = true;
        }
        else
        {
            hints["queries_without_baseline"] = queriesWithoutBaseline;
            hints["databases_not_compared"] = JsonSerializer.SerializeToNode(databasesNotCompared);
        }

        answer["hints"] = hints;
        return answer.ToJsonString(McpHelpers.JsonOptions);
    }

    [McpServerTool(Name = "get_query_heatmap"), Description("Draws the desktop viewer's Query Heatmap as a table: how many distinct queries fell into each (time bin x log-magnitude bucket) cell over a window, plus the most-executed query in each cell (a WAITFOR only when the cell holds nothing else). It answers when a server was slow and how slow at the same time - get_top_queries_by_cpu ranks queries over a whole window and cannot show that the window had two very different halves. Bins are 5 minutes wide by default because that is exactly what the desktop viewer uses, so a browser, an agent and a desktop pointed at the same server draw the same picture; raise bucket_minutes for a longer window, which is also the lever that fits more of the window inside the cell cap. Magnitude buckets are the viewer's seven, in the metric's own unit: under 1, 1-10, 10-100, 100-1K, 1K-10K, 10K-100K and over 100K." + McpHelpers.UtcStampsDescription)]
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

    /// <summary>This tool's default cell cap (#4198, down from the web panel's 500): 500 cells of fixed per-cell fields alone
    /// exceeded twice the 32 KB response budget (<see cref="McpResponseBudget.DefaultBytes"/>). Darling twin:
    /// <c>DarlingMcpQueryHeatmapTools.DefaultCellLimit</c>.</summary>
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
    /// What an empty grid means, word for word with Darling. The probe reads the data, not the collection log:
    /// <c>query_stats</c> writes rows every cycle, so an empty history means nobody looked. Captures that all recorded zero
    /// executions are an idle server, not a reason to widen the window.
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
        if (!(hasAny && hasInWindow) && await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, "query_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
        {
            return precondition;
        }

        if (!hasAny)
        {
            /* #6453: nothing ever stored, but the query_stats collector's newest run completed clean: the plan cache had
               nothing to read, which collection health calls HEALTHY, so this is a true negative and not "unavailable".
               Darling's twin does the same. */
            var healthyEmpty = await McpRuntimePrecondition.HealthyEmptyAsync(
                dataService, serverId, serverName, "query_stats", "query stats", (windowEnd.AddHours(-hours_back), windowEnd));
            if (healthyEmpty != null)
            {
                return healthyEmpty.Envelope();
            }

            return McpHelpers.Status(
                    "unavailable",
                    $"No query stats have EVER been collected for {serverName}, so this is NOT a report of a quiet server: there is nothing to draw. query_stats is a PERIODIC table rather than an edge table: the collector writes rows every cycle for whatever is in the plan cache, so an empty history means nobody looked. Check get_collection_health for this server.");
        }

        if (!hasInWindow)
        {
            /* #7459: this answer says unavailable now, which the caller's OfflineInsteadOfEmptyAsync leaves as it is, so the offline check is asked here. */
            var nothingInWindow = McpHelpers.Status(
                "unavailable",
                $"{serverName} has query stats from outside this window but nothing collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so the grid has no columns rather than no hot cells. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                notice.AsHints());
            return await OfflineAnswerOrNullAsync(dataService, serverId, windowEnd, nothingInWindow) ?? nothingInWindow;
        }

        notice = notice.Judged(await dataService.JudgeWatchedRangeAsync(serverId, "query_stats", windowEnd.AddHours(-hours_back), windowEnd), windowEnd);

        /* #13021: a filtered answer keeps its own sentence, and the part of the range nobody watched is said after it. Darling's twin does the same. */
        var unwatched = notice.WatchSentence is { } sentence ? " " + sentence : "";
        return McpHelpers.Status(
            "empty",
            McpHelpers.QuietUnlessCut(
                /* A database_name filter is exempt: the coverage probe is unfiltered, so a filtered empty grid may be the filter and
                   not the window, and the covered sentence is the one that says so. */
                notice.WindowTruncated && !filtered, notice.EffectiveStart,
                factual: $"Query stats WERE collected for {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, but no capture recorded an execution: every row carried a zero execution delta, so nothing lands on the grid",
                coveredClaim: ". A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected." + unwatched,
                tail: " Delta-based collection also needs a SECOND cycle before the first non-zero row exists.",
                note: notice.WatchSentence),
            notice.AsHints());
    }

    [McpServerTool(Name = "get_query_duration_trend"), Description("Gets elapsed_ms_per_second and executions_per_second across ALL queries, points ending at as_of. Not CPU. One query_hash: get_query_trend. A collection whose interval was unknowable is excluded, not counted as 0: unrated_collections counts it, and a point left with nothing else carries null rates (unrated_points), never zero. No points: unavailable means query_stats was never collected here; empty means it was (the message says quiet window or rollup coverage gap). window_truncated is the store's retention floor, not a page cut: effective_start says where the answer begins. <<GUIDE>> Gets a time-series of average query duration over time. Useful for spotting overall performance degradation or improvement trends across all queries. Points are time buckets (bucket, aggregate_note); rates are over each collection's STORED sample interval, and a collection whose interval was unknowable - a restart or counter reset, or the window's first collection when none was stored - is left out rather than counted as 0 (unrated_collections counts them; a point with nothing else carries null rates, unrated_points). Lite has one tier - nothing is rolled up. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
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
            async Task<string> EmptyAnswerAsync(McpWindowNotice? notice)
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
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                var everSampled = await dataService.HasAnyQueryStatAsync(resolved.ServerId);

                /* #6453: no row EVER stored is a true negative, not "unavailable", when the collector's newest run completed
                   clean. Darling's twin. */
                var healthyEmpty = everSampled
                    ? null
                    : await McpRuntimePrecondition.HealthyEmptyAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "query_stats", "query samples", (startUtc, windowEnd));
                if (healthyEmpty != null)
                {
                    return EmptyStatus("empty", healthyEmpty.Message, startUtc, windowEnd, grain, database, healthyEmpty.WindowState);
                }

                /* #7167: a window the store does not reach back to says nothing was read instead of claiming to be quiet. */
                return everSampled
                    ? EmptyStatus(
                        "empty",
                        QuietWindowMessage(
                            notice,
                            $"No query samples recorded for {ScopedServer(resolved.DisplayName, database)} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            ". This server HAS collected query stats before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."),
                        startUtc, windowEnd, grain, database)
                    : EmptyStatus(
                        "unavailable",
                        $"No query stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the query_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_top_queries_by_cpu will be equally empty until it does.",
                        startUtc, windowEnd, grain, database);
            }

            if (points.Count == 0)
            {
                var notice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.QueryStats, resolved.ServerId, startUtc, windowEnd, "query_stats");
                return await WithEmptyWindowNoticeAsync(await EmptyAnswerAsync(notice), dataService, notice, resolved.ServerId, startUtc, windowEnd);
            }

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

    [McpServerTool(Name = "get_procedure_duration_trend"), Description("Gets a time-series of stored-procedure elapsed_ms_per_second and executions_per_second, summed across every procedure and charged to the whole call rather than smeared across its statements the way query_stats attributes work. Points end at as_of. unrated_points, unrated_collections, the empty/unavailable split and window_truncated (a retention floor, not a page cut) all follow get_query_duration_trend exactly. <<GUIDE>> Gets a time-series of stored-procedure elapsed time per second and executions per second over time, summed across every procedure. The sibling of get_query_duration_trend, and NOT a duplicate of it: query_stats attributes a procedure's work to the individual statements inside it, so a procedure that got slower is smeared across however many statements it runs. This charges the whole call to the procedure. Read the two together to tell an ad-hoc SQL regression from a procedure regression. Points, rates and unrated collections (unrated_points, unrated_collections) follow get_query_duration_trend exactly. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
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
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                var notice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.ProcedureStats, resolved.ServerId, startUtc, windowEnd, "procedure_stats");
                return await WithEmptyWindowNoticeAsync(await EmptyTrendAsync(
                    dataService.HasAnyProcedureStatAsync(resolved.ServerId), resolved.DisplayName, database, hours_back,
                    startUtc, windowEnd, grain,
                    "stored-procedure",
                    "Check that collection is running and that the server is enabled. A server that genuinely runs no stored procedures also lands here, and that is a real answer rather than a fault.",
                    notice,
                    healthyEmptyProbe: () => McpRuntimePrecondition.HealthyEmptyAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "procedure_stats", "stored-procedure samples", (startUtc, windowEnd))),
                    dataService, notice, resolved.ServerId, startUtc, windowEnd);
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

    [McpServerTool(Name = "get_query_store_duration_trend"), Description("Gets a time-series of Query Store duration and executions per second, summed across every query, each interval counted once, at the hour it ran. not_collected: engine cannot run Query Store. unavailable: never sampled here. empty: quiet on Lite always; on Darling, empty can also be a rollup coverage gap (window predates the corrected rollup, run --backfill-rollups). Only a point that stored no interval end and has no earlier point to rate against has null rates, never 0 (unrated_points, unrated_note says why). window_truncated marks the retention floor, not a page cut. <<GUIDE>> Gets a time-series of Query Store duration per second and executions per second over time, summed across every query. Where get_query_duration_trend reads the plan cache and loses everything an eviction or a restart takes with it, this reads Query Store, which persists per interval - so it is the series that survives a failover and the one to reach for when a regression is older than the cache. Each interval is counted once, at the hour the work ran. An interval that overlaps the start of the window is returned whole, so the first point's time can be before the window and its execution_count includes work from before it. Each point is a rate over its own stored interval, its end minus its start. Each point carries interval_end, that end (the latest end when databases sharing the start have different interval lengths, null when it stored none). A point with no stored end (a row collected before the end was recorded) falls back to the gap since the PREVIOUS point, so only such a point, when it is the window's first collection and has no previous one to difference against, carries null rates: unknowable, never reported as 0 (unrated_points counts them, unrated_note says why). The newest point is usually a Query Store interval not collected to its end: it is still open, or it has ended and no successful Query Store collection has read it since. Each database is rated over its own time and the point is the sum of those rates: a database not read to the end over the time its totals cover (up to the latest of its newest stored row, the last collection that read its running interval, and 30 minutes before its last successful read, or, when it ended in a range the collector skipped and has not filled in yet, up to the later of its newest stored row and 30 minutes before the last successful read ahead of that range), any other over its whole interval. Such a point carries partial: true and covered_seconds, the shortest covered time of its databases; an interval read after its end carries neither, unless it holds a part of a range the collector skipped and has not filled in yet, for any database this call reads, also one with no work in the point: then it is partial with its whole length covered, because work that last ran in that range can be missing from the total. A point with a database that covers under 60 seconds has null rates and counts in unrated_points. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit and the time of the first point returned (set as_of to that time to read the points before it); the bucket is never widened." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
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
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "query_store", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, database)!;
                }

                var notice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.QueryStoreStats, resolved.ServerId, startUtc, windowEnd, "query_store_stats");
                /* #13018 (Darling's twin): a range nobody watched, or whose rows are gone, says where this server's history is. The history is
                   asked of the whole server, so the sentence names no database. */
                var watched = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "query_store", startUtc, windowEnd);
                /* Runs that stored nothing leave no row, so the row floor of a range before the first stored row misses them. The judge does not. */
                if (notice is not null && watched.IsAllClear)
                {
                    notice = WindowNotice(startUtc, startUtc, "query_store_stats", emptyAnswer: true).Judged(watched, windowEnd);
                }

                if (watched.Kind is WatchKind.NotWatched or WatchKind.NotHeld or WatchKind.EveryRunFailed
                    && await OutsideQueryStoreHistoryAsync(dataService, resolved.ServerId, resolved.DisplayName, startUtc, windowEnd, watched) is { } outside)
                {
                    return await WithEmptyWindowNoticeAsync(
                        EmptyStatus("empty", outside, startUtc, windowEnd, PerInterval, database, watched.State), dataService, notice, resolved.ServerId, startUtc, windowEnd);
                }

                return await WithEmptyWindowNoticeAsync(await EmptyTrendAsync(
                    dataService.HasAnyQueryStoreStatAsync(resolved.ServerId), resolved.DisplayName, database, hours_back,
                    startUtc, windowEnd, PerInterval,
                    "Query Store",
                    "Query Store may be OFF on this server's databases, that, not an absence of slow queries, is the usual cause. Check QUERY_STORE = ON per database, then that collection is running for this server.",
                    notice,
                    () => McpRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(dataService, resolved.ServerId, resolved.DisplayName, database),
                    /* #10212: query_store can finish a run with nothing to store, so a succeeded newest run and no row ever stored is a true
                       negative: empty, as get_query_store_top answers it. Darling's twin. */
                    healthyEmptyProbe: () => McpRuntimePrecondition.HealthyEmptyAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "query_store", "Query Store intervals", (startUtc, windowEnd))),
                    dataService, notice, resolved.ServerId, startUtc, windowEnd);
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
    /// What one point of a Performance-Trends answer is (#3897): the <c>bucket</c> word, the width in minutes, and the note a rolled-up
    /// point owes its reader (null on a series that is not time-bucketed). Darling's <c>TrendDisclosure</c> has the same keys.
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
    /// How far past the requested start the first served point may sit before the answer calls itself <c>window_truncated</c>. Must
    /// equal Darling's <c>DarlingTrendReader.TruncationSlack</c> (#2353, #3541 A2), so a window one SKU calls truncated is not
    /// called covered by the other. A raw series legitimately opens a collection cadence or two late.
    /// </summary>
    internal static readonly TimeSpan TruncationSlack = TimeSpan.FromMinutes(90);

    /// <summary>
    /// #4231: whether a <see cref="LocalDataService.GetQueryWindowFloorAsync"/> probe found the store's raw data starting later than the
    /// window asked for by more than <see cref="TruncationSlack"/>. Shared by the Queries tools and the Queries-tab grids so they agree.
    /// A null floor is never truncated: the probe answers null only when the window holds nothing, and an empty panel already says so.
    /// The slack belongs to this verdict alone (#4966): a grid that filled its row cap dropped rows for certain and is not judged here.
    /// </summary>
    internal static bool IsWindowTruncated(DateTime? floor, DateTime requestedStart, TimeSpan? slack = null) =>
        floor is DateTime f && f > requestedStart + (slack ?? TruncationSlack);

    /// <summary>
    /// #4966: whether a window can ever get a coverage note from the probe. The probe answers null, the window's start, or a row or run
    /// inside the window, so a window of at most <see cref="TruncationSlack"/> never has a floor later than the start by more than
    /// the slack, and <see cref="IsWindowTruncated"/> answers false. The banner step and the Query Heatmap skip the probe for such a window.
    /// </summary>
    internal static bool CanWindowBeTruncated(DateTime startUtc, DateTime endUtc) =>
        endUtc - startUtc > TruncationSlack;

    /// <summary>
    /// The instant the served window really starts: the probe's floor, never earlier than the requested start. The probe answers the
    /// requested start when the server also holds a row before the window, so only a floor after the start moves the window. A null
    /// floor leaves the requested start in place. Null from the probe means the window holds nothing.
    /// </summary>
    internal static DateTime EffectiveWindowStart(DateTime? floor, DateTime requestedStart) =>
        floor is DateTime f && f > requestedStart ? f : requestedStart;

    /// <summary>
    /// #4966: the window floor of a tool whose payload also carries a page cut (<c>truncated</c>): <c>effective_start</c>,
    /// <c>window_truncated</c> and <c>truncation_note</c> after <c>hours_back</c>, always present. No <c>effective_hours_back</c>:
    /// Darling's <c>McpPayloadContractCensusTests</c> fails it beside a bare <c>truncated</c>.
    /// <paramref name="requestedStart"/> is the earliest window's start, <paramref name="floor"/> the probe's answer for it
    /// (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>), <paramref name="tail"/> one more sentence.
    /// <para><paramref name="emptyAnswer"/> (#5015): with no rows, a null floor means NOT covered (<c>window_truncated</c> true,
    /// no <c>effective_start</c>). With rows a null floor means covered.</para>
    /// <para><paramref name="fleet"/>: the read covers every server, so the note does not speak of one.</para>
    /// </summary>
    internal static McpWindowNotice WindowNotice(
        DateTime? floor, DateTime requestedStart, string table, string? tail = null, bool emptyAnswer = false, bool listOnly = false,
        Func<DateTime, string?>? tailFor = null, TimeSpan? slack = null, bool fleet = false)
    {
        var servers = fleet ? "these servers" : "this server";
        if (floor is null && listOnly)
        {
            /* The windowed list is empty but the answer carries other data (a latest-snapshot block), so it is not an empty answer. */
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for {servers} in this window, so no windowed rows were read, and a list with no rows is not a report that nothing happened. "
                    + $"The window may reach further back than the store retains, {servers} may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which.");
        }

        if (floor is null && emptyAnswer)
        {
            return new McpWindowNotice(
                null,
                true,
                $"The store holds no collection of {table} for {servers} in this window, so nothing was read, and this empty answer is not a report that nothing happened. "
                    + $"The window may reach further back than the store retains, {servers} may have been monitored for less time than that, or collection may have stopped; get_collection_health shows which.");
        }

        var truncated = IsWindowTruncated(floor, requestedStart, slack);
        var effectiveStart = EffectiveWindowStart(floor, requestedStart);
        tail = tailFor?.Invoke(effectiveStart) ?? tail;
        return new McpWindowNotice(
            McpHelpers.FormatEffectiveStart(effectiveStart),
            truncated,
            truncated
                ? $"The window reaches further back than {(fleet ? "these servers'" : "this server's")} raw {table} {(fleet ? "retain" : "retains")} (or {servers} {(fleet ? "have" : "has")} been monitored for less time than that), so the older part of it was not read."
                    + (tail is null ? "" : " " + tail)
                : null);
    }

    /// <summary>
    /// #4966: <see cref="WindowNotice"/> with its coverage probe. A window of at most <see cref="TruncationSlack"/> never starts
    /// the probe (<see cref="CanWindowBeTruncated"/>). #5015: an empty answer (<paramref name="emptyAnswer"/>) is always probed.
    /// </summary>
    internal static async Task<McpWindowNotice> WindowNoticeAsync(
        Func<Task<DateTime?>> probe, DateTime requestedStart, DateTime windowEnd, string table, string? tail = null, bool emptyAnswer = false, bool listOnly = false,
        Func<DateTime, string?>? tailFor = null, TimeSpan? slack = null, bool fleet = false) =>
        WindowNotice(
            emptyAnswer || listOnly || windowEnd - requestedStart > (slack ?? TruncationSlack) ? await probe() : null,
            requestedStart, table, tail, emptyAnswer, listOnly, tailFor, slack, fleet);

    /// <summary>
    /// #4966: <see cref="WindowNoticeAsync"/> for an event list, where a first collector run can store events older than the run.
    /// The floor is the earlier of the probe's and <paramref name="oldestEventShown"/> (null on an empty answer), compared inside
    /// the probe delegate so a skipped probe stays covered at the requested start.
    /// </summary>
    internal static Task<McpWindowNotice> EventWindowNoticeAsync(
        Func<Task<DateTime?>> probe, DateTime? oldestEventShown, DateTime requestedStart, DateTime windowEnd, string table, bool emptyAnswer = false) =>
        WindowNoticeAsync(
            async () => LocalDataService.EarlierCoverageFloor(await probe(), oldestEventShown),
            requestedStart, windowEnd, table, emptyAnswer: emptyAnswer);

    /// <summary>
    /// <see cref="EventWindowNoticeAsync"/> for every length a budget-cut page of events can have: element <c>n</c> is the notice for
    /// the first <c>n</c> events (element 0 is unused). Lite's probe also reads stored event times, so it names the store's oldest event
    /// in the window, which a cut can have left out. A shorter page of a newest-first list (<paramref name="newestFirst"/>) probes
    /// with its newest event as the only event side, and the earlier-of with the oldest event kept names that event. Each probe is read once.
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
    /// #7005: the window notice of an empty answer over one window-floor relation, including the aged-out case. A null probe floor is
    /// one of two things: the window ends before the first row the store kept and the collector stored rows at or before the window's
    /// start (aged out: <c>window_truncated</c> true and <c>effective_start</c> the first kept row, as in #6877 and #6885), or nothing
    /// was collected in the window (#5015: <c>window_truncated</c> true, no <c>effective_start</c>).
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
                || !await dataService.HasCollectorRunAsync(serverId, ranCollector))
            /* #12940: the second source of the blocked-process relation counts too (a server with only DMV snapshots). */
            && !(LocalDataService.QueryWindowRelationAlsoCoveredBy(relation) is { } also
                && LocalDataService.QueryWindowRelationCollector(also) is { } alsoCollector
                && await dataService.HasCollectorRunAsync(serverId, alsoCollector)))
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

        /* #12947: older rows alone do not show that the window was collected. The probe already counts the logged runs of a mapped collector,
           so its null floor means no row and no run. It reads rows only for the two Queries relations, so the log is asked for them here.
           A relation with no named collector stores a row per run and keeps the covered answer. */
        if (floor is null
            && oldest <= requestedStart
            && LocalDataService.QueryWindowRelationCollector(relation) is null
            && (LoggedCollectorOf(relation) is not { } logged
                || (await dataService.GetCollectorRunFactsAsync(serverId, logged, asOfUtc: windowEnd, window: (requestedStart, windowEnd))).SuccessfulRunsInWindow > 0))
        {
            floor = requestedStart;
        }

        var notice = WindowNotice(floor, requestedStart, table, emptyAnswer: true);
        /* #12948: the collector's good runs decide how much of the range was watched. Either source of a two-source relation can show it. */
        return WatchersOf(relation) is { Count: > 0 } watchers
            ? notice.Judged(await JudgeAnyAsync(dataService, serverId, watchers, requestedStart, windowEnd), windowEnd)
            : notice;
    }

    /// <summary>The collectors of which any one can show what <paramref name="relation"/> holds. Empty when the log names none.</summary>
    private static IReadOnlyList<string> WatchersOf(QueryWindowRelation relation)
    {
        if (LoggedCollectorOf(relation) is not { } watcher)
        {
            return [];
        }

        return LocalDataService.QueryWindowRelationAlsoCoveredBy(relation) is { } second
            && LocalDataService.QueryWindowRelationCollector(second) is { } secondWatcher
            ? [watcher, secondWatcher]
            : [watcher];
    }

    /// <summary>The best verdict of <paramref name="collectors"/> (at least one), of which any one can show what the read looks for.</summary>
    private static async Task<WatchVerdict> JudgeAnyAsync(
        LocalDataService dataService, int serverId, IReadOnlyList<string> collectors, DateTime startUtc, DateTime endUtc)
    {
        var verdict = await dataService.JudgeWatchedRangeAsync(serverId, collectors[0], startUtc, endUtc);
        foreach (var other in collectors.Skip(1))
        {
            verdict = WatchVerdict.Either(verdict, await dataService.JudgeWatchedRangeAsync(serverId, other, startUtc, endUtc));
        }

        return verdict;
    }

    /// <summary>The collector a window relation's runs are logged under: the probe's map, plus the two Queries relations that store a row every cycle (the probe reads their rows only, but the log still names the collector).</summary>
    private static string? LoggedCollectorOf(QueryWindowRelation relation) =>
        LocalDataService.QueryWindowRelationCollector(relation)
        ?? (relation == QueryWindowRelation.QueryStats ? "query_stats" : relation == QueryWindowRelation.QueryStoreStats ? "query_store" : null);

    /// <summary>
    /// #7442 (Darling's twin is <c>DarlingMcpDataTools.WithWindowHints</c>): the notice of an <c>empty</c> answer that counts
    /// successful collector runs (<c>hints.successful_runs_in_window</c>, from <see cref="EmptyCollectorRan"/>), or null.
    /// A run that stored nothing leaves no row, so coverage is measured from the earliest run (within
    /// <see cref="TruncationSlack"/> of the start is covered). It decides before the row probe. The watched-range rule then judges
    /// the rest of the range (#12948).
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
                .Judged(await dataService.JudgeWatchedRangeAsync(serverId, collector, requestedStart, windowEnd), windowEnd)
            : null;
    }

    /// <summary><see cref="RanEmptyWindowNoticeAsync"/> when the answer counts runs, otherwise <see cref="EmptyWindowNoticeAsync"/>.</summary>
    private static async Task<McpWindowNotice?> EmptyAnswerWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table) =>
        await RanEmptyWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table)
        ?? await EmptyWindowNoticeAsync(dataService, relation, serverId, requestedStart, windowEnd, table);

    /// <summary>
    /// #7005: <paramref name="answer"/>, when it is an empty or unavailable status, with <paramref name="notice"/> written in. A payload
    /// with the disclosure keys at its top level (the Performance-Trends envelope) gets its <c>effective_start</c>,
    /// <c>window_truncated</c> and <c>effective_hours_back</c> replaced. Any other such status carries the keys under <c>hints</c>.
    /// Any other status (<c>not_collected</c>, <c>precondition</c>, an error) is returned as it was.
    /// </summary>
    internal static string WithWindowNotice(string answer, McpWindowNotice notice, DateTime requestedStart, DateTime windowEnd) =>
        McpHelpers.WatchedStatus(WithNoticeKeys(answer, notice, requestedStart, windowEnd));

    /// <summary><see cref="WithWindowNotice"/> with the answer's status word left as it is.</summary>
    private static string WithNoticeKeys(string answer, McpWindowNotice notice, DateTime requestedStart, DateTime windowEnd)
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
            if (notice.WindowState is { } watched)
            {
                node["effective_end"] = notice.EffectiveEnd;
                node["window_state"] = watched;
            }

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
        if (notice.WindowState is { } state)
        {
            hints["effective_end"] = notice.EffectiveEnd;
            hints["window_state"] = state;
        }

        node["hints"] = hints;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #7005: a data answer (no <c>status</c> key) with no window notice yet, with the three keys written in after the tool's own keys
    /// from <see cref="WindowNoticeAsync"/> over the relation's probe. An answer that already carries <c>window_truncated</c>, or has
    /// any status, is returned as it was.
    /// </summary>
    internal static Task<string> WithDataWindowNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table) =>
        WithDataWindowNoticeAsync(answer, () => dataService.GetQueryWindowFloorAsync(relation, serverId, requestedStart, windowEnd), requestedStart, windowEnd, table);

    /// <summary>
    /// #7005: the form over a floor the caller works out itself, for a read that spans servers or tables (<c>get_alert_history</c>,
    /// <c>get_resource_use_by_tag</c>) or a store that is not a collector table (the analysis findings). The probe is not started for a
    /// window of at most the slack.
    /// </summary>
    internal static async Task<string> WithDataWindowNoticeAsync(
        string answer, Func<Task<DateTime?>> floorProbe, DateTime requestedStart, DateTime windowEnd, string table, bool fleet = false)
    {
        if (System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node
            || node.ContainsKey("status") || node.ContainsKey("window_truncated"))
        {
            return answer;
        }

        var notice = await WindowNoticeAsync(floorProbe, requestedStart, windowEnd, table, fleet: fleet);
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

    internal static void AddNoticeKeys(System.Text.Json.Nodes.JsonObject node, McpWindowNotice notice)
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
        (answer, var status) = await OfflineInsteadOfEmptyAsync(
            dataService, serverId, windowEnd, answer, ReadStatus(answer), requestedStart, offlineWatchedBy: WatchersOf(relation));
        if (status.IsOffline || status.IsAddedAfterRange)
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
    /// The window notice of an empty <paramref name="answer"/> whose hints name what the range did hold, so no offline answer replaces it. A server
    /// with no row of <paramref name="relation"/> is judged from its collector's runs too: a range nobody watched is <c>unavailable</c> (#14522).
    /// </summary>
    internal static async Task<string> WithWatchedNoticeAsync(
        string answer, LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime requestedStart, DateTime windowEnd, string table)
    {
        var notice = await EmptyWindowNoticeAsync(dataService, relation, serverId, requestedStart, windowEnd, table)
            ?? default(McpWindowNotice).Judged(await JudgeAnyAsync(dataService, serverId, WatchersOf(relation), requestedStart, windowEnd), windowEnd);
        return WithWindowNotice(answer, notice, requestedStart, windowEnd);
    }

    /// <summary>
    /// #7167: turns an <c>empty</c> <paramref name="answer"/> into <c>unavailable</c>, saying so first, for a server whose newest
    /// collection is older than <see cref="ServerHealthThresholds.OfflineThreshold"/> as of <paramref name="windowEnd"/>.
    /// Darling's twin is <c>DarlingServerOfflineNote.EmptyAsync</c>.
    /// "Newest collection" is the newest success run (<see cref="LocalDataService.GetLastSuccessfulCollectionAsync"/>), since an
    /// unreachable server still logs failed runs. The Overview band reads every non-skip row, so ERROR-only rows show Fresh there.
    /// Unchanged: other statuses, an online server, a window ending at or before the newest success, a failed read, and a
    /// never-collected server added inside the retention horizon (<see cref="RetentionService.OldestRetainedInstant"/>, by
    /// <see cref="LocalDataService.RegisteredAtUtcLookup"/>, none wired keeps that reading).
    /// The read's own message and hints stay (<see cref="McpHelpers.OfflineReadAnswer"/>), and the window wrappers add none (<see cref="AnswerStatus.IsOffline"/>).
    /// <paramref name="watchedBy"/>: the collectors of which any one can show what the read looks for. An empty answer then claims only the
    /// part of the range they watched (#12948). <paramref name="keepOpening"/>: the answer's message is true whatever was watched, so it stays (#13036).
    /// </summary>
    internal static async Task<string> OfflineInsteadOfEmptyAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, string answer, DateTime? windowStart = null, string? snapshotCollector = null,
        IReadOnlyList<string>? watchedBy = null, bool keepOpening = false) =>
        (await OfflineInsteadOfEmptyAsync(
            dataService, serverId, windowEnd, answer, ReadStatus(answer), windowStart, snapshotCollector, watchedBy, keepOpening: keepOpening)).Answer;

    /// <summary>
    /// <see cref="OfflineInsteadOfEmptyAsync(LocalDataService, int, DateTime, string)"/> over a status the caller has already read, so a
    /// window wrapper parses a data page once. Returns the answer and its status (read again only when an <c>empty</c> answer changed).
    /// <paramref name="offlineWatchedBy"/> and <paramref name="offlineNotice"/> (#13030) are what a wrapper knows of its collectors. They word
    /// the offline answer only, since the wrapper writes its own notice for a server that is online.
    /// </summary>
    private static async Task<(string Answer, AnswerStatus Status)> OfflineInsteadOfEmptyAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, string answer, AnswerStatus status, DateTime? windowStart = null,
        string? snapshotCollector = null, IReadOnlyList<string>? watchedBy = null, IReadOnlyList<string>? offlineWatchedBy = null,
        McpWindowNotice? offlineNotice = null, bool keepOpening = false)
    {
        if (status.IsEmptyOrUnavailable && !keepOpening && windowStart is { } rangeFrom
            && await AddedAfterRangeOrNullAsync(dataService, serverId, rangeFrom, windowEnd, answer) is { } addedLater)
        {
            return (addedLater, ReadStatus(addedLater) with { IsAddedAfterRange = true });
        }

        if (!status.IsEmpty)
        {
            return (answer, status);
        }

        var offline = await OfflineAnswerOrNullAsync(dataService, serverId, windowEnd, answer, windowStart, async rangeStart =>
        {
            var collectors = watchedBy is { Count: > 0 } ? watchedBy
                : snapshotCollector is not null ? [snapshotCollector]
                : offlineWatchedBy;
            return (McpHelpers.WatchOfAnswer(answer) is not (null, null)) ? answer
                : collectors is { Count: > 0 }
                    ? WithWatchSentence(answer, await JudgeAnyAsync(dataService, serverId, collectors, rangeStart, windowEnd), windowEnd, keepOpening)
                : offlineNotice is { } read ? WithNoticeKeys(answer, read, rangeStart, windowEnd)
                : answer;
        });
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
            /* #12948: a run that is missing leaves no failed row to count, so the watched-range rule speaks too.
               #13036: it can replace the message, so the counted gaps go on after it. */
            answer = CollectionGapNote.Apply(
                WithWatchSentence(answer, await dataService.JudgeWatchedRangeAsync(serverId, snapshotCollector, start, windowEnd), windowEnd, keepOpening),
                snapshotCollector, gaps);
        }

        if (watchedBy is { Count: > 0 } && windowStart is { } from)
        {
            var verdict = await JudgeAnyAsync(dataService, serverId, watchedBy, from, windowEnd);
            answer = verdict.IsAllClear ? WithClearState(answer, verdict) : WithWatchSentence(answer, verdict, windowEnd, keepOpening);
        }

        /* #12948: a range nobody watched is not a true negative. After the offline answer, which takes only an empty one. */
        var worded = McpHelpers.WatchedStatus(answer);
        return (worded, ReadStatus(worded));
    }

    /// <summary>
    /// #13756: <paramref name="answer"/> as <c>unavailable</c> with <see cref="WatchedRange.AddedAfterRange"/> as its message, when the range
    /// ends at or before the time the server was added and holds no run of it. The answer's other keys and hints stay. Null in every other
    /// case, a failed read included. Darling's twin is <c>DarlingServerOfflineNote.AddedAfterRangeAsync</c>.
    /// </summary>
    internal static async Task<string?> AddedAfterRangeOrNullAsync(
        LocalDataService dataService, int serverId, DateTime startUtc, DateTime endUtc, string answer)
    {
        if (dataService.RegisteredAtUtcLookup?.Invoke(serverId) is not { } added || endUtc > added)
        {
            return null;
        }

        try
        {
            if (await dataService.HasCollectorRunInRangeAsync(serverId, startUtc, endUtc)
                || System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node)
            {
                return null;
            }

            /* The first run also stores events from before the server was added. The answer's count of them stays (#13036). */
            if (node["events_in_window"] is System.Text.Json.Nodes.JsonValue held && held.TryGetValue<long>(out var events) && events > 0)
            {
                return null;
            }

            var line = WatchedRange.AddedAfterRange(WatchedRange.DefaultTime(added));
            node["status"] = "unavailable";
            node["message"] = line;
            if (node.ContainsKey("window_truncated"))
            {
                node["window_truncated"] = true;
                node["effective_end"] = null;
                node["window_state"] = "not_watched";
                node["truncation_note"] = line;
            }

            var hints = node["hints"] as System.Text.Json.Nodes.JsonObject ?? new System.Text.Json.Nodes.JsonObject();
            hints["effective_start"] = null;
            hints["effective_end"] = null;
            hints["window_truncated"] = true;
            hints["window_state"] = "not_watched";
            hints["truncation_note"] = line;
            node["hints"] = hints;
            return node.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary><see cref="AddedAfterRangeOrNullAsync"/>, or <paramref name="answer"/> as it is.</summary>
    internal static async Task<string> AddedAfterRangeOrAnswerAsync(
        LocalDataService dataService, int serverId, DateTime startUtc, DateTime endUtc, string answer) =>
        await AddedAfterRangeOrNullAsync(dataService, serverId, startUtc, endUtc, answer) ?? answer;

    /// <summary>
    /// #12948: <paramref name="answer"/> with the sentence of a <paramref name="verdict"/> that is not an all-clear at the end of its
    /// <c>message</c>, and that verdict's window keys in <c>hints</c>. An all-clear returns the answer as it was. A range of which
    /// nothing was watched or held gets the sentence alone (#13036), unless <paramref name="keepOpening"/> says the message is true without it.
    /// </summary>
    private static string WithWatchSentence(string answer, WatchVerdict verdict, DateTime windowEnd, bool keepOpening = false)
    {
        if (verdict.IsAllClear || System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node)
        {
            return answer;
        }

        var notice = default(McpWindowNotice).Judged(verdict, windowEnd);
        node["message"] = !keepOpening && string.IsNullOrEmpty(notice.EffectiveStart) ? verdict.Sentence : $"{node["message"]?.GetValue<string>().TrimEnd()} {verdict.Sentence}".TrimStart();
        var hints = node["hints"] as System.Text.Json.Nodes.JsonObject ?? new System.Text.Json.Nodes.JsonObject();
        hints["effective_start"] = notice.EffectiveStart;
        hints["effective_end"] = notice.EffectiveEnd;
        hints["window_truncated"] = notice.WindowTruncated;
        hints["window_state"] = notice.WindowState;
        hints["truncation_note"] = notice.TruncationNote;
        node["hints"] = hints;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>#12948: an all-clear's <c>window_state</c> in the <c>hints</c>, as <see cref="McpWindowNotice.Judged"/> words it: a cut the row floor reported stays.</summary>
    private static string WithClearState(string answer, WatchVerdict verdict)
    {
        if (System.Text.Json.Nodes.JsonNode.Parse(answer) is not System.Text.Json.Nodes.JsonObject node || node["hints"] is not System.Text.Json.Nodes.JsonObject hints)
        {
            return answer;
        }

        hints["window_state"] = hints["window_truncated"]?.GetValue<bool>() != true ? verdict.State : hints["effective_start"] is null ? "not_held" : "partly_watched";
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <paramref name="answer"/> as <see cref="McpHelpers.OfflineReadAnswer"/> words it for a server offline as of <paramref name="windowEnd"/>,
    /// or null when it is not offline (or the read failed). <paramref name="withWatch"/> gives the answer with what its own collector watched
    /// from the window start on (#13030). It is asked only when the window holds a collection.
    /// </summary>
    private static async Task<string?> OfflineAnswerOrNullAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, string answer, DateTime? windowStart = null,
        Func<DateTime, Task<string>>? withWatch = null)
    {
        var (lead, newest) = await OfflineLeadOrNullAsync(dataService, serverId, windowEnd);
        if (lead is null)
        {
            return null;
        }

        if (withWatch is not null && windowStart is { } start && newest >= start && newest < windowEnd)
        {
            answer = await withWatch(start);
        }

        return System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject node
            ? McpHelpers.OfflineReadAnswer(lead, newest, dataService.RegisteredAtUtcLookup?.Invoke(serverId), windowEnd, windowStart, node)?.ToJsonString(McpHelpers.JsonOptions)
            : null;
    }

    /// <summary>
    /// #7724: <paramref name="answer"/>, when it is an <c>unavailable</c> envelope for a server offline as of <paramref name="windowEnd"/>,
    /// with the offline sentence (<see cref="OfflineLeadOrNullAsync"/>) in front of its <c>message</c>, as Darling's
    /// <c>DarlingServerOfflineNote.WithLeadAsync</c> does. Any other answer comes back unchanged.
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

    /// <summary>The sentence that opens an offline answer, and the newest SUCCESS collection it judged by (null when the log holds none), or a null lead when the server is not offline as of <paramref name="windowEnd"/> (or the read failed and <paramref name="throwOnFailure"/> is off).</summary>
    internal static async Task<(string? Lead, DateTime? Newest)> OfflineLeadOrNullAsync(
        LocalDataService dataService, int serverId, DateTime windowEnd, bool throwOnFailure = false)
    {
        DateTime? last;
        bool attempted;
        try
        {
            last = await dataService.GetLastSuccessfulCollectionAsync(serverId);
            attempted = last.HasValue || await dataService.HasAnyCollectorRowAsync(serverId, windowEnd);
        }
        catch (Exception ex) when (!throwOnFailure && ex is not OperationCanceledException)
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

    /// <summary>
    /// #14514: what <see cref="McpOfflineAnswerFilter"/> puts in place of a one-server read's <c>empty</c> or <c>unavailable</c>
    /// <paramref name="answer"/> (<see cref="McpHelpers.OfflineReadAnswer"/>). An <c>unavailable</c> answer that already has the offline
    /// sentence only gains <c>server_offline</c> in <c>hints</c>. Null leaves the answer as it is. Throws when the check fails.
    /// Darling's twin is <c>DarlingServerOfflineNote.OfflineAnswerAsync</c>.
    /// </summary>
    internal static async Task<System.Text.Json.Nodes.JsonObject?> OfflineAnswerAsync(
        LocalDataService dataService, int serverId, System.Text.Json.Nodes.JsonObject answer, DateTime? windowStart, DateTime windowEnd)
    {
        if (SaysOffline(dataService, serverId, answer))
        {
            return (string?)answer["status"] == "unavailable" ? McpHelpers.WithServerOfflineHint(answer) : null;
        }

        var (lead, newest) = await OfflineLeadOrNullAsync(dataService, serverId, windowEnd, throwOnFailure: true);
        return lead is null
            ? null
            : McpHelpers.OfflineReadAnswer(lead, newest, dataService.RegisteredAtUtcLookup?.Invoke(serverId), windowEnd, windowStart, answer);
    }

    /// <summary>Whether the answer's <c>message</c> already has <see cref="OfflineLeadOrNullAsync"/>'s sentence.</summary>
    internal static bool SaysOffline(LocalDataService dataService, int serverId, System.Text.Json.Nodes.JsonObject answer) =>
        answer["message"] is System.Text.Json.Nodes.JsonValue message && message.TryGetValue<string>(out var text)
        && text.Contains($"{OfflineSubject(dataService, serverId)} is offline: ", StringComparison.Ordinal);

    /// <summary>The server's display name, as Darling's offline sentence opens with it, or "This server" when no lookup is wired.</summary>
    private static string OfflineSubject(LocalDataService dataService, int serverId) =>
        dataService.ServerDisplayNameLookup?.Invoke(serverId) is { Length: > 0 } name ? name : "This server";

    /// <summary>An answer's <c>status</c> word, <c>message</c> and whether its <c>hints</c> say <c>server_offline</c>, read with one parse (default when the answer is not a status envelope).</summary>
    private readonly record struct AnswerStatus(string? Word, string? Message, bool SaysServerOffline = false)
    {
        public bool IsEmpty => Word == "empty";

        public bool IsEmptyOrUnavailable => Word is "empty" or "unavailable";

        /// <summary>The answer <see cref="AddedAfterRangeOrNullAsync"/> builds.</summary>
        public bool IsAddedAfterRange { get; init; }

        /// <summary>The answer <see cref="OfflineInsteadOfEmptyAsync(LocalDataService, int, DateTime, string)"/> builds.</summary>
        public bool IsOffline => Word == "unavailable" && SaysServerOffline;
    }

    private static AnswerStatus ReadStatus(string answer)
    {
        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject node
                && node["status"] is System.Text.Json.Nodes.JsonValue status && status.TryGetValue<string>(out var word))
            {
                return new AnswerStatus(word, node["message"] is System.Text.Json.Nodes.JsonValue message && message.TryGetValue<string>(out var text) ? text : null,
                    node["hints"] is System.Text.Json.Nodes.JsonObject hints && hints.ContainsKey("server_offline"));
            }

            return default;
        }
        catch (JsonException)
        {
            return default;
        }
    }

    /// <summary>
    /// #7167: the message of a quiet-window <c>empty</c> answer, built from the notice the answer carries (<see cref="EmptyWindowNoticeAsync"/>):
    /// a window the store does not reach back to says nothing was read (<see cref="McpHelpers.QuietUnlessCut"/>). No notice keeps the covered claim.
    /// </summary>
    internal static string QuietWindowMessage(McpWindowNotice? notice, string factual, string coveredClaim) =>
        notice is { } read
            ? read.QuietUnlessCut(factual, coveredClaim)
            : factual + coveredClaim;

    /// <summary>
    /// #12947: <see cref="QuietWindowMessage"/> for a sentence that holds over a partly collected window (a filtered miss), so only a window
    /// in which nothing was collected replaces <paramref name="claim"/>.
    /// </summary>
    internal static string MissUnlessNothingCollected(McpWindowNotice? notice, string factual, string claim) =>
        notice is { WindowTruncated: true, EffectiveStart: null } ? QuietWindowMessage(notice, factual, claim) : factual + claim;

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
        (answer, var status) = await OfflineInsteadOfEmptyAsync(
            dataService, serverId, windowEnd, answer, ReadStatus(answer), requestedStart, offlineWatchedBy: WatchersOf(relation));
        if (status.IsOffline || status.IsAddedAfterRange)
        {
            return answer;
        }

        return status.IsEmptyOrUnavailable
            ? (await EmptyAnswerWindowNoticeAsync(answer, dataService, relation, serverId, requestedStart, windowEnd, table) is { } emptyNotice
                ? WithWindowNotice(answer, emptyNotice, requestedStart, windowEnd)
                : answer)
            : answer;
    }

    /// <summary>The same over a notice the caller has already read for its sentence, so the store is probed once (#12940).</summary>
    internal static async Task<string> WithEmptyWindowNoticeAsync(
        string answer, LocalDataService dataService, McpWindowNotice? notice, int serverId, DateTime requestedStart, DateTime windowEnd)
    {
        (answer, var status) = await OfflineInsteadOfEmptyAsync(dataService, serverId, windowEnd, answer, ReadStatus(answer), requestedStart, offlineNotice: notice);
        return notice is { } read && !status.IsAddedAfterRange ? WithWindowNotice(answer, read, requestedStart, windowEnd) : answer;
    }

    /// <summary>
    /// #7005: the one call for a windowed read whose floor is not one collector table's. An empty or unavailable answer gets the
    /// #5015 notice over <paramref name="floorProbe"/>, or the aged-out answer when the window ends before
    /// <paramref name="oldestKeptProbe"/>'s row (within the slack). A data answer gets the three keys from the same probe.
    /// <paramref name="watched"/> judges an <c>empty</c> answer that claims a quiet window (#12948). Null for a read with no collector.
    /// </summary>
    internal static async Task<string> WithProbedWindowNoticeAsync(
        string answer, Func<Task<DateTime?>> floorProbe, Func<Task<DateTime?>> oldestKeptProbe, DateTime requestedStart, DateTime windowEnd, string table,
        Func<Task<WatchVerdict>>? watched = null, bool fleet = false)
    {
        if (!McpHelpers.IsEmptyOrUnavailableStatus(answer))
        {
            return await WithDataWindowNoticeAsync(answer, floorProbe, requestedStart, windowEnd, table, fleet);
        }

        var floor = await floorProbe();
        var notice = floor is null && await oldestKeptProbe() is DateTime kept && kept + TruncationSlack >= windowEnd
            ? WindowNotice(kept, requestedStart, table, $"This window ends before the first row {(fleet ? "the" : "this server's")} store kept, so the data may have aged out.", fleet: fleet)
            : WindowNotice(floor, requestedStart, table, emptyAnswer: true, fleet: fleet);
        if (watched is not null && ReadStatus(answer).IsEmpty)
        {
            var verdict = await watched();
            notice = notice.Judged(verdict, windowEnd);
            /* #13036: the verdict is the worst of several collectors, so the opening is true whatever the worst one watched. */
            answer = WithWatchSentence(answer, verdict, windowEnd, keepOpening: true);
        }

        return WithWindowNotice(answer, notice, requestedStart, windowEnd);
    }

    /// <summary>
    /// The three window-floor keys <see cref="WindowNotice"/> answers. <see cref="EffectiveStart"/> is null only for an empty answer over a
    /// window the store holds nothing in (#5015).
    /// </summary>
    internal readonly record struct McpWindowNotice(string? EffectiveStart, bool WindowTruncated, string? TruncationNote)
    {
        /// <summary>
        /// #4966: the same three keys for an <c>empty</c> status, under <c>hints</c> (the shape <c>get_query_store_top</c>'s module miss
        /// uses). An empty answer over a window the store does not reach back to is not a true negative. <c>not_collected</c> does not carry them.
        /// </summary>
        internal object AsHints() => WindowState is null
            ? new { effective_start = EffectiveStart, window_truncated = WindowTruncated, truncation_note = TruncationNote }
            : new { effective_start = EffectiveStart, effective_end = EffectiveEnd, window_truncated = WindowTruncated, window_state = WindowState, truncation_note = TruncationNote };

        /// <summary>What the watched-range rule said (<see cref="WatchVerdict.State"/>, #12948), or null when it was not asked.</summary>
        internal string? WindowState { get; init; }

        /// <summary>Where the watched part ends when that is before the range's end, else null.</summary>
        internal string? EffectiveEnd { get; init; }

        /// <summary>The watched-range sentence, or null when the note came from the row floor alone.</summary>
        internal string? WatchSentence { get; init; }

        /// <summary><see cref="McpHelpers.QuietUnlessCut"/> over this notice.</summary>
        internal string QuietUnlessCut(string factual, string coveredClaim, string tail = "") =>
            McpHelpers.QuietUnlessCut(WindowTruncated, EffectiveStart, factual, coveredClaim, tail, WatchSentence);

        /// <summary>
        /// This empty answer's notice after the watched-range rule (#12948). An all-clear keeps the row floor's own answer. Anything else
        /// takes the rule's sentence, and its start and end when part of the range was watched.
        /// </summary>
        internal McpWindowNotice Judged(WatchVerdict verdict, DateTime windowEnd)
        {
            if (verdict.IsAllClear)
            {
                return this with { WindowState = !WindowTruncated ? verdict.State : EffectiveStart is null ? "not_held" : "partly_watched" };
            }

            var partly = verdict.Kind == WatchKind.PartlyWatched;
            return new McpWindowNotice(partly ? McpHelpers.FormatEffectiveStart(verdict.FromUtc!.Value) : null, true, verdict.Sentence)
            {
                WindowState = verdict.State,
                WatchSentence = verdict.Sentence,
                EffectiveEnd = partly && verdict.ToUtc < windowEnd ? McpHelpers.FormatEffectiveStart(verdict.ToUtc!.Value) : null,
            };
        }
    }

    /// <summary>
    /// #7416 item 21: whether a late first point can be put down to retention. Lite's archive keeps
    /// <see cref="RetentionService.ArchiveRetentionMonths"/> months, so the answer is yes only for a truncated window whose start is
    /// older than that. Twin of Darling's <c>DurationTrendRouting.DescribeCoverage</c> and its <c>tier_keeps_days</c>.
    /// </summary>
    internal static (bool StartOlderThanStore, int StoreKeepsDays) DescribeStoreReach(bool windowTruncated, DateTime startUtc, DateTime nowUtc) =>
        (windowTruncated && startUtc < nowUtc.AddMonths(-RetentionService.ArchiveRetentionMonths), RetentionService.ArchiveRetentionMonths * 30);

    /// <summary>
    /// The disclosure block of every Performance-Trends payload (#3541 A2), same key order on both SKUs. Lite has one tier, so
    /// <c>source</c> is always <c>raw</c> and <c>aggregate_note</c> null. <c>window_truncated</c> is true when the head is more
    /// than <see cref="TruncationSlack"/> after the requested start, spelled apart from the page's <c>truncated</c> (#3653).
    /// </summary>
    private static void WriteDisclosure(
        Dictionary<string, object?> envelope, DateTime? firstPointUtc, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain)
    {
        /* #13035: a first point stamped before the start covers it, so coverage begins at the start. */
        var effectiveStart = firstPointUtc is DateTime served && served > startUtc ? served : startUtc;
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

    // The one payload shape of the three Performance-Trends tools, same fields as Darling. <c>execution_count</c> is the point's
    // summed executions (#8073). The rate is a double so under one execution a second is not zero.
    // <c>value</c> equals <c>elapsed_ms_per_second</c> (#3541), which names the unit.
    /// <summary>#8575: a Query Store interval still open is rated over the time it has covered, and left unrated (null rates,
    /// counted in <c>unrated_points</c>) under this many seconds. The SQL repeats the value. Darling's twin is
    /// <c>DarlingMcpTrendTools.PartialIntervalMinSeconds</c>.</summary>
    internal const int PartialIntervalMinSeconds = 60;

    /// <summary>#8575: a Query Store point whose interval no good run has read after its end (#13895), with the two keys that say so after its own:
    /// <c>partial</c> is true and <c>covered_seconds</c> is the shortest time a database's totals cover. So does a point whose interval holds a part of a skipped range of any database of the read (#13927).</summary>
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
                  : $" Of those, {unratedOpenIntervals} {(unratedOpenIntervals == 1 ? "is a Query Store interval" : "are Query Store intervals")} not collected to the end (still open, or no successful collection has read it since the end) with a database under {PartialIntervalMinSeconds} seconds covered: a rate over so few seconds is noise, so the rates are null (covered_seconds says how much the shortest covers).");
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
    /// <see cref="McpHelpers.Status"/> with the disclosure block beside <c>status</c> and <c>message</c>, so an empty Performance-Trends
    /// answer carries the same keys as the data envelope (#3541 A2).
    /// </summary>
    private static string EmptyStatus(string status, string message, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain, string? database, string? windowState = null)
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
        if (windowState is not null)
        {
            envelope["window_state"] = windowState;
        }

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The server's name with the database an answer covered (#5244), Darling's <c>DarlingMcpTrendTools.ScopedServer</c>. With a filter
    /// only that database was read, so a server-wide verdict would be wrong. The never-sampled answer keeps the bare name because its
    /// probe is server-wide.
    /// </summary>
    private static string ScopedServer(string serverName, string? database) =>
        serverName + McpBlockingTools.ForChosenDatabase(database);

    /// <summary>
    /// The two-branch empty answer the Performance-Trends siblings share (#2484), word for word with Darling's
    /// <c>DarlingMcpTrendTools.QuietWindowMessage</c> and <c>NeverSampledMessage</c> and phrased like get_query_duration_trend. Lite has no
    /// tier boundary, so "quiet, widen hours_back" is always true of a sampled server with nothing in the window.
    /// </summary>
    private static async Task<string> EmptyTrendAsync(
        Task<bool> probe, string serverName, string? database, int hours_back, DateTime startUtc, DateTime windowEndUtc, TrendGrain grain,
        string what, string checkThis, McpWindowNotice? notice,
        Func<Task<string?>>? neverSampledOverride = null, Func<Task<HealthyEmpty?>>? healthyEmptyProbe = null)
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
            return EmptyStatus("empty", healthyEmpty.Message, startUtc, windowEndUtc, grain, database, healthyEmpty.WindowState);
        }

        /* #7167: a window the store does not reach back to says nothing was read instead of claiming to be quiet. */
        return everSampled
            ? EmptyStatus(
                "empty",
                QuietWindowMessage(
                    notice,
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
    /// #7608: one point per <c>collection_time</c>, as Darling's raw tier does in SQL. Deltas sum over every row. DOP, hash and
    /// plan count come only from rows that ran (<c>DeltaExecutions &gt; 0</c>), so a stale plan's lifetime DOP stays out. When none
    /// ran, hash and count use all rows and DOP is null. <c>QueryPlanHash</c> is empty when rows differ. Oldest first.
    /// </summary>
    internal static List<QueryStatsHistoryRow> OnePointPerCollection(List<QueryStatsHistoryRow> rows) =>
        Fold(rows, r => r.CollectionTime).Select(p => p.Figures).ToList();

    /// <summary>
    /// #7907: folds the history rows to one point per <paramref name="bucketMinutes"/>-wide bucket from the window's start by the
    /// <see cref="OnePointPerCollection"/> rule. Each point carries its first collection and how many collections it holds.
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
                var notice = await EmptyWindowNoticeAsync(dataService, QueryWindowRelation.QueryStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "query_stats");
                return await WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                        ?? McpHelpers.Status("empty", MissUnlessNothingCollected(
                            notice, $"No history found for query_hash '{query_hash}' in database '{database_name}' {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ".")),
                    dataService, notice, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd);
            }

            var result = points.Select(p =>
            {
                var r = p.Figures;
                return new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.BucketStart),
                    execution_count = r.DeltaExecutions,
                    cpu_ms = TrendPayloads.RoundRate(r.DeltaCpuMs, 2),
                    elapsed_ms = TrendPayloads.RoundRate(r.DeltaElapsedMs, 2),
                    avg_cpu_ms = TrendPayloads.RoundRate(r.AvgCpuMs, 2),
                    avg_elapsed_ms = TrendPayloads.RoundRate(r.AvgElapsedMs, 2),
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
