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
    /* ═══════════════════════════ query performance ═══════════════════════════ */

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_top_queries_by_cpu"), Description("Cached queries (sys.dm_exec_query_stats) ranked by CPU in a window ending at as_of. Filters (database_name, parallel_only, min_dop) apply before top: filter_applied names the floor; an empty page under it is the window's real answer, not a miss. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes, not windowed; cpu_attribution's ratio is omitted when inputs are missing. window_truncated marks a window floor, not a page cut; effective_start is where it begins. Row cap is top, not limit; truncated if top or the 32 KB budget cut rows, budget_truncated the budget alone. <<GUIDE>> On tier_used=hourly, min/max_cpu_ms and min/max_elapsed_ms are null, as are the columns the rollup does not carry (see precision_note), and parallel_only/min_dop/group_by=host_object keep the read on raw. Gets expensive queries from sys.dm_exec_query_stats (plan cache). Best for: currently cached queries with detailed per-execution stats, DOP, spilled pages (total_spills counts 8 KB pages written to tempdb, not spill events), and query_hash for trending. Returns query_hash, query_plan_hash, sql_handle, plan_handle, and host_object (the hosting procedure/function for proc-hosted statements, null for ad-hoc): groups key on (database, query_hash, host_object), so INSERT...EXEC callers in different procedures report separately with their own text. distinct_texts counts statement texts merged into a group (>1 = ad-hoc literal variants or pre-upgrade history; query_text is one representative, 0 means only rows predating the text dimension). 'host_object' rolls all of a procedure's statements into one row: use it when dynamic SQL with per-value literals fragments one statement across many hashes, which no top-N-by-hash ranking can surface. Ad-hoc statements have no host object and stay grouped per hash in both modes. distinct_query_hashes reports how many hashes a row rolled up. Set group_by='host_object' to roll all of a procedure's statements into one row: necessary when dynamic SQL with per-value literals fragments one statement across many hashes, which no top-N-by-hash ranking can surface. detail='full' adds the desktop grid's remaining columns (last_execution_time, creation_time, physical-read, row, grant, spilled-page (8 KB pages) and thread min/max, total_clr_ms, plan_generation_num, worker_time_per_second), non-null only, raw tier only. Every detail='full' min/max figure, total_clr_ms and plan_generation_num are LIFETIME values for the plan's time in cache (the highest stored value of a cumulative counter in the window), not window figures; only the totals and averages are windowed deltas. Supports database and parallelism filtering; every filter is applied IN the query before the ranking and the cap, so the page is the top-N of the FILTERED population (filter_applied names the parallelism floor in force, null when none), and an empty page under parallel_only/min_dop is the window's answer rather than a page artefact. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes for the plan's time in cache (same semantics as max_dop), not windowed: totals and avgs are windowed deltas; rows where an extreme provably predates the window carry extremes_note. max_dop comes from sys.dm_exec_query_stats and is a lifetime-max for the plan's time in cache, so a plan compiled before MAXDOP was lowered keeps reporting the old higher value until it is evicted or recompiled; confirm current parallelism with analyze_query_plan, which reads the actual plan. With no database_name, rows from a database the server no longer lists rank after the listed ones and carry database_dropped: true. query_text is a 400-character preview (query_text_truncated says it was cut); full_text = true returns up to 2,000 characters. The page is held to the 32,768-byte response budget, heaviest first, whole rows only. truncated = true says rows were left out, by the top cap or by the budget; budget_truncated = true and budget_note are the budget cut alone, and budget_note says how many of how many fit." + McpHelpers.WindowTruncatedDescription + " " + McpToolGuideTopics.CpuTimeExtremesAndAttribution)]
    public static Task<string> GetTopQueriesByCpu(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of rows to return. The parameter is top, not limit. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description("If true, only return queries whose cached plan has EVER run at DOP > 1 (a LIFETIME max_dop; can read stale after a MAXDOP change). See the tool's reading guide.")] bool parallel_only = false,
        [Description("Minimum DOP to filter on. Implies parallel filtering. Filters the same lifetime-max value as parallel_only, not current parallelism.")] int min_dop = 0,
        [Description("Grouping. 'query_hash' (default): one row per (database, query_hash, host_object). 'host_object': rolls a proc's statements into ONE row. See the tool's reading guide.")] string group_by = "query_hash",
        [Description(QueryTagReadJoin.TagParameterDescription)] string? tag = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("'summary' (default) or 'full': full adds the remaining desktop columns (grants, threads, extremes, times), omitting nulls.")] string detail = "summary",
        ILogger? logger = null,
        [Description("Return each row's query_text up to 2,000 characters instead of a 400-character preview. Default false.")] bool full_text = false,
        CancellationToken cancellationToken = default)
        => GetTopQueriesRanked(postgres, server_name, hours_back, top, DatabaseFilter.One(database_name), parallel_only, min_dop, group_by, as_of, detail, order_by: null, cancellationToken, tag, logger,
            full_text ? TopQueryTextFullLength : QueryTextPreviewLength, McpResponseBudget.DefaultBytes);

    /// <summary>The most characters of <c>query_text</c> a get_top_queries_by_cpu row carries: what <c>full_text</c>
    /// and the web viewer's page get. The MCP default is <see cref="QueryTextPreviewLength"/> (#8568).</summary>
    internal const int TopQueryTextFullLength = 2000;

    /// <summary>
    /// The way on from a get_top_queries_by_cpu page cut for the budget (#8568). The page is heaviest first, so a smaller top returns the
    /// heaviest again: a filter lists the lighter queries left out, and so do the previews when the page carries the longer text.
    /// </summary>
    internal static string TopQueriesCutRemedy(bool fullText, int kept, IReadOnlyList<string?> databases)
    {
        var rest = McpResponseBudget.RestRemedy(kept, databases.Count, null, new McpResponseBudget.ReadOnFilter("database_name", i => databases[i]));
        return fullText ? "Omit full_text to fit more queries as 400-character previews. " + rest : rest;
    }

    /// <summary>
    /// #5226: the body of <see cref="GetTopQueriesByCpu"/> with the page's <paramref name="order_by"/> (cpu, duration, reads or
    /// executions, default cpu). The MCP tool passes none and stays CPU-only. An unknown value is refused.
    /// </summary>
    internal static Task<string> GetTopQueriesRanked(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, string? database_name, bool parallel_only, int min_dop,
        string group_by, string? as_of, string detail, string? order_by, CancellationToken cancellationToken, string? tag = null, ILogger? logger = null) =>
        GetTopQueriesRanked(
            postgres, server_name, hours_back, top, DatabaseFilter.One(database_name), parallel_only, min_dop, group_by, as_of, detail, order_by, cancellationToken, tag, logger);

    /// <summary>
    /// #5245: <see cref="GetTopQueriesRanked(NpgsqlDataSource,string,int,int,string,bool,int,string,string,string,string,CancellationToken)"/>
    /// over a SET of databases. The page is the top N of the chosen databases, on the raw and the hourly tier alike.
    /// <para>#13200: <paramref name="byQuery"/> (the web Compare grid) answers one row per database and query hash on both tiers.</para>
    /// <para>#13236: <paramref name="keys"/> (the same grid) answers the rows of those keys only, and an empty list when none of them ran.
    /// <paramref name="withWindowEnd"/> puts the window's end on the reply, so a second read can name the same window.</para>
    /// </summary>
    internal static async Task<string> GetTopQueriesRanked(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, DatabaseFilter databases, bool parallel_only, int min_dop,
        string group_by, string? as_of, string detail, string? order_by, CancellationToken cancellationToken, string? tag = null, ILogger? logger = null,
        int queryTextLength = TopQueryTextFullLength, int? responseByteBudget = null, bool byQuery = false, TopKeyFilter? keys = null, bool withWindowEnd = false, bool roundAverages = true)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var full = string.Equals(detail, "full", StringComparison.OrdinalIgnoreCase);
        if (!full && !string.Equals(detail, "summary", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("detail", $"detail must be 'summary' or 'full' (got '{detail}').");
        }

        /* #2235: an unrecognised value must not silently fall back to the default grouping — a caller who
           asked for a rollup and got a per-hash ranking would read it as "this proc is not hot", which is
           the exact wrong conclusion this option exists to prevent. */
        var rollUp = string.Equals(group_by, "host_object", StringComparison.OrdinalIgnoreCase);
        if (!rollUp && !string.Equals(group_by, "query_hash", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("group_by",
                $"group_by must be 'query_hash' or 'host_object' (got '{group_by}').");
        }

        /* #5226: an unknown ranking is refused, never read as cpu — a caller who asked for duration and got a CPU
           page would read it as "nothing long-running here", the exact miss this option exists to close. */
        if (!TopRankings.TryParse(order_by, out var ranking))
        {
            return McpHelpers.Refusal("order_by", $"order_by must be {TopRankings.Accepted} (got '{order_by}').");
        }

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(top, "top");
        if (validation != null) return validation;

        /* #3541 A13: the parallelism filter goes INTO the read as a lifetime max_dop floor on the grouped
           population, applied before the CPU ranking and the cap (see TopQueriesSql's HAVING note). It used
           to be a .Where over the returned top-N page: parallel_only=true on a box whose twenty hottest plans
           were serial came back EMPTY while the window held parallel plans, and the engine's own CXPACKET
           advice steers agents to exactly that call. The floor is 2 for parallel_only (the smallest DOP that
           is parallel), min_dop when the caller set one above that, 0 (admit all) otherwise; min_dop implies
           parallel filtering, as its description has always said. */
        var minMaxDop = min_dop > 1 ? min_dop : parallel_only ? 2 : 0;
        var dopFilterApplied = minMaxDop > 0
            ? $"lifetime max_dop >= {minMaxDop} (applied in SQL before the top-{top} ranking; the page is the top-{top} of the parallel population)"
            : null;
        string? filterApplied = dopFilterApplied;

        try
        {
            /* #5984: the query tag filter. A name no tag carries is an empty answer that says so; it never reads the store. */
            var tagFilter = await QueryTagReadJoin.ResolveAsync(postgres, tag, cancellationToken);
            if (tagFilter.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadJoin.UnknownTagMessage(tagFilter.Requested!));
            }

            /* #5984 round 1: a tag that cut the population is named in filter_applied beside the parallel floor, so a tag-only call
               never publishes null over a population the tag shaped. A call without a tag is unchanged. */
            if (tagFilter.Named is { } queryTagName)
            {
                var tagText = $"query tag '{queryTagName}' (applied in SQL before the top-{top} ranking)";
                filterApplied = dopFilterApplied is null ? tagText : dopFilterApplied + "; " + tagText;
            }

            var now = windowEnd;
            var requestedStart = now.AddHours(-hours_back);
            /* #7725: as get_top_procedures_by_cpu: the databases the server still lists rank first (the narrowing is the one #5633 item 4 made),
               and what the limit leaves is filled from the dropped databases, ranked the same way and marked database_dropped. `databases`
               itself stays the caller's choice for the empty-page probes below. */
            /* #13236: keys name their databases, dropped ones too, so one read answers them all. */
            var rankedDatabases = keys is not null ? databases : await CurrentDatabaseScope.NarrowAsync(postgres, resolved.ServerId, databases,
                asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : windowEnd, windowStartUtc: requestedStart, logger: logger, cancellationToken: cancellationToken);
            var droppedDatabases = DatabasesLeftOut.Distinct(rankedDatabases.ExcludedNames);
            /* The ranking is read for top + 1 rows, listed databases first and the fill from the dropped ones after: the extra row is the
               observed signal that the window held more queries than top, and the first top rows are the same rows in the same order. */
            var routed = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                postgres, resolved.ServerId, requestedStart, now, top + 1, rankedDatabases, rollUpByHostObject: rollUp, minMaxDop: minMaxDop, ranking: ranking, cancellationToken: cancellationToken, tags: tagFilter, byQuery: byQuery, keys: keys);
            var fetched = await DroppedDatabaseRows.FillAsync(routed.Rows, top + 1, droppedDatabases,
                async (leftOutFilter, fillTop) => (await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                    postgres, resolved.ServerId, requestedStart, now, fillTop, leftOutFilter, rollUpByHostObject: rollUp, minMaxDop: minMaxDop, ranking: ranking, cancellationToken: cancellationToken, tags: tagFilter, byQuery: byQuery, keys: keys)).Rows);
            var moreThanTop = fetched.Count > top;
            var rows = moreThanTop ? fetched.Take(top).ToList() : fetched;
            var droppedWithoutRows = DroppedDatabaseMark.WithoutRows(droppedDatabases, rows.Select(r => (string?)r.DatabaseName));
            var tierUsed = routed.Tier == RetentionTier.Hourly ? "hourly" : "raw";

            /* #4231 stage 3: hourly-routed rows have no host_object split and no per-row text dimension —
               query_text is resolved with a separate follow-up, not the raw LATERAL's, and host_object/
               distinct_texts are always null/0 at that tier (see GetTopQueriesByCpuHourlyAsync). Stated once
               here rather than per row, since it is a property of the tier, not the row. */
            string? precisionNote = null;
            if (routed.RawForced)
            {
                var forcedBy = new List<string>();
                if (minMaxDop > 0 || rollUp)
                {
                    forcedBy.Add("parallel_only / min_dop / group_by=host_object need per-row DOP and host_object, which only raw query_stats carries; this read stayed on raw, which reaches back to effective_start (window_truncated says whether that cut the window).");
                }

                if (ranking == TopRanking.Reads && routed.ReadsForcedRaw)
                {
                    /* #5329: reads is answered from collect.query_stats_io_hourly when it reaches the window's start (or reaches further back than raw), and
                       from raw otherwise: this read is the raw one, so the io rollup was absent, empty or reached no
                       further back than raw does. The stitched rollups keep no logical reads. */
                    forcedBy.Add("order_by=reads needs per-query logical reads. Only raw query_stats and the io hourly rollup (query_stats_io_hourly) carry them, and that rollup was absent, empty or did not reach back further than raw on this store, so this read came from raw query_stats, which reaches back to effective_start (window_truncated says whether that cut the window). Rank by cpu, duration or executions to read the other hourly rollups.");
                }

                precisionNote = string.Join(" ", forcedBy);
            }

            /* #4231: what the raw tier actually held, beside what was asked for. Rows above are top-N by CPU,
               not by time, so their timestamps say nothing about how far back the window reached — raw
               query_stats is dropped at 4 days on a store with the rollups armed, and a 7-day ask silently
               got ~4. Same probe and the same #2364 disclosure get_query_store_top already makes.
               #4231 stage 3: only meaningful for the RAW tier — an hourly-routed read did not touch
               query_stats at all, so the raw floor probe would answer a fact about a table this read never
               consulted; skip it and report window_truncated = false there. */
            var hourly = tierUsed == "hourly";
            DateTime? floor = hourly
                ? routed.HourlyFirstBucket
                : await DarlingDataReader.GetQueryStatsWindowFloorAsync(postgres, resolved.ServerId, requestedStart, now, cancellationToken);
            var effectiveStart = RawWindowFloor.EffectiveStart(floor, requestedStart);
            /* #13236: an answer to keys from a tier that holds nothing of the window measured none of it. */
            var windowTruncated = RawWindowFloor.IsTruncated(floor, requestedStart) || (keys is not null && floor is null);
            if (hourly)
            {
                /* #5329: on the io route (query_stats_io_hourly) the rows carry logical reads, physical reads and logical
                   writes, so they are not in the null list; every other hourly read still has none of them. */
                /* ?: binds looser than +: the shared tail (the "does not carry them" sentence and the window edges) sits
                   outside the conditional's parentheses so it lands on BOTH routes (#5329; unparenthesized, the io route
                   lost the edges note). The sql_handle caveat is the stitched route's only: it exists because the legacy
                   query_stats_hourly keeps zero-interval rows, which the io rollup's WHERE excludes. */
                precisionNote = (routed.IoRoute
                    ? "hourly-rollup rows from query_stats_io_hourly, the rollup that keeps logical reads: total_logical_reads, total_physical_reads and total_logical_writes are the rollup's sums. There is no host-object split (proc-hosted callers sharing a query_hash are combined); query_plan_hash, plan_handle, DOP, rows/spills, distinct_texts and min/max cpu/elapsed are null: "
                    : "hourly-rollup rows: no host-object split (proc-hosted callers sharing a query_hash are combined); query_plan_hash, plan_handle, DOP, reads/writes/physical reads/rows/spills, distinct_texts and min/max cpu/elapsed are null, ")
                    + "the rollup does not carry them, and its min/max are per-collection sums, not per-execution extremes."
                    + (routed.IoRoute ? "" : " sql_handle is the rollup's MAX(sql_handle), which can name a handle seen only on a zero-interval collection that raw excludes; totals are unaffected.")
                    + " " + HourlyWindowEdges.Note(requestedStart, floor, now, routed.HourlyCeiling);
            }

            /* detail='full' on the hourly tier: the rollup carries none of the detail columns, so the call is
               answered without them. Said here, since a missing field alone reads as "the store has no value". */
            if (full && hourly)
            {
                precisionNote += (precisionNote is null ? "" : " ")
                    + "detail=full was asked, but the hourly rollup does not carry the detail fields (last_execution_time, creation_time, "
                    + "physical-read/row/grant/spill/thread min and max, total_clr_ms, plan_generation_num, worker_time_per_second); they are not in these rows. "
                    + "A window the raw tier still holds returns them.";
            }

            /* A forced-raw read (parallel_only / min_dop / group_by=host_object) over a window raw no longer
               holds read nothing: the floor is null, and "the whole window" would be a claim about a table that
               was empty. The rollup that does hold the window cannot apply those refinements. */
            if (routed.RawForced && floor is null)
            {
                var cannot = new List<string>();
                if (minMaxDop > 0 || rollUp)
                {
                    cannot.Add("apply parallel_only/min_dop/group_by=host_object");
                }

                if (ranking == TopRanking.Reads && routed.ReadsForcedRaw)
                {
                    cannot.Add("rank by reads (the stitched rollups carry no per-query logical reads, and the io hourly rollup, query_stats_io_hourly, does not reach this window's start on this store)");
                }

                return McpHelpers.Status(
                    "unavailable",
                    "raw query_stats holds nothing in this window; the hourly rollup, which covers this window, cannot " + string.Join(" or ", cannot),
                    new
                    {
                        filter_applied = filterApplied,
                        effective_start = (string?)null,
                        effective_hours_back = (double?)null,
                        window_truncated = true,
                        window_state = "not_held"
                    });
            }

            /* #7010: an empty page carries the window floor under hints (the floor the data answer's keys are built from). */
            CollectorRunFacts? ranFacts = null;
            WatchVerdict? watched = null;
            async Task<string> EmptyPageAsync()
            {
                /* #5984: a tag that matched nothing is an answer, not a collection miss. */
                if (tagFilter.Active)
                {
                    return await RollupHoldsNoneAsync()
                    ?? await UnwatchedMissAsync(
                        postgres, resolved.ServerId, resolved.ServerName, "query_stats", requestedStart, now,
                        async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", (requestedStart, windowEnd), cancellationToken),
                        rolledUp: hourly,
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'",
                        $"The tag filter was applied in SQL before the top-{top} ranking.", cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'. The tag filter was applied in SQL before the top-{top} ranking.");
                }

                /* A filtered miss is not a collection miss: with the floor in the query, an empty page under
                   parallel_only means the window held no group whose plan ever ran parallel, and saying
                   "no query stats available" for that would send the caller to collection health. */
                if (minMaxDop > 0)
                {
                    return await UnwatchedMissAsync(
                        postgres, resolved.ServerId, resolved.ServerName, "query_stats", requestedStart, now,
                        async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", (requestedStart, windowEnd), cancellationToken),
                        rolledUp: hourly,
                        $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} has a cached plan with lifetime max_dop >= {minMaxDop}",
                        "The filter was applied in SQL: drop parallel_only / min_dop to see the unfiltered ranking.", cancellationToken, filterApplied)
                    ?? McpHelpers.Status(
                        "empty",
                        windowTruncated
                            ? $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} has a cached plan with lifetime max_dop >= {minMaxDop}. The filter was applied in SQL over the part of the window raw query_stats still holds (from {McpHelpers.FormatEffectiveStart(effectiveStart)}; the older part was not read), so this is that part's answer rather than a page artefact: drop parallel_only / min_dop to see the unfiltered ranking, or confirm current parallelism with analyze_query_plan."
                            : $"No query-stats group on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} has a cached plan with lifetime max_dop >= {minMaxDop}. The filter was applied in SQL over the whole window, so this is the window's answer rather than a page artefact: drop parallel_only / min_dop to see the unfiltered ranking, or confirm current parallelism with analyze_query_plan.",
                        new
                        {
                            filter_applied = filterApplied,
                            effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                            effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                            window_truncated = windowTruncated
                        });
                }

                /* #6127: the ranking reads only rows that carry a measured delta. A window that stored snapshots but none of
                   those (a plan sighted once stores zero deltas, and so does one sighted again with unmoved counters) is not a
                   collection miss, and "no query stats available" sent callers to collection health, which shows rows. Said
                   plainly, with the newest window that does carry a delta. Raw tier only: the hourly rollups keep their own
                   rows. */
                if (!hourly)
                {
                    var probe = await DarlingDataReader.GetQueryStatsSnapshotProbeAsync(postgres, resolved.ServerId, requestedStart, now, databases, cancellationToken);
                    if (probe.SnapshotsInWindow > 0)
                    {
                        /* #12948: snapshots in one part of the range say nothing for the part nobody watched. */
                        watched = await CollectorWatchReader.JudgeAsync(postgres, resolved.ServerId, null, "query_stats", requestedStart, now, cancellationToken: cancellationToken);
                        return McpHelpers.Status(
                            "empty",
                            McpHelpers.SnapshotsWithoutDeltaMessage(resolved.DisplayName, hours_back, probe.SnapshotsInWindow, probe.NewestMeasuredDeltaAt, now, watched),
                            new
                            {
                                snapshots_in_window = probe.SnapshotsInWindow,
                                snapshots_with_measured_delta = 0,
                                newest_measured_delta_at = probe.NewestMeasuredDeltaAt is { } newest ? McpHelpers.FormatEffectiveStart(newest) : null,
                                suggested_hours_back = probe.NewestMeasuredDeltaAt is { } at ? McpHelpers.SuggestedHoursBack(at, now) : (int?)null
                            });
                    }
                }

                /* #6226: query_stats stores only what executed since its watermark, so a window in which it ran successfully and stored no
                   row is a measurement (empty), not a gap (unavailable). That holds for either tier, as no row was there to roll up (#13308).
                   After not_collected, which names an engine that never runs the collector. */
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", (requestedStart, windowEnd), cancellationToken)
                    ?? await FromRunsAsync();
            }

            async Task<CollectorRunFacts> RanAsync() =>
                ranFacts ??= await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "query_stats", requestedStart, now, cancellationToken);

            async Task<string?> RollupHoldsNoneAsync() =>
                hourly && floor is null ? RollupHoldsNoneAnswer(await RanAsync(), routed.HourlyCeiling, requestedStart, now, "query_stats", "query") : null;

            async Task<string> FromRunsAsync()
            {
                watched = await DarlingMcpWindowNotice.JudgeHeldAsync(postgres, resolved.ServerId, "query_stats", requestedStart, now, heldElsewhere: hourly, cancellationToken);
                return await RollupHoldsNoneAsync()
                    ?? EmptyCollectorRan(await RanAsync(), "query_stats", hours_back, "executed statements", databases, watched: watched,
                        storedRowsExplanation: hourly && routed.HourlyCeiling < now
                            ? $"The hourly rollup is built only to {RollupInstant(routed.HourlyCeiling.Value)}, and nothing after that was read."
                            : null)
                    ?? McpHelpers.Status(
                        "unavailable", "No query stats available for the specified time range.",
                        watched.IsAllClear ? null : default(McpWindowNotice).Judged(watched, now).AsHints());
            }

            /* A floor means raw holds a row at or before the window's end, so nothing of it was purged whole. */
            if (rows.Count == 0 && keys is null && !hourly && floor is null)
            {
                ranFacts = await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "query_stats", requestedStart, now, cancellationToken);
                if (await PurgedRawAnswerAsync(
                    postgres, resolved, "query_stats", "query_stats", requestedStart, now, ranFacts, "query stats", "no query can be ranked",
                    async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", (requestedStart, windowEnd), cancellationToken),
                    cancellationToken) is { } purged)
                {
                    return purged;
                }
            }

            if (rows.Count == 0 && keys is null)
            {
                var emptyPage = await EmptyPageAsync();
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now,
                    WithWindowHints(emptyPage, DarlingMcpWindowNotice.Build(floor, requestedStart, "query_stats", emptyAnswer: true), ranFacts, requestedStart, "query_stats", watched, now), cancellationToken, requestedStart);
            }

            /* #2320: what fraction of the box's measured CPU the RETURNED rows explain — numerator is
               the caller-visible ranking (post top-N, post filters), denominator is measured, and the
               ratio is omitted rather than invented when a denominator piece is missing. The two reads
               are independent, so they run concurrently (review catch). */
            var attributionOf = keys is null
                ? await CpuAttributionAsync(postgres, resolved.ServerId, hourly, requestedStart, now, floor, routed.HourlyCeiling, logger, "get_top_queries_by_cpu", cancellationToken)
                : null;
            var cpuAttribution = attributionOf?.Invoke(rows.Sum(r => r.TotalCpuUs));

            /* #13865: under host_object only the rows without a host object are grouped by their own hash. */
            bool Shared(DarlingDataReader.TopQueryRow r) => QueryHashIdentity.IsUnknown(r.QueryHash) && (!rollUp || r.HostObjectName is null);

            var result = rows.Select(r => (object)WithDetail(new
            {
                database_name = r.DatabaseName,
                query_hash = r.QueryHash,
                query_plan_hash = hourly || Shared(r) ? null : r.QueryPlanHash,
                sql_handle = Shared(r) ? null : r.SqlHandle,
                plan_handle = hourly || Shared(r) ? null : r.PlanHandle,
                execution_count = r.TotalExecutions,
                total_cpu_ms = r.TotalCpuUs / 1000.0,
                total_elapsed_ms = r.TotalElapsedUs / 1000.0,
                avg_cpu_ms = AverageMs(r.TotalCpuUs, r.TotalExecutions, roundAverages),
                avg_elapsed_ms = AverageMs(r.TotalElapsedUs, r.TotalExecutions, roundAverages),
                min_cpu_ms = hourly ? (double?)null : r.MinCpuUs / 1000.0,
                max_cpu_ms = hourly ? (double?)null : r.MaxCpuUs / 1000.0,
                min_elapsed_ms = hourly ? (double?)null : r.MinElapsedUs / 1000.0,
                max_elapsed_ms = hourly ? (double?)null : r.MaxElapsedUs / 1000.0,
                /* #2235: min/max are lifetime extremes (see QueryStatExtremes) — flagged only on
                   the provable case, an extreme exceeding the whole window's total. */
                extremes_note = hourly ? null : QueryStatExtremes.LifetimeExtremeNote(
                    r.TotalCpuUs, r.MaxCpuUs, r.TotalElapsedUs, r.MaxElapsedUs),
                min_dop = hourly ? (int?)null : r.MinDop,
                max_dop = hourly ? (int?)null : r.MaxDop,
                is_parallel = hourly ? (bool?)null : r.MaxDop > 1,
                total_logical_reads = hourly && !routed.IoRoute ? (long?)null : r.TotalLogicalReads,
                total_logical_writes = hourly && !routed.IoRoute ? (long?)null : r.TotalLogicalWrites,
                total_physical_reads = hourly && !routed.IoRoute ? (long?)null : r.TotalPhysicalReads,
                total_rows = hourly ? (long?)null : r.TotalRows,
                total_spills = hourly ? (long?)null : r.TotalSpills,
                avg_reads = hourly && !routed.IoRoute ? (double?)null : r.TotalExecutions > 0 ? TrendPayloads.RoundRate((double)r.TotalLogicalReads / r.TotalExecutions, 2) : 0,
                // #2012 stage 2: the statement's host object joins the GROUPING key, so proc-hosted
                // INSERT...EXEC callers sharing a hash now land in separate, correctly-labeled rows;
                // null = ad-hoc/prepared text (literal-collapse behavior unchanged). History rows
                // predating the column read as null and age out with raw retention.
                host_object = r.HostObjectName,
                query_text = Shared(r) ? QueryHashIdentity.SharedText
                    : r.QueryText is null ? null : McpHelpers.TruncateStatement(r.QueryText, queryTextLength),
                /* #8568: the row's own cut flag, measured on the text as it is printed (a statement judged sensitive
                   prints as its placeholder, which is never cut). */
                query_text_truncated = !Shared(r) && (SensitiveStatements.Text(r.QueryText)?.Length ?? 0) > queryTextLength,
                // #2012 stage 1's disclosure, now the residual: with proc-hosted callers split by
                // host_object, distinct_texts > 1 marks ad-hoc literal blends (or pre-stage-2
                // history where the split can't apply yet).
                distinct_texts = hourly ? (long?)null : r.DistinctTexts,
                /* #13865: a hashless row's query_text already says what it is. */
                text_note = Shared(r) ? null
                    : hourly && r.QueryText is null
                    ? "no raw query_stats row still holds this query_hash's text (raw keeps about 4 days); query_text is null, not empty: try get_query_store_top or get_query_trend for this hash. On the hourly tier this row may be a WAITFOR shell, which raw query_stats filters out."
                    : r.DistinctTexts > 1
                    ? $"this group blends {r.DistinctTexts} distinct statement texts (ad-hoc literal variants; or history predating the host-object split for INSERT...EXEC callers); query_text is one representative"
                    : null,
                // #2235: under host_object rollup this is the finding, not a decoration — it is the number
                // that explains why a per-hash ranking could not surface this statement. query_hash is one
                // member of the group when it is > 1, exactly as query_text already is for distinct_texts.
                distinct_query_hashes = r.DistinctQueryHashes,
                rollup_note = r.DistinctQueryHashes > 1
                    ? $"rolled up {r.DistinctQueryHashes} query_hash values belonging to {r.HostObjectName}: dynamic SQL with per-value literals fragments one statement across hashes, so none of these would rank individually; query_hash and query_text are one representative fragment"
                    : null
            }, r.Detail, full));

            var queriesPayload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4231: what was served, beside what was asked for — the same disclosure get_query_store_top
                   makes (#2364), over query_stats instead of query_store_stats. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                /* #2235: echoed so a stored or pasted payload cannot be misread as the other grouping —
                   the two answer different questions and the rows look alike. */
                group_by = rollUp ? "host_object" : "query_hash",
                /* #3541 A13: the filter that shaped the population, stated on the payload; null when none. */
                filter_applied = filterApplied,
                /* #4231 stage 3: which tier answered — "raw" or "hourly" (never bare truncated/degraded
                   vocabulary; see McpHelpers.WindowTruncatedDescription's own rule). precision_note explains
                   what an hourly-routed row is missing versus what raw would have returned. */
                tier_used = tierUsed,
                precision_note = precisionNote,
                cpu_attribution = cpuAttribution,
                /* #4231: the WINDOW floor, spelled the way #3653 item 17 fixed the vocabulary — never bare
                   `truncated`, which on every paged tool in this file means a limit bit. Nothing the caller
                   sends changes it: the raw tier is where the rows were, and it stops where it stops. */
                window_truncated = windowTruncated,
                truncation_note = !windowTruncated ? null
                    : hourly
                        ? "The window reaches further back than this server's hourly rollup reaches (or this "
                          + "server has been monitored for less time than that), so the older part of it was not read."
                        : "The window reaches further back than this server's raw query_stats retains (or this "
                          + "server has been monitored for less time than that), so the older part of it was not read.",
                /* #5226: the raw route's retention notice (ComposeStoreAvailability.BuildRetentionNotice, the one the composed
                   panels carry), set only for a reads ranking, which can read raw alone, over a window past what raw keeps. Null
                   for every other ranking, so the MCP tools (CPU only) always send null. The web page draws it above the grid. */
                retention_notice = routed.RetentionNotice,
                /* #7725: disclosed, never silent (get_top_procedures_by_cpu's rule): the dropped databases this read left out and that have
                   no row in the reply, in the same words. Null when every one of them got rows, or the read left none out. */
                databases_left_out = DatabasesLeftOut.Named(droppedWithoutRows),
                databases_left_out_count = DatabasesLeftOut.Count(droppedWithoutRows),
                databases_left_out_note = DatabasesLeftOut.Note(droppedWithoutRows),
                queries = result
            }, McpHelpers.JsonOptions)!.AsObject();

            /* #5984: the row's query tag, by its query_hash; an unmapped hash carries no `tag` member. */
            if (queriesPayload["queries"] is JsonArray queryRows)
            {
                DroppedDatabaseMark.Mark(queryRows, rows.Select(r => (string?)r.DatabaseName).ToList(), droppedDatabases);
                await QueryTagReadJoin.AttachAsync(postgres, resolved.ServerId, QueryTagReadJoin.HashKind, queryRows.OfType<JsonObject>(),
                    row => row["query_hash"]?.GetValue<string>(), cancellationToken);
            }

            if (keys is not null)
            {
                queriesPayload.Remove("cpu_attribution");
            }

            if (withWindowEnd)
            {
                queriesPayload[WindowEndKey] = WindowEndText(now);
            }

            /* `truncated` is true when the window held more queries than top. #8568: under a response budget the page also ends at the last
               whole row that fits it, heaviest first, and says so (budget_truncated, budget_note), and `truncated` is then true for either cut.
               The web viewer's page passes none and keeps its rows exactly. */
            queriesPayload["truncated"] = moreThanTop;
            return responseByteBudget is int budget
                ? McpResponseBudget.CapArray(
                    queriesPayload, "queries", "heaviest first", "queries", kept => TopQueriesCutRemedy(queryTextLength > QueryTextPreviewLength, kept, rows.Select(r => (string?)r.DatabaseName).ToList()), budget,
                    "budget_truncated", "budget_note", (kept, count) =>
                    {
                        kept["truncated"] = moreThanTop || count < rows.Count;
                        /* #13490: the CPU share is that of the rows the cut leaves. */
                        if (attributionOf is not null)
                        {
                            kept["cpu_attribution"] = JsonSerializer.SerializeToNode(attributionOf(rows.Take(count).Sum(r => r.TotalCpuUs)), McpHelpers.JsonOptions);
                        }
                    })
                : queriesPayload.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_top_queries_by_cpu", ex);
        }
    }

    /// <summary>The row, plus (detail='full', raw tier) the desktop grid's remaining columns. A field the store
    /// has no value for is left out, not written as null, so a full row stays as small as its data. The two
    /// timestamps are naive UTC, converted from the monitored server's clock at the read.</summary>
    private static JsonObject WithDetail(object row, DarlingDataReader.TopQueryDetail? d, bool full)
    {
        var node = JsonSerializer.SerializeToNode(row, McpHelpers.JsonOptions)!.AsObject();
        if (!full || d is null)
        {
            return node;
        }

        void Put(string name, JsonNode? value)
        {
            if (value is not null)
            {
                node[name] = value;
            }
        }

        var times = new
        {
            last_execution_time = McpHelpers.FormatUtcInstant(d.LastExecutionTime),
            creation_time = McpHelpers.FormatUtcInstant(d.CreationTime),
        };
        Put("last_execution_time", times.last_execution_time);
        Put("creation_time", times.creation_time);
        Put("min_physical_reads", d.MinPhysicalReads);
        Put("max_physical_reads", d.MaxPhysicalReads);
        Put("min_rows", d.MinRows);
        Put("max_rows", d.MaxRows);
        Put("min_grant_kb", d.MinGrantKb);
        Put("max_grant_kb", d.MaxGrantKb);
        Put("min_used_grant_kb", d.MinUsedGrantKb);
        Put("max_used_grant_kb", d.MaxUsedGrantKb);
        Put("min_ideal_grant_kb", d.MinIdealGrantKb);
        Put("max_ideal_grant_kb", d.MaxIdealGrantKb);
        Put("min_spills", d.MinSpills);
        Put("max_spills", d.MaxSpills);
        Put("min_reserved_threads", d.MinReservedThreads);
        Put("max_reserved_threads", d.MaxReservedThreads);
        Put("min_used_threads", d.MinUsedThreads);
        Put("max_used_threads", d.MaxUsedThreads);
        Put("total_clr_ms", d.TotalClrTimeUs / 1000.0);
        Put("plan_generation_num", d.PlanGenerationNum);
        Put("worker_time_per_second", d.WorkerTimePerSecond);
        return node;
    }

    /// <summary>The row, plus (detail='full', raw tier) the desktop Top Procedures grid's remaining columns. A field the
    /// store has no value for is left out, not written as null. The two timestamps are UTC instants, converted from the
    /// monitored server's clock at the read.</summary>
    private static JsonObject WithProcedureDetail(object row, DarlingDataReader.TopProcedureDetail? d, long executions, long spills, bool full)
    {
        var node = JsonSerializer.SerializeToNode(row, McpHelpers.JsonOptions)!.AsObject();
        if (!full || d is null)
        {
            return node;
        }

        void Put(string name, JsonNode? value)
        {
            if (value is not null)
            {
                node[name] = value;
            }
        }

        var times = new
        {
            last_execution_time = McpHelpers.FormatUtcInstant(d.LastExecutionTime),
            cached_time = McpHelpers.FormatUtcInstant(d.CachedTime),
        };
        Put("last_execution_time", times.last_execution_time);
        Put("cached_time", times.cached_time);
        Put("avg_spills", executions > 0 ? (double)spills / executions : null);
        Put("min_logical_reads", d.MinLogicalReads);
        Put("max_logical_reads", d.MaxLogicalReads);
        Put("min_physical_reads", d.MinPhysicalReads);
        Put("max_physical_reads", d.MaxPhysicalReads);
        Put("min_logical_writes", d.MinLogicalWrites);
        Put("max_logical_writes", d.MaxLogicalWrites);
        Put("min_spills", d.MinSpills);
        Put("max_spills", d.MaxSpills);
        return node;
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_top_procedures_by_cpu"), Description("Gets the most expensive stored procedures ranked by total CPU time over a window ending at as_of. Delta-based: requires ~30 minutes after adding a new server before data appears. min/max_cpu_ms and min/max_elapsed_ms are LIFETIME extremes, not windowed (extremes_note flags a provably stale one); cpu_attribution's ratio is omitted, not invented, when its inputs are missing. window_truncated marks a window floor, not a page cut; effective_start / effective_hours_back give the reach actually served. <<GUIDE>> On tier_used=hourly, min/max_cpu_ms and min/max_elapsed_ms are null, as are the columns the rollup does not carry (see precision_note). Shows execution counts, CPU/elapsed times, and I/O metrics. Delta-based: requires ~30 minutes after adding a new server before data appears. With no database_name, rows from a database the server no longer lists rank after the listed ones and carry database_dropped: true. The page is held to the 32,768-byte response budget, heaviest first, whole rows only: budget_truncated and budget_note appear only on a cut page, and budget_note names the offset that reads on." + McpHelpers.WindowTruncatedDescription + " " + McpToolGuideTopics.CpuTimeExtremesAndAttribution)]
    public static Task<string> GetTopProceduresByCpu(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Number of top procedures. Default 20.")] int top = 20,
        [Description("Filter to a specific database.")] string? database_name = null,
        [Description(QueryTagReadJoin.TagParameterDescription)] string? tag = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("'summary' (default) or 'full': full adds the remaining desktop columns (times, read/write/spill extremes), omitting nulls.")] string detail = "summary",
        ILogger? logger = null,
        [Description("Procedures to skip before the page, heaviest first (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => GetTopProceduresRanked(postgres, server_name, hours_back, top, DatabaseFilter.One(database_name), as_of, detail, order_by: null,
            cancellationToken, logger, tag, offset, McpResponseBudget.DefaultBytes);

    /// <summary>
    /// #5226: the body of <see cref="GetTopProceduresByCpu"/> with the ranking choice the web page offers; the MCP
    /// tool stays CPU-only and calls this with no <paramref name="order_by"/>. See <see cref="GetTopQueriesRanked"/>.
    /// </summary>
    internal static Task<string> GetTopProceduresRanked(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, string? database_name, string? as_of, string detail,
        string? order_by, CancellationToken cancellationToken, ILogger? logger = null, string? tag = null) =>
        GetTopProceduresRanked(
            postgres, server_name, hours_back, top, DatabaseFilter.One(database_name), as_of, detail, order_by, cancellationToken, logger, tag);

    /// <summary>
    /// #5245: <see cref="GetTopProceduresRanked(NpgsqlDataSource,string,int,int,string,string,string,string,CancellationToken)"/>
    /// over a SET of databases, on the raw and the hourly tier alike. #13236: <paramref name="keys"/> and <paramref name="withWindowEnd"/> are
    /// those of <see cref="GetTopQueriesRanked(NpgsqlDataSource,string,int,int,DatabaseFilter,bool,int,string,string,string,string,CancellationToken,string,ILogger,int,int?,bool,TopKeyFilter,bool)"/>.
    /// </summary>
    internal static async Task<string> GetTopProceduresRanked(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int top, DatabaseFilter databases, string? as_of, string detail,
        string? order_by, CancellationToken cancellationToken, ILogger? logger = null, string? tag = null,
        int offset = 0, int? responseByteBudget = null, TopKeyFilter? keys = null, bool withWindowEnd = false, bool roundAverages = true)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var full = string.Equals(detail, "full", StringComparison.OrdinalIgnoreCase);
        if (!full && !string.Equals(detail, "summary", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("detail", $"detail must be 'summary' or 'full' (got '{detail}').");
        }

        /* #5226: see GetTopQueriesRanked — an unknown ranking is refused, never read as cpu. */
        if (!TopRankings.TryParse(order_by, out var ranking))
        {
            return McpHelpers.Refusal("order_by", $"order_by must be {TopRankings.Accepted} (got '{order_by}').");
        }

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(top, "top");
        if (validation != null) return validation;
        validation = McpHelpers.ValidateOffset(offset, top);
        if (validation != null) return validation;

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
            /* #5633 item 4: with no database chosen the ranking leaves out the databases the server DROPPED (named by an earlier
               database_states snapshot, absent from the newest), not a database dropped since: the rank's LIMIT would otherwise fill
               with its rows, and a window that reaches back past the drop returned nothing else. The exclusion travels in the filter
               ($6 of the statement). A database no snapshot ever listed (created after the newest one) is read. A database the
               caller names is read as asked. Unknown (no snapshot) leaves out nothing. */
            /* Review M2: an as_of read takes the newest snapshot at or before the anchor, so a database dropped since the window still ranks. */
            /* #13236: keys name their databases, dropped ones too, so one read answers them all. */
            databases = keys is not null ? databases : await CurrentDatabaseScope.NarrowAsync(postgres, resolved.ServerId, databases,
                asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : windowEnd, windowStartUtc: requestedStart, cancellationToken: cancellationToken, logger: logger);
            /* #5633 review (finding D): the narrowing is disclosed, never silent. The names it left out ride the envelope of an empty page
               and of a page with rows (databases_left_out + a note), and an empty page's sentence claims only the databases the server
               still has, so "the collector recorded nothing" is never said over a window where it recorded rows in a dropped database. */
            var leftOut = DatabasesLeftOut.Distinct(databases.ExcludedNames);
            /* Read for offset + top + 1 rows: the extra row is the observed signal that the window held more procedures than the page reaches,
               and the leading rows are the same rows in the same order. */
            var fetch = offset + top + 1;
            var routed = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(postgres, resolved.ServerId, requestedStart, now, fetch, databases, ranking, cancellationToken, tagFilter, keys);
            /* #7725: the databases the server still lists rank first; what the limit leaves is filled from the left-out databases, ranked the same
               way and marked database_dropped, so a dropped database's rows never push out a listed row and the grid is not empty while the work is
               on record. databases_left_out below then names only the databases with no row up to the page's end. */
            var fetched = await DroppedDatabaseRows.FillAsync(routed.Rows, fetch, leftOut,
                async (leftOutFilter, fillTop) => (await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(
                    postgres, resolved.ServerId, requestedStart, now, fillTop, leftOutFilter, ranking, cancellationToken, tagFilter, keys)).Rows);
            var moreThanTop = fetched.Count > offset + top;
            var rows = fetched.Skip(offset).Take(top).ToList();
            if (rows.Count == 0 && offset > 0 && fetched.Count > 0)
                return McpHelpers.Status("empty", $"No procedures past offset {offset}: the window holds {fetched.Count}.");
            /* The rows up to the page's end, so a later page does not name a database an earlier page showed (#12909). */
            var leftOutWithoutRows = DroppedDatabaseMark.WithoutRows(leftOut, fetched.Take(offset + top).Select(r => (string?)r.DatabaseName));
            var tierUsed = routed.Tier == RetentionTier.Hourly ? "hourly" : "raw";

            /* #4231 stage 3b: hourly-routed rows have no object_type, sql_handle or plan_handle — stated once
               here rather than per row, since it is a property of the tier, not the row. */
            string? precisionNote = null;

            CollectorRunFacts? ranFacts = null;
            if (rows.Count == 0 && keys is null && routed.Tier != RetentionTier.Hourly && !routed.RawForced)
            {
                ranFacts = await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "procedure_stats", requestedStart, now, cancellationToken);
                if (await PurgedRawAnswerAsync(
                    postgres, resolved, "procedure_stats", "procedure_stats", requestedStart, now, ranFacts, "procedure stats", "no procedure can be ranked",
                    async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", (requestedStart, windowEnd), cancellationToken),
                    cancellationToken) is { } purged)
                {
                    return purged;
                }
            }

            /* #5984: a tag that matched nothing is an answer, not a collection miss. */
            if (rows.Count == 0 && keys is null)
            {
                /* #7010: an empty page carries the window floor under hints. The data answer's floor is computed below; this is the same one. */
                var emptyFloor = routed.Tier == RetentionTier.Hourly
                    ? routed.HourlyFirstBucket
                    : await DarlingDataReader.GetProcedureStatsWindowFloorAsync(postgres, resolved.ServerId, requestedStart, now, cancellationToken);

                async Task<CollectorRunFacts> RanAsync() =>
                    ranFacts ??= await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "procedure_stats", requestedStart, now, cancellationToken);

                /* Before the second run the collector has only a baseline, and the sentence about that is the exact one. */
                async Task<string?> RollupHoldsNoneAsync() =>
                    routed.Tier == RetentionTier.Hourly && emptyFloor is null && (await RanAsync()).HasDeltaBaseline
                        ? RollupHoldsNoneAnswer(await RanAsync(), routed.HourlyCeiling, requestedStart, now, "procedure_stats", "procedure")
                        : null;

                /* #5984: a tag that matched nothing is an answer, not a collection miss. */
                if (tagFilter.Active)
                {
                    var miss = await RollupHoldsNoneAsync()
                    ?? await UnwatchedMissAsync(
                        postgres, resolved.ServerId, resolved.ServerName, "procedure_stats", requestedStart, now,
                        async () => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken)
                            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", (requestedStart, windowEnd), cancellationToken),
                        rolledUp: routed.Tier == RetentionTier.Hourly,
                        $"No procedure on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'",
                        $"The tag filter was applied in SQL before the top-{top} ranking.", cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No procedure on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} carries query tag '{tagFilter.Requested}'. The tag filter was applied in SQL before the top-{top} ranking.");
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.WithDatabasesLeftOut(
                        WithWindowHints(miss, DarlingMcpWindowNotice.Build(emptyFloor, requestedStart, "procedure_stats", emptyAnswer: true)), leftOut)!, cancellationToken, requestedStart);
                }

                WatchVerdict? watched = null;
                async Task<WatchVerdict> JudgeServedAsync() => watched ??= await DarlingMcpWindowNotice.JudgeHeldAsync(
                    postgres, resolved.ServerId, "procedure_stats", requestedStart, now, heldElsewhere: routed.Tier == RetentionTier.Hourly, cancellationToken);
                /* #12948: raw rows that are held but do not match the request are not a purged range. */
                var emptyPage = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", (requestedStart, windowEnd), cancellationToken)
                    ?? (routed.RawForced && (await JudgeServedAsync()).State is not ("all_clear" or "partly_watched")
                        /* #5226: a reads ranking that read raw (the io rollup, procedure_stats_io_hourly, did not reach back further
                           than raw), so an empty page here means raw holds nothing in the window while the stitched hourly rollups
                           (which cannot rank by reads) may — not that nothing was collected. */
                        ? McpHelpers.Status(
                            "unavailable",
                            "raw procedure_stats holds nothing in this window; the hourly rollup, which covers this window, cannot rank by reads (the stitched rollups carry no per-procedure logical reads, and the io hourly rollup, procedure_stats_io_hourly, does not reach this window's start on this store). Rank by cpu, duration or executions to read the rollup.",
                            new { effective_start = (string?)null, window_truncated = true, window_state = "not_held" })
                        /* #5633 item 3: the two-cycles reason is true only while the collector is new. Past two successful runs an
                           empty page means the collector looked and no procedure ran, so say that (shared words, Lite says the same). */
                        : await RollupHoldsNoneAsync()
                            ?? EmptyProcedureStatsStatus(await RanAsync(), hours_back, leftOut?.Count ?? 0, await JudgeServedAsync()));
                /* #7724: the collector's no-run answers (no baseline yet, or no successful run inside the window) are unavailable, which EmptyAsync
                   below leaves alone. For a server that is offline by the SUCCESS-run rule the lead goes in front of them, so "check collection health"
                   is not the first thing an 8-day-offline server's caller reads. An empty or not_collected page is not touched here. */
                emptyPage = await DarlingServerOfflineNote.WithLeadAsync(emptyPage!, postgres, resolved.ServerId, resolved.DisplayName, cancellationToken, now);
                /* #12948: runs that stored nothing leave the rollup no bucket, and the range is still covered. */
                if (emptyFloor is null && routed.Tier == RetentionTier.Hourly && ranFacts is { RowsCollectedInWindow: 0 } && watched is { IsAllClear: true })
                {
                    emptyFloor = requestedStart;
                }

                var emptyNotice = DarlingMcpWindowNotice.Build(emptyFloor, requestedStart, "procedure_stats", emptyAnswer: true);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.WithDatabasesLeftOut(
                    WithWindowHints(emptyPage!, watched is null ? emptyNotice : emptyNotice.Judged(watched, now)), leftOut)!, cancellationToken, requestedStart);
            }

            /* #4231: what the raw tier actually held, beside what was asked for — same probe and disclosure as
               get_top_queries_by_cpu and get_query_store_top (#2364), over procedure_stats.
               #4231 stage 3b: only meaningful for the RAW tier — an hourly-routed read did not touch
               procedure_stats at all, so the raw floor probe would answer a fact about a table this read
               never consulted; skip it and report window_truncated = false there. */
            var hourly = tierUsed == "hourly";
            DateTime? floor = hourly
                ? routed.HourlyFirstBucket
                : await DarlingDataReader.GetProcedureStatsWindowFloorAsync(postgres, resolved.ServerId, requestedStart, now, cancellationToken);
            var effectiveStart = RawWindowFloor.EffectiveStart(floor, requestedStart);
            /* #13236: an answer to keys from a tier that holds nothing of the window measured none of it. */
            var windowTruncated = RawWindowFloor.IsTruncated(floor, requestedStart) || (keys is not null && floor is null);
            if (routed.RawForced)
            {
                /* #5329: reads is answered from collect.procedure_stats_io_hourly when it reaches the window's start (or reaches further back than raw), and
                   from raw otherwise: this read is the raw one, so the io rollup was absent, empty or reached no further
                   back than raw does. The stitched rollups keep no logical reads. */
                precisionNote = "order_by=reads needs per-procedure logical reads. Only raw procedure_stats and the io hourly rollup (procedure_stats_io_hourly) carry them, and that rollup was absent, empty or did not reach back further than raw on this store, so this read came from raw procedure_stats, which reaches back to effective_start (window_truncated says whether that cut the window). Rank by cpu, duration or executions to read the other hourly rollups.";
            }

            if (hourly)
            {
                /* #5329: on the io route (procedure_stats_io_hourly) the rows carry logical reads, physical reads and logical
                   writes, so they are not in the null list; every other hourly read still has none of them. */
                precisionNote = (routed.IoRoute
                    ? "hourly-rollup rows from procedure_stats_io_hourly, the rollup that keeps logical reads: total_logical_reads, total_physical_reads and total_logical_writes are the rollup's sums. object_type, sql_handle, plan_handle, spills and min/max cpu/elapsed are null: "
                    : "hourly-rollup rows: object_type, sql_handle, plan_handle, reads/writes/physical reads/spills and min/max cpu/elapsed are null, ")
                    + "the rollup does not carry them, and its min/max are per-collection sums, not per-execution extremes."
                    + " " + HourlyWindowEdges.Note(requestedStart, floor, now, routed.HourlyCeiling);
                if (full)
                {
                    precisionNote += " detail=full was asked, but the hourly rollup does not carry the detail fields (last_execution_time, cached_time, "
                        + "min and max logical reads, physical reads, writes and spills, avg_spills); they are not in these rows. "
                        + "A window the raw tier still holds returns them.";
                }
            }

            /* #2320: same attributed-CPU disclosure as the queries tool — one shared computation,
               same concurrent independent reads. */
            var attributionOf = keys is null
                ? await CpuAttributionAsync(postgres, resolved.ServerId, hourly, requestedStart, now, floor, routed.HourlyCeiling, logger, "get_top_procedures_by_cpu", cancellationToken)
                : null;
            var cpuAttribution = attributionOf?.Invoke(rows.Sum(r => r.TotalCpuUs));

            var result = keys is not null ? rows.Select(r => KeyedProcedure(r, roundAverages)) : rows.Select(r => (object)WithProcedureDetail(new
            {
                database_name = r.DatabaseName,
                full_name = FullName(r),
                /* #4231 stage 3b: procedure_stats_hourly carries no object_type column, so an hourly-routed
                   row reports null here rather than the empty string the reader's default carries —
                   precision_note says so. */
                object_type = hourly ? null : r.ObjectType,
                sql_handle = hourly ? null : r.SqlHandle,
                plan_handle = hourly ? null : r.PlanHandle,
                execution_count = r.TotalExecutions,
                total_cpu_ms = r.TotalCpuUs / 1000.0,
                total_elapsed_ms = r.TotalElapsedUs / 1000.0,
                avg_cpu_ms = AverageMs(r.TotalCpuUs, r.TotalExecutions, roundAverages),
                avg_elapsed_ms = AverageMs(r.TotalElapsedUs, r.TotalExecutions, roundAverages),
                min_cpu_ms = hourly ? (double?)null : r.MinCpuUs / 1000.0,
                max_cpu_ms = hourly ? (double?)null : r.MaxCpuUs / 1000.0,
                min_elapsed_ms = hourly ? (double?)null : r.MinElapsedUs / 1000.0,
                max_elapsed_ms = hourly ? (double?)null : r.MaxElapsedUs / 1000.0,
                /* #2235: same lifetime-extremes flag as the queries tool. */
                extremes_note = hourly ? null : QueryStatExtremes.LifetimeExtremeNote(
                    r.TotalCpuUs, r.MaxCpuUs, r.TotalElapsedUs, r.MaxElapsedUs),
                avg_reads = hourly && !routed.IoRoute ? (double?)null : r.TotalExecutions > 0 ? TrendPayloads.RoundRate((double)r.TotalLogicalReads / r.TotalExecutions, 2) : 0,
                total_logical_reads = hourly && !routed.IoRoute ? (long?)null : r.TotalLogicalReads,
                total_logical_writes = hourly && !routed.IoRoute ? (long?)null : r.TotalLogicalWrites,
                total_physical_reads = hourly && !routed.IoRoute ? (long?)null : r.TotalPhysicalReads,
                total_spills = hourly ? (long?)null : r.TotalSpills
            }, r.Detail, r.TotalExecutions, r.TotalSpills, full));

            var proceduresPayload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4231: what was served, beside what was asked for. */
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                effective_hours_back = Math.Round((now - effectiveStart).TotalHours, 1),
                /* #4231 stage 3b: which tier answered — "raw" or "hourly" (never bare truncated/degraded
                   vocabulary; see McpHelpers.WindowTruncatedDescription's own rule). precision_note explains
                   what an hourly-routed row is missing versus what raw would have returned. */
                tier_used = tierUsed,
                precision_note = precisionNote,
                cpu_attribution = cpuAttribution,
                /* #4231: the WINDOW floor (#3653 item 17 vocabulary) — never bare `truncated`. */
                window_truncated = windowTruncated,
                truncation_note = !windowTruncated ? null
                    : hourly
                        ? "The window reaches further back than this server's hourly rollup reaches (or this "
                          + "server has been monitored for less time than that), so the older part of it was not read."
                        : "The window reaches further back than this server's raw procedure_stats retains (or this "
                          + "server has been monitored for less time than that), so the older part of it was not read.",
                /* #5226: as on get_top_queries_by_cpu: the raw route's retention notice for a reads ranking past raw's reach. */
                retention_notice = routed.RetentionNotice,
                /* #5633 review (finding D): null when the read left no database out. */
                databases_left_out = DatabasesLeftOut.Named(leftOutWithoutRows),
                databases_left_out_count = DatabasesLeftOut.Count(leftOutWithoutRows),
                databases_left_out_note = DatabasesLeftOut.Note(leftOutWithoutRows),
                procedures = result
            }, McpHelpers.JsonOptions)!.AsObject();

            /* #5984: the row's query tag, by its (database, schema, object) key; an unmapped procedure carries no `tag` member. */
            if (proceduresPayload["procedures"] is JsonArray procedureRows)
            {
                DroppedDatabaseMark.Mark(procedureRows, rows.Select(r => (string?)r.DatabaseName).ToList(), leftOut);
                await QueryTagReadJoin.AttachByKeysAsync(postgres, resolved.ServerId, QueryTagReadJoin.ObjectKind, procedureRows.OfType<JsonObject>().ToList(),
                    rows.Select(r => (string?)QueryTagReadJoin.ObjectKey(r.DatabaseName, r.SchemaName, r.ObjectName)).ToList(), cancellationToken);
            }

            /* #5984 round 1: the answer names the tag that cut its population (present only when a tag was sent). */
            if (tagFilter.Named is { } procedureTagName)
            {
                proceduresPayload["tag_filter"] = procedureTagName;
            }

            if (keys is not null)
            {
                proceduresPayload["precision_note"] = "An answer to keys holds executions, CPU and elapsed time only.";
                proceduresPayload.Remove("cpu_attribution");
            }

            if (withWindowEnd)
            {
                proceduresPayload[WindowEndKey] = WindowEndText(now);
            }

            /* True when the window held more procedures than the page reaches. */
            proceduresPayload["truncated"] = moreThanTop;
            var reply = proceduresPayload.ToJsonString(McpHelpers.JsonOptions);
            /* #12909: the MCP page is held to the response budget. The web page passes none and keeps every row. */
            return responseByteBudget is int budget
                /* #13490: the CPU share is that of the rows the cut leaves. */
                ? McpResponseBudget.CapProceduresReply(reply, offset, now, moreThanTop, budget, (kept, count) =>
                {
                    if (attributionOf is not null)
                    {
                        kept["cpu_attribution"] = JsonSerializer.SerializeToNode(attributionOf(rows.Take(count).Sum(r => r.TotalCpuUs)), McpHelpers.JsonOptions);
                    }
                })
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_top_procedures_by_cpu", ex);
        }
    }

    /// <summary>#8572: an average in milliseconds, at two places for MCP (more below 0.1 ms, so it keeps two digits). The web page takes the full value, so it can work out a change (#13457).</summary>
    private static double AverageMs(long totalUs, long executions, bool round) =>
        executions <= 0 ? 0 : round ? TrendPayloads.RoundRate(totalUs / 1000.0 / executions, 2) : totalUs / 1000.0 / executions;

    private static string FullName(DarlingDataReader.TopProcedureRow r) => string.IsNullOrEmpty(r.SchemaName) ? r.ObjectName : $"{r.SchemaName}.{r.ObjectName}";

    /// <summary>#13236: a row of an answer to keys: only the figures that read takes, so nothing it did not read shows as 0.</summary>
    private static object KeyedProcedure(DarlingDataReader.TopProcedureRow r, bool roundAverages) => new
    {
        database_name = r.DatabaseName,
        full_name = FullName(r),
        execution_count = r.TotalExecutions,
        total_cpu_ms = r.TotalCpuUs / 1000.0,
        total_elapsed_ms = r.TotalElapsedUs / 1000.0,
        avg_cpu_ms = AverageMs(r.TotalCpuUs, r.TotalExecutions, roundAverages),
        avg_elapsed_ms = AverageMs(r.TotalElapsedUs, r.TotalExecutions, roundAverages)
    };

    /// <summary>The <c>cpu_attribution</c> of a reply, for the ranked CPU of the rows it holds. A reply to keys has none: it is no
    /// ranking of the window (#13236).</summary>
    private static async Task<Func<long, object>> CpuAttributionAsync(
        NpgsqlDataSource postgres, int serverId, bool hourly, DateTime requestedStart, DateTime now, DateTime? floor, DateTime? ceiling,
        ILogger? logger, string tool, CancellationToken cancellationToken)
    {
        var (attrStart, attrEnd, spanNote) = HourlyAttributionSpan(hourly, requestedStart, now, floor, ceiling);
        /* A failed read of the server's CPU or cores leaves the ratio not known and never costs the rows (#13660). */
        var attributionOf = await ExplainingRead.OrElseAsync<Func<double, CpuAttribution.Result>>(async ct =>
        {
            var cpuAggregateTask = DarlingDataReader.GetCpuWindowAggregateAsync(postgres, serverId, attrStart, attrEnd, ct);
            var propertiesTask = DarlingDataReader.GetLatestServerPropertiesAsync(postgres, serverId, ct);
            await Task.WhenAll(cpuAggregateTask, propertiesTask);
            var cpuAggregate = await cpuAggregateTask;
            var properties = await propertiesTask;
            /* The core count is what the server is given: on an Azure SQL Database the stored cpu_count is the schedulers it can see,
               which can be more than its vCores, so this divides by its vcore_count, or omits the ratio for a DTU-model objective or
               an elastic pool (see CpuAttribution). */
            return rankedCpuSeconds => CpuAttribution.Compute(
                rankedCpuSeconds,
                attrStart, attrEnd,
                cpuAggregate.SampleCount, cpuAggregate.FirstSample, cpuAggregate.LastSample, cpuAggregate.AvgSqlCpuPercent,
                properties?.EngineEdition, properties?.CpuCount ?? 0, properties?.VcoreCount);
        },
        CpuAttribution.NotRead,
        ex => logger?.LogWarning(ex, "The server's CPU could not be read, so {Tool} answers without cpu_attribution's ratio.", tool),
        cancellationToken);
        return rankedCpuUs =>
        {
            var attribution = attributionOf(rankedCpuUs / 1_000_000.0);
            return new
            {
                ranked_cpu_seconds = attribution.RankedCpuSeconds,
                sql_cpu_seconds_in_window = attribution.SqlCpuSecondsInWindow,
                attributed_cpu_ratio = attribution.AttributedCpuRatio,
                note = spanNote is null ? attribution.Note : (attribution.Note is null ? spanNote : attribution.Note + " " + spanNote)
            };
        };
    }

    /// <summary>#13236: the reply field with the window's end, for a caller that asked for it.</summary>
    private const string WindowEndKey = "window_end";

    /// <summary>The window's end to the last digit, in a form <c>as_of</c> takes back unchanged.</summary>
    private static string WindowEndText(DateTime endUtc) => endUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);

    /// <summary>The span the cpu_attribution ratio divides by. A raw read starts where its data does (#13457); an hourly read
    /// divides by the span it served (first bucket to the materialization ceiling, on hour edges), and says so.</summary>
    internal static (DateTime Start, DateTime End, string? Note) HourlyAttributionSpan(
        bool hourly, DateTime requestedStart, DateTime requestedEnd, DateTime? firstBucket, DateTime? ceiling)
    {
        if (!hourly)
        {
            /* The list's own start, also inside the slack that calls the window truncated; the note is for a truncated window. */
            var held = RawWindowFloor.EffectiveStart(firstBucket, requestedStart);
            return (held, requestedEnd, !RawWindowFloor.IsTruncated(firstBucket, requestedStart) ? null : string.Create(System.Globalization.CultureInfo.InvariantCulture,
                $"The raw data starts at {McpHelpers.FormatEffectiveStart(held)}: cpu_attribution covers the time from there."));
        }

        var (start, end) = HourlyWindowEdges.ServedSpan(requestedStart, firstBucket, requestedEnd, ceiling);
        if (end is null || end.Value <= start)
        {
            return (requestedStart, requestedEnd, end is null
                ? "hourly materialization ceiling unknown; the end edge is not verified, and the ratio uses the requested window."
                : "hourly read served no bucket span; the ratio uses the requested window.");
        }

        return (start, end.Value, string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Hourly tier: cpu_attribution covers the served span {McpHelpers.FormatEffectiveStart(start)} to {McpHelpers.FormatEffectiveStart(end.Value)}."));
    }

    /// <summary>
    /// #4198: the default page's <c>query_text</c> preview length. Twenty rows at 2,000 characters overran the shared budget
    /// (<see cref="McpResponseBudget.DefaultBytes"/>). The web <c>/api/read</c> mirror keeps 2,000 through <paramref name="previewLength"/>.
    /// </summary>
    private const int QueryTextPreviewLength = 400;
}
