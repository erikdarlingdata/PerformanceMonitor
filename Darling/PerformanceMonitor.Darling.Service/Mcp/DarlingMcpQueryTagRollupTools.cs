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
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_resource_use_by_tag</c> (#5983): who is using what, rolled up by query tag, as a stored read over <c>config.query_tag_map</c>. No SQL Server
/// section evaluates a rule at read time. The PostgreSQL section does, over stored session samples (#12363). One section per source (plan cache,
/// Query Store, procedures, blocked-process reports, DMV blocking snapshots, deadlocks), never added together because the plan cache and Query Store
/// count the same executions. Untagged work is its own row, and the tag rows plus <c>untagged</c> add up to <c>total</c>. The SQL is
/// <see cref="QueryTagRollupSql"/>, shared with the viewer (#5988).
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryTagRollupTools
{
    internal const int DefaultLimit = 25;
    private const int MaxLimit = 200;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_resource_use_by_tag"), Description("Rolls resource use up by query tag, one section per source: plan_cache, query_store, procedures, blocking_reports, blocking_snapshots, deadlocks. SECTIONS ARE NEVER SUMMED: the plan cache and Query Store count the same executions. Each section has tag rows (own figure and subtree figure), an untagged row and a total. Omit server_name for the fleet. tag limits the answer to that tag's subtree. <<GUIDE>> Rolls resource use up by query tag from the tag map (config.query_tag_map); nothing is evaluated at read time, so a rule change shows after the map's next pass. The PostgreSQL section is the exception: it evaluates the rules at read time over the stored session samples, so a rule change re-tags its whole window at once. Sections: plan_cache (cpu_ms, duration_ms, logical_reads, logical_writes, executions), query_store (the same plus peak_memory_pages, a maximum not a sum; read only when hours_back is 24 or more, or when the window starts more than 4 days ago), procedures (as plan_cache), blocking_reports and blocking_snapshots (blocked_ms is wait time on the blocked side's tag, caused_ms the same wait on the blocking side's tag; in blocking_reports each wait counts once at its longest report, on the blocking side once per blocker, and the blocked_reports and caused_reports counts are waits, while the snapshot figures repeat a still-open wait once per sample), deadlocks (deadlocks and processes: a deadlock counts once for each tag among its processes, so the rows do not add up to the total). Within a section the tag rows' own figures plus untagged add up to total; a subtree figure is a tag plus its children, a parent's own figure leaves its children out. A key tagged on one server is untagged on another. Fleet answers list each server and give fleet_total per section. With tag set there is no untagged row and total is that tag's subtree. truncated says a section held more tag rows than limit; scan_truncated says the deadlock graphs read hit their ceiling. In the query_store section, effective_start is where its figures start, and window_truncated true means they start later than the window asked for: either the interval table's retention floor cut the start, or hours at the start are still being built into the hourly Query Store table. In the second case backlog_hours_waiting counts the hours still being built (an hour the builder cannot build soon is not one of them: an hour in back-off after a failed build, or one an open writer of the interval table holds back, is read from the interval table as before), hours_left_out counts the whole hours the read leaves out from the window's start (it can be larger, because it also counts every other hour before the start, among them the hours the interval table's floor cut), and backlog_note says the same in one sentence. A section status of empty means no rows in the window (window_state partly_watched: only the part its message names was watched); unavailable means the collector of a blocking or deadlock section did not watch the window (the message says why), the source does not exist in this store yet or, for query_store, one of three things: its table is missing, the window is under the 24-hour minimum its interval table is read for (ask for hours_back 24 or more), or the interval table's gate refused a server (no coverage row, a pending batch, history that starts after the window, or a failed decision; the section names that server). PostgreSQL targets are read in a section of their own, pg_active_sessions: stored active-session samples counted per tag (active_session_samples, and waiting_session_samples of those with a wait event) over the window (window_start, window_end], in sampled sessions, never CPU time and never summed with another section. Tags come from the rules whose field has a PostgreSQL meaning: application (application_name), login (user), host (client address) and database; object, text and text_tag rules do not apply to PostgreSQL. Sessions no rule tags are the untagged row. The session table stores a session only past the collector's floors, so the figures are a lower bound. pg_stat_statements strips comments, so statement-level totals from it are not tagged. A mixed fleet answers both arms, each in its own unit; in the six SQL Server sections a PostgreSQL server that returned no rows reads not_collected with the engine reason, and a scope of PostgreSQL targets that returned no SQL Server rows answers pg_active_sessions alone. A server that is a readable secondary Darling does not collect Query Store from (the same gate get_query_store_top answers through) reads not_collected in its query_store section only, with that reason: its other sections keep their rows, and it is never named as a section not served or refused by the interval table, because the exclusion is by design and no coverage row will ever appear for it; a readable secondary that does hold Query Store rows in the window keeps them. The sections answer independently: the top-level status is unavailable only when every section is, empty when every served section is empty, and a top-level message names any section not served. A store that defines no query tag answers empty with that reason and no sections: nothing is read, because every row would be untagged.")]
    public static Task<string> GetResourceUseByTag(
        NpgsqlDataSource postgres,
        [Description("Server name or display name. Omit for the whole fleet.")] string? server_name = null,
        [Description("Hours of history. Default 24. The query_store section is read only for 24 or more, or for a window that starts more than 4 days ago.")] int hours_back = 24,
        [Description("A tag name or id: shows only that tag's subtree (the tag and its children), with no untagged row.")] string? tag = null,
        [Description("Maximum tag rows per section (per server in the fleet view). Default 25. Read truncated to know whether a section held more.")] int limit = DefaultLimit,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetResourceUseByTagCore(postgres, server_name, hours_back, tag, limit, as_of, logger, cancellationToken);

    internal static async Task<string> GetResourceUseByTagCore(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? tag, int limit, string? as_of, ILogger? logger,
        CancellationToken cancellationToken)
    {
        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;
        if (limit > MaxLimit)
        {
            return McpHelpers.Refusal("limit", $"limit must be at most {MaxLimit}.");
        }

        try
        {
            var (servers, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres, cancellationToken);
            if (fault != null) return fault;

            var fleet = string.IsNullOrWhiteSpace(server_name);
            List<RegisteredServer> scope;
            if (fleet)
            {
                scope = servers.ToList();
                if (scope.Count == 0)
                {
                    return McpHelpers.Status("empty", "No servers are registered, so there is no resource use to roll up.");
                }
            }
            else
            {
                var (resolved, error) = DarlingServerResolver.ResolveOrError(servers, server_name);
                if (error != null) return error;
                scope = servers.Where(s => s.ServerId == resolved.ServerId).ToList();
            }

            var tags = await DarlingQueryTagRollupReader.ReadTagsAsync(postgres, cancellationToken, McpCommandDeadlines.ReadSeconds);
            int? tagFilter = null;
            if (!string.IsNullOrWhiteSpace(tag))
            {
                var (found, problem) = ResolveTag(tags, tag.Trim());
                if (problem != null) return McpHelpers.Refusal("tag", problem);
                tagFilter = found;
            }

            var windowStart = windowEnd.AddHours(-hours_back);
            /* #6860: answers name a server by its display name (#6179), not the connection key. */
            var names = scope.ToDictionary(s => s.ServerId, s => DarlingServerResolver.AnswerNameOf(servers, s));

            /* #8083: with no tag defined, every row of every section would be untagged and every untagged figure would equal its total, so the
               per-server gates, the routing and the six aggregations are not run: the answer is one empty status over the resolved window, with
               the window notice every empty answer of this tool carries (#6984). A named tag is refused above first, as on a store with tags, and
               the engine question is not asked, so a fleet of PostgreSQL targets answers this same empty status too, and its PostgreSQL section reads once a tag exists). */
            if (tags.Count == 0)
            {
                return await NoTagsAnswerAsync(postgres, fleet, scope, names, hours_back, windowStart, windowEnd, logger, cancellationToken);
            }

            var serverIds = scope.Select(s => s.ServerId).ToArray();

            /* #12363: the PostgreSQL targets in scope get a section of their own, read from the stored session samples. */
            var pgIds = await PostgresServerIdsAsync(postgres, serverIds, cancellationToken);
            var pgScope = scope.Where(x => pgIds.Contains(x.ServerId)).ToList();

            /* Each stats section routes on its own (their rollups and floors are independent) and says how far back it reached: the raw branch
               carries effective_start / window_truncated, the hourly branch the served window_end. The routing lives in the reader, which judges
               the retention tier against the wall clock; this tool's only "now" is the as_of anchor (windowEnd). A read for more than one server
               takes the hourly rollup also inside raw retention when it serves most of the window (#6794, QueryTagFleetRoute). */
            var (planRoute, procRoute) = await DarlingQueryTagRollupRouting.ChooseStatsRoutesAsync(postgres, serverIds, windowStart, windowEnd, TimescaleSupport.QueryTagFloorViews, cancellationToken);

            /* #7374: every server is READ first, whatever its registry row says (a server_id re-pointed from SQL Server to PostgreSQL, or a
               restored database, still gets its data: the contract in DarlingEngineCapability). The sections are therefore built after the reads,
               when it is known which servers came back with no rows in any section (withRows) and so are asked the engine question. */
            var builds = new List<Func<IReadOnlyDictionary<int, string>, Dictionary<string, object?>>>();
            var withRows = new HashSet<int>();
            /* #12948: the servers with rows in each section that was read. */
            var rowsBySection = new Dictionary<string, HashSet<int>>();
            /* #7376: the Query Store section's own not_collected map, apart from the all-sections engine map (a readable secondary still has plan
               cache, blocking and deadlock data, so only this one section changes). qsRefusedNoRows are the servers the interval-table gate refused
               that came back with no Query Store rows: only those are asked the readable-secondary question, after the read (the contract in
               DarlingEngineCapability), so a server that holds Query Store rows keeps them. */
            var qsRefusedNoRows = new List<int>();
            var qsNotCollected = new Dictionary<int, string>();
            /* anyWork: any collected work in the window at all. anyData: the answer holds figures, so with a tag filter it is decided from the
               TAG-FILTERED facts (a known tag that matches nothing in a window that holds work answers empty, with its own message, not as
               zero-figure data; matches the Lite twin, #5992). */
            var anyWork = false;
            var anyData = false;
            /* Sections this call could not serve, with why. The top-level status is "unavailable" only when every section is in here (#5983). */
            var notServed = new List<(string Section, string Reason)>();

            /* Names a section as not served, in the order the sections are built, and hands its block back. */
            Dictionary<string, object?> NotServedSection(string name, string reason, Dictionary<string, object?> block)
            {
                notServed.Add((name, reason));
                return block;
            }

            /* #11774: the six sections' reads are independent (each is its own statement over its own relation), so they are all started
               first, each on its own pooled connection, and the call waits on the slowest rather than their sum. The sections are then
               built below in the same order as before, from the finished reads, so the answer's rows and figures do not change. A read
               that finds its relation missing answers null here and is built as "unavailable" in AddAdditive. */
            async Task<List<QueryTagRollupFact>?> ReadAdditive(QueryTagRollupSection section, string sql, DateTime? ceiling, string? ioView = null, string? midSql = null)
            {
                List<QueryTagRollupFact>? rows = null;
                try
                {
                    /* #11982: a stats section the route left on raw reads the whole hours of the window from the io rollup where the store holds them
                       for the server, and the two edges from raw. The totals are the raw statement's; the section's raw disclosure stays true. */
                    rows = ioView is not null && midSql is not null
                        ? await DarlingQueryTagRollupReader.ReadRawOrMidFactsAsync(
                            postgres, (await ComposeStoreAvailability.GetRollupsAsync(postgres, TimescaleSupport.QueryTagFloorViews, cancellationToken)).Coverage,
                            ioView, sql, midSql, section, serverIds, windowStart, windowEnd, cancellationToken, McpCommandDeadlines.ReadSeconds)
                        : await DarlingQueryTagRollupReader.ReadFactsAsync(
                            postgres, sql, section, serverIds, windowStart, windowEnd, ceiling, cancellationToken, McpCommandDeadlines.ReadSeconds);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
                {
                    /* The relation is not in this store yet: rows stays null and AddAdditive builds the section unavailable. */
                }

                return rows;
            }

            void AddAdditive(QueryTagRollupSection section, string source, Dictionary<string, object?>? disclosure, List<QueryTagRollupFact>? facts)
            {
                if (facts is null)
                {
                    var reason = QueryTagSourceWords.Missing(section.Name);
                    builds.Add(nc => NotServedSection(section.Name, reason, Merge(Wrap(section, source, fleet, scope, names, tags, tagFilter, limit, [], "unavailable", reason, null, nc), disclosure)));
                    return;
                }

                anyWork |= facts.Count > 0;
                anyData |= HasMatch(facts, tags, tagFilter);
                rowsBySection[section.Name] = facts.Select(f => f.ServerId).ToHashSet();
                withRows.UnionWith(rowsBySection[section.Name]);
                builds.Add(nc => Merge(Wrap(section, source, fleet, scope, names, tags, tagFilter, limit, facts, facts.Count == 0 ? "empty" : "ok",
                    facts.Count == 0 ? "No rows in the window." : null, null, nc), disclosure));
            }

            var planRead = ReadAdditive(
                QueryTagRollupSection.PlanCache,
                planRoute.Hourly ? QueryTagRollupSql.PlanCacheHourlySql : QueryTagRollupSql.PlanCacheRawSql,
                planRoute.Ceiling,
                planRoute.Hourly ? null : TimescaleSupport.QueryStatsIoHourlyView,
                planRoute.Hourly ? null : QueryTagRollupSql.PlanCacheMidSql);
            var queryStoreRead = DarlingQueryTagRollupReader.ReadQueryStoreAsync(postgres, serverIds, windowStart, windowEnd, logger, cancellationToken, McpCommandDeadlines.ReadSeconds);
            var procRead = ReadAdditive(
                QueryTagRollupSection.Procedures,
                procRoute.Hourly ? QueryTagRollupSql.ProceduresHourlySql : QueryTagRollupSql.ProceduresRawSql,
                procRoute.Ceiling,
                procRoute.Hourly ? null : TimescaleSupport.ProcedureStatsIoHourlyView,
                procRoute.Hourly ? null : QueryTagRollupSql.ProceduresMidSql);
            var blockingReportsRead = ReadAdditive(QueryTagRollupSection.BlockingReports, QueryTagRollupSql.BlockingReportsSql, null);
            var blockingSnapshotsRead = ReadAdditive(QueryTagRollupSection.BlockingSnapshots, QueryTagRollupSql.BlockingSnapshotsSql, null);
            var deadlockRead = ReadDeadlocksOrNullAsync(postgres, serverIds, windowStart, windowEnd, logger, cancellationToken);
            /* All six are awaited before any is used, so a failed read never leaves another running past the call. */
            await Task.WhenAll(planRead, queryStoreRead, procRead, blockingReportsRead, blockingSnapshotsRead, deadlockRead);

            AddAdditive(
                QueryTagRollupSection.PlanCache,
                planRoute.Hourly ? "collect.query_stats_io_hourly (hourly rollup)" : "collect.query_stats",
                planRoute.Disclosure, await planRead);

            /* Query Store reads the composed interval table only, and only where the gate every other reader of it applies lets it. There is
               no raw fallback: raw query_store_stats re-collects an open interval every pass, so summing raw counts one interval many times
               (get_query_store_top dedupes raw; a roll-up that sums cannot). A server the gate refuses is "unavailable" with the reason, not
               "empty" (#3553): its Query Store work may be sitting in raw. The gate and the read share one snapshot (the reader). A section that
               ANY server refuses is not fully served, so it is named in notServed even when other servers were read (a fleet answer of
               "empty" must not hide the refusal). */
            {
                var read = await queryStoreRead;
                var allowed = read.Allowed;
                var refused = read.Refused;
                var facts = read.Facts;
                var unavailable = read.TableMissing;
                if (unavailable)
                {
                    facts.Clear();
                }

                if (!unavailable)
                {
                    rowsBySection[QueryTagRollupSection.QueryStore.Name] = facts.Select(f => f.ServerId).ToHashSet();
                    qsRefusedNoRows.AddRange(refused.Keys.Where(id => !facts.Any(f => f.ServerId == id)));
                }

                var reach = new Dictionary<string, object?>();
                if (allowed.Count > 0)
                {
                    var from = allowed.Values.Max();
                    /* #6800: the fleet route starts every server's read on the hour, so the first instant read is the rounded-up start and the
                       section says what that dropped. window_truncated is the gate's own judgment (the table floor), not the rounding's, and it is also true
                       when the backlog cut left the first hours out (#6865): two causes, the second one named by backlog_note. */
                    reach["effective_start"] = McpHelpers.FormatEffectiveStart(read.RoutedStarts is { Count: > 0 } routed ? routed.Values.Max() : from);
                    reach["window_truncated"] = RawWindowFloor.IsTruncated(from, windowStart) || read.BacklogHoursWaiting > 0;
                    if (read.BacklogHoursWaiting > 0)
                    {
                        /* #6865: the route never reads the hours that wait for the hourly builder from the wide table, so this is the newest span that needs none of them. backlog_hours_waiting counts the backlog hours, hours_left_out the whole hours from the window's first hour to the start, which includes every other hour before the start, among them the hours the table's floor cut. */
                        reach["backlog_hours_waiting"] = read.BacklogHoursWaiting;
                        reach["hours_left_out"] = read.BacklogHoursLeftOut;
                        reach["backlog_note"] = QueryTagRollupHashRoute.BacklogNote($"{reach["effective_start"]}", read.BacklogHoursLeftOut, read.BacklogHoursWaiting);
                    }

                    if (read.EndsBeforeApplied)
                    {
                        reach["interval_note"] = DarlingQueryTagRollupReader.QueryStoreIntervalNote;
                    }

                    if (read.UsedHashHourly)
                    {
                        reach["tier"] = read.UsedHashDaily ? "daily+hourly+tail" : "hourly+tail";
                        reach["window_edges_note"] = string.IsNullOrEmpty(read.WindowEdgesNote) ? null : read.WindowEdgesNote;
                        /* #6831: the same edge as fields for the page (the Query Store read has no served end: the raw tail runs to the window's end). */
                        reach["served_start"] = reach["effective_start"];
                        reach["start_dropped_from"] = read.StartDroppedFrom is DateTime dropped ? McpHelpers.FormatEffectiveStart(dropped) : null;
                    }
                }

                anyWork |= facts.Count > 0;
                anyData |= HasMatch(facts, tags, tagFilter);
                withRows.UnionWith(facts.Select(f => f.ServerId));
                builds.Add(nc =>
                {
                    /* #7374: a server that reads not_collected is not named as a refusal: its gate refusal ("no coverage row") says nothing true about it. */
                    var shown = refused.Where(r => !nc.ContainsKey(r.Key) && !qsNotCollected.ContainsKey(r.Key)).ToList();
                    var refusalNote = shown.Count == 0
                        ? null
                        : "Query Store is read from the composed interval table only, and it is not readable for " + string.Join("; ",
                            shown.OrderBy(r => r.Key).Select(r => $"{names[r.Key]} ({r.Value})")) + ".";
                    if (!unavailable && allowed.Count == 0 && refused.Count > 0 && shown.Count == 0)
                    {
                        /* #7376: every server in scope reads not_collected for Query Store (a readable secondary Darling does not collect it from, or a
                           PostgreSQL target): the gap is by design and never closes, so the section is not_collected and not named under "Sections not
                           served". The reason is the server's own in the one-server form, and each server carries its own in the fleet form. */
                        return Merge(Wrap(QueryTagRollupSection.QueryStore, "collect.query_store_interval_wide", fleet, scope, names, tags, tagFilter, limit,
                            [], "not_collected", fleet ? "Query Store is not collected for any server in this read: each server says why." : qsNotCollected[scope[0].ServerId],
                            refused, nc, qsNotCollected), reach);
                    }

                    if (unavailable || allowed.Count == 0)
                    {
                        var reason = unavailable
                            ? QueryTagSourceWords.Missing(QueryTagRollupSection.QueryStore.Name)
                            : fleet
                                ? refusalNote ?? "Query Store is read from the composed interval table only, and no server was read."
                                : "Query Store is read from the composed interval table only, and it is not readable here: " + refused.Values.First() + ".";
                        notServed.Add((QueryTagRollupSection.QueryStore.Name, reason));
                        return Merge(Wrap(QueryTagRollupSection.QueryStore, "collect.query_store_interval_wide", fleet, scope, names, tags, tagFilter, limit,
                            [], "unavailable", reason, refused, nc, qsNotCollected), reach);
                    }

                    if (refusalNote is not null)
                    {
                        notServed.Add((QueryTagRollupSection.QueryStore.Name, refusalNote));
                    }

                    var message = facts.Count == 0
                        ? (refusalNote is null ? "No rows in the window." : "No rows in the window for the servers that were read. " + refusalNote)
                        : refusalNote;
                    return Merge(Wrap(QueryTagRollupSection.QueryStore, read.UsedHashHourly ? (read.UsedHashDaily ? QueryTagRollupHashRoute.RoutedSourceNameWithDays : QueryTagRollupHashRoute.RoutedSourceName) : "collect.query_store_interval_wide", fleet, scope, names, tags, tagFilter, limit,
                        facts, facts.Count == 0 ? "empty" : "ok", message, refused, nc, qsNotCollected), reach);
                });
            }

            AddAdditive(
                QueryTagRollupSection.Procedures,
                procRoute.Hourly ? "collect.procedure_stats_io_hourly (hourly rollup)" : "collect.procedure_stats",
                procRoute.Disclosure, await procRead);
            AddAdditive(QueryTagRollupSection.BlockingReports, "collect.blocked_process_reports", null, await blockingReportsRead);
            AddAdditive(QueryTagRollupSection.BlockingSnapshots, "collect.dmv_blocking_snapshots", null, await blockingSnapshotsRead);

            if (await deadlockRead is { } deadlockResult)
            {
                var (deadlocks, scanTruncated) = deadlockResult;
                anyWork |= deadlocks.Count > 0;
                anyData |= HasMatchDeadlocks(deadlocks, tags, tagFilter);
                rowsBySection[QueryTagRollupSection.Deadlocks.Name] = deadlocks.Select(d => d.ServerId).ToHashSet();
                withRows.UnionWith(rowsBySection[QueryTagRollupSection.Deadlocks.Name]);
                builds.Add(nc => WrapDeadlocks(fleet, scope, names, tags, tagFilter, limit, deadlocks, scanTruncated, nc));
            }
            else
            {
                var reason = QueryTagSourceWords.Missing(QueryTagRollupSection.Deadlocks.Name);
                builds.Add(nc => NotServedSection(QueryTagRollupSection.Deadlocks.Name, reason,
                    Wrap(QueryTagRollupSection.Deadlocks, "collect.deadlocks", fleet, scope, names, tags, tagFilter, limit, [], "unavailable", reason, null, nc)));
            }

            /* #7374: all six sections read SQL Server sources, so the engine question is asked of a fleet read's servers that came back with
               no rows in any section (a Query Store section the interval-table gate refused counts as none), in the words the one-server form
               gives, in one registry read. Such a server the engine cannot serve (a PostgreSQL target) answers not_collected in every section,
               is not named under "Sections not served", and shows no interval-table refusal. If every server in scope is such a server, the
               whole answer is that reason. A server that returned any row keeps its data whatever its registry row says. */
            Dictionary<int, string> notCollected = fleet
                ? await DarlingEngineCapability.NotCollectedReasonsAsync(
                    postgres, scope.Where(s => !withRows.Contains(s.ServerId)).Select(s => (s.ServerId, names[s.ServerId])).ToList(), "query_stats", cancellationToken)
                : new Dictionary<int, string>();
            if (notCollected.Count > 0 && notCollected.Count == scope.Count && pgScope.Count == 0)
            {
                return McpHelpers.Status("not_collected", notCollected[scope[0].ServerId]);
            }

            /* #7376: the readable-secondary question, the same gate get_query_store_top answers through, for each server the interval-table gate
               refused that holds no Query Store rows (a PostgreSQL server above already has its engine reason). Only those servers are asked, so the
               fleet form makes no round trip for a server whose Query Store was read; the read is one small statement per refused server. */
            foreach (var refusedId in qsRefusedNoRows.Where(r => !notCollected.ContainsKey(r)))
            {
                if (await DarlingRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(postgres, refusedId, names[refusedId], cancellationToken) is { } secondary)
                {
                    qsNotCollected[refusedId] = secondary;
                }
            }

            Dictionary<string, object?>? pgBlock = null;
            if (pgScope.Count > 0)
            {
                (pgBlock, var pgFacts) = await BuildPgSessionSectionAsync(
                    postgres, fleet, pgScope, names, tags, tagFilter, limit, windowStart, windowEnd, cancellationToken);
                if (pgFacts is not null)
                {
                    anyWork |= pgFacts.Count > 0;
                    anyData |= HasMatch(pgFacts, tags, tagFilter);
                    rowsBySection[QueryTagRollupSection.PgActiveSessions.Name] = pgFacts.Select(f => f.ServerId).ToHashSet();
                }
            }

            /* #12948: an empty section is an all-clear only for a server whose collector watched the window. The rollups and the interval table
               keep their rows longer than the raw tables, so a section they serve is judged on its runs alone. */
            var refusedQueryStore = (await queryStoreRead).Refused;
            var unwatched = await QueryTagSectionWatch.JudgeAsync(
                name => rowsBySection.GetValueOrDefault(name) is not { } withSectionRows ? null
                    : name == QueryTagRollupSection.PgActiveSessions.Name
                        ? pgScope.Select(s => s.ServerId).Where(id => !withSectionRows.Contains(id))
                        : scope.Select(s => s.ServerId).Where(id => !pgIds.Contains(id) && !notCollected.ContainsKey(id) && !withSectionRows.Contains(id)
                            && !(name == QueryTagRollupSection.QueryStore.Name && refusedQueryStore.ContainsKey(id))),
                pairs => CardWatchReader.JudgePairsAsync(
                    postgres, pairs,
                    (_, collector) => collector == "query_store" || (collector == "query_stats" && planRoute.Hourly) || (collector == "procedure_stats" && procRoute.Hourly),
                    windowStart, windowEnd, McpCommandDeadlines.ReadSeconds,
                    onFailure: ex => logger?.LogWarning(ex, "The watched range of the query tag sections could not be read"), cancellationToken: cancellationToken));
            var named = scope.Select(s => (s.ServerId, names[s.ServerId])).ToList();

            /* #12363: a scope of PostgreSQL targets that returned no SQL Server row has no SQL Server section to show; a mixed fleet, or a
               server whose registry row says PostgreSQL but that holds SQL Server rows (#7374), shows both arms, each in its own unit. */
            var sections = pgScope.Count == scope.Count && withRows.Count == 0
                ? new List<object>()
                : builds.Select(b => (object)QueryTagSectionWatch.Apply(b(notCollected), named, fleet, unwatched)).ToList();
            if (pgBlock is not null)
            {
                sections.Add(QueryTagSectionWatch.Apply(pgBlock, pgScope.Select(s => (s.ServerId, names[s.ServerId])).ToList(), fleet, unwatched));
            }

            if (!anyWork)
            {
                if (!fleet && pgScope.Count == 0)
                {
                    var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, scope[0].ServerId, names[scope[0].ServerId], "query_stats", cancellationToken);
                    if (unmet != null) return unmet;
                }

                /* Six independent sections answer from the ones they could serve: "unavailable" only when none could be, else "empty" because
                   every served section held no rows. The sections that were not served are named, with why. */
                if (notServed.Count == sections.Count)
                {
                    return McpHelpers.Status("unavailable", "No section of the roll-up could be read. " + NotServedText(notServed));
                }
            }

            /* Data, or an empty answer: no served section held figures (nothing collected, or nothing carrying the requested tag), so the status
               is "empty", and the sections ride along (Lite does the same) so each section's own status and any unserved section's reason are
               there to read. */
            var notice = await ReadWindowNoticeAsync(postgres, fleet ? null : scope[0].ServerName, windowStart, windowEnd, emptyAnswer: !anyData, logger, cancellationToken);

            /* #12948: with no work found, the first section that was not watched to the window's end speaks for the answer. When no section that
               this scope collects could answer, neither can the whole. */
            var asked = sections.OfType<Dictionary<string, object?>>().Where(s => s["status"] as string != "not_collected").ToList();
            var noneAnswered = asked.Count > 0 && asked.All(s => s["status"] as string == "unavailable");
            var unwatchedSection = anyWork ? null
                : asked.Where(s => s.ContainsKey("window_state")).OrderBy(s => s["status"] as string != "unavailable").FirstOrDefault();

            var payload = new Dictionary<string, object?>();
            if (!anyData)
            {
                payload["status"] = noneAnswered ? "unavailable" : "empty";
                if (unwatchedSection is not null)
                {
                    payload["window_state"] = unwatchedSection["window_state"];
                }
            }

            payload["scope"] = fleet ? "fleet" : "server";
            payload["server"] = fleet ? null : names[scope[0].ServerId];
            payload["hours_back"] = hours_back;
            payload["window_start"] = McpHelpers.FormatUtcInstant(windowStart);
            payload["window_end"] = McpHelpers.FormatUtcInstant(windowEnd);
            if (!notice.IsUnavailable)
            {
                payload["effective_start"] = notice.EffectiveStart;
                payload["window_truncated"] = notice.WindowTruncated;
                payload["truncation_note"] = notice.TruncationNote;
            }

            payload["tag"] = tagFilter is int id ? tags.First(t => t.Id == id).Name : null;
            /* The sections never add up: the plan cache and Query Store count the same executions and procedures overlap both. */
            payload["sections_additive"] = false;
            if (!anyData)
            {
                var emptyMessage = !anyWork
                    ? "No resource use was collected in the window" + (fleet ? " on any server." : " on this server.")
                    : $"No collected work carries query tag '{tags.First(t => t.Id == tagFilter!.Value).Name}' in the window" + (fleet ? " on any server." : " on this server.");
                if (unwatchedSection?["message"] is string watchSentence)
                {
                    emptyMessage += " " + watchSentence;
                }

                payload["message"] = notServed.Count > 0 ? emptyMessage + " Sections not served: " + NotServedText(notServed) : emptyMessage;
            }
            else if (notServed.Count > 0)
            {
                payload["message"] = "Sections not served: " + NotServedText(notServed);
            }

            payload["note"] = "Each section names its own source and is never summed with another. Within a section the tag rows' own figures plus untagged add up to total; a subtree figure is a tag plus its children. For the plan_cache section: " + QueryStatsCoverage.StoredRowsNote;
            payload["sections"] = sections;
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_resource_use_by_tag", ex);
        }
    }

    /// <summary>#11774: the deadlock section's read, started with the others. Null when the deadlocks relation is not in this store yet (the section is then built "unavailable").</summary>
    private static async Task<(List<QueryTagDeadlockFact> Facts, bool ScanTruncated)?> ReadDeadlocksOrNullAsync(
        NpgsqlDataSource postgres, int[] serverIds, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken)
    {
        (List<QueryTagDeadlockFact> Facts, bool ScanTruncated)? read = null;
        try
        {
            read = await DarlingQueryTagRollupReader.ReadDeadlocksAsync(postgres, serverIds, windowStart, windowEnd, logger, cancellationToken, McpCommandDeadlines.ReadSeconds);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            /* The relation is not in this store yet: read stays null and the section is built unavailable. */
        }

        return read;
    }

    /// <summary>
    /// #7010: one window-floor notice for the whole answer, the latest of the six section floors, since a roll-up is only as complete as its least-covered
    /// section. One fleet-form probe per section relation, scoped to the server when one is named. A relation with nothing in the window gives way to the others.
    /// </summary>
    private static Task<McpWindowNotice> ReadWindowNoticeAsync(
        NpgsqlDataSource postgres, string? serverName, DateTime windowStart, DateTime windowEnd, bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken)
    {
        var noticeNames = serverName is null ? null : new[] { serverName };
        var noticeSources = new[] { "query_stats", "query_store_stats", "procedure_stats", "blocked_process_reports", "dmv_blocking_snapshots", "deadlocks" }
            .Select(DataWindowFloor.Source.ForCollectorTable).ToArray();
        return DarlingMcpWindowNotice.ReadAsync(
            async () =>
            {
                /* #11774: the six floor probes are independent, so they run together; the latest floor is the same whatever order they finish in. */
                var floors = await Task.WhenAll(noticeSources.Select(source =>
                    DarlingMcpWindowNotice.ProbeScoped(postgres, [source], noticeNames, windowStart, windowEnd, cancellationToken)));
                DateTime? latest = null;
                foreach (var floor in floors)
                {
                    latest = DarlingMcpWindowNotice.Later(latest, floor);
                }

                return latest;
            },
            windowStart, windowEnd, "query tag source tables", emptyAnswer: emptyAnswer, logger: logger, fleet: serverName is null, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// #8083: the answer on a store that defines no query tag: <c>empty</c> with <see cref="QueryTagUsageLabels.NoTagsMessage"/>, the scope, the
    /// window and the window notice (#6984). No section is read, so there is no <c>sections</c> list.
    /// </summary>
    private static async Task<string> NoTagsAnswerAsync(
        NpgsqlDataSource postgres, bool fleet, List<RegisteredServer> scope, Dictionary<int, string> names, int hoursBack,
        DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken)
    {
        var notice = await ReadWindowNoticeAsync(postgres, fleet ? null : scope[0].ServerName, windowStart, windowEnd, emptyAnswer: true, logger, cancellationToken);
        var payload = new Dictionary<string, object?>
        {
            ["status"] = "empty",
            ["message"] = QueryTagUsageLabels.NoTagsMessage,
            ["scope"] = fleet ? "fleet" : "server",
            ["server"] = fleet ? null : names[scope[0].ServerId],
            ["hours_back"] = hoursBack,
            ["window_start"] = McpHelpers.FormatUtcInstant(windowStart),
            ["window_end"] = McpHelpers.FormatUtcInstant(windowEnd),
        };
        if (!notice.IsUnavailable)
        {
            payload["effective_start"] = notice.EffectiveStart;
            payload["window_truncated"] = notice.WindowTruncated;
            payload["truncation_note"] = notice.TruncationNote;
        }

        payload["tag"] = null;
        payload["sections_additive"] = false;
        return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
    }

    /// <summary>Whether the facts hold figures for the request: any fact at all without a tag filter, else a fact on the tag or a tag under it.</summary>
    private static bool HasMatch(List<QueryTagRollupFact> facts, IReadOnlyList<QueryTagNode> tags, int? tagFilter)
    {
        if (tagFilter is not int filter)
        {
            return facts.Count > 0;
        }

        var byId = tags.ToDictionary(t => t.Id);
        return facts.Any(f => f.TagId is int id && byId.ContainsKey(id) && DarlingQueryTagRollupReader.IsUnder(id, filter, byId));
    }

    /// <summary>The deadlock twin of <see cref="HasMatch"/>: a graph counts where one of its processes carries the tag or a tag under it.</summary>
    private static bool HasMatchDeadlocks(List<QueryTagDeadlockFact> facts, IReadOnlyList<QueryTagNode> tags, int? tagFilter)
    {
        if (tagFilter is not int filter)
        {
            return facts.Count > 0;
        }

        var byId = tags.ToDictionary(t => t.Id);
        return facts.Any(f => f.ProcessesByTag.Any(p => p.Value > 0 && byId.ContainsKey(p.Key) && DarlingQueryTagRollupReader.IsUnder(p.Key, filter, byId)));
    }

    /// <summary>The ids among <paramref name="serverIds"/> the registry marks as PostgreSQL targets (#12363).</summary>
    private static async Task<HashSet<int>> PostgresServerIdsAsync(NpgsqlDataSource postgres, int[] serverIds, CancellationToken cancellationToken)
    {
        var ids = new HashSet<int>();
        await using var command = postgres.CreateCommand("SELECT server_id, engine_kind FROM servers WHERE server_id = ANY($1) AND engine_kind IS NOT NULL");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (MonitoredEngineKind.IsPostgres(reader.GetString(1)))
            {
                ids.Add(reader.GetInt32(0));
            }
        }

        return ids;
    }

    /// <summary>
    /// #12363: the PostgreSQL arm. Load per tag is the stored active-session samples of the window (start, end], counted by the rules whose field has a
    /// PostgreSQL meaning. It is sampled sessions, never CPU time, and the table stores a session only past the collector's floors, so it is a lower bound.
    /// Sessions no rule tags are the untagged row.
    /// </summary>
    private static async Task<(Dictionary<string, object?> Block, List<QueryTagRollupFact>? Facts)> BuildPgSessionSectionAsync(
        NpgsqlDataSource postgres, bool fleet, List<RegisteredServer> pgScope, Dictionary<int, string> names, IReadOnlyList<QueryTagNode> tags,
        int? tagFilter, int limit, DateTime windowStart, DateTime windowEnd, CancellationToken cancellationToken)
    {
        var section = QueryTagRollupSection.PgActiveSessions;
        var disclosure = new Dictionary<string, object?>
        {
            ["unit"] = "sampled active sessions (stored session samples counted per tag; not CPU time and not seconds, because the sample interval is not recorded per row)",
            ["window_edges"] = "(window_start, window_end]",
            ["rules_note"] = "Tags come from the rules whose field has a PostgreSQL meaning: application (application_name), login (user), host (client address) database and comment (a tag parsed from the statement comment, key=value or key alone). Rules on object, text and text_tag do not apply to PostgreSQL targets. pg_stat_statements strips comments, so statement-level totals are not tagged.",
        };
        try
        {
            var rules = (await new QueryTagRuleStore(postgres, McpCommandDeadlines.ReadSeconds).ListRulesAsync(cancellationToken))
                .Select(r => r.ToRule()).ToList();
            var (facts, commentMaybeCut) = await DarlingQueryTagRollupReader.ReadPgSessionFactsWithCutAsync(
                postgres, pgScope.Select(x => x.ServerId).ToArray(), windowStart, windowEnd, rules, cancellationToken, McpCommandDeadlines.ReadSeconds);
            /* The statement text of these samples reached the server's cut, so a trailing comment tag may be missing: counted, not guessed. */
            disclosure["comment_maybe_cut"] = commentMaybeCut;
            var block = Wrap(section, "collect.pg_session_states", fleet, pgScope, names, tags, tagFilter, limit, facts,
                facts.Count == 0 ? "empty" : "ok", facts.Count == 0 ? "No active session samples in the window." : null, null, new Dictionary<int, string>());
            return (Merge(block, disclosure), facts);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            var reason = QueryTagSourceWords.Missing(section.Name);
            var block = Wrap(section, "collect.pg_session_states", fleet, pgScope, names, tags, tagFilter, limit, [], "unavailable", reason, null, new Dictionary<int, string>());
            return (Merge(block, disclosure), null);
        }
    }

    private static string NotServedText(List<(string Section, string Reason)> notServed)
        => string.Join(" ", notServed.Select(n => $"{n.Section} is unavailable: {n.Reason}"));

    private static Dictionary<string, object?> Merge(Dictionary<string, object?> section, Dictionary<string, object?>? extra)
    {
        if (extra is not null)
        {
            foreach (var (key, value) in extra)
            {
                section[key] = value;
            }
        }

        return section;
    }

    private static (int? Id, string? Problem) ResolveTag(IReadOnlyList<QueryTagNode> tags, string text)
    {
        if (int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var id) && tags.Any(t => t.Id == id))
        {
            return (id, null);
        }

        var matches = tags.Where(t => string.Equals(t.Name, text, StringComparison.OrdinalIgnoreCase)).ToList();
        return matches.Count switch
        {
            1 => (matches[0].Id, null),
            0 => (null, $"No query tag is named or numbered '{text}'."),
            _ => (null, $"{matches.Count} query tags are named '{text}'; pass the tag id instead ({string.Join(", ", matches.Select(m => m.Id))})."),
        };
    }

    private static Dictionary<string, object?> Wrap(
        QueryTagRollupSection section, string source, bool fleet, IReadOnlyList<RegisteredServer> scope,
        Dictionary<int, string> names, IReadOnlyList<QueryTagNode> tags, int? tagFilter, int limit,
        List<QueryTagRollupFact> facts, string status, string? message, Dictionary<int, string>? refused, IReadOnlyDictionary<int, string> notCollected,
        Dictionary<int, string>? sectionNotCollected = null)
    {
        Dictionary<string, object?> block;
        if (!fleet)
        {
            block = facts.Count == 0
                ? DarlingQueryTagRollupReader.Empty(section, status, message ?? string.Empty, tagFilter)
                : DarlingQueryTagRollupReader.Assemble(section, facts, tags, tagFilter, limit);
            block["source"] = source;
            return block;
        }

        var servers = scope.Select(s =>
        {
            var mine = facts.Where(f => f.ServerId == s.ServerId).ToList();
            var serverBlock = notCollected.TryGetValue(s.ServerId, out var engineReason)
                ? DarlingQueryTagRollupReader.Empty(section, "not_collected", engineReason, tagFilter)
                : sectionNotCollected is not null && sectionNotCollected.TryGetValue(s.ServerId, out var sectionReason)
                ? DarlingQueryTagRollupReader.Empty(section, "not_collected", sectionReason, tagFilter)
                : refused is not null && refused.TryGetValue(s.ServerId, out var why)
                ? DarlingQueryTagRollupReader.Empty(section, "unavailable", "Not readable for this server: " + why + ".", tagFilter)
                : mine.Count == 0
                    ? DarlingQueryTagRollupReader.Empty(section, status == "ok" ? "empty" : status, message ?? "No rows in the window for this server.", tagFilter)
                    : DarlingQueryTagRollupReader.Assemble(section, mine, tags, tagFilter, limit);
            serverBlock["server"] = names[s.ServerId];
            return (object)serverBlock;
        }).ToList();
        return new Dictionary<string, object?>
        {
            ["section"] = section.Name,
            ["source"] = source,
            ["status"] = status,
            ["message"] = message,
            ["servers"] = servers,
            ["fleet_total"] = DarlingQueryTagRollupReader.FleetTotal(section, facts, tags, tagFilter),
        };
    }

    private static Dictionary<string, object?> WrapDeadlocks(
        bool fleet, IReadOnlyList<RegisteredServer> scope, Dictionary<int, string> names,
        IReadOnlyList<QueryTagNode> tags, int? tagFilter, int limit, List<QueryTagDeadlockFact> facts, bool scanTruncated,
        IReadOnlyDictionary<int, string> notCollected)
    {
        var section = QueryTagRollupSection.Deadlocks;
        var status = facts.Count == 0 ? "empty" : "ok";
        var message = facts.Count == 0 ? "No deadlock graphs in the window." : null;
        Dictionary<string, object?> One(IReadOnlyList<QueryTagDeadlockFact> mine)
        {
            if (mine.Count > 0)
            {
                return DarlingQueryTagRollupReader.AssembleDeadlocks(mine, tags, tagFilter, limit);
            }

            var empty = DarlingQueryTagRollupReader.Empty(section, "empty", "No deadlock graphs in the window.", tagFilter);
            empty["unparsed_graphs"] = 0;
            return empty;
        }

        Dictionary<string, object?> block;
        if (!fleet)
        {
            block = One(facts.ToList());
            block["source"] = "collect.deadlocks";
            block["scan_truncated"] = scanTruncated;
            block["scan_ceiling"] = DarlingQueryTagRollupReader.DeadlockScanCeiling;
            return block;
        }

        var servers = scope.Select(s =>
        {
            Dictionary<string, object?> serverBlock;
            if (notCollected.TryGetValue(s.ServerId, out var engineReason))
            {
                serverBlock = DarlingQueryTagRollupReader.Empty(section, "not_collected", engineReason, tagFilter);
                serverBlock["unparsed_graphs"] = 0;
            }
            else
            {
                serverBlock = One(facts.Where(f => f.ServerId == s.ServerId).ToList());
            }

            serverBlock["server"] = names[s.ServerId];
            return (object)serverBlock;
        }).ToList();
        return new Dictionary<string, object?>
        {
            ["section"] = section.Name,
            ["source"] = "collect.deadlocks",
            ["status"] = status,
            ["message"] = message,
            ["scan_truncated"] = scanTruncated,
            ["scan_ceiling"] = DarlingQueryTagRollupReader.DeadlockScanCeiling,
            ["unparsed_graphs"] = facts.Count(f => f.Unparsed),
            ["rows_add_up_to_total"] = false,
            ["note"] = "A deadlock is counted once for each tag among its processes, so the deadlock rows do not add up to the total.",
            ["servers"] = servers,
            ["fleet_total"] = DarlingQueryTagRollupReader.FleetDeadlockTotal(facts, tags, tagFilter),
        };
    }
}
