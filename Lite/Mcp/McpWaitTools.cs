using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpWaitTools
{
    [McpServerTool(Name = "get_wait_stats"), Description("Gets the top SQL Server wait types over a time period ending at as_of, heaviest total wait first. Bounded by limit: wait_types_returned is how many you got; truncated means the window held more. The page holds only the heaviest waits: a sum over the page is not a sum over the server. <<GUIDE>> Gets the top SQL Server wait types aggregated over a time period, heaviest total wait first. Wait stats reveal what SQL Server spends time waiting on: high signal waits indicate CPU pressure, high resource waits indicate I/O or lock contention. Use this first to identify the dominant wait category, then drill into specific tools based on the wait type. THE PAGE IS BOUNDED BY limit: wait_types_returned is how many wait types you got and truncated says the window observed more than limit, the rows you have are the heaviest, and the ones past the cap are lighter, but a sum over the page is a sum over the page rather than over the server. A wait is counted in sys.dm_os_wait_stats only when it ends, so a wait still in progress (a long blocking incident, for example) reads zero until it finishes. For waits happening now use get_waiting_tasks or get_current_waits_trend.")]
    public static async Task<string> GetWaitStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum wait types to return, heaviest first. Default 20. This is what bounds the page: read truncated to know whether the window observed more.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The reader's LIMIT 50 sat under a limit this tool accepts up to 1,000. */
            var rows = await dataService.GetWaitStatsAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, limit: limit + 1);
            if (rows.Count == 0)
            {
                /* #7005: the empty answer says whether the store holds the window too. */
                var emptyStart = windowEnd.AddHours(-hours_back);
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", awsRdsKind: AwsRdsKind.None)
                        /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                        ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", range: (windowEnd.AddHours(-hours_back), windowEnd))
                        ?? McpHelpers.Status("unavailable", "No wait stats data available for the specified time range."),
                    dataService, QueryWindowRelation.WaitStats, resolved.ServerId, emptyStart, windowEnd, "wait_stats"));
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: where this server's wait_stats data starts for the window. The rows are per-type sums over the whole
               window, so a window the store only partly held sums less than it asked for with nothing in the numbers saying
               so. Keyed on the data answer only: the no-rows answer above is `unavailable` and stays bare. The probe reads
               the collector's coverage on collection_time, the column the sum windows on. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notice = await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.WaitStats, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "wait_stats");

            var result = page.Select(r => new
            {
                wait_type = r.WaitType,
                total_wait_time_ms = r.TotalWaitTimeMs,
                total_signal_wait_ms = r.TotalSignalWaitTimeMs,
                resource_wait_ms = r.ResourceWaitTimeMs,
                waiting_tasks = r.TotalWaitingTasks,
                signal_wait_pct = Math.Round(r.SignalWaitPercent, 1)
            });

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where the data starts, always present (false and null when the store covered the window). No
                   effective_hours_back: this payload carries a page `truncated`. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #3541 A3: the page described as a page, on Darling's names. No time bounds here — the rows
                   are per-type aggregates over the whole window, so there is no page reach to report, only a
                   cap. */
                wait_types_returned = page.Count,
                truncated,
                order = "total_wait_time_ms_desc",
                waits = result
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_wait_stats", ex);
        }
    }

    [McpServerTool(Name = "get_wait_types"), Description("Lists the distinct wait types observed on a server in the given time period. Useful for discovering what wait types to drill into with get_wait_trend.")]
    public static async Task<string> GetWaitTypes(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var types = await dataService.GetDistinctWaitTypesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            var typesStart = windowEnd.AddHours(-hours_back);
            if (types.Count == 0)
            {
                /*
                    An empty list said nothing about which nothing this is. A server that collected and was
                    quiet in THIS window wants the window widened; a server nothing has been stored for
                    wants somebody to look at collection, and widening will never fill it. Same words as
                    Darling's twin.
                */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return precondition;
                }

                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.WaitStats, resolved.ServerId, typesStart, windowEnd, "wait_stats");
                return await McpQueryTools.WithEmptyWindowNoticeAsync(await dataService.HasAnyWaitStatAsync(resolved.ServerId)
                    ? McpHelpers.Status(
                        "empty",
                        McpQueryTools.QuietWindowMessage(emptyNotice, $"No wait types recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ". This server has collected wait stats before, so this window was quiet: widen hours_back to find the most recent samples."))
                    : McpHelpers.Status(
                        "unavailable",
                        $"No wait stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: nothing has been stored for this server at all. Delta wait stats need a SECOND collection cycle before the first row exists, so on a newly added server this clears itself; otherwise check that collection is running and that the server is enabled."),
                    dataService, emptyNotice, resolved.ServerId, typesStart, windowEnd);
            }

            return await McpQueryTools.WithDataWindowNoticeAsync(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                wait_types = types
            }, McpHelpers.JsonOptions), dataService, QueryWindowRelation.WaitStats, resolved.ServerId, typesStart, windowEnd, "wait_stats");
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_wait_types", ex);
        }
    }

    [McpServerTool(Name = "get_wait_trend"), Description("Gets one wait type's wait time per second over time, in time buckets. Use get_wait_types first to discover available wait types, or get_wait_stats for the dominant ones. A wait is counted in sys.dm_os_wait_stats only when it ends, so a wait still in progress (a long blocking incident, for example) reads zero until it finishes. For waits happening now use get_waiting_tasks or get_current_waits_trend." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetWaitTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The exact wait type name, e.g. CXPACKET, PAGEIOLATCH_SH.")] string wait_type,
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

            /* #3960: bucketed as on Darling (TrendPayloads.WaitTrend builds both SKUs' envelope); the desktop chart's
               per-collection read (GetWaitStatsTrendAsync) is untouched. */
            var budget = TrendBudget.Mcp(TrendBuckets.WaitMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var points = await dataService.GetWaitBucketsAsync(resolved.ServerId, wait_type, hours_back, windowEnd, bucketMinutes);
            var trendStart = windowEnd.AddHours(-hours_back);
            if (points.Count == 0)
            {
                /* The engine question comes BEFORE the distinct-values probe, not after it. Both are on
                   the miss path, so either order keeps the property that matters — but a permanently gated
                   engine takes this branch on every call, forever, and the probe below could never tell it
                   anything. Asking first makes that case one query instead of two. */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* Same shape as get_perfmon_trend: tell the caller whether the wait type is just
                   unknown here vs. nothing collected at all, and hand back the ones that do have data. */
                var collected = await dataService.GetDistinctWaitTypesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked AFTER the engine gate and only for a wait the
                   skip could be hiding: nothing was collected in the window, or this wait type was. An unknown wait type over a window that holds
                   other types keeps its own answer below. Darling's twin. */
                if ((collected.Count == 0 || collected.Contains(wait_type))
                    && await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return precondition;
                }

                /* #6446: the collector skips the ignored (benign) waits, so only those are never collected; a wait type it would
                   store that had no waiting in the window is empty, not not_collected. The hint stays for a typo. */
                var watched = await dataService.JudgeWatchedRangeAsync(resolved.ServerId, "wait_stats", trendStart, windowEnd);
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(
                    TrendPayloads.WaitTrendMiss(wait_type, hours_back, IgnoredWaitTypes.Load(), collected,
                        watched.Sentence, watched.Kind == WatchKind.NotHeld),
                    dataService, QueryWindowRelation.WaitStats, resolved.ServerId, trendStart, windowEnd, "wait_stats"));
            }

            /* #3653 A5: wait_stats is the first identity-epoch carrier, so this is the trend whose step a restart
               or failover most directly manufactures; the window's discontinuities ride the trailing key as on
               every trend tool of both SKUs — see BaselineDiscontinuities. */
            var discontinuities = await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(TrendPayloads.WaitTrend(
                resolved.DisplayName, wait_type, hours_back, points, bucketMinutes, bucket_minutes is not null,
                budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities)),
                dataService, QueryWindowRelation.WaitStats, resolved.ServerId, trendStart, windowEnd, "wait_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_wait_trend", ex);
        }
    }

    [McpServerTool(Name = "get_waiting_tasks"), Description("Gets recently captured waiting tasks (queries that were actively waiting on a resource at collection time) NEWEST CAPTURE FIRST, longest wait first within a capture. Shows session ID, wait type, duration, blocking session, and database. Complements get_wait_stats by showing individual waiting queries rather than aggregated stats. <<GUIDE>> ONE ROW PER SESSION AND WAIT TYPE in each capture: thread_count is the parallel threads rolled into it, and intra_query_parallelism true means some of those threads wait on their own query's other threads (a parallel query's exchange waits), which is not a blocker; blocking_session_id is only ever ANOTHER session. wait_duration_ms, resource_description and blocking_session_id are all the LONGEST-waiting thread's (never a mix), and blocking_session_ids lists every distinct blocker other than the session itself, only when the threads have more than one. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: tasks_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_collection_time / newest_returned_collection_time bound the page, under newest-first ordering the oldest stamp IS how far back this read reached, and one busy capture can fill the whole page by itself. When truncated is true, follow budget_note if there is one, else raise limit or move as_of back. When the store did not cover the whole window, effective_start, window_truncated and truncation_note say where its data starts. For a page latch wait (PAGELATCH_ or PAGEIOLATCH_), the page and the statement are in get_active_queries (wait_resource and page_latch), not here." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetWaitingTasks(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 1.")] int hours_back = 1,
        [Description("Maximum rows to return, newest capture first. Default 30. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 30,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(McpLongQueryTools.IncludeMonitorDescription)] bool include_monitor = false,
        [Description("Rows to skip (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit) ?? McpHelpers.ValidateOffset(offset, limit, "limit");
            if (limitError != null) return limitError;

            /* #5244: database_name appended LAST (H1). The reader already takes a database list, so the one name rides it
               into the SQL BEFORE the limit + 1 fetch: limit counts the CHOSEN database's tasks, as on Darling. A blank
               or whitespace name is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;

            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The read was UNBOUNDED with a Take(limit) on top, and the envelope stated no bound. */
            var rows = await dataService.GetWaitingTasksAsync(resolved.ServerId, hours_back, databaseNames: database == null ? null : new[] { database }, asOfUtc: windowEnd, limit: offset + limit + 1, includeMonitor: include_monitor);

            /* #4966: where this server's waiting_tasks start for the window, beside the page cut below — truncated
               says the window held more than limit, this says the store did not hold the window's head. The page's
               oldest_returned_collection_time already names where ITS rows stop, so no key is added for that. The
               probe reads coverage (the collector's logged runs count as well as rows: nothing waits for hours on a
               quiet server, so its first row can come long after the store began covering the window), from the
               same view the page was read from. Read ahead of the empty answer, which carries it too: nothing
               waiting over a window the store does not reach back to is not a true negative. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notice = await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.WaitingTasks, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "waiting_tasks", emptyAnswer: rows.Count == 0);

            if (rows.Count == 0)
            {
                /* #5244: a filtered miss still asks whether the collector ever ran first (never collected stays
                   not_collected), and only then says the CHOSEN database had none, in Darling's words: it is not a
                   verdict on the databases nobody read. */
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks", awsRdsKind: AwsRdsKind.None)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer, as get_current_waits_trend gives it. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks", range: (requestedStart, windowEnd))
                    /* #10250: then a collector with no run ever logged looked at nothing, so the empty answer is unavailable. Darling's twin. */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks",
                        await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty",
                            database == null
                                ? "No waiting tasks captured in the specified time range." + (include_monitor ? "" : " The monitor's own statements are left out. Pass include_monitor=true to include them.")
                                : $"No waiting tasks captured in the specified time range{McpDatabaseSelection.ForChosen(new[] { database })}. "
                                  + "The filter was applied in SQL over the whole window, so waiting tasks of other databases may well exist; drop it to see what the window holds."
                                  + (include_monitor ? "" : " The monitor's own statements are left out. Pass include_monitor=true to include them."),
                            notice.AsHints()), requestedStart, "waiting_tasks"));
            }

            if (rows.Count <= offset)
                return McpHelpers.Status("empty", $"No waiting tasks past offset {offset}: the window holds {rows.Count}.");
            var fromOffset = rows.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            var page = fromOffset.Take(limit).ToList();

            var result = page.Select(r => new
            {
                session_id = r.SessionId,
                wait_type = r.WaitType,
                wait_duration_ms = r.WaitDurationMs,
                /* #5633 item 18: one row per session and wait type per snapshot; the parallel threads of a query waiting on
                   their own query are flagged, never reported as the session blocking itself. */
                thread_count = r.ThreadCount,
                intra_query_parallelism = r.IntraQueryParallelism,
                blocking_session_id = r.BlockingSessionId,
                /* #5633 review L-a: the distinct blockers other than the session itself, present only when the threads have more than one;
                   blocking_session_id, resource_description and wait_duration_ms are the longest-waiting thread's. */
                blocking_session_ids = r.BlockingSessionIds,
                database_name = r.DatabaseName,
                resource_description = r.ResourceDescription,
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime)
            });

            var reply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3541 A3: the envelope was bare — server and rows, no window, no count, no bound. Now the
                   span requested, the page described as a page, and the span the page covers, on Darling's
                   names. */
                hours_back,
                /* #4966: the window floor, always present (false and null when the store covered the window). No
                   effective_hours_back: this payload carries a page `truncated`, and the census holds that key
                   apart for the window floor (McpPayloadContractCensusTests), so the reach is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5244: the chosen database, null for all. After the three notice keys, which stay right behind hours_back,
                   as on Darling's twin. */
                database_name = database,
                tasks_returned = page.Count,
                truncated,
                /* #4966: where the page's rows stop describes the window the page covers, so it prints like
                   effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(page.Min(r => r.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(page.Max(r => r.CollectionTime)),
                order = "collection_time_desc",
                tasks = result
            }, McpHelpers.JsonOptions);
            return McpResponseBudget.CapWaitingTasksReply(reply, offset, windowEnd, truncated,
                page.Select(r => McpHelpers.FormatEffectiveStart(r.CollectionTime)).ToList());
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_waiting_tasks", ex);
        }
    }
}
