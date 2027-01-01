using System.ComponentModel;
using System.Text.Json;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpBlockingTools
{
    [McpServerTool(Name = "get_deadlocks"), Description("Deadlocks with victim process info, newest first, window ends at as_of. Use get_deadlock_detail for the graph XML. not_collected wins if the engine can't run deadlocks; then precondition names a fixable gap; else empty means none in the window, or none collected in it. limit caps ROWS, not hours_back: truncated true means raise limit or move as_of back, not widen hours_back. budget_truncated: the 32 KB budget cut the page. Darling: dedup_key scans the whole window before limit, up to a stated ceiling (rows_examined/scan_truncated); a no-match answer is still empty. <<GUIDE>> Gets recent deadlock events with victim process info, NEWEST FIRST. Deadlocks occur when two or more sessions permanently block each other. Use get_deadlock_detail for the full deadlock graph XML. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: deadlocks_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_deadlock_time / newest_returned_deadlock_time bound the page, under the newest-first ordering the oldest stamp IS how far back this read reached, so a truncated page says nothing about the earlier part of the window. Raise limit or move as_of back when truncated is true; widening hours_back cannot help, because the cap is on rows. database_name: the database the deadlock is recorded under: the event's own database on an Azure SQL Database master target, otherwise the capture database on Azure, or the victim's database. A cross-database deadlock lists every database in get_deadlock_detail's graph." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetDeadlocks(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, newest first. Default 20. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 20,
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

            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the OBSERVED truncation signal
               — comparing count to the cap cannot tell a window holding exactly `limit` deadlocks from one
               holding more. The reader's own LIMIT 50 was invisible to the caller, and `total_deadlocks`
               published it as the window's count. Same shape as Darling's twin. */
            var rows = await dataService.GetRecentDeadlocksAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, limit: limit + 1);
            if (rows.Count == 0)
            {
                /* #8146: the deadlock collector's ring-buffer loss over the window rides the empty answer's hints (not_collected and the precondition stay bare). */
                var quiet = "No deadlocks found in this window.";
                return RingBufferLossAnswer.AttachToEvents(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "deadlocks")
                    /* #2546: capability first (permanent), then the runtime precondition (fixable), then the
                       read's own miss. A deadlock capture the collector cannot read returns zero rows
                       forever, which is byte-identical to a server that simply did not deadlock — the one
                       answer nobody should be given without being told. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    /* #10250: no run of the collector ever logged is not an all-clear, so it is `unavailable`, not the healthy empty below; an
                       offline server's answer still comes first (NeverRanAsync leaves anything but an empty answer alone). */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks",
                    /* #4966: an empty answer over a window the store may not reach back to is not a true negative, so
                       the window keys ride on it under hints. not_collected and the precondition stay bare. */
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty", quiet,
                        (await McpQueryTools.EventWindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                            null, windowEnd.AddHours(-hours_back), windowEnd, "deadlocks", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back), watchedBy: ["deadlocks"])),
                    quiet,
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd));
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: where this server's deadlocks data starts for the window. An event list, so the floor is the
               earlier of the coverage probe and the oldest event the page shows. The response budget can leave the oldest
               deadlocks off the page, so a notice is read for every length it can be cut to. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notices = await McpQueryTools.EventWindowNoticePrefixesAsync(
                dataService, QueryWindowRelation.Deadlocks, resolved.ServerId, page.Select(r => r.DeadlockTime).ToList(), requestedStart, windowEnd, "deadlocks");

            var result = page.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                deadlock_time = r.DeadlockTime?.ToString("o"),
                database_name = r.DatabaseName,
                victim_process_id = r.VictimProcessId,
                victim_sql_text = McpHelpers.TruncateStatement(r.VictimSqlText, 2000),
                process_summary = r.ProcessSummary,
                has_deadlock_xml = r.HasDeadlockXml
            }).ToList();

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, requestedStart, windowEnd);

            /* The newest deadlocks that fit the response budget: rows are left off the end whole, never cut, and every field that describes
               the page (the count, the span, the window notice) is that of the rows it kept. `truncated` is true for either cut, the row limit or the
               budget; budget_truncated is the budget alone, as on Darling's twin. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                return RingBufferLossAnswer.Attach(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* #4966: where the store's data starts, always present (false and null when the store covered the
                       window). The floor is the earlier of the coverage probe and the oldest event this page shows: a
                       first run of the collector can store events from before itself. No effective_hours_back: this
                       payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    /* #3541 A3: the page described as a page, on Darling's field names. The ORDER BY is
                       deadlock_time, so the bounds are on that stamp; Min/Max over DateTime? skip a null. */
                    deadlocks_returned = kept,
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "newest first", "deadlocks",
                            McpResponseBudget.ReadOnRemedy(page.Select(r => (DateTime?)r.DeadlockTime).ToList(), kept, "oldest_returned_deadlock_time", "deadlocks",
                                "page get_deadlock_detail with offset"))
                        : null,
                    oldest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.DeadlockTime)),
                    newest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.DeadlockTime)),
                    order = "deadlock_time_desc",
                    separately_monitored_note = SeparatelyMonitoredScope.ListNote(resolved.ServerId),
                    deadlocks = result.Take(kept)
                }, McpHelpers.JsonOptions), lossRuns);
            }

            return McpResponseBudget.FitPrefix(page.Count, Reply).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_deadlocks", ex);
        }
    }

    /// <summary>
    /// #4198: deadlock_graph_xml is the wide field on this tool, see Darling's <c>DarlingMcpBlockingTools.DeadlockGraphPreviewLength</c>.
    /// Previewed to this length per graph at default (<c>full_graph: true</c> opts back in).
    /// </summary>
    private const int DeadlockGraphPreviewLength = 2000;

    [McpServerTool(Name = "get_deadlock_detail"), Description("Gets the deadlock graph XML for a specific time range, NEWEST FIRST. Returns the raw XML that can be analyzed for lock resources, process details, and deadlock chains. Only deadlocks that CARRY a graph are counted against limit, so the page is limit graphs rather than limit rows; deadlocks_returned, truncated and oldest_returned_deadlock_time / newest_returned_deadlock_time describe the page the same way get_deadlocks does, and truncated means the window held more graphs than limit. deadlock_graph_xml is a preview by default (deadlock_graph_xml_truncated: true), pass full_graph for the whole graph." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetDeadlockDetail(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum deadlocks WITH a graph to return, newest first. Default 5. Read truncated to know whether the window held more.")] int limit = 5,
        [Description("Return each graph's full XML instead of a 2000-character preview. Default false.")] bool full_graph = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Rows to skip (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0) =>
        GetDeadlockDetailPage(dataService, serverManager, server_name, hours_back, limit, full_graph, as_of, offset, McpResponseBudget.DefaultBytes);

    /// <summary>
    /// <c>get_deadlock_detail</c>'s read. <paramref name="responseByteBudget"/> holds the MCP page to the response budget
    /// (#12930); null returns every row.
    /// </summary>
    internal static async Task<string> GetDeadlockDetailPage(
        LocalDataService dataService, ServerManager serverManager, string? server_name = null, int hours_back = 24, int limit = 5,
        bool full_graph = false, string? as_of = null, int offset = 0, int? responseByteBudget = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit) ?? McpHelpers.ValidateOffset(offset, limit, "limit");
            if (limitError != null) return limitError;

            /* #3541 A3: the graph predicate moved INTO the SQL (graphOnly), so the fetch can be the caller's
               limit + 1 over exactly the rows this tool can return. It used to Where() the reader's fixed
               50 for XML in C#, so a caller asking for five graphs had at most fifty rows to find them in,
               and a run of graph-less rows at the newest end read as "no deadlock XML in the window" while
               older graphs sat behind the cap. */
            var candidates = await dataService.GetRecentDeadlocksAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, limit: offset + limit + 1, graphOnly: true);
            var fromOffset = candidates.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            var withXml = fromOffset.Take(limit).ToList();
            if (offset > 0 && candidates.Count > 0 && candidates.Count <= offset)
                return McpHelpers.Status("empty", $"No deadlocks with a graph past offset {offset}: the window holds {candidates.Count}.");
            if (withXml.Count == 0)
            {
                var quiet = "No deadlock XML available in this window.";
                return RingBufferLossAnswer.AttachToEvents(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "deadlocks")
                    /* #10204: the collector's newest run recorded a named skip: that is the answer, as get_deadlocks gives it. Darling's twin. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    /* #10250: no run of the collector ever logged is `unavailable`, as get_deadlocks answers it. Darling's twin. */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks",
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty", quiet,
                        (await McpQueryTools.EventWindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                            null, windowEnd.AddHours(-hours_back), windowEnd, "deadlocks", emptyAnswer: true)).AsHints()), windowEnd.AddHours(-hours_back), watchedBy: ["deadlocks"])),
                    quiet,
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd));
            }

            /* #4966: where this server's deadlocks data starts for the window. An event list, so the floor is the
               earlier of the coverage probe and the oldest event the page shows. A cut page claims only the reach of the
               deadlocks it keeps (#12930), so there is a notice for every length it can be cut to. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notices = await McpQueryTools.EventWindowNoticePrefixesAsync(
                dataService, QueryWindowRelation.Deadlocks, resolved.ServerId, withXml.Select(r => r.DeadlockTime).ToList(), requestedStart, windowEnd, "deadlocks");
            var notice = notices[withXml.Count];

            var result = withXml.Select(r =>
            {
                /* #4348: the graph is judged WHOLE before the preview cuts it. A cut graph is no longer well-formed XML and may end inside a
                   statement's text, so the host's sweep over the preview could not name what the cut left half there. The judge is told
                   the cut (DeadlockGraphPreviewLength) so a long graph stops being read once nothing before the cut can change, and
                   the truncated flag is read off the FILTERED text: a graph withheld whole is a short placeholder (not truncated), and a
                   graph the filter re-serialised past the cut is truncated, whatever the raw length was. */
                string? filtered = full_graph ? r.DeadlockGraphXml : McpPlanTools.FilterStoredPlan(r.DeadlockGraphXml, DeadlockGraphPreviewLength);
                return new
                {
                    collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                    deadlock_time = r.DeadlockTime?.ToString("o"),
                    victim_process_id = r.VictimProcessId,
                    deadlock_graph_xml = full_graph ? filtered : McpHelpers.Truncate(filtered, DeadlockGraphPreviewLength),
                    deadlock_graph_xml_truncated = !full_graph && filtered!.Length > DeadlockGraphPreviewLength
                };
            });

            var reply = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where the store's data starts, always present (false and null when the store covered the
                   window). The floor is the earlier of the coverage probe and the oldest event this page shows: a
                   first run of the collector can store events from before itself. No effective_hours_back: this
                   payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #3541 A3: the page bounds, on get_deadlocks' names. The page is graphs, so truncated means
                   "more deadlocks WITH a graph than limit". */
                deadlocks_returned = withXml.Count,
                truncated,
                oldest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(withXml.Min(r => r.DeadlockTime)),
                newest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(withXml.Max(r => r.DeadlockTime)),
                order = "deadlock_time_desc",
                deadlocks = result
            }, McpHelpers.JsonOptions);

            /* #12930: the MCP page is held to the response budget, oldest deadlocks left off. */
            return responseByteBudget is int budget
                ? McpResponseBudget.CapOffsetReply(reply, "deadlocks", "newest first", "deadlocks", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                    (payload, kept, inScope) =>
                    {
                        payload["deadlocks_returned"] = kept;
                        payload["truncated"] = truncated || kept < inScope;
                        payload["oldest_returned_deadlock_time"] = McpHelpers.FormatEffectiveStart(withXml.Take(kept).Min(r => r.DeadlockTime));
                        payload["newest_returned_deadlock_time"] = McpHelpers.FormatEffectiveStart(withXml.Take(kept).Max(r => r.DeadlockTime));
                        payload["effective_start"] = notices[kept].EffectiveStart;
                        payload["window_truncated"] = notices[kept].WindowTruncated;
                        payload["truncation_note"] = notices[kept].TruncationNote;
                    }, budget, " A deadlock collected between the calls can move the pages, so one can repeat and the new one be missed.")
                : reply;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_deadlock_detail", ex);
        }
    }

    /// <summary>See <c>DarlingMcpBlockingTools.DefaultLimit</c>'s doc comment (#4198): the default row limit
    /// halves (30 -> 15) and blocked_sql_text/blocking_sql_text preview to
    /// <see cref="SqlTextPreviewLength"/> (150) rather than the old 2000, with <c>full_text</c> the opt-in
    /// back to the whole text. Lite has no web viewer mirror to hold the old cap for, unlike Darling's twin.</summary>
    private const int SqlTextPreviewLength = 150;

    [McpServerTool(Name = "get_blocked_process_reports"), Description("Blocking: blocked process report XE + DMV fallback events, newest first, window ends at as_of. not_collected wins if the engine can't run blocked_process_report; else empty means none in the window, or none collected in it. limit caps ROWS, not hours_back: truncated true means raise limit or move as_of back, not widen hours_back. wait_time_ms is milliseconds. Timestamps are UTC; last_tran/last_batch stamps are de-skewed for direct comparison to event_time. *_sql_text is a preview (*_truncated: true) unless full_text. budget_truncated: the 32 KB budget cut the page. <<GUIDE>> Gets detailed blocked process reports from extended events (parsed via sp_HumanEventsBlockViewer) plus the always-on DMV blocking-snapshot fallback, NEWEST FIRST. Provides detailed blocked/blocking session info: isolation levels, transaction names, full query text for both sessions. Use for deep analysis of prolonged blocking. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: hours_back is the window you ASKED for, reports_returned is how many rows you GOT, truncated says the window held more than limit, and oldest_returned_event_time / newest_returned_event_time bound the page you are looking at. Because the page is a contiguous newest-first slice, oldest_returned_event_time IS how far back this read reached, on a server blocking steadily, a 24-hour request at the default limit is answered by the newest few minutes, and nothing in the rows themselves says so. When truncated is true, raise limit or move as_of back before drawing a conclusion about the window; widening hours_back cannot help, because the cap is on rows, not time. Every timestamp here is UTC: event_time already was, and the six blocked_/blocking_ last_tran/last_batch stamps are de-skewed from the monitored server's local clock by this read, so comparing them against event_time to see whether a transaction predates the block is direct. On a DMV-snapshot row (source 'DMV snapshot') the head blocker's evidence is stored too; an XE report row has blocking_open_transaction_count from the report itself (null on older rows) and the rest only when a DMV-snapshot row for the same sessions in the same minute was folded in, else null: blocking_login_time is when its session signed in (UTC, so a later kill can check it is the same session), blocking_last_request_end_time is when its last request ended (UTC; with blocking_status sleeping it is how long the head has been idle), blocking_open_transaction_count is its open transactions, and blocking_tran_log_bytes_used is the exact transaction log bytes those transactions have used, summed over every database (0 means it has written no log, so a kill rolls back nothing; null means no transaction row). A row with self_wait true is a parallel query waiting on its own session (same spid on both sides), not blocking: it is listed and marked, and left out of get_blocking_trend, get_blocking_stats, get_daily_summary and the fleet counts; self_wait_count is how many the page holds.")]
    public static async Task<string> GetBlockedProcessReports(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, newest first. Default 15. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 15,
        [Description("Return each row's full blocked_sql_text/blocking_sql_text instead of a 150-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            /* #5244: database_name appended LAST (H1), as get_blocked_process_xml has it: the one name rides the reader's
               database list into the SQL (both arms, the XE reports and the DMV fallback) before the limit + 1 fetch, so
               limit counts the CHOSEN database's reports. A blank or whitespace name is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;

            /* The stamps below are THIS server's local wall clock in the store, so putting them in the
               naive-UTC frame every other field on this payload uses needs THIS server's clock, not the
               desktop tab's, and converts each stamp at its own instant so one from before a daylight
               saving change is not an hour off (#4793). See McpServerLocalWindow. De-skewed HERE and not
               inside LocalDataService because the WPF grids read the same rows and render them through
               ServerTimeHelper — that surface has its own frame defect and its own issue, and folding the
               two together would fix one by breaking the other. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);
            string? UtcOrNull(DateTime? serverLocal) => serverLocal is { } stamp ? McpHelpers.FormatUtcInstant(serverClock.ToUtc(stamp)) : null;

            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the OBSERVED truncation
               signal. The reader capped at 200 newest-first whatever `limit` said, so a 24-hour request on a
               server blocking steadily was answered from its newest few minutes with nothing saying so. */
            var rows = await dataService.GetRecentBlockedProcessReportsAsync(resolved.ServerId, hours_back, databaseNames: database == null ? null : new[] { database }, asOfUtc: windowEnd, limit: limit + 1);
            if (rows.Count == 0)
            {
                /* #8146: the blocked-process-report collector's ring-buffer loss over the window rides the empty answer's hints. */
                var quiet = $"No blocked process reports found in this window{ForChosenDatabase(database)}.";
                return RingBufferLossAnswer.AttachToEvents(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "blocked_process_report")
                    ?? await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty", quiet,
                        /* #9518: a server whose 'blocked process threshold (s)' is 0 raises no report, so the collector reads nothing there.
                           The answer stays empty when the DMV blocking snapshots covered the window, and a hint names the threshold. */
                        BlockedProcessThresholdOffNote.WithHint((await McpQueryTools.EventWindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                            null, windowEnd.AddHours(-hours_back), windowEnd, "blocked_process_report", emptyAnswer: true)).AsHints(),
                            await dataService.ReportsOffWithSnapshotCoverAsync(resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd), windowEnd,
                            McpEngineCapability.IsCloudSqlOf(serverManager, resolved.ServerId))), windowEnd.AddHours(-hours_back), watchedBy: ["blocked_process_report", "dmv_blocking_snapshot"]),
                    quiet,
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd), database != null);
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: where this server's blocked_process_report data starts for the window. An event list, so the floor is the
               earlier of the coverage probe and the oldest event the page shows. The response budget can leave the oldest
               reports off the page, so a notice is read for every length it can be cut to. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notices = await McpQueryTools.EventWindowNoticePrefixesAsync(
                dataService, QueryWindowRelation.BlockedProcessReports, resolved.ServerId, page.Select(r => r.EventTime).ToList(), requestedStart, windowEnd, "blocked_process_report");

            var result = page.Select(r => new
            {
                event_time = McpHelpers.FormatUtcInstant(r.EventTime),
                /* BlockedProcessAlertRow.XeReportSource or .DmvSnapshotSource, the labels Darling's get_blocking
                   publishes: the page mixes reports with DMV snapshots of blocks no report covers (shorter than
                   the report threshold, or on a server that raises no reports). */
                source = r.Source,
                database_name = r.DatabaseName,
                blocked_spid = r.BlockedSpid,
                blocked_ecid = r.BlockedEcid,
                blocking_spid = r.BlockingSpid,
                blocking_ecid = r.BlockingEcid,
                wait_time_ms = r.WaitTimeMs,
                /* #10168: a parallel query waiting on its own session. Listed, not dropped, and marked by the rule the counting reads filter with. */
                self_wait = r.SelfWait,
                wait_resource = r.WaitResource,
                /* A lock mode or statement the report did not carry is stored as an empty string and answered as null, as Darling's twin does. */
                lock_mode = string.IsNullOrEmpty(r.LockMode) ? null : r.LockMode,
                blocked_status = r.BlockedStatus,
                blocked_isolation_level = r.BlockedIsolationLevel,
                blocked_log_used = r.BlockedLogUsed,
                blocked_transaction_count = r.BlockedTransactionCount,
                blocked_client_app = r.BlockedClientApp,
                blocked_host_name = r.BlockedHostName,
                blocked_login_name = r.BlockedLoginName,
                blocked_sql_text = string.IsNullOrEmpty(r.BlockedSqlText) ? null : full_text ? r.BlockedSqlText : McpHelpers.TruncateStatement(r.BlockedSqlText, SqlTextPreviewLength),
                blocked_sql_text_truncated = !full_text && r.BlockedSqlText != null && r.BlockedSqlText.Length > SqlTextPreviewLength,
                blocking_status = r.BlockingStatus,
                blocking_isolation_level = r.BlockingIsolationLevel,
                blocking_client_app = r.BlockingClientApp,
                blocking_host_name = r.BlockingHostName,
                blocking_login_name = r.BlockingLoginName,
                blocking_sql_text = string.IsNullOrEmpty(r.BlockingSqlText) ? null : full_text ? r.BlockingSqlText : McpHelpers.TruncateStatement(r.BlockingSqlText, SqlTextPreviewLength),
                blocking_sql_text_truncated = !full_text && r.BlockingSqlText != null && r.BlockingSqlText.Length > SqlTextPreviewLength,
                blocked_transaction_name = r.BlockedTransactionName,
                blocking_transaction_name = r.BlockingTransactionName,
                blocked_last_tran_started = UtcOrNull(r.BlockedLastTranStarted),
                blocking_last_tran_started = UtcOrNull(r.BlockingLastTranStarted),
                blocked_last_batch_started = UtcOrNull(r.BlockedLastBatchStarted),
                blocking_last_batch_started = UtcOrNull(r.BlockingLastBatchStarted),
                blocked_last_batch_completed = UtcOrNull(r.BlockedLastBatchCompleted),
                blocking_last_batch_completed = UtcOrNull(r.BlockingLastBatchCompleted),
                /* #5632: the head blocker's evidence, from the DMV snapshot; an XE report row has it only when a same-minute DMV row for the pair was folded into it. */
                blocking_login_time = UtcOrNull(r.BlockingLoginTime),
                blocking_last_request_end_time = UtcOrNull(r.BlockingLastRequestEndTime),
                blocking_open_transaction_count = r.BlockingOpenTransactionCount,
                blocking_tran_log_bytes_used = r.BlockingTranLogBytesUsed,
                blocked_priority = r.BlockedPriority,
                blocking_priority = r.BlockingPriority
            }).ToList();

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, requestedStart, windowEnd);

            /* The newest reports that fit the response budget: rows are left off the end whole, never cut, and every field that describes
               the page (the count, the span, the window notice) is that of the rows it kept. `truncated` is true for either cut, the row limit or the
               budget; budget_truncated is the budget alone, as on Darling's twin. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                return RingBufferLossAnswer.Attach(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    /* The span REQUESTED. Kept under its shipped name, and no longer the only span on the page. */
                    hours_back,
                    /* #4966: where the store's data starts, always present (false and null when the store covered the
                       window). The floor is the earlier of the coverage probe and the oldest event this page shows: a
                       first run of the collector can store events from before itself. No effective_hours_back: this
                       payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    /* #5244: the database the page is limited to, null for all; after the three notice keys, as on Darling's twin. */
                    database_name = database,
                    /* #3541 A3: the page described as a page, on the names Darling's get_blocking uses. Newest-first
                       makes the page a contiguous slice of the window's tail, so oldest_returned_event_time IS the
                       reach of this read — the #3287 figure, and the field a caller has to read before believing
                       that a quiet page describes a quiet window. */
                    reports_returned = kept,
                    /* #10168: how many of the kept rows are self-waits (see self_wait on each row). */
                    self_wait_count = page.Take(kept).Count(r => r.SelfWait),
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "newest first", "blocked process reports",
                            McpResponseBudget.ReadOnRemedy(page.Select(r => (DateTime?)r.EventTime).ToList(), kept, "oldest_returned_event_time", "blocked process reports",
                                null,
                                new McpResponseBudget.ReadOnFilter("database_name", i => page[i].DatabaseName)))
                        : null,
                    oldest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.EventTime)),
                    newest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.EventTime)),
                    order = "event_time_desc",
                    separately_monitored_note = SeparatelyMonitoredScope.ListNote(resolved.ServerId),
                    reports = result.Take(kept)
                }, McpHelpers.JsonOptions), lossRuns, database != null);
            }

            return McpResponseBudget.FitPrefix(page.Count, Reply).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_blocked_process_reports", ex);
        }
    }

    [McpServerTool(Name = "get_blocked_process_xml"), Description("Gets the raw blocked process report XML from extended events, NEWEST FIRST. Contains full detail about both the blocked and blocking sessions for deep analysis. Only rows that CARRY a report (the XE capture; the DMV fallback never has one) are counted against limit; reports_returned, truncated and oldest_returned_event_time / newest_returned_event_time describe the page the same way get_blocked_process_reports does, and truncated means the window held more reports than limit. event_time is UTC, but stamps inside the XML (lasttranstarted, lastbatchstarted, lastbatchcompleted) are on the monitored server's clock. A row with self_wait true is a parallel query waiting on its own session (same spid on both sides), not blocking: it is listed and marked, and left out of get_blocking_trend, get_blocking_stats, get_daily_summary and the fleet counts; self_wait_count is how many the page holds.")]
    public static async Task<string> GetBlockedProcessXml(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum reports WITH XML to return, newest first. Default 5. Read truncated to know whether the window held more.")] int limit = 5,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            /* #3541 A3: the report-XML predicate is in the SQL (xmlOnly), the XE arm alone is read, and the
               fetch is the caller's limit + 1. It used to Where() the merged 200-row page for XML in C#, so a
               caller asking for five reports had at most the newest 200 merged rows to find them in, DMV
               rows included, and nothing said so. */
            /* #5244: database_name appended LAST (H1). The reader already takes a database list (the Blocking tab's
               filter), so the one name rides it into the SQL before the limit + 1 fetch: limit counts the CHOSEN
               database's reports, not the server's. A blank is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var candidates = await dataService.GetRecentBlockedProcessReportsAsync(
                resolved.ServerId, hours_back, databaseNames: database == null ? null : new[] { database }, asOfUtc: windowEnd, limit: limit + 1, xmlOnly: true);
            var truncated = candidates.Count > limit;
            var withXml = truncated ? candidates.Take(limit).ToList() : candidates;
            if (withXml.Count == 0)
            {
                var quiet = $"No blocked process report XML available in this window{ForChosenDatabase(database)}.";
                return RingBufferLossAnswer.AttachToEvents(await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "blocked_process_report")
                    /* #2546: same order and same reason as get_deadlocks — a blocked-process capture the
                       collector cannot read is indistinguishable here from a server that never blocked. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "blocked_process_report", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    /* #10250: no run of the collector ever logged is `unavailable`, as get_deadlocks answers it. Darling's twin. */
                    ?? await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "blocked_process_report",
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status("empty", quiet,
                        /* #13750: at a threshold of 0 no report exists, so the answer names the setting. Darling's twin. */
                        BlockedProcessThresholdOffNote.WithHint((await McpQueryTools.EventWindowNoticeAsync(
                            () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, includeAlsoCovered: false),
                            null, windowEnd.AddHours(-hours_back), windowEnd, "blocked_process_report", emptyAnswer: true)).AsHints(),
                            await dataService.ReportsOffWithSnapshotCoverAsync(resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd), windowEnd,
                            McpEngineCapability.IsCloudSqlOf(serverManager, resolved.ServerId))), windowEnd.AddHours(-hours_back), watchedBy: ["blocked_process_report"])),
                    quiet,
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd), database != null);
            }

            /* #4966: the XML exists only in the XE arm, so the probe is the XE collector's alone (the DMV snapshots are not
               a source of these rows). Where this server's blocked_process_report data starts for the window. An event list, so the floor is the
               earlier of the coverage probe and the oldest event the page shows.
               #6180: "shown" is the reports the page SERVES, and the size target decides how many that is after this point, so the
               probe is read once and a notice is built for every possible page length; the one for the length that fits is the one
               published. Built from every report selected, it would claim a reach that only the reports left out have. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var coverageProbe = new Lazy<Task<DateTime?>>(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, resolved.ServerId, requestedStart, windowEnd, includeAlsoCovered: false));
            /* Lite's probe also reads the stored event times, so on its own it names the store's oldest report in the window, which a
               size cut can have left out (Darling's probe reads the collector's own times, never these events). A page shorter than
               the selection therefore probes with the reports it can serve as the only event times: the newest served report bounds
               the event side, the collector's runs and any older row still prove coverage, and the notice's earlier-of with the oldest
               report served (EventWindowNoticeAsync) then names that report when nothing proves more. */
            var newestSelected = withXml.Max(r => r.EventTime);
            var servedProbe = new Lazy<Task<DateTime?>>(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, resolved.ServerId, requestedStart, windowEnd, includeAlsoCovered: false, rowsNotBeforeUtc: newestSelected));
            var noticeByCount = new McpQueryTools.McpWindowNotice[withXml.Count + 1];
            for (var shown = 1; shown <= withXml.Count; shown++)
            {
                var probe = shown < withXml.Count && newestSelected != null ? servedProbe : coverageProbe;
                noticeByCount[shown] = await McpQueryTools.EventWindowNoticeAsync(
                    () => probe.Value, withXml.Take(shown).Min(r => r.EventTime), requestedStart, windowEnd, "blocked_process_report");
            }

            var allReports = withXml.Select(r => new
            {
                event_time = McpHelpers.FormatUtcInstant(r.EventTime),
                database_name = r.DatabaseName,
                blocked_spid = r.BlockedSpid,
                blocking_spid = r.BlockingSpid,
                wait_time_ms = r.WaitTimeMs,
                self_wait = r.SelfWait,
                blocked_process_report_xml = r.BlockedProcessReportXml
            }).ToList();

            /* #6180: each report is a whole XML document (about 18 KB), so the default limit of 5 passes the shared response
               target. The page keeps the newest reports that fit WHOLE (always at least one) and lists the ones it left out by
               their identifying fields, so a report is never cut mid-way and any one of them can be fetched by itself. */
            return McpResponseBudget.FitPrefix(allReports.Count, fitCount =>
            {
            var notice = noticeByCount[fitCount];
            var page = withXml.Take(fitCount).ToList();
            var leftOut = allReports.Count - fitCount;
            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where the store's data starts, always present (false and null when the store covered the
                   window). The floor is the earlier of the coverage probe and the oldest event this page shows: a
                   first run of the collector can store events from before itself. No effective_hours_back: this
                   payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5244: the database the page is limited to, null for all; after the three notice keys, as on Darling's twin. */
                database_name = database,
                /* #3541 A3: the page bounds, on get_blocked_process_reports' names. truncated means "more
                   reports WITH XML in the window than limit". */
                reports_returned = fitCount,
                /* #10168: how many of the returned reports are a parallel query waiting on its own session. */
                self_wait_count = page.Count(r => r.SelfWait),
                truncated = truncated || leftOut > 0,
                /* #7545: the row-limit fact alone, for a page that must tell "the window held more than limit" from "the size target left some
                   out" (truncated is true for either). The web page's capped-list note reads it. */
                more_reports_than_limit = truncated,
                oldest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Min(r => r.EventTime)),
                newest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Max(r => r.EventTime)),
                order = "event_time_desc",
                /* #6180: the reports the size target left off, newest first, by the fields that identify each (a report's
                   event_time with as_of and limit 1 fetches it alone). Capped so a very large limit cannot grow the list. */
                left_out_count = leftOut,
                left_out_reports = allReports.Skip(fitCount).Take(20).Select(r => new
                {
                    r.event_time, r.database_name, r.blocked_spid, r.blocking_spid, r.wait_time_ms, r.self_wait
                }).ToList(),
                size_note = leftOut > 0
                    ? $"{leftOut} of the {CountText.Plural(allReports.Count, "report")} this page selected {(leftOut == 1 ? "was" : "were")} left out so the answer stays within about 32 KB; a report is never cut mid-way, so each one returned is whole. left_out_reports lists the ones left out (first 20). Fetch one by calling again with as_of set to its event_time (hours_back wide enough to reach it) and limit 1."
                        + (allReports.Skip(fitCount).Any(r => allReports.Count(o => o.event_time == r.event_time) > 1)
                            ? " Where several reports have one event_time, that call returns only the first of them: get_blocked_process_reports lists the others as rows, without the XML."
                            : string.Empty)
                    : null,
                reports = allReports.Take(fitCount)
            }, McpHelpers.JsonOptions);
            }).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_blocked_process_xml", ex);
        }
    }

    [McpServerTool(Name = "get_blocking_trend"), Description("Gets a time-series of blocked-process report counts per minute over time (reports, not blocked sessions: one wait can write several reports; a minute with no report for the chosen databases counts blocked sessions from the always-on DMV blocking snapshot instead, each once per snapshot). Useful for identifying patterns (e.g., blocking spikes during batch jobs) or confirming whether blocking is a new, worsening, or resolved issue. The source key names the collector that answered: blocked-process-report, DMV snapshot, or both when some minutes came from each (judged per database on Azure SQL Database)." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetBlockingTrend(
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
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var anchorEnd);
            if (hoursError != null) return hoursError;

            /* #5244: database_name appended LAST (H1). GetBlockingTrendAsync already takes a database list on both
               arms (the Blocking tab's filter), and the DMV-snapshot arm still fills in only the minutes where the FILTERED
               report arm has no rows. The capture counts behind an empty answer stay the server's own: a collector looks at
               every database. A blank is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;

            /* One instant for BOTH reads. Resolving now separately in the trend and the capture count
               lets a row arrive between them, and the two answers exist to be compared -- Darling's
               twin pins a single now for exactly this reason. That instant is the as_of anchor when one
               was sent, so both reads move together onto the past window rather than one of them.

               Threaded as asOfUtc rather than as fromDate/toDate: those two are the UTC bounds of a custom
               range (#4766), and this tool has one instant, the end of an hours_back window. asOfUtc states
               that end once (hours_back gives the length), both reads take their window from it, and one
               value still means one instant. */
            var points = await dataService.GetBlockingTrendAsync(
                resolved.ServerId, hours_back, databaseNames: database == null ? null : new[] { database }, asOfUtc: anchorEnd);

            if (points.Count == 0)
            {
                /*
                    An empty trend is two facts and the WRONG one is the reassuring one. "No blocking"
                    reads as an all-clear and a caller who believes it stops looking; "nothing collected"
                    means nothing at all is known about the window. The stored tables cannot tell them
                    apart -- both are an absence of rows in an EDGE table -- so the denominator comes from
                    collection_log, which records a SUCCESS with zero rows for a collector that ran and saw
                    nothing. Darling's twin makes the same distinction with the same words.
                */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "blocked_process_report");
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "blocked_process_report", range: (anchorEnd.AddHours(-hours_back), anchorEnd)) is { } precondition)
                {
                    return precondition;
                }

                var captures = await dataService.GetBlockingCaptureCountsAsync(
                    resolved.ServerId, hours_back, asOfUtc: anchorEnd);
                /* #7005: the window notice (BlockedProcessReports probes the XE collector and the DMV snapshots, the two sources this trend reads). */
                /* #8146: the blocked-process-report collector's ring-buffer loss over the window rides the empty answer's hints,
                   and EmptyTrend drops its all-clear when there was any. */
                var emptyLoss = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, anchorEnd.AddHours(-hours_back), anchorEnd);
                var emptyStart = anchorEnd.AddHours(-hours_back);
                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(
                    dataService, QueryWindowRelation.BlockedProcessReports, resolved.ServerId, emptyStart, anchorEnd, "blocked_process_report");
                return RingBufferLossAnswer.AttachToHints(await McpQueryTools.WithEmptyWindowNoticeAsync(WithNullSource(await EmptyTrend(
                    "blocking", resolved.DisplayName, hours_back, captures,
                    () => dataService.HasAnyBlockingCollectorRunAsync(resolved.ServerId),
                    database, emptyLoss, emptyNotice, anchorEnd,
                    /* #13750: the snapshots answered alone, so an empty trend says nothing about reports. */
                    await dataService.ReportsOffWithSnapshotCoverAsync(resolved.ServerId, emptyStart, anchorEnd),
                    McpEngineCapability.IsCloudSqlOf(serverManager, resolved.ServerId))),
                    dataService, emptyNotice, resolved.ServerId, emptyStart, anchorEnd),
                    emptyLoss, database != null);
            }

            var result = points.Select(p => new { time = McpHelpers.FormatUtcInstant(p.Time), count = p.Count });
            var source = BlockingWaits.Combine(points.Select(p => p.Source));

            /* #8146: the blocked-process-report collector's ring-buffer loss over the window, a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(await McpQueryTools.WithDataWindowNoticeAsync(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #5244: the database the trend is limited to (null for all), and which collector answered: the blocked-process
                   reports, the DMV snapshot for the minutes those have no rows for, or both (#13667, #14516). */
                database_name = database,
                source,
                count_note = source == BlockingWaits.MixedSource ? BlockingWaits.MixedCountNote(await dataService.SessionIdsPerDatabaseAsync(resolved.ServerId)) : null,
                /* The snapshots skip the separate databases, so a trend from them alone includes none of their events (#13839). */
                separately_monitored_note = source == BlockingWaits.SnapshotSource ? null : SeparatelyMonitoredScope.ListNote(resolved.ServerId, database),
                trend = result
            }, McpHelpers.JsonOptions),
                dataService, QueryWindowRelation.BlockedProcessReports, resolved.ServerId, anchorEnd.AddHours(-hours_back), anchorEnd, "blocked_process_report"),
                await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, anchorEnd.AddHours(-hours_back), anchorEnd), database != null);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_blocking_trend", ex);
        }
    }

    [McpServerTool(Name = "get_deadlock_trend"), Description("Gets a time-series of deadlock event counts over time. Useful for identifying patterns or confirming whether deadlock issues are new, worsening, or resolved." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetDeadlockTrend(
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

            /* Same single-instant discipline as the blocking trend above, threaded the same UTC-safe way. */
            var points = await dataService.GetDeadlockTrendAsync(
                resolved.ServerId, hours_back, asOfUtc: windowEnd);

            if (points.Count == 0)
            {
                /* Same two facts as the blocking trend above, same denominator, same reason. */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "deadlocks");
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Darling's twin. */
                if (await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return precondition;
                }

                var captures = await dataService.GetDeadlockCaptureCountsAsync(
                    resolved.ServerId, hours_back, asOfUtc: windowEnd);
                /* #8146: the deadlock collector's ring-buffer loss over the window rides the empty answer's hints, and EmptyTrend
                   drops its all-clear when there was any. */
                var emptyLoss = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd);
                var emptyStart = windowEnd.AddHours(-hours_back);
                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(
                    dataService, QueryWindowRelation.Deadlocks, resolved.ServerId, emptyStart, windowEnd, "deadlocks");
                return RingBufferLossAnswer.AttachToHints(await McpQueryTools.WithEmptyWindowNoticeAsync(await EmptyTrend(
                    /* SINGULAR: the subject lands in "No {subject} was recorded", and "no deadlocks
                       was recorded" is not a sentence. It also reads correctly in the other two,
                       where it modifies the collector rather than the event. */
                    "deadlock", resolved.DisplayName, hours_back, captures,
                    () => dataService.HasAnyDeadlockCollectorRunAsync(resolved.ServerId),
                    loss: emptyLoss,
                    window: emptyNotice),
                    dataService, emptyNotice, resolved.ServerId, emptyStart, windowEnd),
                    emptyLoss);
            }

            var result = points.Select(p => new { time = McpHelpers.FormatUtcInstant(p.Time), count = p.Count });

            /* #8146: the deadlock collector's ring-buffer loss over the window, a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(await McpQueryTools.WithDataWindowNoticeAsync(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                separately_monitored_note = SeparatelyMonitoredScope.ListNote(resolved.ServerId),
                trend = result
            }, McpHelpers.JsonOptions),
                dataService, QueryWindowRelation.Deadlocks, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "deadlocks"),
                await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_deadlock_trend", ex);
        }
    }

    [McpServerTool(Name = "get_lock_wait_trend"), Description("Gets the AGGREGATE lock-wait rate over time for a server: every LCK% wait type's wait summed, in milliseconds per second, plus a wait_types legend naming which types waited. get_wait_trend charts ONE named wait type and get_blocking_trend counts incidents; this is the whole lock family at once, as a rate rather than a count. Use it to see whether a server's lock pressure is rising when no single wait type dominates, to tell a few long blocks from constant low-grade contention, and to pick which LCK type to hand to get_wait_trend next. Rates are over each collection's measured interval, so they compare across servers on different cadences." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetLockWaitTrend(
        LocalDataService dataService,
        ServerManager serverManager,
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

            var budget = TrendBudget.Mcp(TrendBuckets.LockWaitMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            /* #3897: the family bucketed, not a row per (collection, type) — Darling's twin's reasoning. The
               desktop chart's per-type read (GetLockWaitTrendAsync) is untouched. */
            var points = await dataService.GetLockWaitFamilyTrendAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, bucketMinutes);

            if (points.Count == 0)
            {
                /*
                    The denominator here is the DATA, not collection_log — the opposite of the two trends
                    above, and deliberately so. Those read EDGE tables, where a row exists only because
                    something went wrong, so a healthy server has none and a data probe would report it as
                    uncollected. wait_stats is PERIODIC: the collector writes a row every cycle for every
                    wait type it observes, whatever the server is doing, so the presence of ANY wait sample
                    is proof somebody looked.

                    The LCK% filter is deliberately NOT applied to the probe. A server that has collected
                    wait stats for months and never taken a lock wait is the all-clear this branch is for,
                    and filtering the probe the same way would call that server uncollected. Darling's twin
                    makes the same distinction with the same words.
                */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "wait_stats", range: (windowEnd.AddHours(-hours_back), windowEnd));
                if (precondition != null)
                {
                    return precondition;
                }

                var emptyNotice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.WaitStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "wait_stats");
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(await dataService.HasAnyWaitStatAsync(resolved.ServerId)
                    ? McpHelpers.Status(
                        "empty",
                        McpQueryTools.QuietWindowMessage(emptyNotice, $"No lock waits recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ". This server has collected wait stats before, so this window was quiet: widen hours_back to find the most recent samples."))
                    : McpHelpers.Status(
                        "unavailable",
                        $"No wait stats have EVER been recorded for {resolved.DisplayName}, so this is NOT a report of a server without lock contention: nothing has been stored for it at all. Delta wait stats need a SECOND collection cycle before the first row exists, so on a newly added server this clears itself; otherwise check that collection is running and that the server is enabled."),
                    dataService, emptyNotice, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd));
            }

            /* The family as the series, the members as a legend listing EVERY type that waited, so no member is
               dropped to fit a top-N; one builder for both SKUs' envelope (TrendPayloads). */
            var types = await dataService.GetLockWaitTypesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(TrendPayloads.LockWaitTrend(
                resolved.DisplayName, hours_back, types, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                dataService, QueryWindowRelation.WaitStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "wait_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_lock_wait_trend", ex);
        }
    }

    /// <summary>
    /// #5244: the empty answers of get_blocking_trend carry <c>source: null</c>, the key a non-empty answer names its collector in.
    /// The deadlock trend shares EmptyTrend and does not call this.
    /// </summary>
    private static string WithNullSource(string statusAnswer)
    {
        var node = JsonNode.Parse(statusAnswer)!.AsObject();
        node["source"] = null;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The empty answer both trends give (#2485): <c>trend: []</c> alone cannot tell a clean bill of health from a hole in coverage.
    /// <c>empty</c> means captures ran and none saw the event. <c>unavailable</c> means no capture ran, and the existence probe
    /// then separates a never-collected server from a gap. The hints carry per-collector run counts.
    /// Darling's <c>DarlingMcpBlockingTools.EmptyTrend</c> returns the same sentences.
    /// </summary>
    private static async Task<string> EmptyTrend(
        /* SINGULAR ("blocking", "deadlock"): it is the subject of "No {subject} was recorded". */
        string subject,
        string serverName,
        int hoursBack,
        List<CollectorCaptureCount> captures,
        Func<Task<bool>> hasEverCapturedAsync,
        string? database = null,
        RingBufferLossNote.LossWindow? loss = null,
        McpQueryTools.McpWindowNotice? window = null,
        DateTime endUtc = default,
        bool reportsOff = false,
        bool isCloudSql = false)
    {
        var captureCount = captures.Sum(c => c.Runs);
        var hints = BlockedProcessThresholdOffNote.WithHint(new
        {
            server = serverName,
            hours_back = hoursBack,
            capture_count = captureCount,
            captures = captures.Select(c => new
            {
                collector = c.CollectorName,
                runs = c.Runs,
                first_run_at = McpHelpers.FormatUtcInstant(c.FirstRunAt),
                last_run_at = McpHelpers.FormatUtcInstant(c.LastRunAt),
            }),
        }, reportsOff, endUtc, isCloudSql);

        /* #8146: runs that saw nothing say nothing about the events the ring buffer lost before they read it, so a lossy window
           keeps the run count but not the all-clear. The caller attaches hints.ring_buffer_loss. */
        /* #12940: a window the store does not hold gets no all-clear; the caller writes the window keys under hints. */
        if (captureCount > 0)
        {
            return McpHelpers.Status(
                "empty",
                McpHelpers.QuietUnlessCut(
                    window?.WindowTruncated == true, window?.EffectiveStart, note: window?.WatchSentence,
                    factual: $"No {subject} was recorded for {serverName}{ForChosenDatabase(database)} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. {CountText.Plural(captureCount, "collector run")} DID execute over this window",
                    coveredClaim: (loss is not { } claimed ? ", so this is a genuine all-clear rather than missing data" : ", but " + RingBufferLossAnswer.Claim(claimed))
                        + ": see hints.captures for which collectors ran and when.",
                    tail: window?.WindowTruncated == true && loss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : ""),
                hints);
        }

        var everCaptured = await hasEverCapturedAsync();
        return McpHelpers.Status(
            "unavailable",
            everCaptured
                ? $"No {subject} collector runs are recorded for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, so this is NOT an all-clear: nothing was captured and the window says nothing either way. Collection HAS run for this server outside the window, so this is a gap rather than a dead collector: widen hours_back, or use get_collection_health to find where it stopped."
                : $"No {subject} collector runs have EVER been recorded for {serverName}, so this is NOT an all-clear: there is nothing to read. Check that collection is running for this server before concluding it was quiet.",
            hints);
    }

    /// <summary>
    /// What a database selection adds to an empty answer's sentence (#5244): nothing for every database, " for the database X"
    /// for one, via <see cref="McpDatabaseSelection.ForChosen"/>, matching Darling's <c>DarlingMcpBlockingTools.ForChosenDatabases</c>.
    /// </summary>
    internal static string ForChosenDatabase(string? database) =>
        McpDatabaseSelection.ForChosen(database == null ? null : new[] { database });
}
