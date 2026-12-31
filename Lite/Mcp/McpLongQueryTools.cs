using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The long-query completion MCP tool, get_long_query_completions (#1496), over Lite's DuckDB store. The twin of Darling's
/// <see cref="PerformanceMonitor.Darling.Service.Mcp.DarlingMcpLongQueryTools"/>, field for field. Returns the longest completed
/// queries plus attentions from the opt-in PerformanceMonitor_Lite_{id}_LongQueryCompletions XE session, ordered by duration DESC.
/// </summary>
[McpServerToolType]
public sealed class McpLongQueryTools
{
    /// <summary>The <c>include_monitor</c> parameter text (#7416 item 11), the twin of Darling's.</summary>
    public const string IncludeMonitorDescription = "Include the monitor's own statements (program name starts PerformanceMonitor). Default false: left out. Set true to see a slow collector run.";

    private const string NeverRanMessage =
        "Long query completions have not been collected for this server: the long_query_completions collector has never run for it. It is off by default; " +
        "turn it on in the collector schedule and read again after its first pass.";

    /* #8571, Darling's twin: the never-ran state with the schedule ON (just enabled, before its first pass) is not told to enable itself. */
    private const string NotRunYetMessage =
        "Long query completions have not been collected for this server yet: the long_query_completions collector is enabled but has not run its first pass yet; " +
        "read again after it does.";

    [McpServerTool(Name = "get_long_query_completions"), Description("The window's SLOWEST rpc/batch completions over the trace's duration threshold, plus attentions (cancels/timeouts), ranked duration DESC, attentions (no duration) last. THE PAGE IS THE window's limit SLOWEST, NOT ITS NEWEST: truncated means the window held more, none slower than the page; oldest/newest_returned_event_time bound the slowest runs' ages, NOT how far the read reached. budget_truncated: the 32 KB budget cut the page. Collector is opt-in, OFF by default: not_collected means it never ran, empty means it ran and found none; enable 'long_query_completions' in the schedule. <<GUIDE>> Gets the SLOWEST long-running query completions in the window, captured by the opt-in long-query trace: rpc/batch completions whose duration exceeded the trace threshold, plus attentions (client cancels / query timeouts), ranked by duration DESC with attentions (no duration) last. Shows duration, CPU, reads/writes, row count, result (OK/Error/Abort, Abort means the long query was cancelled), the statement text, and the calling session/app/login. THE PAGE IS THE window's limit SLOWEST, NOT ITS NEWEST: completions_returned is how many rows you got and truncated says the window held more than limit. Because the page is duration-RANKED, oldest_returned_event_time / newest_returned_event_time tell you how old the slowest runs are and say NOTHING about how far back the read reached: every row in the window was a candidate, so a truncated page still holds the window's slowest. query_identity is the key to group rows by: it is the engine's query_hash when the engine gave one (batch-level events carry none, so query_hash is null there), otherwise text: plus a fingerprint of the statement text that does not merge statements differing only in a literal. An attention row (client cancel or timeout) carries no statement text, so its query_identity is null and it cannot be grouped by it; a null query_identity is never a group key, so do not pool those rows under one. Both SKUs keep the same population. The collector is OFF by default; if it answers not_collected, enable the 'long_query_completions' collector in the schedule, and read again after its first pass. The monitor's own statements (program name starting PerformanceMonitor) are left out unless include_monitor is true, so an idle server answers empty." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetLongQueryCompletions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, slowest first. Default 30. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 30,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadScope.ParameterDescription)] string? tag = null,
        [Description(IncludeMonitorDescription)] bool include_monitor = false,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        McpCollectorRunTimes? runTimes = null)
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

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            /*
                #3541 A3, and the SKU-parity half of it. This tool used to read the grid's NEWEST 200 rows
                and re-rank them by duration here, while Darling ranked by duration in SQL over the whole
                window — so on a busy trace Lite could omit the window's slowest run entirely, under the same
                tool name. A completions tool sorted by duration keeps the SLOWEST; that is the one truth both
                SKUs now serve, from a duration-ranked read with the caller's limit + 1 as the fetch and the
                extra row as the observed truncation signal.
            */
            /* #5244: database_name appended LAST (H1); blank or whitespace is every database. The predicate rides the raw rows,
               before the duration ranking and the limit + 1 fetch, so the page is the slowest N of the chosen database. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var rows = await dataService.GetSlowestLongQueryCompletionsAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd, limit: limit + 1,
                databaseNames: database == null ? null : new[] { database }, tags: tagScope, includeMonitor: include_monitor);
            if (rows.Count == 0)
            {
                /* #5244 round 2 (L2): not_collected and precondition echo database_name like every other shape. */
                var unmet = McpHelpers.WithDatabase(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "long_query_completions"), database)
                    /* #2546: this collector is opt-in, so the fall-through below already sends the reader to
                       the schedule, which is the wrong place when the collector IS enabled and its session
                       is missing. The precondition answer names that state instead of quietly blaming a knob
                       that is already switched on. */
                    ?? McpHelpers.WithDatabase(
                        await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "long_query_completions", range: (windowEnd.AddHours(-hours_back), windowEnd)), database);
                if (unmet != null)
                {
                    return unmet;
                }

                var emptyNotice = await McpQueryTools.EventWindowNoticeAsync(
                    () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.LongQueryCompletions, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd),
                    null, windowEnd.AddHours(-hours_back), windowEnd, "long_query_completions", emptyAnswer: true);
                /* #8571, Darling's twin: a collector that never ran for this server is not_collected, not empty. The enable step rides only when the
                   schedule has it off (or cannot be read: null). A schedule that has it on says it has not had its first pass. The chosen tag rides on it. */
                var collectorEnabled = runTimes?.IsCollectorEnabled(resolved.ServerId, "long_query_completions");
                if (emptyNotice.EffectiveStart is null
                    && !await dataService.HasCollectorEverRunAsync(resolved.ServerId, "long_query_completions"))
                {
                    return McpHelpers.StatusForDatabase("not_collected",
                        (collectorEnabled == true ? NotRunYetMessage : NeverRanMessage) + (tagScope.Active ? $" The read was for query tag '{tagScope.Requested}'." : ""),
                        database);
                }

                /* #5244 round 2 (L3): the twin of Darling's. The floor probe is not database-filtered, so a null floor (no effective_start)
                   means the store holds no long-query row for this server in the window, and only then does the answer send the reader to
                   the opt-in switch; with rows for other databases the collector is on. */
                /* #7684 item 1: and only when the schedule says it is off; a collector that is on, with nothing captured in the window,
                   is not told to switch itself on. Null (no schedules, or the collector is not in them) leaves the rule above alone. */
                var collectorMayBeOff = collectorEnabled != true
                    && ((database == null && !tagScope.Active) || emptyNotice.EffectiveStart is null);
                /* #8146: the long-query session's ring-buffer loss. The sentence says it as well, so an empty answer is no plain all-clear (#14235). */
                var loss = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, LongQueryCompletionsCollector.Instance.Name, windowEnd.AddHours(-hours_back), windowEnd);
                return RingBufferLossAnswer.AttachToHints(await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.StatusForDatabase("empty",
                    "No long-running query completions found in the specified time range" + McpBlockingTools.ForChosenDatabase(database)
                        + (tagScope.Active ? $" for query tag '{tagScope.Requested}'" : "")
                        + (loss is { } claimed ? ", but " + RingBufferLossAnswer.Claim(claimed) : "")
                        + (collectorMayBeOff ? ". The long_query_completions collector is opt-in (default OFF): enable it in the collector schedule to capture data." : ".")
                        + (include_monitor ? "" : " The monitor's own statements are left out. Pass include_monitor=true to include them."),
                    database, /* #5244 review L2: the echo rides on an empty answer too */
                    emptyNotice.AsHints()), windowEnd.AddHours(-hours_back), watchedBy: ["long_query_completions"]),
                    loss, database != null);
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: where this server's long_query_completions data starts for the window. An event list, so the floor is the
               earlier of the coverage probe and the oldest event the page shows. The page is the slowest N, so its oldest
               event depends on limit; that cannot make a false notice, as the helper only moves the floor earlier and a
               first run reads back 10 minutes, well inside the 90-minute slack. The response budget can leave the
               slowest-ranked tail off the page, so a notice is read for every length it can be cut to. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            var notices = await McpQueryTools.EventWindowNoticePrefixesAsync(
                dataService, QueryWindowRelation.LongQueryCompletions, resolved.ServerId, page.Select(r => r.EventTime).ToList(), requestedStart, windowEnd,
                "long_query_completions", newestFirst: false);

            var result = page
                .Select(r => new
                {
                    event_time = r.EventTime?.ToString("o"),
                    event_type = r.EventType,
                    duration_ms = r.DurationMicroseconds.HasValue ? r.DurationMicroseconds.Value / 1000.0 : (double?)null,
                    cpu_ms = r.CpuTimeMicroseconds.HasValue ? r.CpuTimeMicroseconds.Value / 1000.0 : (double?)null,
                    logical_reads = r.LogicalReads,
                    physical_reads = r.PhysicalReads,
                    writes = r.Writes,
                    row_count = r.RowCountValue,
                    result = r.Result,
                    database_name = r.DatabaseName,
                    object_name = r.ObjectName,
                    statement = McpHelpers.TruncateStatement(r.StatementText, 2000),
                    session_id = r.SessionId,
                    client_app_name = r.ClientAppName,
                    client_pid = r.ClientPid,
                    nt_username = r.NtUserName,
                    server_principal_name = r.ServerPrincipalName,
                    /* #5711: query_hash is NULL when the engine gave none (the trace's batch-level events carry 0); query_identity
                       is the key to group by: the real hash, else a fingerprint of the scrubbed statement text. */
                    query_hash = QueryHashIdentity.KnownHash(r.QueryHash),
                    query_identity = r.McpQueryIdentity,
                    tag = tagScope.TagOfHash(r.QueryHash)
                }).ToList();

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await dataService.GetLossRunsInWindowAsync(resolved.ServerId, LongQueryCompletionsCollector.Instance.Name, requestedStart, windowEnd);

            /* The slowest completions that fit the response budget: rows are left off the end whole, never cut, and every field that describes
               the page (the count, the span, the window notice) is that of the rows it kept. `truncated` is true for either cut, the row limit or the
               budget; budget_truncated is the budget alone, as on Darling's twin. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                return RingBufferLossAnswer.Attach(McpQueryTools.WithTagFilter(new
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
                    /* #5244: which database the page is limited to: the name for one, null for all (the twin of Darling's database_name echo). */
                    database_name = database,
                    /* #3541 A3: the page described as a page, on Darling's names. Under a duration RANKING the
                       two stamps bound the slowest runs, not the reach — the description says so. */
                    completions_returned = kept,
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "slowest first", "completions",
                            McpResponseBudget.RestRemedy(kept, page.Count, McpResponseBudget.ShorterWindows, new McpResponseBudget.ReadOnFilter("database_name", i => page[i].DatabaseName)))
                        : null,
                    oldest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.EventTime)),
                    newest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.EventTime)),
                    order = "duration_ms_desc",
                    completions = result.Take(kept)
                }, tagScope.Named), lossRuns, database != null);
            }

            return McpResponseBudget.FitPrefix(page.Count, Reply).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_long_query_completions", ex);
        }
    }
}
