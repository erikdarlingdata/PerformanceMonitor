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
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The session diagnostic-depth MCP tools — get_session_stats, get_active_queries, get_waiting_tasks —
/// served over Darling's Postgres store. Each tool body mirrors LITE's <c>McpSessionTools</c> /
/// <c>McpWaitTools</c> field-for-field (the store-faithful shape Darling's collector-mirror schema can
/// serve), keeping the tool names + parameter contracts. Reads flow through
/// <see cref="DarlingSessionReader"/> — STORED reads (no live monitored-server hit).
///
/// <para>
/// get_session_stats follows LITE's per-application shape (the store's <c>session_stats</c> table), not the
/// Dashboard's server-wide <c>session_summary_stats</c> summary — the two tools diverge and slices 1+2
/// follow Lite. get_waiting_tasks is a Lite-only tool (the Dashboard has no equivalent); it surfaces the
/// always-NULL <c>resource_description</c> exactly as Lite does.
/// </para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpSessionTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_session_stats"), Description("Gets connection and session statistics grouped by application. Shows connection counts, running/sleeping/dormant breakdown, and aggregate resource usage per application. LATEST IS A TIME: this reads the newest session snapshot, not a window, and captured_at is the instant it was collected - the connection counts are what was connected AT that stamp, not a peak or an average over anything.")]
    public static async Task<string> GetSessionStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var rows = await DarlingSessionReader.GetLatestSessionStatsAsync(postgres, resolved.ServerId, cancellationToken);
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "session_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "session_stats", cancellationToken)
                    ?? McpHelpers.Status("unavailable", "No session statistics available. The session collector may not have run yet.");

            var totalConnections = rows.Sum(r => r.ConnectionCount);
            var totalRunning = rows.Sum(r => r.RunningCount);
            var totalSleeping = rows.Sum(r => r.SleepingCount);
            var totalDormant = rows.Sum(r => r.DormantCount);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp. This was the
                   one of the four pre-vocabulary stamps the web surface READ by the old key (server-tabs.js'
                   SESSION_STATS "Collected" tile), which is what held all four out of the roster; the tile
                   moves with it in the same PR, so it is a cut-over and not an alias - see
                   DarlingMcpDataTools.GetServerProperties. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                summary = new
                {
                    total_connections = totalConnections,
                    total_running = totalRunning,
                    total_sleeping = totalSleeping,
                    total_dormant = totalDormant,
                    distinct_applications = rows.Count
                },
                applications = rows.Select(r => new
                {
                    program_name = r.ProgramName,
                    connections = r.ConnectionCount,
                    running = r.RunningCount,
                    sleeping = r.SleepingCount,
                    dormant = r.DormantCount,
                    total_cpu_time_ms = r.TotalCpuTimeMs,
                    total_logical_reads = r.TotalLogicalReads
                })
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_session_stats", ex);
        }
    }

    /// <summary>
    /// #4198: two things make get_active_queries' default call wide, not one dominant field the way
    /// get_deadlock_detail's deadlock_graph_xml is. This row has TWENTY-THREE fields, so the fixed columns
    /// alone (collection_time, every wait/blocking/memory field, login_name, host_name, program_name) run
    /// about 700 bytes/row before query_text is counted — 50 of them is already near the budget on an
    /// empty query_text. A busy production store's default call (limit 50, hours_back 1) measured 56,586
    /// bytes; a synthetic 50-row page shaped like a busy server (every optional field populated, a fifth of
    /// the rows carrying a long literal list) measured 81,489. So both come down: the default row limit to
    /// <see cref="DefaultLimit"/>, and query_text previews to <see cref="QueryTextPreviewLength"/>
    /// (<c>full_text</c> opts back in — #4198 renamed this from <c>full_query_text</c> to match
    /// <c>get_store_query_stats</c>' <c>full_text</c> and <c>get_deadlock_detail</c>'s <c>full_graph</c>,
    /// the shape those already use). <c>truncated</c> / <c>total_snapshots</c>
    /// already tell a caller who wants more to raise limit or narrow hours_back. The web viewer is not this
    /// budget's caller (#4198 lane W2): its <c>/api/read</c> mirror keeps the pre-#4198 2,000-character
    /// preview every caller got before this tool's default fell to 500, with the window-floor keys (#4966) to 400, and with the tempdb/log columns (#10350) to 300, through the internal overload below
    /// (the split #3897's trend tools use — one MCP-facing method, one budget-taking overload).
    /// </summary>
    private const int QueryTextPreviewLength = 300;

    /// <inheritdoc cref="QueryTextPreviewLength"/>
    private const int DefaultLimit = 25;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_active_queries"), Description("Active query snapshots in a window ending at as_of: text, wait, CPU, blocking, DOP, tempdb/log. database_name/blocking_only filter IN SQL: total_snapshots is the filtered count; truncated means over limit or the 32 KB budget (budget_truncated). wait_time_ms, dop, granted_query_memory_gb, open_transaction_count: null = zero or not applicable. Head blockers are never stripped (is_head_blocker); blocker_not_shown is not_captured, filtered, or past_page. Empty: no snapshot in the window, or none matching filters; not_collected (unfiltered only): engine can't run it. <<GUIDE>> query_text is a preview by default (query_text_truncated: true), pass full_text for the whole text. Gets active query snapshots captured from sys.dm_exec_requests. Shows what queries were running at each collection point: session ID, query text, wait type, CPU time, elapsed time, blocking info, DOP, and memory grants. Use hours_back to look at a specific time window: critical for finding what was running during a CPU spike or blocking event. EVERY FILTER IS PART OF THE QUERY: database_name, blocking_only and wait_type are applied in SQL before the page is cut, total_snapshots is the count of snapshot rows in the window that pass your filters, snapshots_returned is how many you got, and truncated says the filtered population held more than limit, raise limit or narrow hours_back when it is true (NEWEST CAPTURE FIRST, highest CPU first within a capture; oldest_returned_collection_time / newest_returned_collection_time bound the page). Applied in SQL, so total_snapshots counts the blocking population and truncated is measured against it. HEAD BLOCKERS ARE NEVER STRIPPED: a session another row in the same capture names as its blocker is on the page whatever its text (including a WAITFOR shell holding locks). is_head_blocker marks one that nothing blocks in turn: in a chain, only the top session has it. A victim whose blocker is NOT on the page says why in blocker_not_shown: not_captured (the blocker held no running request at that capture, an idle open transaction is the classic case; get_blocking has its input buffer from the blocked-process report), filtered (your database_name or wait_type filter excluded it), or past_page (it is in the filtered population but beyond limit). When the store did not cover the whole window, effective_start, window_truncated and truncation_note say where its data starts. A row waiting on a page latch (PAGELATCH_ or PAGEIOLATCH_) carries page_latch: page_kind names the fixed allocation and header pages by their page number (file header, PFS, GAM, SGAM, DCM, BCM, boot page) and calls every other page data or index page, which can still be an IAM or system table page; for a data or index page the indexes come from the statement's own stored plan, ranked by the daily index snapshot's page latch waits, with match saying exact (the plan names one index in that database), plan or inferred; an index the snapshot has no row for shows null latch_wait_ms and latch_wait_count. tempdb_current_mb, tran_log_used_mb, and tran_start_time are omitted when zero or null." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetActiveQueries(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of data to retrieve. Default 1.")] int hours_back = 1,
        [Description("Filter to one database, in SQL; a head blocker in ANOTHER database is then not on the page, and its victims say blocker_not_shown = filtered.")] string? database_name = null,
        [Description("Show only queries involved in blocking: rows with blocking_session_id > 0, plus the head blockers those rows name in the same capture.")] bool blocking_only = false,
        [Description("Only rows waiting on this wait type at capture, e.g. PAGEIOLATCH_SH: exact name, any case. Applied in SQL. A head blocker on another wait is then off the page (blocker_not_shown = filtered).")] string? wait_type = null,
        [Description("Maximum number of rows to return. Default 25 (down from 50, sized to fit the response budget). The page is bounded by limit, not hours_back: truncated says whether the window held more.")] int limit = DefaultLimit,
        [Description("Return each row's full query text instead of a 300-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadJoin.TagParameterDescription)] string? tag = null,
        [Description("One snapshot's rows: a collection_time exactly as this tool returned it. hours_back/as_of are then ignored. Not with snapshots_only.")] string? collection_time = null,
        [Description("Return the snapshot times (newest first, with row counts) instead of rows; limit caps them. Default false.")] bool snapshots_only = false,
        [Description(DarlingMcpLongQueryTools.IncludeMonitorDescription)] bool include_monitor = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetActiveQueries(postgres, server_name, hours_back, database_name, blocking_only, wait_type, limit,
            full_text ? null : QueryTextPreviewLength, as_of, logger, cancellationToken, tag, collection_time, snapshots_only, include_monitor, McpResponseBudget.DefaultBytes);

    /// <summary>
    /// get_active_queries under an explicit query-text preview length (#4198 lane W2): the MCP tool above
    /// passes <see cref="QueryTextPreviewLength"/>, or null when its full_text opt-in (#4198, renamed from
    /// full_query_text to match get_store_query_stats' full_text and the rest of the #4198 tools) asks for
    /// the whole text, and the web viewer's <c>/api/read</c> mirror passes 2000 (the pre-#4198 budget every
    /// caller got, sized for a page that redraws every 30 seconds rather than a model's context). One body,
    /// so the two surfaces differ only in preview length; null means no truncation at all, not "unbounded
    /// preview length" — the ternary below never truncates on a null budget.
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    internal static Task<string> GetActiveQueries(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? database_name, bool blocking_only, string? waitType,
        int limit, int? queryTextPreviewLength, string? as_of, ILogger? logger = null, CancellationToken cancellationToken = default, string? tag = null,
        string? collectionTime = null, bool snapshotsOnly = false, bool includeMonitor = false, int? responseByteBudget = McpResponseBudget.DefaultBytes) =>
    #pragma warning restore CA1068
        GetActiveQueries(postgres, server_name, hours_back, DatabaseFilter.One(database_name), blocking_only, waitType,
            limit, queryTextPreviewLength, as_of, logger, cancellationToken, tag, collectionTime, snapshotsOnly, includeMonitor, responseByteBudget);

    /// <summary>
    /// The same read over a SET of databases (#5245). The MCP tool and the web mirror pass <see cref="DatabaseFilter.One"/> of
    /// their one <c>database_name</c> until a later lane wires the list. <b>The name is no longer trimmed (#5245):</b> a blank
    /// name is <see cref="DatabaseFilter.All"/>, and every other name is compared exactly as given, so ' SalesDb' no longer
    /// finds <c>SalesDb</c>. The wait type is still trimmed (#5235). <paramref name="responseByteBudget"/> is the byte target the page is
    /// cut to, rows left off the end whole (the MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>); null keeps every row, as
    /// the web viewer's mirror does.
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    internal static async Task<string> GetActiveQueries(
        NpgsqlDataSource postgres, string? server_name, int hours_back, DatabaseFilter databases, bool blocking_only, string? waitType,
        int limit, int? queryTextPreviewLength, string? as_of, ILogger? logger = null, CancellationToken cancellationToken = default, string? tag = null,
        string? collectionTime = null, bool snapshotsOnly = false, bool includeMonitor = false, int? responseByteBudget = McpResponseBudget.DefaultBytes)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        /* #6302: one snapshot's rows, or the list of snapshots. A blank collection_time is none, as a blank wait_type is. */
        DateTime? snapshotAt = null;
        if (!string.IsNullOrWhiteSpace(collectionTime))
        {
            if (!DarlingMcpPlanTools.TryParseCollectionTime(collectionTime.Trim(), out var parsedAt))
                return McpHelpers.Refusal("collection_time", "Expected the collection_time exactly as get_active_queries returned it (ISO 8601, UTC).");
            if (snapshotsOnly)
                return McpHelpers.Refusal("snapshots_only", "collection_time reads one snapshot's rows and snapshots_only lists the snapshots: send one of them.");
            snapshotAt = parsedAt;
        }

        try
        {
            /* #5984: the query tag filter. A name no tag carries is an empty answer that says so; it never reads the store. */
            var tagFilter = await QueryTagReadJoin.ResolveAsync(postgres, tag, cancellationToken);
            if (tagFilter.Unknown)
            {
                return McpHelpers.Status("empty", QueryTagReadJoin.UnknownTagMessage(tagFilter.Requested!));
            }

            var now = windowEnd;
            /* #5245: the databases are a SET (DatabaseFilter), and a name is compared as given; it used to be trimmed here.
               The one-name echo and text below stay as they were, and two or more names say "the chosen databases". */
            var filter = databases.Describe();
            /* #5235: the wait filter is trimmed the same way, so a blank is none and the echo below names the value that was applied. */
            var waitFilter = string.IsNullOrWhiteSpace(waitType) ? null : waitType.Trim();

            /* #3541 A13: the filters ride INTO the read (see ActiveQueriesSql), and the read is asked for one
               row past the cap so truncation is OBSERVED on the filtered population rather than inferred from
               the page. total_snapshots is the SQL's COUNT(*) OVER () of that same population — the number
               used to be rows.Count of an unfiltered window read, a different population from the rows. */
            if (snapshotsOnly)
                return await SnapshotListAsync(postgres, resolved, hours_back, now, limit, databases, blocking_only, waitFilter, tagFilter, filter, includeMonitor, cancellationToken);

            /* #6302: one snapshot is the window (instant less one microsecond, instant]: collection_time is stored to the microsecond
               and the string it was read as carries that, so the window holds that capture alone, and every filter still rides the
               same statement. */
            var page = await DarlingSessionReader.GetActiveQueriesAsync(
                postgres, resolved.ServerId, snapshotAt?.AddTicks(-TimeSpan.TicksPerMicrosecond) ?? now.AddHours(-hours_back), snapshotAt ?? now, limit + 1, databases, blocking_only, waitFilter, tagFilter, includeMonitor, cancellationToken);
            var rows = page.Rows;

            if (snapshotAt != null && rows.Count == 0)
                return McpHelpers.Status(
                    "empty",
                    $"No active query rows on {resolved.DisplayName} at collection_time {snapshotAt.Value:o}"
                    + (!databases.IsAll || blocking_only || waitFilter != null ? " matched " + DescribeActiveQueryFilters(databases, blocking_only, waitFilter) : "")
                    + ". Read the snapshot times with snapshots_only." + MonitorLeftOutNote(includeMonitor));

            /* #4966: where the store's coverage of the window starts, in the three keys every window-floor tool writes. An answer
               with rows over a window of 90 minutes or less needs no probe; an empty one is always probed. */
            /* A snapshot read has no window of its own to cover (hours_back is ignored), so it asks for no coverage note. */
            var windowStart = snapshotAt != null ? now : now.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "query_snapshots", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "query_snapshots", emptyAnswer: rows.Count == 0, logger: logger, cancellationToken: cancellationToken);

            if (rows.Count == 0)
            {
                /* A filtered miss is not a collection miss: with the filters in the query, an empty page under
                   database_name, blocking_only or wait_type means the window held no snapshot matching them. */
                if (!databases.IsAll || blocking_only || waitFilter != null || tagFilter.Active)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status(
                        "empty",
                        $"No active query snapshots on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} matched "
                        + DescribeActiveQueryFilters(databases, blocking_only, waitFilter)
                        + (tagFilter.Active ? $" (query tag '{tagFilter.Requested}')" : "")
                        + ". The filters were applied in SQL over the whole window, so unfiltered snapshots may well exist: drop them to see what the window holds."
                        + MonitorLeftOutNote(includeMonitor),
                        notice.AsHints()), cancellationToken, windowStart, snapshotCollector: "query_snapshots");
                }

                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                    /* #10204: a collector with no run ever logged looked at nothing, so the empty answer is unavailable. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots",
                        await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status("empty", "No active query snapshots found in the requested time range." + MonitorLeftOutNote(includeMonitor), notice.AsHints()), cancellationToken, windowStart, snapshotCollector: "query_snapshots"), cancellationToken);
            }

            var truncated = rows.Count > limit;
            var shown = truncated ? rows.GetRange(0, limit) : rows;

            /* The page's own (capture, session) pairs, so a victim can say whether its blocker made the page. */
            var onPage = new HashSet<(DateTime, int)>(shown.Select(r => (r.CollectionTime, r.SessionId)));

            /* #9055: a page latch wait names its page in wait_resource. The page kind, and the indexes the row's own stored plan touches
               ranked by the daily index snapshot, are read from the store here, for the page's page latch rows only. */
            var pageLatch = await DarlingPageLatchReader.DescribeAsync(postgres, resolved.ServerId, shown, cancellationToken);

            var result = shown.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                session_id = r.SessionId,
                database_name = r.DatabaseName,
                status = r.Status,
                cpu_time_ms = r.CpuTimeMs,
                /* The engine's elapsed-time counter is a 32-bit int: a row at its ceiling is "at least this old", so both fields are null and the note says why. */
                elapsed_time_ms = ElapsedTimeCeiling.IsAtCeiling(r.TotalElapsedTimeMs) ? (long?)null : r.TotalElapsedTimeMs,
                elapsed_time_formatted = ElapsedTimeCeiling.IsAtCeiling(r.TotalElapsedTimeMs) ? null : r.ElapsedTimeFormatted,
                elapsed_time_note = ElapsedTimeCeiling.IsAtCeiling(r.TotalElapsedTimeMs) ? ElapsedTimeCeiling.Note : null,
                logical_reads = r.LogicalReads,
                reads = r.Reads,
                writes = r.Writes,
                wait_type = string.IsNullOrEmpty(r.WaitType) ? null : r.WaitType,
                wait_resource = string.IsNullOrEmpty(r.WaitResource) ? null : r.WaitResource,
                wait_time_ms = r.WaitTimeMs > 0 ? r.WaitTimeMs : (long?)null,
                blocking_session_id = r.BlockingSessionId > 0 ? r.BlockingSessionId : (int?)null,
                /* #3541 A13: the two blocking disclosures. is_head_blocker is why a WAITFOR row can be here;
                   blocker_not_shown names the ONE reason a victim's blocker is not, or is null when it is. */
                is_head_blocker = r.IsHeadBlocker && (r.BlockingSessionId <= 0 || r.BlockingSessionId == r.SessionId) ? true : (bool?)null,
                blocker_not_shown = BlockerNotShown(r, onPage),
                dop = r.Dop > 0 ? r.Dop : (int?)null,
                parallel_worker_count = r.ParallelWorkerCount > 0 ? r.ParallelWorkerCount : (int?)null,
                granted_query_memory_gb = r.GrantedQueryMemoryGb > 0 ? r.GrantedQueryMemoryGb : (double?)null,
                transaction_isolation_level = string.IsNullOrEmpty(r.TransactionIsolationLevel) ? null : r.TransactionIsolationLevel,
                open_transaction_count = r.OpenTransactionCount > 0 ? r.OpenTransactionCount : (int?)null,
                tempdb_current_mb = r.TempdbCurrentMb is > 0 ? r.TempdbCurrentMb : (double?)null,
                tran_log_used_mb = r.TranLogUsedMb is > 0 ? r.TranLogUsedMb : (double?)null,
                tran_start_time = McpHelpers.FormatUtcInstant(r.TranStartTimeUtc),
                percent_complete = r.PercentComplete > 0 ? r.PercentComplete : null,
                query_hash = string.IsNullOrEmpty(r.QueryHash) ? null : r.QueryHash,
                /* #5228: the plan key and its presence flags. request_id completes the row's natural key
                   (collection_time, session_id, request_id); the flags are written only when true and a null request_id is omitted
                   (the omit-false rule, applied per row below), and the XML itself is get_active_query_plan_xml's, on demand. */
                request_id = r.RequestId,
                has_query_plan = r.HasQueryPlan ? true : (bool?)null,
                has_live_query_plan = r.HasLiveQueryPlan ? true : (bool?)null,
                login_name = r.LoginName,
                host_name = r.HostName,
                program_name = r.ProgramName,
                query_text = queryTextPreviewLength.HasValue ? McpHelpers.TruncateStatement(r.QueryText, queryTextPreviewLength.Value) : r.QueryText,
                query_text_truncated = queryTextPreviewLength.HasValue && (r.QueryText?.Length ?? 0) > queryTextPreviewLength.Value
            }).ToList();

            var payload = new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor. Written only when the store did NOT cover the window (see below). No
                   effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart for the window
                   floor (McpPayloadContractCensusTests), so the reach is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                filters_applied = new
                {
                    database_name = filter,
                    blocking_only,
                    wait_type = waitFilter,
                },
                /* The FILTERED population's size, computed in SQL on the same statement as the rows. */
                total_snapshots = page.PopulationCount,
                snapshots_returned = result.Count,
                truncated,
                order = "collection_time_desc",
                /* #4966: where the page's rows stop describes the window the page covers, so it prints like
                   effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(shown[^1].CollectionTime),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(shown[0].CollectionTime),
                queries = result
            };

            /* The house omit-false rule: a covered window carries none of the three keys, so a default call stays inside
               McpResponseBudget.DefaultBytes (they cost ~110 bytes). A cut window carries all three, in place. A failed probe
               has no verdict (WindowTruncated is false), so it carries none either: the rows go out without the notice. */
            var node = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
            /* #5984 round 1: the tag is part of the population `total_snapshots` counts, so filters_applied names it (only when a tag was sent). */
            if (tagFilter.Named is { } sessionTagName && node["filters_applied"] is JsonObject appliedFilters)
            {
                appliedFilters["tag"] = sessionTagName;
            }

            if (snapshotAt != null) node["collection_time"] = collectionTime!.Trim();
            if (!notice.WindowTruncated)
            {
                node.Remove("effective_start");
                node.Remove("window_truncated");
                node.Remove("truncation_note");
            }

            /* #5228, #10350: JsonOptions writes a null as null, so the plan flags, a null request_id, and zero/null
               tempdb/log columns are dropped per row here, keeping default pages compact under the 32 KB response budget. */
            if (node["queries"] is JsonArray queryRows)
            {
                foreach (var row in queryRows.OfType<JsonObject>())
                {
                    foreach (var key in new[] { "request_id", "has_query_plan", "has_live_query_plan", "tempdb_current_mb", "tran_log_used_mb", "tran_start_time" })
                        if (row[key] is null) row.Remove(key);
                }

                /* #9055: the page latch answer, in place on the row it describes (the rows are in `shown`'s order). */
                for (var i = 0; i < shown.Count && i < queryRows.Count; i++)
                {
                    if (queryRows[i] is JsonObject pageRow && pageLatch.TryGetValue(DarlingPageLatchReader.Key(shown[i]), out var latchAnswer))
                        pageRow["page_latch"] = latchAnswer.ToJson();
                }

                /* #5984: the row's query tag, by its query_hash; an unmapped hash carries no `tag` member. */
                await QueryTagReadJoin.AttachAsync(postgres, resolved.ServerId, QueryTagReadJoin.HashKind, queryRows.OfType<JsonObject>(),
                    row => row["query_hash"]?.GetValue<string>(), cancellationToken);
            }

            /* The newest snapshot rows that fit the response budget: rows are left off the end whole, never cut, and every field that
               describes the page (the count, the span, each victim's blocker_not_shown) is that of the rows it kept. `truncated` is true
               for either cut, the row limit or the budget; budget_truncated is the budget alone. */
            if (responseByteBudget is not int budget)
            {
                return node.ToJsonString(McpHelpers.JsonOptions);
            }

            return McpResponseBudget.CapArray(
                node, "queries", "newest capture first", "snapshot rows",
                _ => "Pass as_of at oldest_returned_collection_time to read on from there, or narrow the page with database_name, wait_type or blocking_only.",
                budget, "budget_truncated", "budget_note",
                (kept, count) =>
                {
                    kept["snapshots_returned"] = count;
                    kept["truncated"] = truncated || count < shown.Count;
                    kept["oldest_returned_collection_time"] = McpHelpers.FormatEffectiveStart(shown[count - 1].CollectionTime);
                    kept["newest_returned_collection_time"] = McpHelpers.FormatEffectiveStart(shown[0].CollectionTime);

                    /* A victim whose blocker was cut from the page says past_page, not nothing. */
                    var keptOnPage = new HashSet<(DateTime, int)>(shown.Take(count).Select(r => (r.CollectionTime, r.SessionId)));
                    if (kept["queries"] is JsonArray keptRows)
                    {
                        for (var i = 0; i < keptRows.Count && i < shown.Count; i++)
                        {
                            if (keptRows[i] is JsonObject keptRow) keptRow["blocker_not_shown"] = BlockerNotShown(shown[i], keptOnPage);
                        }
                    }
                });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_active_queries", ex);
        }
    }

    /// <summary>
    /// get_active_queries with snapshots_only (#6302): the distinct capture instants in the window, newest first, each with the rows it
    /// holds under the filters. The row read's cap is on rows, so its page cannot name every snapshot a window holds; this is the
    /// list a picker is built from. <paramref name="limit"/> caps the snapshots, asked for one past so truncation is observed.
    /// </summary>
    private static async Task<string> SnapshotListAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, DateTime now, int limit, DatabaseFilter databases,
        bool blockingOnly, string? waitFilter, QueryTagFilter? tags, string? databaseEcho, bool includeMonitor, CancellationToken cancellationToken)
    {
        var page = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(
            postgres, resolved.ServerId, now.AddHours(-hoursBack), now, limit + 1, databases, blockingOnly, waitFilter, tags, includeMonitor, cancellationToken);
        if (page.Snapshots.Count == 0)
        {
            if (!databases.IsAll || blockingOnly || waitFilter != null)
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status(
                    "empty",
                    $"No active query snapshots on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} matched "
                    + DescribeActiveQueryFilters(databases, blockingOnly, waitFilter) + "." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots");
            return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                /* #10204: the snapshots_only list answers as the rows read does. */
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots",
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status("empty", "No active query snapshots found in the requested time range." + MonitorLeftOutNote(includeMonitor)), cancellationToken, now.AddHours(-hoursBack), snapshotCollector: "query_snapshots"), cancellationToken);
        }

        var truncated = page.Snapshots.Count > limit;
        var shown = truncated ? page.Snapshots.GetRange(0, limit) : page.Snapshots;
        return JsonSerializer.Serialize(new
        {
            server = resolved.DisplayName,
            hours_back = hoursBack,
            filters_applied = new { database_name = databaseEcho, blocking_only = blockingOnly, wait_type = waitFilter },
            /* The filtered population's snapshot count, from the same statement as the list. */
            total_snapshot_times = page.SnapshotCount,
            truncated,
            order = "collection_time_desc",
            snapshots = shown.Select(x => new { collection_time = McpHelpers.FormatUtcInstant(x.CollectionTime), row_count = x.RowCount }).ToList()
        }, McpHelpers.JsonOptions);
    }

    /// <summary>#7573: said on an empty answer so a quiet server whose only sessions are the monitor's does not read as "nothing was collected".</summary>
    private static string MonitorLeftOutNote(bool includeMonitor) =>
        includeMonitor ? "" : " The monitor's own statements are left out. Pass include_monitor=true to include them.";

    /// <summary>
    /// The one reason a victim's head blocker is not on the page, or null when it is (or the row is not a
    /// victim). Ordered from the reader's facts outward: never captured (no running request — the idle
    /// open-transaction case) beats filtered beats past the page, because each later reason presupposes the
    /// earlier one did not apply.
    /// </summary>
    private static string? BlockerNotShown(DarlingSessionReader.ActiveQueryRow row, HashSet<(DateTime, int)> onPage)
    {
        if (row.BlockingSessionId <= 0)
            return null;
        if (!row.BlockerInCapture)
            return "not_captured";
        if (!row.BlockerInPopulation)
            return "filtered";
        return onPage.Contains((row.CollectionTime, row.BlockingSessionId)) ? null : "past_page";
    }

    /// <summary>
    /// Names the active filters for the filtered-miss sentence, in the caller's own vocabulary, joined with " with ":
    /// database_name, then blocking_only, then wait_type (#5235). One database keeps the sentence it always had
    /// (database_name 'X'); two or more say "the chosen databases" (#5245). The database_name and blocking_only wording is
    /// byte-identical to what it was before the wait filter existed, and Lite's twin says the same.
    /// </summary>
    internal static string DescribeActiveQueryFilters(DatabaseFilter databases, bool blockingOnly, string? waitType = null)
    {
        var parts = new List<string>(3);
        switch (databases.Names.Count)
        {
            case 0:
                break;
            case 1:
                parts.Add($"database_name '{databases.Names[0]}'");
                break;
            default:
                parts.Add(DatabaseFilter.ManyDatabasesDescription);
                break;
        }
        if (blockingOnly)
            parts.Add("blocking_only");
        if (waitType != null)
            parts.Add($"wait_type '{waitType}'");
        return string.Join(" with ", parts);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_waiting_tasks"), Description("Gets recently captured waiting tasks (queries that were actively waiting on a resource at collection time) NEWEST CAPTURE FIRST, longest wait first within a capture. Shows session ID, wait type, duration, blocking session, and database. Complements get_wait_stats by showing individual waiting queries rather than aggregated stats. <<GUIDE>> ONE ROW PER SESSION AND WAIT TYPE in each capture: thread_count is the parallel threads rolled into it, and intra_query_parallelism true means some of those threads wait on their own query's other threads (a parallel query's exchange waits), which is not a blocker; blocking_session_id is only ever ANOTHER session. wait_duration_ms, resource_description and blocking_session_id are all the LONGEST-waiting thread's (never a mix), and blocking_session_ids lists every distinct blocker other than the session itself, only when the threads have more than one. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: tasks_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_collection_time / newest_returned_collection_time bound the page, under newest-first ordering the oldest stamp IS how far back this read reached, and one busy capture can fill the whole page by itself. Raise limit or narrow hours_back when truncated is true. When the store did not cover the whole window, effective_start, window_truncated and truncation_note say where its data starts. For a page latch wait (PAGELATCH_ or PAGEIOLATCH_), the page and the statement are in get_active_queries (wait_resource and page_latch), not here." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetWaitingTasks(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 1.")] int hours_back = 1,
        [Description("Maximum rows to return, newest capture first. Default 30. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 30,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(DarlingMcpLongQueryTools.IncludeMonitorDescription)] bool include_monitor = false,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetWaitingTasks(postgres, server_name, hours_back, limit, DatabaseFilter.One(database_name), as_of, logger, cancellationToken, include_monitor);

    /// <summary>
    /// #5244: <see cref="GetWaitingTasks(NpgsqlDataSource,string,int,int,string,ILogger,CancellationToken)"/> over a SET of
    /// databases. Snapshot rows: the list limits which rows are the population and the cap applies after it, so the page is the newest
    /// <paramref name="limit"/> of the chosen databases. Every one-name consumer on the empty path is list-aware: a filtered miss still
    /// asks whether the collector ever ran (so "never collected" stays <c>unavailable</c>, never an <c>empty</c> about databases nobody
    /// looked at) and otherwise says the CHOSEN databases had none, not that nothing was captured; the echoed <c>database_name</c> is the
    /// name for one database and "the chosen databases" for two or more.
    /// </summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    internal static async Task<string> GetWaitingTasks(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, DatabaseFilter databases, string? as_of,
        ILogger? logger = null, CancellationToken cancellationToken = default, bool includeMonitor = false)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The reader's LIMIT 500 was invisible, and the envelope stated no bound at all. */
            var rows = await DarlingSessionReader.GetWaitingTasksAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, databases, cancellationToken, includeMonitor);

            /* #4966: the window floor, as get_active_queries writes it (see there). */
            var windowStart = now.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "waiting_tasks", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "waiting_tasks", emptyAnswer: rows.Count == 0, logger: logger, cancellationToken: cancellationToken);
            /* #5244: a filtered miss is not a collection miss, but it is not a verdict on databases nobody read either: the collector
               question is asked first (never collected stays unavailable), and only then does the answer say the CHOSEN databases had
               none. The unfiltered sentence below is the one it always was. */
            if (rows.Count == 0 && !databases.IsAll)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", cancellationToken)
                    /* #10250: the collector's newest run recorded a named skip: that is the answer, as get_current_waits_trend gives it. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", cancellationToken)
                    /* #10250: then a collector with no run ever logged looked at nothing, so the empty answer is unavailable. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks",
                        await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status(
                            "empty",
                            $"No waiting tasks captured in the specified time range{DarlingMcpBlockingTools.ForChosenDatabases(databases)}. "
                            + "The filter was applied in SQL over the whole window, so waiting tasks of other databases may well exist; drop it to see what the window holds."
                            + MonitorLeftOutNote(includeMonitor),
                            notice.AsHints()), cancellationToken, windowStart, snapshotCollector: "waiting_tasks"), cancellationToken);
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", cancellationToken)
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks",
                        await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status("empty", "No waiting tasks captured in the specified time range." + MonitorLeftOutNote(includeMonitor), notice.AsHints()), cancellationToken, windowStart, snapshotCollector: "waiting_tasks"), cancellationToken);

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            var result = page.Select(r => new
            {
                session_id = r.SessionId,
                wait_type = r.WaitType,
                wait_duration_ms = r.WaitDurationMs,
                /* #5633 item 18: one row per session and wait type per snapshot. A parallel query's threads wait on their own
                   session's other threads; that is intra-query parallelism, not the session blocking itself, so it is flagged here
                   and never reported as a blocker. */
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

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3541 A3: the envelope was bare — server and rows, no window, no count, no bound. Now the
                   span requested, the page described as a page, and the span the page covers. */
                hours_back,
                /* #4966: the window floor, always present on a data answer; no effective_hours_back, for the reason given on get_active_queries. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5244: the name for one database, "the chosen databases" for two or more, null for all. After the three notice
                   keys, which stay right behind hours_back. */
                database_name = databases.Describe(),
                tasks_returned = page.Count,
                truncated,
                /* #4966: where the page's rows stop describes the window the page covers, so it prints like
                   effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(page.Min(r => r.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(page.Max(r => r.CollectionTime)),
                order = "collection_time_desc",
                tasks = result
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_waiting_tasks", ex);
        }
    }
}
