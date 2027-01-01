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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The blocking and deadlock MCP tools over Darling's Postgres store. Each mirrors Lite's <c>McpBlockingTools</c> field for
/// field, with the Dashboard's and Lite's tool names and parameters. Reads go through <see cref="DarlingBlockingReader"/>
/// (XE preferred, DMV fallback).
/// <para>get_blocking returns Lite's get_blocked_process_reports row shape. The Dashboard's <c>blocking_tree</c>,
/// <c>wait_time_sec</c> and <c>activity</c> have no Postgres column. get_blocking_deadlock_stats is not hosted: Darling has
/// no <c>blocking_deadlock_stats</c> aggregate table, and the delta and victim-wait columns have no raw source.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpBlockingTools
{
    /// <summary>
    /// #4198: get_blocking's default page was wide before either text column counted (~37 fields per row), so 30 rows of sub-2000-char
    /// SQL text measured 89,096 bytes, 2.7x the shared budget. The default row limit is 15, and blocked_sql_text and blocking_sql_text
    /// preview to <see cref="SqlTextPreviewLength"/> (150, as get_plan_corrections does), with <c>full_text</c> the opt-in to the whole text,
    /// as <c>get_store_query_stats</c> does. A <c>dedup_key</c> call already named one incident and always gets the whole text.
    /// </summary>
    public const int DefaultLimit = 15;

    /// <summary>See <see cref="DefaultLimit"/>'s doc comment.</summary>
    private const int SqlTextPreviewLength = 150;

    /// <summary>
    /// The web viewer's <c>/api/read</c> mirror passes this (#4198): a 2000-char cap keeps its page unchanged. It is not <c>full_text</c>
    /// because the web never showed more than 2000 chars, and passing true would grow its payload.
    /// </summary>
    public const int WebSqlTextPreviewLength = 2000;

    /// <summary>
    /// The databases a master target's counts skip because they are monitored as their own servers, or null when there is nothing to say:
    /// no registry, a target that is not an Azure SQL Database master, or a master with no siblings. Same resolver as the fleet card.
    /// </summary>
    internal static async Task<IReadOnlyList<string>?> SeparatelyMonitoredForAsync(
        NpgsqlDataSource postgres, MonitoredServerRegistryState? registryState, int serverId, CancellationToken cancellationToken,
        Func<int, CancellationToken, Task<IReadOnlyList<string>?>>? resolver = null)
    {
        if (registryState is null) return null;

        /* The note is a courtesy on top of the rows: the resolver opens a connection and reads server_properties,
           so a failure here must cost the note and never the tool's answer. */
        try
        {
            return resolver is null
                ? await DarlingWorker.AnalysisSeparatelyMonitoredDatabasesAsync(serverId, registryState.Read(), postgres, cancellationToken)
                : await resolver(serverId, cancellationToken);
        }
        catch when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_blocking"), Description("Blocked process report XE + DMV fallback events, newest first, window ends at as_of. not_collected wins if the engine can't run blocked_process_report; empty means none in the window, or none collected in it. limit caps ROWS, not hours_back: raise limit or move as_of back, not widen hours_back. dedup_key scans the whole window before limit, up to a stated ceiling (rows_examined/scan_truncated); a no-match answer is still empty. wait_time_ms is milliseconds; last_tran/last_batch stamps are de-skewed to event_time. budget_truncated: the 32 KB budget cut the page.<<GUIDE>>Gets blocking events captured by the blocked process report extended event (plus the always-on DMV blocking-snapshot fallback), NEWEST FIRST. Shows the blocked and blocking sessions, wait types, wait times, and query text for both. Use this first for a quick overview, then use get_blocked_process_xml for deep analysis of prolonged blocking. A row with self_wait true is a parallel query waiting on its own session (same spid on both sides), not blocking: it is listed and marked, and left out of get_blocking_trend, get_blocking_stats, get_daily_summary and the fleet counts; self_wait_count is how many the page holds. A row with has_report_xml false (a DMV snapshot) has no XML, so skip get_blocked_process_xml for it. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: hours_back is the window you ASKED for, events_returned is how many rows you GOT, truncated says the window held more than limit, and oldest_returned_event_time / newest_returned_event_time bound the page you are looking at. Because the page is a contiguous newest-first slice, oldest_returned_event_time IS how far back this read reached, on a server blocking steadily, a 24-hour request at the default limit is answered by the newest few minutes, and nothing in the rows themselves says so. When truncated is true, raise limit or move as_of back before drawing a conclusion about the window; widening hours_back cannot help, because the cap is on rows, not time. With dedup_key the read scans the window for the fingerprint BEFORE limit applies (so a matching incident is never lost to the cap), up to a stated scan ceiling: rows_examined is how many rows were fingerprinted and scan_truncated says whether the window held more than the scan could reach. Every timestamp here is UTC: event_time already was, and the six blocked_/blocking_ last_tran/last_batch stamps are de-skewed from the monitored server's local clock by this read, so comparing them against event_time to see whether a transaction predates the block is direct. blocked_sql_text/blocking_sql_text are a preview by default (*_truncated marks the cut rows): pass full_text for the whole text on every row; a dedup_key call always gets the whole text regardless of full_text. On a DMV-snapshot row (source 'DMV snapshot') the head blocker's evidence is stored too; an XE report row has blocking_open_transaction_count from the report itself (null on older rows) and the rest only when a DMV-snapshot row for the same sessions in the same minute was folded in, else null: blocking_login_time is when its session signed in (UTC, so a later kill can check it is the same session), blocking_last_request_end_time is when its last request ended (UTC; with blocking_status sleeping it is how long the head has been idle), blocking_open_transaction_count is its open transactions, and blocking_tran_log_bytes_used is the exact transaction log bytes those transactions have used, summed over every database (0 means it has written no log, so a kill rolls back nothing; null means no transaction row). dedup_key: Optional alert fingerprint (the alert's Dedup Key). When supplied, returns only the incident with that key: paste it straight from an alert or ticket instead of scanning the window. The key is scoped to the server's display name and the incident's involved objects. The fingerprint scan runs over the window BEFORE limit, up to the scan ceiling the payload reports as rows_examined / scan_truncated.")]
    public static Task<string> GetBlocking(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, newest first. Default 15. This is what bounds the page: read truncated to know whether the window held more.")] int limit = DefaultLimit,
        [Description("Optional alert fingerprint (the alert's Dedup Key). The key is scoped to the server's display name and the incident's involved objects. The fingerprint scan runs over the window BEFORE limit.")] string? dedup_key = null,
        [Description("Return each row's full blocked_sql_text/blocking_sql_text instead of a 150-character preview. Default false. A dedup_key call ignores this and always returns the full text.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetBlocking(postgres, server_name, hours_back, limit, dedup_key, full_text, as_of, DatabaseFilter.One(database_name), SqlTextPreviewLength, registryState, logger, cancellationToken, McpResponseBudget.DefaultBytes);

    /// <summary>
    /// get_blocking under an explicit <paramref name="sqlTextPreviewLength"/> (#4198): the MCP tool passes its own default (a
    /// dedup_key or full_text call passes through to the whole text), and the web viewer's <c>/api/read</c> mirror passes
    /// <see cref="WebSqlTextPreviewLength"/> so its page does not change.
    /// </summary>
    #pragma warning disable CA1068 // responseByteBudget trails the token on purpose; putting it before would shift every positional caller
    internal static Task<string> GetBlocking(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? dedup_key, bool full_text, string? as_of, int sqlTextPreviewLength,
        MonitoredServerRegistryState? registryState = null, ILogger? logger = null, CancellationToken cancellationToken = default,
        int? responseByteBudget = McpResponseBudget.DefaultBytes) =>
    #pragma warning restore CA1068
        GetBlocking(postgres, server_name, hours_back, limit, dedup_key, full_text, as_of, DatabaseFilter.All, sqlTextPreviewLength, registryState, logger, cancellationToken, responseByteBudget);

    /// <summary>
    /// get_blocking over a set of databases (#5244): empty <paramref name="databases"/> (<see cref="DatabaseFilter.All"/>) is
    /// every database, else both arms filter before the fingerprint scan and <paramref name="limit"/>. The empty answer and a
    /// dedup_key miss say "for the chosen databases" and keep the <c>empty</c> status. <paramref name="responseByteBudget"/>
    /// is the page's byte target, rows cut whole (the MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>).
    /// Null keeps every row, as the web viewer's mirror does.
    /// </summary>
    #pragma warning disable CA1068 // responseByteBudget trails the token on purpose; putting it before would shift every positional caller
    internal static async Task<string> GetBlocking(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? dedup_key, bool full_text, string? as_of,
        DatabaseFilter databases, int sqlTextPreviewLength,
        MonitoredServerRegistryState? registryState = null, ILogger? logger = null, CancellationToken cancellationToken = default,
        int? responseByteBudget = McpResponseBudget.DefaultBytes)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveWithFingerprintNameAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            var filtering = !DarlingIncidentFingerprint.NoFilter(dedup_key);

            /*
                #3541 A3: the cap is the CALLER'S, and truncation is OBSERVED rather than inferred.

                The reader used to cap at 200 rows newest-first whatever `limit` said, and this tool then
                took `limit` of those and published the 200 as `total_events`. Two lies in one payload: the
                count was neither the window's total nor the page's, and a 24-hour request on a server
                blocking steadily was answered from its newest few minutes with nothing saying so. Fetching
                limit + 1 and reading the extra row as the signal is the pattern get_collection_log and
                get_query_heatmap already use; comparing count to the cap cannot tell a window holding
                exactly `limit` events from one holding more.

                Under a dedup_key the fetch is the FINGERPRINT SCAN, not the page: #2159's promise is that
                the filter runs over the window before `limit`, and the hidden 200-row cap was quietly
                breaking it for every incident older than the newest 200 rows. The scan is bounded by a
                STATED ceiling, over-fetched by one for the same reason, so the no-match answer can say the
                scan ran out rather than implying the window was searched.
            */
            var fetch = filtering ? DarlingBlockingReader.FingerprintScanCeiling + 1 : limit + 1;
            var rows = await DarlingBlockingReader.GetRecentBlockedProcessReportsAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, fetch, databases, cancellationToken);
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", cancellationToken)
                    /* #4966: an empty answer over a window the store may not reach back to is not a true negative, so the window keys
                       ride on it under hints. The page is fed by two collectors, so the probe is both (the earlier of the two). */
                    ?? await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyEvents($"No blocking events found in this window{ForChosenDatabases(databases)}",
                        /* #9518: a server whose 'blocked process threshold (s)' is 0 raises no report, so the report collector reads
                           nothing there. The answer stays empty when the DMV blocking snapshots covered the window (they looked and
                           found nothing), and a hint names the threshold so the reader knows which of the two collectors answered. */
                        /* #8146: the loss of the blocked-process-report collector's runs rides beside the window keys (the DMV collector has no ring buffer). */
                        await DarlingMcpWindowNotice.ReadEventAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, BlockingPageSources, resolved.ServerName, windowStart, now, cancellationToken),
                            null, windowStart, now, BlockingPageTables, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                            watched: DarlingMcpWindowNotice.WatchedBy(postgres, resolved.ServerName, windowStart, now, logger, cancellationToken, "blocked_process_report", "dmv_blocking_snapshot")), now,
                            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowStart, now, cancellationToken), !databases.IsAll,
                            await BlockedProcessReportsOffReader.ReadAsync(postgres, resolved.ServerId, windowStart, now, McpCommandDeadlines.ReadSeconds, cancellationToken),
                            await DarlingRuntimePrecondition.IsCloudSqlAsync(postgres, resolved.ServerId, cancellationToken)), cancellationToken, windowStart);

            var scanTruncated = filtering && rows.Count > DarlingBlockingReader.FingerprintScanCeiling;
            if (scanTruncated) rows = rows.Take(DarlingBlockingReader.FingerprintScanCeiling).ToList();

            /* #2159: fingerprint the WHOLE scan, then filter, then cap. Capping first would let `limit`
               discard the very incident the key names — the caller asked for one specific incident, not for
               the newest `limit` rows that happen to include it. Without a key the scan IS the page plus its
               one sentinel row, so the keys computed here are the ones the page emits. */
            var examined = rows.Count;
            var events = rows.Select(r => new BlockingIncidentGrouper.BlockedEvent(
                r.DatabaseName, r.ContentiousObject, r.BlockedSqlText, r.BlockingSqlText,
                r.WaitTimeMs, r.LockMode)).ToList();
            var keys = DarlingIncidentFingerprint.BlockingKeys(resolved.FingerprintName, events);
            /* A server whose display name is its host started sending its store id in the key; a key from
               before that change still names the same incident, so it matches too. */
            var legacyKeys = resolved.LegacyFingerprintName is null || !filtering
                ? null
                : DarlingIncidentFingerprint.BlockingKeys(resolved.LegacyFingerprintName, events);

            if (filtering)
            {
                var wanted = DarlingIncidentFingerprint.NormalizeKey(dedup_key);
                var kept = rows.Where((_, i) => keys[i] == wanted || legacyKeys?[i] == wanted).ToList();
                /* A dedup_key miss stays bare: Lite's tools have no dedup_key, so there is no twin answer to match, and the miss is about one named incident, not about where the store's data starts. */
                if (kept.Count == 0)
                    return McpHelpers.Status("empty", DarlingIncidentFingerprint.NoMatchMessage(
                        "blocking events", dedup_key!, resolved.FingerprintName, examined)
                        + ChosenDatabasesScanClause(databases)
                        + ScanCeilingClause(scanTruncated));

                keys = kept.Select(r => wanted).Cast<string?>().ToList();
                rows = kept;
            }

            /* The page: `limit` rows of whatever survived, and the row past it is the truncation signal.
               Under a key this is "more matching rows than limit"; without one it is "more rows in the
               window than limit" — the same field, and both sentences are true of what it measures. */
            var truncated = rows.Count > limit;
            var page = rows.Take(limit).ToList();

            /* #5236: which of the page's rows carry a stored plan, read for those rows only. The list read does not project the plan
               columns (a compressed chunk decompresses a named column for every batch the list scans); this is one keyed statement. */
            await DarlingBlockingReader.ReadBlockedPlanFlagsAsync(postgres, resolved.ServerId, page, cancellationToken);

            /* #4966: where the store's data starts for the window. An event list, so the floor is the earlier of the coverage probe and
               the oldest event the page shows (a first run of a collector can store events from before itself). The
               page is fed by two collectors (XE reports and DMV snapshots), so the probe is both and the earlier wins, as the viewer's grid does.
               The response budget can leave the oldest events off the page, so a notice is read for every length it can be cut to. */
            var notices = await DarlingMcpWindowNotice.ReadEventPrefixesAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, BlockingPageSources, resolved.ServerName, windowStart, now, cancellationToken),
                page.Select(r => r.EventTime).ToList(), windowStart, now, BlockingPageTables, logger: logger, cancellationToken: cancellationToken);

            /* #4198: filtering (a dedup_key) already narrowed the page to one named incident, so that call
               is exempt from the preview cut — see SqlTextPreviewLength's doc comment. */
            var showFullText = full_text || filtering;

            var separate = await SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken);

            var result = page.Select((r, i) => new
            {
                event_time = McpHelpers.FormatUtcInstant(r.EventTime),
                source = r.Source,
                database_name = r.DatabaseName,
                blocked_spid = r.BlockedSpid,
                blocked_ecid = r.BlockedEcid,
                blocking_spid = r.BlockingSpid,
                blocking_ecid = r.BlockingEcid,
                wait_time_ms = r.WaitTimeMs,
                wait_resource = r.WaitResource,
                /* A lock mode or statement the report did not carry is stored as an empty string and answered as null, like contentious_object. */
                lock_mode = string.IsNullOrEmpty(r.LockMode) ? null : r.LockMode,
                contentious_object = string.IsNullOrEmpty(r.ContentiousObject) ? null : r.ContentiousObject,
                blocked_status = r.BlockedStatus,
                blocked_isolation_level = r.BlockedIsolationLevel,
                blocked_log_used = r.BlockedLogUsed,
                blocked_transaction_count = r.BlockedTransactionCount,
                blocked_client_app = r.BlockedClientApp,
                blocked_host_name = r.BlockedHostName,
                blocked_login_name = r.BlockedLoginName,
                blocked_sql_text = string.IsNullOrEmpty(r.BlockedSqlText) ? null : showFullText ? r.BlockedSqlText : McpHelpers.TruncateStatement(r.BlockedSqlText, sqlTextPreviewLength),
                blocked_sql_text_truncated = !showFullText && r.BlockedSqlText != null && r.BlockedSqlText.Length > sqlTextPreviewLength,
                blocking_status = r.BlockingStatus,
                blocking_isolation_level = r.BlockingIsolationLevel,
                blocking_client_app = r.BlockingClientApp,
                blocking_host_name = r.BlockingHostName,
                blocking_login_name = r.BlockingLoginName,
                blocking_sql_text = string.IsNullOrEmpty(r.BlockingSqlText) ? null : showFullText ? r.BlockingSqlText : McpHelpers.TruncateStatement(r.BlockingSqlText, sqlTextPreviewLength),
                blocking_sql_text_truncated = !showFullText && r.BlockingSqlText != null && r.BlockingSqlText.Length > sqlTextPreviewLength,
                blocked_transaction_name = r.BlockedTransactionName,
                blocking_transaction_name = r.BlockingTransactionName,
                blocked_last_tran_started = McpHelpers.FormatUtcInstant(r.BlockedLastTranStartedUtc),
                blocking_last_tran_started = McpHelpers.FormatUtcInstant(r.BlockingLastTranStartedUtc),
                blocked_last_batch_started = McpHelpers.FormatUtcInstant(r.BlockedLastBatchStartedUtc),
                blocking_last_batch_started = McpHelpers.FormatUtcInstant(r.BlockingLastBatchStartedUtc),
                blocked_last_batch_completed = McpHelpers.FormatUtcInstant(r.BlockedLastBatchCompletedUtc),
                blocking_last_batch_completed = McpHelpers.FormatUtcInstant(r.BlockingLastBatchCompletedUtc),
                /* #5632: the head blocker's evidence, from the DMV snapshot; an XE report row has it only when a same-minute DMV row for the pair was folded into it. */
                blocking_login_time = McpHelpers.FormatUtcInstant(r.BlockingLoginTimeUtc),
                blocking_last_request_end_time = McpHelpers.FormatUtcInstant(r.BlockingLastRequestEndTimeUtc),
                blocking_open_transaction_count = r.BlockingOpenTransactionCount,
                blocking_tran_log_bytes_used = r.BlockingTranLogBytesUsed,
                blocked_priority = r.BlockedPriority,
                blocking_priority = r.BlockingPriority,
                has_report_xml = r.HasReportXml,
                /* #10168: a parallel query waiting on its own session. Listed, not dropped, and marked by the rule the counting reads filter with. */
                self_wait = r.SelfWait,
                /* #5236: which of the row's two stored plans exist, for the web grid's plan buttons (the XML itself is
                   get_blocking_plan_xml's, on demand). Written only when true: a false is a null here and the per-row strip
                   below drops it, so a row with no plan carries neither key. */
                has_blocked_plan = r.HasBlockedPlan ? true : (bool?)null,
                has_blocking_plan = r.HasBlockingPlan ? true : (bool?)null,
                dedup_key = keys[i]
            }).ToList();

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowStart, now, cancellationToken);

            /* The newest events that fit the response budget: events are left off the end whole, never cut, and every field that describes
               the page (the count, the span, the window notice) is that of the events it kept. `truncated` is true for either cut, the
               row limit or the budget; budget_truncated is the budget alone. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                var json = WithoutNullPlanFlags(new
                {
                    server = resolved.DisplayName,
                    /* The span REQUESTED. Kept under its shipped name, and no longer the only span on the page. */
                    hours_back,
                    /* #4966: where the store's data starts, always present on a data answer (false and null when the store covered the
                       window). No effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                       for the window floor. A failed coverage probe leaves the three off (see the return below). */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    /* #5244: which databases the page is limited to: the name for one, "the chosen databases" for two or more, null for all. */
                    database_name = databases.Describe(),
                    dedup_key = filtering ? DarlingIncidentFingerprint.NormalizeKey(dedup_key) : null,
                    /*
                        #3541 A3: `total_events` is gone. It was the reader's capped row count — neither the
                        window's total nor the page's — under a name that promised the first. What is published
                        now is what was measured: how many rows this page holds, whether the window held more,
                        and the time span the page actually covers. Newest-first makes the page a contiguous
                        slice of the window's tail, so oldest_returned_event_time IS the reach of this read —
                        the #3287 figure, and the field a caller has to read before believing that a quiet page
                        describes a quiet window. Under a dedup_key the page is the matching rows and the two
                        stamps bound the INCIDENT rather than the reach; the scan fields below carry the reach.
                    */
                    events_returned = kept,
                    /* #10168: how many of the kept rows are self-waits, so a page of them does not read as blocking the counting reads call quiet. */
                    self_wait_count = page.Take(kept).Count(r => r.SelfWait),
                    truncated = truncated || kept < page.Count,
                    budget_truncated = kept < page.Count,
                    budget_note = kept < page.Count
                        ? McpResponseBudget.PageCutNote(page.Count, kept, "newest first", "blocking events",
                            McpResponseBudget.ReadOnRemedy(page.Select(r => (DateTime?)r.EventTime).ToList(), kept, "oldest_returned_event_time", "blocking events",
                                null,
                            new McpResponseBudget.ReadOnFilter("database_name", i => page[i].DatabaseName)))
                        : null,
                    /* Min/Max over the rows rather than rows[0] / rows[^1]: those coincide only under time
                       ordering, and a dedup_key page is the matching rows rather than a contiguous slice.
                       Enumerable.Min over DateTime? skips nulls and yields null for a page with no stamps. */
                    oldest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.EventTime)),
                    newest_returned_event_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.EventTime)),
                    order = "event_time_desc",
                    /* The fingerprint scan, stated only when one ran: how many window rows were fingerprinted
                       and whether the window held more than the scan could reach. Null rather than 0 without a
                       key, because no scan was made — 0 would read as "a scan found nothing". */
                    rows_examined = filtering ? examined : (int?)null,
                    scan_truncated = filtering ? scanTruncated : (bool?)null,
                    events = result.Take(kept),
                    separately_monitored_note = separate is null ? null : AzureMasterScope.SeparatelyMonitoredListNote,
                    separately_monitored_databases = separate
                }, "events", "has_blocked_plan", "has_blocking_plan");

                /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
                return RingBufferLossAnswer.Attach(notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json, lossRuns, !databases.IsAll);
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_blocking", ex);
        }
    }

    /// <summary>
    /// The collector tables get_blocking's page is fed by (#4966): the XE blocked process reports and the always-on DMV blocking
    /// snapshots. The probe is always both, and <see cref="DataWindowFloor.GetAsync"/> answers the earlier of the two, as the viewer does,
    /// since a page of XE rows can still have dropped older DMV rows to <c>limit</c>. Both are table sources, not <c>ForCollectorRuns</c>:
    /// the purge edge is the tables' (30 days), where the run log's is 60.
    /// </summary>
    private static readonly DataWindowFloor.Source[] BlockingPageSources =
        [DataWindowFloor.Source.ForCollectorTable("blocked_process_reports"), DataWindowFloor.Source.ForCollectorTable("dmv_blocking_snapshots")];

    /// <summary>An event read's empty answer (#12948, #13034): only a range watched to its end that lost no events says plainly that nothing was found in it.</summary>
    private static string EmptyEvents(
        string factual, McpWindowNotice notice, DateTime endUtc, RingBufferLossNote.LossWindow? loss = null, bool databaseFiltered = false, bool reportsOff = false, bool isCloudSql = false) =>
        McpHelpers.Status(
            "empty",
            notice.QuietUnlessCut(
                factual: factual,
                coveredClaim: loss is { } claimed ? ", but " + RingBufferLossAnswer.Claim(claimed) + "." : ".",
                tail: notice.WindowTruncated && loss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : ""),
            BlockedProcessThresholdOffNote.WithHint(RingBufferLossAnswer.WithLoss(notice.AsHints(), loss, databaseFiltered), reportsOff, endUtc, isCloudSql));

    /// <summary>The table names <see cref="BlockingPageSources"/> probes, as the truncation note names them.</summary>
    private const string BlockingPageTables = "blocked_process_reports and dmv_blocking_snapshots";

    /// <summary>
    /// What a database selection adds to an empty answer's sentence (#5244): nothing for every database, " for the database X" for one,
    /// and " for the chosen databases" for two or more (<see cref="DatabaseFilter.Describe"/>). It says nothing about the rest.
    /// </summary>
    internal static string ForChosenDatabases(DatabaseFilter databases) =>
        databases.Describe() switch
        {
            null => string.Empty,
            DatabaseFilter.ManyDatabasesDescription => " for " + DatabaseFilter.ManyDatabasesDescription,
            var one => " for the database " + one,
        };

    /// <summary>
    /// The sentence a dedup_key miss carries under a database selection (#5244): the fingerprint scan ran over the chosen databases'
    /// events only, so an incident whose events are in another database cannot match. Empty for every database.
    /// </summary>
    private static string ChosenDatabasesScanClause(DatabaseFilter databases) =>
        databases.IsAll
            ? string.Empty
            : $" The scan was limited to the events{ForChosenDatabases(databases)}, so an incident whose events are in another database is not in it.";

    /// <summary>
    /// The sentence appended to a no-match answer when the fingerprint scan hit <see cref="DarlingBlockingReader.FingerprintScanCeiling"/>.
    /// Empty otherwise, so <see cref="DarlingIncidentFingerprint.NoMatchMessage"/> stays unchanged for a scan that covered the window.
    /// </summary>
    private static string ScanCeilingClause(bool scanTruncated) =>
        scanTruncated
            ? $" The window held MORE rows than the {DarlingBlockingReader.FingerprintScanCeiling}-row fingerprint scan could reach, so this is not proof the incident is absent from the window: anchor as_of at the alert time with a narrow hours_back and retry."
            : string.Empty;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_deadlocks"), Description("Deadlocks with victim process info, newest first, window ends at as_of. Use get_deadlock_detail for the graph XML. not_collected wins if the engine can't run deadlocks; then precondition names a fixable gap; else empty means none in the window, or none collected in it. limit caps ROWS, not hours_back: truncated true means raise limit or move as_of back, not widen hours_back. budget_truncated: the 32 KB budget cut the page. Darling: dedup_key scans the whole window before limit, up to a stated ceiling (rows_examined/scan_truncated); a no-match answer is still empty. <<GUIDE>> Gets recent deadlock events with victim process info, NEWEST FIRST. Deadlocks occur when two or more sessions permanently block each other. Use get_deadlock_detail for the full deadlock graph XML. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: deadlocks_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_deadlock_time / newest_returned_deadlock_time bound the page, under the newest-first ordering the oldest stamp IS how far back this read reached, so a truncated page says nothing about the earlier part of the window. Raise limit or move as_of back when truncated is true; widening hours_back cannot help, because the cap is on rows. With dedup_key the fingerprint scan runs over the window BEFORE limit, up to a stated ceiling (rows_examined / scan_truncated). dedup_key: Optional alert fingerprint (the alert's Dedup Key). When supplied, returns only the incident with that key: paste it straight from an alert or ticket instead of scanning the window. The key is scoped to the server's display name and the incident's involved objects. The fingerprint scan runs over the window BEFORE limit, up to the scan ceiling the payload reports as rows_examined / scan_truncated. database_name: the database the deadlock is recorded under: the event's own database on an Azure SQL Database master target, otherwise the capture database on Azure, or the victim's database. A cross-database deadlock lists every database in get_deadlock_detail's graph." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetDeadlocks(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, newest first. Default 20. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 20,
        [Description("Optional alert fingerprint (the alert's Dedup Key). The key is scoped to the server's display name and the incident's involved objects. The fingerprint scan runs over the window BEFORE limit.")] string? dedup_key = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetDeadlocks(postgres, server_name, hours_back, limit, dedup_key, as_of, registryState, logger, cancellationToken, McpResponseBudget.DefaultBytes);

    /// <summary>
    /// get_deadlocks under an explicit response byte target: the MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>, and the page
    /// leaves rows off the end whole when they do not fit it; the web viewer's <c>/api/read</c> mirror passes null and keeps every row.
    /// </summary>
    #pragma warning disable CA1068 // responseByteBudget trails the token on purpose; the MCP entry above is the same list without it
    internal static async Task<string> GetDeadlocks(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? dedup_key, string? as_of,
        MonitoredServerRegistryState? registryState, ILogger? logger, CancellationToken cancellationToken, int? responseByteBudget)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveWithFingerprintNameAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            var filtering = !DarlingIncidentFingerprint.NoFilter(dedup_key);

            /* #3541 A3: see get_blocking — the caller's limit + 1 as the page fetch, the stated scan ceiling
               + 1 as the fingerprint fetch, and the extra row in either case as the observed signal. The
               reader's own cap was 50 here, which a caller asking for 100 deadlocks never saw. */
            var fetch = filtering ? DarlingBlockingReader.FingerprintScanCeiling + 1 : limit + 1;
            var rows = await DarlingBlockingReader.GetRecentDeadlocksAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, fetch, cancellationToken: cancellationToken);
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", cancellationToken)
                    /* #2546: capability first (permanent), then the runtime precondition (fixable), then the
                       read's own miss. A deadlock capture whose XE session is gone records SESSION_MISSING
                       and then returns zero rows forever, which is byte-identical to a server that simply
                       did not deadlock — the one answer nobody should be given without being told. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", (windowStart, windowEnd), cancellationToken)
                    /* #10250: no run of the collector ever logged is not an all-clear, so it is `unavailable`, not the healthy empty below; an
                       offline server's answer still comes first (NeverRanAsync leaves anything but an empty answer alone). Lite's twin. */
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks",
                    /* #4966: the window keys ride on an empty answer under hints; not_collected and the precondition stay bare. */
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyEvents("No deadlocks found in this window",
                        /* #8146: the deadlock collector's ring-buffer loss rides beside the window keys. */
                        await DarlingMcpWindowNotice.ReadEventAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, windowStart, now, cancellationToken),
                            null, windowStart, now, "deadlocks", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "deadlocks", resolved.ServerName, windowStart, now, logger, cancellationToken)), now,
                            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, DeadlocksCollector.Instance.Name, windowStart, now, cancellationToken)), cancellationToken, windowStart), cancellationToken);

            var scanTruncated = filtering && rows.Count > DarlingBlockingReader.FingerprintScanCeiling;
            if (scanTruncated) rows = rows.Take(DarlingBlockingReader.FingerprintScanCeiling).ToList();

            /* #2159: see get_blocking — fingerprint the scan, filter, then cap. */
            var examined = rows.Count;
            var keys = DarlingIncidentFingerprint.DeadlockKeys(
                resolved.FingerprintName, rows.Select(r => r.DeadlockGraphXml));
            var legacyKeys = resolved.LegacyFingerprintName is null || !filtering
                ? null
                : DarlingIncidentFingerprint.DeadlockKeys(resolved.LegacyFingerprintName, rows.Select(r => r.DeadlockGraphXml));

            if (filtering)
            {
                var wanted = DarlingIncidentFingerprint.NormalizeKey(dedup_key);
                var kept = rows.Where((_, i) => keys[i] == wanted || legacyKeys?[i] == wanted).ToList();
                /* A dedup_key miss stays bare: Lite's tools have no dedup_key, so there is no twin answer to match, and the miss is about one named incident, not about where the store's data starts. */
                if (kept.Count == 0)
                    return McpHelpers.Status("empty", DarlingIncidentFingerprint.NoMatchMessage(
                        "deadlocks", dedup_key!, resolved.FingerprintName, examined)
                        + ScanCeilingClause(scanTruncated));

                keys = kept.Select(r => wanted).Cast<string?>().ToList();
                rows = kept;
            }

            var truncated = rows.Count > limit;
            var page = rows.Take(limit).ToList();

            /* #5236: the victim-plan flag for the page's rows only (see get_blocking). */
            await DarlingBlockingReader.ReadVictimPlanFlagsAsync(postgres, resolved.ServerId, page, cancellationToken);

            /* #4966: an event list, so the floor is the earlier of the coverage probe and the oldest deadlock the page shows. The response
               budget can leave the oldest deadlocks off the page, so a notice is read for every length it can be cut to. */
            var notices = await DarlingMcpWindowNotice.ReadEventPrefixesAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, windowStart, now, cancellationToken),
                page.Select(r => r.DeadlockTime).ToList(), windowStart, now, "deadlocks", logger: logger, cancellationToken: cancellationToken);

            var separate = await SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken);

            var result = page.Select((r, i) => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                deadlock_time = McpHelpers.FormatUtcInstant(r.DeadlockTime),
                database_name = r.DatabaseName,
                victim_process_id = r.VictimProcessId,
                victim_sql_text = McpHelpers.TruncateStatement(r.VictimSqlText, 2000),
                process_summary = r.ProcessSummary,
                has_deadlock_xml = r.HasDeadlockXml,
                /* #5236: whether the victim's plan is stored, for the web grid's plan button (the XML is
                   get_deadlock_plan_xml's). Written only when true, as get_blocking's plan flags are. */
                has_victim_plan = r.HasVictimPlan ? true : (bool?)null,
                dedup_key = keys[i]
            }).ToList();

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, DeadlocksCollector.Instance.Name, windowStart, now, cancellationToken);

            /* The newest deadlocks that fit the response budget: rows are left off the end whole, never cut, and every field that describes
               the page (the count, the span, the window notice) is that of the rows it kept. `truncated` is true for either cut, the row
               limit or the budget; budget_truncated is the budget alone. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                var json = WithoutNullPlanFlags(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* #4966: where the store's data starts, always present on a data answer (false and null when the store covered the
                       window). No effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                       for the window floor. A failed coverage probe leaves the three off (see the return below). */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    dedup_key = filtering ? DarlingIncidentFingerprint.NormalizeKey(dedup_key) : null,
                    /* #3541 A3: the page described as a page — see get_blocking for why `total_deadlocks` went.
                       The ORDER BY is deadlock_time, so the bounds are on that stamp rather than collection_time,
                       and a deadlock whose stamp did not parse (null) is skipped by Min/Max rather than read as
                       the epoch. */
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
                    rows_examined = filtering ? examined : (int?)null,
                    scan_truncated = filtering ? scanTruncated : (bool?)null,
                    deadlocks = result.Take(kept),
                    separately_monitored_note = separate is null ? null : AzureMasterScope.SeparatelyMonitoredListNote,
                    separately_monitored_databases = separate
                }, "deadlocks", "has_victim_plan");

                /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
                return RingBufferLossAnswer.Attach(notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json, lossRuns);
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_deadlocks", ex);
        }
    }

    /// <summary>
    /// Serializes a list payload with <see cref="McpHelpers.JsonOptions"/> and drops the named plan-flag keys from every row of
    /// <paramref name="rowsKey"/> where they are null (#5236), so a <c>b ? true : (bool?)null</c> flag does not put <c>"has_x": null</c>
    /// on every row. Per row and per named key, never a global null strip: <c>dedup_key</c>, <c>rows_examined</c> and
    /// <c>scan_truncated</c> are null on purpose.
    /// </summary>
    private static string WithoutNullPlanFlags(object payload, string rowsKey, params string[] flagKeys)
    {
        var node = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        if (node[rowsKey] is JsonArray rows)
        {
            foreach (var row in rows.OfType<JsonObject>())
            {
                foreach (var key in flagKeys)
                {
                    if (row[key] is null) row.Remove(key);
                }
            }
        }

        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #4198: deadlock_graph_xml is the wide field here (a busy store's default call, limit 5, measured 120,454 bytes). It is previewed to
    /// this length per graph at default (<c>full_graph: true</c> opts in, as <c>get_store_query_stats</c> does for <c>full_text</c>).
    /// A <c>dedup_key</c> call names one incident and is exempt.
    /// </summary>
    private const int DeadlockGraphPreviewLength = 2000;

#pragma warning disable CA1068 // offset is a new MCP parameter after the token, so positional callers stay
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_deadlock_detail"), Description("Gets the deadlock graph XML for a specific time range, NEWEST FIRST, for lock resources, process details and deadlock chains, with each deadlock's parsed per-process rows in processes[] (absent values left off; sql_text is a preview). processes[] holds at most 12 rows per deadlock and a default page shares 24 rows across its deadlocks; processes_truncated counts the rows cut. Only deadlocks that CARRY a graph count against limit; deadlocks_returned, truncated and oldest/newest_returned_deadlock_time describe the page as get_deadlocks does, and truncated means the window held more graphs than limit. deadlock_graph_xml is a preview (deadlock_graph_xml_truncated: true) unless full_graph; a dedup_key call gets the whole graph, every process row up to the cap, and longer sql_text." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetDeadlockDetail(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum deadlocks WITH a graph to return, newest first. Default 5. Read truncated to know whether the window held more.")] int limit = 5,
        [Description("Optional alert fingerprint (the alert's Dedup Key); paste it straight from an alert. Returns only that incident, scoped to the server's display name and its objects.")] string? dedup_key = null,
        [Description("Return each graph's full XML instead of a 2000-character preview. Default false. A dedup_key call ignores this and always returns the full graph.")] bool full_graph = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default,
        [Description("Rows to skip (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0) =>
        GetDeadlockDetailPage(postgres, server_name, hours_back, limit, dedup_key, full_graph, as_of, logger, cancellationToken, offset, McpResponseBudget.DefaultBytes);
#pragma warning restore CA1068

    /// <summary>
    /// <c>get_deadlock_detail</c>'s read. <paramref name="responseByteBudget"/> holds the MCP page to the response budget
    /// (#12930); null returns every row. A <c>dedup_key</c> call is never cut.
    /// </summary>
#pragma warning disable CA1068
    internal static async Task<string> GetDeadlockDetailPage(
        NpgsqlDataSource postgres, string? server_name = null, int hours_back = 24, int limit = 5, string? dedup_key = null,
        bool full_graph = false, string? as_of = null, ILogger? logger = null, CancellationToken cancellationToken = default,
        int offset = 0, int? responseByteBudget = null)
#pragma warning restore CA1068
    {
        var (resolved, error) = await DarlingServerResolver.ResolveWithFingerprintNameAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit) ?? McpHelpers.ValidateOffset(offset, limit, "limit");
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);

            var filtering = !DarlingIncidentFingerprint.NoFilter(dedup_key);

            /*
                #3541 A3: the graph predicate moved INTO the SQL (graphOnly), so the page fetch can be the
                caller's limit + 1 over exactly the rows this tool can return. It used to filter
                has_deadlock_xml in C# after a fixed 50-row fetch, so a caller asking for five graphs had
                at most fifty rows to find them in, and a run of graph-less rows at the newest end read as
                "no deadlock XML in the window" while older graphs sat behind the cap. Under a dedup_key the
                fetch is the stated fingerprint scan ceiling + 1, as on get_deadlocks.
            */
            var fetch = filtering ? DarlingBlockingReader.FingerprintScanCeiling + 1 : offset + limit + 1;
            var candidates = await DarlingBlockingReader.GetRecentDeadlocksAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, fetch, graphOnly: true, cancellationToken: cancellationToken);
            var scanTruncated = filtering && candidates.Count > DarlingBlockingReader.FingerprintScanCeiling;
            if (scanTruncated) candidates = candidates.Take(DarlingBlockingReader.FingerprintScanCeiling).ToList();

            /* #2159: the XML filter runs BEFORE the cap and before the fingerprint, because a row without a
               graph has no objects to fingerprint — it could never match a key, and including it would only
               consume one of the `limit` slots the caller wanted spent on real graphs. It is now the SQL's
               predicate rather than a Where() here, for the reason above. */
            if (candidates.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", (windowStart, windowEnd), cancellationToken)
                    /* #10250: no run of the collector ever logged is `unavailable`, as get_deadlocks answers it. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks",
                    /* #4966: the window keys ride on an empty answer under hints; not_collected stays bare. */
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyEvents("No deadlock XML available in this window",
                        await DarlingMcpWindowNotice.ReadEventAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, windowStart, now, cancellationToken),
                            null, windowStart, now, "deadlocks", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "deadlocks", resolved.ServerName, windowStart, now, logger, cancellationToken)), now,
                            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, DeadlocksCollector.Instance.Name, windowStart, now, cancellationToken)), cancellationToken, windowStart), cancellationToken);

            var examined = candidates.Count;
            var keys = DarlingIncidentFingerprint.DeadlockKeys(
                resolved.FingerprintName, candidates.Select(r => r.DeadlockGraphXml));
            var legacyKeys = resolved.LegacyFingerprintName is null || !filtering
                ? null
                : DarlingIncidentFingerprint.DeadlockKeys(resolved.LegacyFingerprintName, candidates.Select(r => r.DeadlockGraphXml));

            if (filtering)
            {
                var wanted = DarlingIncidentFingerprint.NormalizeKey(dedup_key);
                var kept = candidates.Where((_, i) => keys[i] == wanted || legacyKeys?[i] == wanted).ToList();
                /* A dedup_key miss stays bare: Lite's tools have no dedup_key, so there is no twin answer to match, and the miss is about one named incident, not about where the store's data starts. */
                if (kept.Count == 0)
                    return McpHelpers.Status("empty", DarlingIncidentFingerprint.NoMatchMessage(
                        "deadlocks with a graph", dedup_key!, resolved.FingerprintName, examined)
                        + ScanCeilingClause(scanTruncated));

                keys = kept.Select(r => wanted).Cast<string?>().ToList();
                candidates = kept;
            }

            if (offset > 0 && candidates.Count <= offset)
                return McpHelpers.Status("empty", $"No deadlocks with a graph past offset {offset}: the window holds {candidates.Count}."
                    + (filtering ? ScanCeilingClause(scanTruncated) : string.Empty));

            var fromOffset = candidates.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            var withXml = fromOffset.Take(limit).ToList();

            /* #4966: as get_deadlocks, over the deadlocks that carry a graph. A cut page claims only the reach of the deadlocks
               it keeps (#12930), so there is a notice for every length it can be cut to; the last one is the whole page's. */
            var notices = await DarlingMcpWindowNotice.ReadEventPrefixesAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, windowStart, now, cancellationToken),
                withXml.Select(r => (DateTime?)r.DeadlockTime).ToList(), windowStart, now, "deadlocks", logger: logger, cancellationToken: cancellationToken);
            var notice = notices[withXml.Count];

            /* #4198: filtering (a dedup_key) already narrowed the page to one named incident, so that call
               is exempt from the preview cut — see DeadlockGraphPreviewLength's doc comment. */
            var showFullGraph = full_graph || filtering;

            /* The default page shares one row budget and previews statements shorter; a whole-graph call
               (full_graph or a dedup_key) keeps the per-deadlock cap and the longer preview. */
            var rowBudget = DarlingDeadlockProcessRows.DefaultPageRowBudget;
            var statementLength = showFullGraph ? DarlingDeadlockProcessRows.StatementPreviewLength : DarlingDeadlockProcessRows.DefaultStatementPreviewLength;
            /* #12930: the shared rows are spent from the read's first deadlock, so a deadlock has the same rows on a later
               page as on the page that held it from the start. */
            if (!showFullGraph)
            {
                foreach (var skipped in candidates.Take(offset).TakeWhile(_ => rowBudget > 0))
                    rowBudget -= DarlingDeadlockProcessRows.Build(skipped.DeadlockGraphXml, skipped.DeadlockTime, rowBudget, statementLength).Rows.Count;
            }

            var result = withXml.Select((r, i) =>
            {
                var (processes, processesTruncated) = DarlingDeadlockProcessRows.Build(
                    r.DeadlockGraphXml, r.DeadlockTime, showFullGraph ? int.MaxValue : rowBudget, statementLength);
                if (!showFullGraph) rowBudget -= processes.Count;
                /* #5320: the graph is judged WHOLE before the preview cuts it, as Lite's get_deadlock_detail does (#4348). A cut
                   graph may end inside a statement's text, and the truncated flag is read off the FILTERED text: a graph withheld
                   whole is a short placeholder (not truncated), and one the filter re-serialised past the cut is truncated,
                   whatever its raw length was. The judge is told the cut so a long graph stops being read once nothing before
                   it can change. */
                var filteredGraph = showFullGraph || string.IsNullOrEmpty(r.DeadlockGraphXml)
                    ? r.DeadlockGraphXml
                    : SensitiveStatements.Xml(r.DeadlockGraphXml, DeadlockGraphPreviewLength) ?? SensitiveStatements.PlaceholderText;
                return new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                deadlock_time = McpHelpers.FormatUtcInstant(r.DeadlockTime),
                victim_process_id = r.VictimProcessId,
                dedup_key = keys[offset + i],
                processes,
                processes_truncated = processesTruncated,
                deadlock_graph_xml = showFullGraph ? filteredGraph : McpHelpers.Truncate(filteredGraph, DeadlockGraphPreviewLength),
                deadlock_graph_xml_truncated = !showFullGraph && filteredGraph!.Length > DeadlockGraphPreviewLength
            };
            });

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where the store's data starts, always present on a data answer (false and null when the store covered the
                   window). No effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                   for the window floor. A failed coverage probe leaves the three off (see the return below). */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                dedup_key = filtering ? DarlingIncidentFingerprint.NormalizeKey(dedup_key) : null,
                /* #3541 A3: the page bounds, on the same names as get_deadlocks. The page here is graphs, so
                   truncated means "more deadlocks WITH a graph than limit", which is the sentence this tool's
                   caller needs. */
                deadlocks_returned = withXml.Count,
                truncated,
                oldest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(withXml.Min(r => r.DeadlockTime)),
                newest_returned_deadlock_time = McpHelpers.FormatEffectiveStart(withXml.Max(r => r.DeadlockTime)),
                order = "deadlock_time_desc",
                rows_examined = filtering ? examined : (int?)null,
                scan_truncated = filtering ? scanTruncated : (bool?)null,
                deadlocks = result
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            var reply = notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;

            /* #12930: the MCP page is held to the response budget, oldest deadlocks left off. A dedup_key call names one
               incident and is returned whole. */
            return responseByteBudget is int budget && !filtering
                ? McpResponseBudget.CapOffsetReply(reply, "deadlocks", "newest first", "deadlocks", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                    (payload, kept, inScope) =>
                    {
                        payload["deadlocks_returned"] = kept;
                        payload["truncated"] = truncated || kept < inScope;
                        payload["oldest_returned_deadlock_time"] = McpHelpers.FormatEffectiveStart(withXml.Take(kept).Min(r => r.DeadlockTime));
                        payload["newest_returned_deadlock_time"] = McpHelpers.FormatEffectiveStart(withXml.Take(kept).Max(r => r.DeadlockTime));
                        if (!notices[kept].IsUnavailable)
                        {
                            payload["effective_start"] = notices[kept].EffectiveStart;
                            payload["window_truncated"] = notices[kept].WindowTruncated;
                            payload["truncation_note"] = notices[kept].TruncationNote;
                        }
                    }, budget, " A deadlock collected between the calls can move the pages, so one can repeat and the new one be missed.")
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_deadlock_detail", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_blocked_process_xml"), Description("Gets the raw blocked process report XML from extended events, NEWEST FIRST. Contains full detail about both the blocked and blocking sessions for deep analysis. Only rows that CARRY a report (the XE capture; the DMV fallback never has one) are counted against limit; reports_returned, truncated and oldest_returned_event_time / newest_returned_event_time describe the page the same way get_blocking does, and truncated means the window held more reports than limit. event_time is UTC, but stamps inside the XML (lasttranstarted, lastbatchstarted, lastbatchcompleted) are on the monitored server's clock. A row with self_wait true is a parallel query waiting on its own session (same spid on both sides), not blocking: it is listed and marked, and left out of get_blocking_trend, get_blocking_stats, get_daily_summary and the fleet counts; self_wait_count is how many the page holds.")]
    public static Task<string> GetBlockedProcessXml(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum reports WITH XML to return, newest first. Default 5. Read truncated to know whether the window held more.")] int limit = 5,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetBlockedProcessXml(postgres, server_name, hours_back, limit, as_of, DatabaseFilter.One(database_name), logger, cancellationToken);

    /// <summary>
    /// get_blocked_process_xml over a set of databases (#5244): the report-XML predicate and the database predicate are both in the SQL,
    /// so the page is the newest <paramref name="limit"/> reports with XML of the chosen databases.
    /// </summary>
    internal static async Task<string> GetBlockedProcessXml(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of, DatabaseFilter databases,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);

            /* #3541 A3: same shape as get_deadlock_detail — the report-XML predicate is in the SQL, the XE
               arm alone is read (the DMV fallback never carries a report), and the fetch is the caller's
               limit + 1. It used to take the merged 200-row page and Where() it for XML in C#, so a caller
               asking for five reports had at most the newest 200 merged rows to find them in, DMV rows
               included, and nothing said so. */
            var candidates = await DarlingBlockingReader.GetRecentBlockedProcessReportsWithXmlAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, databases, cancellationToken);
            var truncated = candidates.Count > limit;
            var withXml = candidates.Take(limit).ToList();
            if (withXml.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", cancellationToken)
                    /* #2546: same order and same reason as get_deadlocks — a blocked-process capture whose
                       session is gone is indistinguishable here from a server that never blocked. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", (windowStart, windowEnd), cancellationToken)
                    /* #10250: no run of the collector ever logged is `unavailable`, as get_deadlocks answers it. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report",
                    /* #4966: the report XML exists only in the XE arm, so the probe is the XE collector's alone: the DMV snapshots are
                       not a source of these rows, and their longer history must not read as coverage of reports they cannot hold. */
                    await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyEvents($"No blocked process report XML available in this window{ForChosenDatabases(databases)}",
                        await DarlingMcpWindowNotice.ReadEventAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "blocked_process_reports", resolved.ServerName, windowStart, now, cancellationToken),
                            null, windowStart, now, "blocked_process_reports", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "blocked_process_reports", resolved.ServerName, windowStart, now, logger, cancellationToken)), now,
                            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowStart, now, cancellationToken), !databases.IsAll,
                            /* #13750: at a threshold of 0 no report exists, so the answer names the setting. */
                            await BlockedProcessReportsOffReader.ReadAsync(postgres, resolved.ServerId, windowStart, now, McpCommandDeadlines.ReadSeconds, cancellationToken),
                            await DarlingRuntimePrecondition.IsCloudSqlAsync(postgres, resolved.ServerId, cancellationToken)), cancellationToken, windowStart), cancellationToken);

            /* #4966: the XE collector's coverage, earlier-of the oldest report shown (see get_deadlocks).
               #6180: "shown" is the reports the page SERVES, and the size target decides how many that is after this point, so the
               probe is read once and a notice is built for every possible page length; the one for the length that fits is the one
               published. Built from every report selected, it would claim a reach that only the reports left out have. */
            var coverageProbe = new Lazy<Task<DateTime?>>(
                () => DarlingMcpWindowNotice.Probe(postgres, "blocked_process_reports", resolved.ServerName, windowStart, now, cancellationToken));
            var noticeByCount = new McpWindowNotice[withXml.Count + 1];
            for (var shown = 1; shown <= withXml.Count; shown++)
            {
                noticeByCount[shown] = await DarlingMcpWindowNotice.ReadEventAsync(
                    () => coverageProbe.Value, withXml.Take(shown).Min(r => r.EventTime), windowStart, now, "blocked_process_reports",
                    logger: logger, cancellationToken: cancellationToken);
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
            var (servedCount, json) = McpResponseBudget.FitPrefix(allReports.Count, fitCount =>
            {
                var notice = noticeByCount[fitCount];
                var page = withXml.Take(fitCount).ToList();
                var leftOut = allReports.Count - fitCount;
                return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: where the store's data starts, always present on a data answer (false and null when the store covered the
                   window). No effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart
                   for the window floor. A failed coverage probe leaves the three off (see the return below). */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5244: which databases the page is limited to: the name for one, "the chosen databases" for two or more, null for all. */
                database_name = databases.Describe(),
                /* #3541 A3: the page bounds, on get_blocking's names. truncated means "more reports WITH
                   XML in the window than limit". */
                reports_returned = fitCount,
                /* #10168: how many of the returned reports are a parallel query waiting on its own session (see get_blocking). */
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
                            ? " Where several reports have one event_time, that call returns only the first of them: get_blocking lists the others as rows, without the XML."
                            : string.Empty)
                    : null,
                reports = allReports.Take(fitCount)
            }, McpHelpers.JsonOptions);
            });

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            return noticeByCount[servedCount].IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_blocked_process_xml", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_blocking_trend"), Description("Gets a time-series of blocked-process report counts per minute over time (reports, not blocked sessions: one wait can write several reports; a minute with no report for the chosen databases counts blocked sessions from the always-on DMV blocking snapshot instead, each once per snapshot). Useful for identifying patterns (e.g., blocking spikes during batch jobs) or confirming whether blocking is a new, worsening, or resolved issue. The source key names the collector that answered: blocked-process-report, DMV snapshot, or both when some minutes came from each (judged per database on Azure SQL Database). The watched_ranges list gives the stretches of the window the collector looked at, as start and end times: a minute inside them with no row is a count of 0 (a snapshot sees only its own moment, and lost events are named apart), and one outside them has no row because nobody looked (the service was stopped, the server unreachable, the collector off, its runs over an hour apart, or its newest run failed). Null when too few runs tell or they could not be read. The covered list is the same for older pages, empty in place of null. The bucket_minutes key is the width of each count's bucket, always 1." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetBlockingTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetBlockingTrend(postgres, server_name, hours_back, as_of, DatabaseFilter.One(database_name), registryState, logger, cancellationToken);

    /// <summary>
    /// get_blocking_trend over a set of databases (#5244): both arms (XE reports and DMV fallback) count only the named databases' blocking.
    /// The collector-run counts behind the empty answer are the server's, so <c>empty</c> means captures ran and none of the chosen
    /// databases' blocking was in them, and <c>unavailable</c> is still no capture at all.
    /// </summary>
    internal static async Task<string> GetBlockingTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases,
        MonitoredServerRegistryState? registryState = null, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 33.6 ms at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_blocking_trend"), out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var start = now.AddHours(-hours_back);
            var points = await DarlingBlockingTrendReader.GetBlockingTrendAsync(
                postgres, resolved.ServerId, start, now, databases, cancellationToken);

            if (points.Count == 0)
            {
                /*
                    An empty trend is two facts, and the WRONG one is the reassuring one. "No blocking"
                    reads as an all-clear and a caller who believes it stops looking; "nothing collected"
                    means nothing at all is known about the window. The stored tables cannot tell them
                    apart -- both are an absence of rows in an EDGE table -- so the denominator has to come
                    from collection_log, which records a SUCCESS with zero rows for a collector that ran
                    and saw nothing. Probed only here, on the path that already found nothing.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Lite's twin. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", (start, windowEnd), cancellationToken) is { } precondition)
                {
                    return precondition;
                }

                var captures = await DarlingBlockingTrendReader.GetBlockingCaptureCountsAsync(
                    postgres, resolved.ServerId, start, now, cancellationToken);
                /* #7010: the trend is fed by the same two collectors as get_blocking's page, so the probe is both. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingMcpWindowNotice.Probe(postgres, BlockingPageSources, resolved.ServerName, start, now, cancellationToken),
                    start, now, BlockingPageTables, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                    watched: DarlingMcpWindowNotice.WatchedBy(postgres, resolved.ServerName, start, now, logger, cancellationToken, "blocked_process_report", "dmv_blocking_snapshot"));
                /* #7724: an offline server's trend goes through the same offline check as the reads beside it, so a window that ends after the
                   outage began is not called a genuine all-clear. An online server's answer is unchanged. */
                return WithNullSource(await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now,
                    await EmptyTrend(
                        "blocking", resolved.DisplayName, hours_back, captures,
                        () => DarlingBlockingTrendReader.HasAnyBlockingCollectorRunAsync(postgres, resolved.ServerId, cancellationToken),
                        databases, emptyNotice,
                        await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, BlockedProcessReportCollector.Instance.Name, start, now, cancellationToken),
                        /* #13750: the snapshots answered alone, so an empty trend says nothing about reports. */
                        await BlockedProcessReportsOffReader.ReadAsync(postgres, resolved.ServerId, start, now, McpCommandDeadlines.ReadSeconds, cancellationToken)
                            ? BlockedProcessThresholdOffNote.HintFor(now, await DarlingRuntimePrecondition.IsCloudSqlAsync(postgres, resolved.ServerId, cancellationToken))
                            : null), cancellationToken, start));
            }

            /* #7010: where the store's data starts for the window, as get_blocking writes it. The probe is skipped for a window of 90
               minutes or less that answered points. A failed probe costs the three keys, never the trend. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, BlockingPageSources, resolved.ServerName, start, now, cancellationToken),
                start, now, BlockingPageTables, logger: logger, cancellationToken: cancellationToken);
            var source = BlockingWaits.Combine(points.Select(p => p.Source));
            /* #13820: the page draws a 0 only inside these. The snapshots watch the trend only when they answered it, as in get_blocking_stats. */
            var watched = await DarlingWatchedRunReader.TryReadAsync(
                postgres, resolved.ServerId, start, now, logger, cancellationToken,
                points.Exists(p => p.Source?.EndsWith("DMV snapshot", StringComparison.Ordinal) == true) ? ["blocked_process_report", "dmv_blocking_snapshot"] : ["blocked_process_report"]);
            var separate = await SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken);
            var reply = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["hours_back"] = hours_back,
                ["bucket_minutes"] = TrendBucketMinutes,
                ["effective_start"] = notice.EffectiveStart,
                ["window_truncated"] = notice.WindowTruncated,
                ["truncation_note"] = notice.TruncationNote,
                /* #5244: which databases the trend is limited to (null for all), and which collector answered: the blocked-process
                   reports, the DMV snapshot for the minutes those have no rows for, or both (#13667, #14516). */
                ["database_name"] = databases.Describe(),
                ["source"] = source,
                ["count_note"] = source == BlockingWaits.MixedSource
                    ? BlockingWaits.MixedCountNote(await DarlingBlockingTrendReader.IsPerDatabaseServerAsync(postgres, resolved.ServerId, cancellationToken))
                    : null,
                /* The snapshots skip the separate databases, so a trend from them alone includes none of their events (#13839). */
                ["separately_monitored_note"] = source != BlockingWaits.SnapshotSource && DarlingMcpObjectStatsTools.SeparatelyMonitoredInScope(separate, databases) ? AzureMasterScope.SeparatelyMonitoredListNote : null,
                ["watched_ranges"] = watched is null ? null : CoveredJson(watched),
                /* A page of an older version draws 0 over the whole window without this field, so an unknown is an empty list there. */
                ["covered"] = CoveredJson(watched ?? []),
                ["trend"] = points.Select(p => new { time = McpHelpers.FormatUtcInstant(p.Time), count = p.Count })
            };
            /* #8146: the blocked-process-report collector's ring-buffer loss over the window, a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(
                DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(reply, McpHelpers.JsonOptions), notice),
                await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, BlockedProcessReportCollector.Instance.Name, start, now, cancellationToken), !databases.IsAll);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_blocking_trend", ex);
        }
    }

    /// <summary>#7850: the width of a bucket of the blocking and deadlock trends, in minutes. <see cref="DarlingBlockingTrendReader"/> groups by
    /// <c>DATE_TRUNC('minute', ...)</c>; the replies state it.</summary>
    internal const int TrendBucketMinutes = 1;

    /// <summary>A reply's list of watched stretches, each time ending in Z like the trend's own.</summary>
    internal static IEnumerable<object> CoveredJson(List<DarlingBlockingTrendReader.CoveredRange> covered) =>
        covered.Select(c => new { start = McpHelpers.FormatUtcInstant(c.Start), end = McpHelpers.FormatUtcInstant(c.End) });

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_deadlock_trend"), Description("Gets a time-series of deadlock event counts per minute over time. Useful for identifying patterns or confirming whether deadlock issues are new, worsening, or resolved. The watched_ranges list gives the stretches of the window the collector looked at, as start and end times: a minute inside them with no row is a count of 0 (lost events are named apart), and one outside them has no row because nobody looked (the service was stopped, the server unreachable, the collector off, its runs over an hour apart, or its newest run failed). Null when too few runs tell or they could not be read. The covered list is the same for older pages, empty in place of null. The bucket_minutes key is the width of each count's bucket, always 1." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetDeadlockTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 13.8 ms at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_deadlock_trend"), out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var start = now.AddHours(-hours_back);
            var points = await DarlingBlockingTrendReader.GetDeadlockTrendAsync(
                postgres, resolved.ServerId, start, now, cancellationToken);

            if (points.Count == 0)
            {
                /* Same two facts as the blocking trend above, same denominator, same reason. */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Lite's twin. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", (start, windowEnd), cancellationToken) is { } precondition)
                {
                    return precondition;
                }

                var captures = await DarlingBlockingTrendReader.GetDeadlockCaptureCountsAsync(
                    postgres, resolved.ServerId, start, now, cancellationToken);
                /* #7010: the window keys ride on the empty answer under hints. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, start, now, cancellationToken),
                    start, now, "deadlocks", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                    watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "deadlocks", resolved.ServerName, start, now, logger, cancellationToken));
                /* #7724: through the offline check, as the blocking trend above. */
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now,
                    await EmptyTrend(
                        /* SINGULAR: the subject lands in "No {subject} was recorded", and "no deadlocks
                           was recorded" is not a sentence. It also reads correctly in the other two,
                           where it modifies the collector rather than the event. */
                        "deadlock", resolved.DisplayName, hours_back, captures,
                        () => DarlingBlockingTrendReader.HasAnyDeadlockCollectorRunAsync(postgres, resolved.ServerId, cancellationToken),
                        window: emptyNotice,
                        loss: await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, DeadlocksCollector.Instance.Name, start, now, cancellationToken)), cancellationToken, start);
            }

            /* #7010: where the store's data starts for the window; a failed probe costs the three keys, never the trend. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "deadlocks", resolved.ServerName, start, now, cancellationToken),
                start, now, "deadlocks", logger: logger, cancellationToken: cancellationToken);
            /* #13820: the page draws a 0 only inside these. */
            var watched = await DarlingWatchedRunReader.TryReadAsync(postgres, resolved.ServerId, start, now, logger, cancellationToken, "deadlocks");
            var separate = await SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken);
            var reply = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["hours_back"] = hours_back,
                /* #7850: the deadlock trend buckets by minute too (see get_blocking_trend). */
                ["bucket_minutes"] = TrendBucketMinutes,
                ["effective_start"] = notice.EffectiveStart,
                ["window_truncated"] = notice.WindowTruncated,
                ["truncation_note"] = notice.TruncationNote,
                ["separately_monitored_note"] = separate is null ? null : AzureMasterScope.SeparatelyMonitoredListNote,
                ["watched_ranges"] = watched is null ? null : CoveredJson(watched),
                /* A page of an older version draws 0 over the whole window without this field, so an unknown is an empty list there. */
                ["covered"] = CoveredJson(watched ?? []),
                ["trend"] = points.Select(p => new { time = McpHelpers.FormatUtcInstant(p.Time), count = p.Count })
            };
            /* #8146: the deadlock collector's ring-buffer loss over the window, a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(
                DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(reply, McpHelpers.JsonOptions), notice),
                await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, DeadlocksCollector.Instance.Name, start, now, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_deadlock_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_lock_wait_trend"), Description("Gets the AGGREGATE lock-wait rate over time for a server: every LCK% wait type's wait summed, in milliseconds per second, plus a wait_types legend naming which types waited. get_wait_trend charts ONE named wait type and get_blocking_trend counts incidents; this is the whole lock family at once, as a rate rather than a count. Use it to see whether a server's lock pressure is rising when no single wait type dominates, to tell a few long blocks from constant low-grade contention, and to pick which LCK type to hand to get_wait_trend next. Rates are over each collection's measured interval, so they compare across servers on different cadences." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetLockWaitTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetLockWaitTrend(postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.LockWaitMaxPoints), logger, cancellationToken);

    /// <summary>
    /// get_lock_wait_trend under an explicit <paramref name="budget"/> (#3897): the MCP tool passes its own, and the web viewer's
    /// <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>. The width is settled before either read runs.
    /// </summary>
    internal static async Task<string> GetLockWaitTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 5.3 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_lock_wait_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var end = windowEnd;
            var start = end.AddHours(-hours_back);
            var points = await DarlingBlockingTrendReader.GetLockWaitTrendAsync(
                postgres, resolved.ServerId, start, end, bucketMinutes, cancellationToken);

            if (points.Count == 0)
            {
                /*
                    The denominator here is the DATA, not collection_log — the opposite of the two trends
                    above, and deliberately so. Those read EDGE tables, where a row exists only because
                    something went wrong, so a healthy server has none and a data probe would report it as
                    uncollected. wait_stats is PERIODIC: the collector writes a row every cycle for every
                    wait type it observes, whatever the server is doing, so the presence of ANY wait sample
                    is proof somebody looked. Probing v_wait_stats — the SAME relation this read walks, so it
                    can never report "collected" for rows the read cannot see — is both cheaper and more
                    precise than asking collection_log which collector ran.

                    The LCK% filter is deliberately NOT applied to the probe. A server that has collected
                    wait stats for months and never taken a lock wait is the all-clear this branch is for,
                    and filtering the probe the same way would call that server uncollected.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", cancellationToken);
                if (gated != null)
                {
                    return AzureMasterFiguresReply.Attach(gated, masterNote);
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", (start, windowEnd), cancellationToken);
                if (precondition != null)
                {
                    return AzureMasterFiguresReply.Attach(precondition, masterNote);
                }

                /* #7010: the window keys ride on either empty answer under hints; the family reads wait_stats, so that is the probe. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingMcpWindowNotice.Probe(postgres, "wait_stats", resolved.ServerName, start, end, cancellationToken),
                    start, end, "wait_stats", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                    watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "wait_stats", resolved.ServerName, start, end, logger, cancellationToken));
                var emptyHints = emptyNotice.AsHints();
                /* #7167: an offline server's empty window answers unavailable, as the get_pg_* reads do. */
                return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, end, await DarlingDataReader.HasAnyWaitStatAsync(postgres, resolved.ServerId, cancellationToken)
                    ? McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No lock waits recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". This server has collected wait stats before, so this window was quiet: widen hours_back to find the most recent samples."),
                        emptyHints)
                    : McpHelpers.Status(
                        "unavailable",
                        $"No wait stats have EVER been recorded for {resolved.DisplayName}, so this is NOT a report of a server without lock contention: nothing has been stored for it at all. Delta wait stats need a SECOND collection cycle before the first row exists, so on a newly added server this clears itself; otherwise check that collection is running and that the server is enabled.", emptyHints), cancellationToken, start), masterNote);
            }

            /*
                #3897: the FAMILY as the series, the members as a legend. Until #3897 this published a row per
                (collection, LCK type) — every type the server had ever waited on, at every collection, mostly
                zero — so the payload grew with the number of lock types and the window, and a
                week was megabytes. The per-type split over time is what get_wait_trend serves for one named type;
                what this read owes is the family's shape and WHICH types made it, and the legend lists every
                type that waited in the window, so no member is dropped to fit a top-N.
            */
            var types = await DarlingBlockingTrendReader.GetLockWaitTypesAsync(postgres, resolved.ServerId, start, end, cancellationToken);

            /* #7010: where the store's data starts for the window. The envelope is the shared TrendPayloads one (Lite builds it too), so
               the three keys go in right behind hours_back here. A failed probe costs the keys, never the trend. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "wait_stats", resolved.ServerName, start, end, cancellationToken),
                start, end, "wait_stats", logger: logger, cancellationToken: cancellationToken);
            var json = TrendPayloads.LockWaitTrend(
                resolved.DisplayName, hours_back, types, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints);
            if (notice.IsUnavailable) return AzureMasterFiguresReply.Attach(json, masterNote);
            var envelope = JsonNode.Parse(json)!.AsObject();
            var at = envelope.IndexOf("hours_back") + 1;
            envelope.Insert(at, "effective_start", notice.EffectiveStart);
            envelope.Insert(at + 1, "window_truncated", notice.WindowTruncated);
            envelope.Insert(at + 2, "truncation_note", notice.TruncationNote);
            return AzureMasterFiguresReply.Attach(envelope.ToJsonString(McpHelpers.JsonOptions), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_lock_wait_trend", ex);
        }
    }

    /// <summary>
    /// #5244: the empty answers of get_blocking_trend carry <c>source: null</c>, the key a non-empty answer names its collector in and
    /// the value get_blocking_stats gives for no rows. Appended to the status envelope. The deadlock trend shares EmptyTrend and does not call this.
    /// </summary>
    private static string WithNullSource(string statusAnswer)
    {
        var node = JsonNode.Parse(statusAnswer)!.AsObject();
        node["source"] = null;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The empty answer both per-minute trends give (#2485): <c>trend: []</c> looks the same with no blocking and no collection.
    /// <para><c>empty</c> means captures ran and none saw the event, an all-clear bounded by the sampling interval when the store holds the whole window.
    /// <c>unavailable</c> means no capture ran, and the existence probe separates never collected from a gap.</para>
    /// <para><paramref name="hints"/> carries the per-collector run counts, since a count means something only against them.
    /// Lite's twin returns the same sentences.</para>
    /// </summary>
    private static async Task<string> EmptyTrend(
        /* SINGULAR ("blocking", "deadlock"): it is the subject of "No {subject} was recorded". */
        string subject,
        string serverName,
        int hoursBack,
        List<DarlingBlockingTrendReader.CaptureCount> captures,
        Func<Task<bool>> hasEverCapturedAsync,
        DatabaseFilter databases = default,
        McpWindowNotice? window = null,
        RingBufferLossNote.LossWindow? loss = null,
        string? reportsOffNote = null)
    {
        var captureCount = captures.Sum(c => c.Runs);
        var hints = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hoursBack,
            ["capture_count"] = captureCount,
            ["captures"] = captures.Select(c => new
            {
                collector = c.CollectorName,
                runs = c.Runs,
                first_run_at = McpHelpers.FormatUtcInstant(c.FirstRunAt),
                last_run_at = McpHelpers.FormatUtcInstant(c.LastRunAt),
            }),
        };
        /* #7010: the window keys, beside the run counts. An empty trend over a window the store does not reach back to is not a true
           negative; a failed probe (IsUnavailable) leaves them off. */
        if (window is { IsUnavailable: false } notice)
        {
            hints["effective_start"] = notice.EffectiveStart;
            hints["window_truncated"] = notice.WindowTruncated;
            hints["truncation_note"] = notice.TruncationNote;
            if (notice.WindowState is { } state)
            {
                hints["effective_end"] = notice.EffectiveEnd;
                hints["window_state"] = state;
            }
        }

        if (reportsOffNote is not null)
        {
            hints[BlockedProcessThresholdOffNote.HintKey] = reportsOffNote;
        }

        /* #8146: events the ring buffer lost over the window, so an empty trend is not read as an all-clear. */
        if (loss is { } lost)
        {
            hints[RingBufferLossAnswer.Key] = lost.ToPayload(!databases.IsAll);
            /* #12948: the web page shows only truncation_note, so the loss is said there too. */
            hints["truncation_note"] = window?.TruncationNote is { } cut
                ? cut + " Also, " + RingBufferLossAnswer.Claim(lost) + "."
                : RingBufferLossAnswer.ClaimSentence(lost);
        }

        /* #8146: runs that saw nothing say nothing about the events the ring buffer lost before they read it, so a lossy window
           keeps the run count but not the all-clear. #12940: nor does a window the store does not hold. */
        if (captureCount > 0)
        {
            return McpHelpers.Status(
                "empty",
                McpHelpers.QuietUnlessCut(
                    window?.WindowTruncated == true, window?.EffectiveStart, note: window?.WatchSentence,
                    factual: $"No {subject} was recorded for {serverName}{ForChosenDatabases(databases)} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. {CountText.Plural(captureCount, "collector run")} did execute over this window",
                    coveredClaim: (loss is not { } claimed ? ", so this is a genuine all-clear rather than missing data" : ", but " + RingBufferLossAnswer.Claim(claimed))
                        + ": see hints.captures for which collectors ran and when.",
                    tail: window?.WindowTruncated == true && loss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : ""),
                hints);
        }

        /* #12948: runs that all failed are not "no runs recorded". */
        if (window is { WindowState: "every_run_failed", WatchSentence: { } failed })
        {
            return McpHelpers.Status(
                "unavailable",
                $"This is NOT an all-clear for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. {failed}",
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
}
