/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_long_query_completions</c> (#1496): the longest completed queries (rpc/batch over the trace's duration threshold)
/// plus attentions (cancels/timeouts) captured by the opt-in PerformanceMonitor_Darling_{id}_LongQueryCompletions XE session,
/// ordered by duration DESC. Mirrors Lite's <c>McpLongQueryTools</c>. A stored read through <see cref="DarlingLongQueryReader"/>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpLongQueryTools
{
    private const string NeverRanMessage =
        "Long query completions have not been collected for this server: the long_query_completions collector has never run for it. It is off by default; " +
        "turn it on with enable_collector (collector long_query_completions) and read again after its first pass.";

    /* #8571: the never-ran state with the schedule ON: the collector was just enabled and has not had its first pass. It is not told to enable
       itself, and it is not "empty" either, since nothing has been read yet. */
    private const string NotRunYetMessage =
        "Long query completions have not been collected for this server yet: the long_query_completions collector is enabled but has not run its first pass yet; " +
        "read again after it does.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_long_query_completions"), Description("The window's SLOWEST rpc/batch completions over the trace's duration threshold, plus attentions (cancels/timeouts), ranked duration DESC, attentions (no duration) last. THE PAGE IS THE window's limit SLOWEST, NOT ITS NEWEST: truncated means the window held more, none slower than the page; oldest/newest_returned_event_time bound the slowest runs' ages, NOT how far the read reached. budget_truncated: the 32 KB budget cut the page. Collector is opt-in, OFF by default: not_collected means it never ran, empty means it ran and found none; enable 'long_query_completions' in the schedule. <<GUIDE>> Gets the SLOWEST long-running query completions in the window, captured by the opt-in long-query trace: rpc/batch completions whose duration exceeded the trace threshold, plus attentions (client cancels / query timeouts), ranked by duration DESC with attentions (no duration) last. Shows duration, CPU, reads/writes, row count, result (OK/Error/Abort, Abort means the long query was cancelled), the statement text, and the calling session/app/login. THE PAGE IS THE window's limit SLOWEST, NOT ITS NEWEST: completions_returned is how many rows you got and truncated says the window held more than limit. Because the page is duration-RANKED, oldest_returned_event_time / newest_returned_event_time tell you how old the slowest runs are and say NOTHING about how far back the read reached: every row in the window was a candidate, so a truncated page still holds the window's slowest. query_identity is the key to group rows by: it is the engine's query_hash when the engine gave one (batch-level events carry none, so query_hash is null there), otherwise text: plus a fingerprint of the statement text that does not merge statements differing only in a literal. An attention row (client cancel or timeout) carries no statement text, so its query_identity is null and it cannot be grouped by it; a null query_identity is never a group key, so do not pool those rows under one. Both SKUs keep the same population. The collector is OFF by default; if it answers not_collected, enable the 'long_query_completions' collector in the schedule, and read again after its first pass. The monitor's own statements (program name starting PerformanceMonitor) are left out unless include_monitor is true, so an idle server answers empty." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetLongQueryCompletions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, slowest first. Default 30. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 30,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(QueryTagReadJoin.TagParameterDescription)] string? tag = null,
        [Description(IncludeMonitorDescription)] bool include_monitor = false,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetLongQueryCompletions(postgres, server_name, hours_back, limit, as_of, DatabaseFilter.One(database_name), logger, cancellationToken, tag, include_monitor, McpResponseBudget.DefaultBytes);

    /// <summary>The <c>include_monitor</c> parameter text, shared with the web grid's toggle (#7416 item 11).</summary>
    public const string IncludeMonitorDescription = "Include the monitor's own statements (program name starts PerformanceMonitor). Default false: left out. Set true to see a slow collector run.";

    /// <summary>
    /// #5244: get_long_query_completions over a LIST of databases. The cap applies after the filter, and the empty path says
    /// "for the database X" (one name) or "for the chosen databases" (two or more).
    /// <paramref name="responseByteBudget"/> is the byte target the page is cut to, completions left off the end whole; null keeps
    /// every row, as the web viewer's mirror does.
    /// </summary>
    internal static async Task<string> GetLongQueryCompletions(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int limit,
        string? as_of,
        DatabaseFilter databaseFilter,
        ILogger? logger,
        CancellationToken cancellationToken,
        string? tag = null,
        bool include_monitor = false,
        int? responseByteBudget = McpResponseBudget.DefaultBytes)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            /* #5984: the query tag filter. A name no tag carries is an empty answer that says so; it never reads the store. */
            var tagFilter = await QueryTagReadJoin.ResolveAsync(postgres, tag, cancellationToken);
            if (tagFilter.Unknown)
            {
                return McpHelpers.StatusForDatabase("empty", QueryTagReadJoin.UnknownTagMessage(tagFilter.Requested!), databaseFilter.Describe());
            }

            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);

            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation signal.
               The reader's own LIMIT 200 was invisible to the caller, and `total_completions` published it as
               the window's count. */
            var rows = await DarlingLongQueryReader.GetRecentLongQueryCompletionsAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, databaseFilter, tagFilter, include_monitor, cancellationToken);
            if (rows.Count == 0)
            {
                /* #5244 round 2 (L2): not_collected and precondition echo database_name like every other shape. */
                var unmet = McpHelpers.WithDatabase(
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "long_query_completions", cancellationToken),
                    databaseFilter.Describe())
                    /* #2546: this collector is opt-in, so the fall-through below already sends the reader to
                       the schedule, which is the wrong place when the collector IS enabled and its session
                       is missing. The precondition answer names that state instead of quietly blaming a knob
                       that is already switched on. */
                    ?? McpHelpers.WithDatabase(
                        await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "long_query_completions", (windowStart, windowEnd), cancellationToken),
                        databaseFilter.Describe());
                if (unmet != null)
                {
                    return unmet;
                }

                /* #4966: the window keys ride on an empty answer under hints; not_collected and the precondition stay bare. */
                /* The probe's own floor, because the watched-range rule can clear the notice's start while the store holds rows (#12948). */
                (bool Read, DateTime? Floor) probed = default;
                var emptyNotice = await DarlingMcpWindowNotice.ReadEventAsync(
                    async () =>
                    {
                        probed = (true, await DarlingMcpWindowNotice.Probe(postgres, "long_query_completions", resolved.ServerName, windowStart, now, cancellationToken));
                        return probed.Floor;
                    },
                    null, windowStart, now, "long_query_completions", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                    watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "long_query_completions", resolved.ServerName, windowStart, now, logger, cancellationToken));
                /* #7684 item 1: the schedule's own resolution (a server's row, else the fleet's, else the shipped default OFF); a failed read of
                   the rows gives no overrides, so the default answers. Read once: the never-ran answer and the empty answer's opt-in sentence both use it. */
                var scheduleOverrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, resolved.ServerId, cancellationToken);
                var collectorEnabled = StoreConfigProvider.ResolveSchedule("long_query_completions", resolved.ServerId, scheduleOverrides).Enabled;

                /* #8571: a collector that has never run for this server read nothing, and "empty" is the word for a collector that ran and found
                   none. The store holding no row in the window (a null floor) and no run of the collector ever logged is the never-ran state, answered
                   as get_schema_changes answers it: not_collected, with the enable step when the schedule has the collector off and without it when
                   the schedule has it on (just enabled, before its first pass). The chosen query tag rides on the answer. A failed probe gives no
                   verdict, so the empty answer stands. */
                if (probed is (true, null)
                    && !await DarlingDataReader.CollectorEverRanAsync(postgres, resolved.ServerId, LongQueryCompletionsCollector.Instance.Name, cancellationToken))
                {
                    return McpHelpers.StatusForDatabase("not_collected",
                        (collectorEnabled ? NotRunYetMessage : NeverRanMessage) + (tagFilter.Active ? $" The read was for query tag '{tagFilter.Requested}'." : ""),
                        databaseFilter.Describe());
                }

                /* #5244 round 2 (L3): the probe is not database-filtered, so a null floor means the store holds no long-query row for
                   this server in the window, and only then does the answer send the reader to the opt-in switch. With rows for other
                   databases the collector is on, and the answer is about the chosen databases. A failed probe gives no verdict, so a
                   filtered answer leaves the sentence off. */
                /* #7684 item 1: and only when the schedule says it is off (read above). */
                var collectorMayBeOff = !collectorEnabled
                    && ((databaseFilter.IsAll && !tagFilter.Active) || probed is (true, null));
                /* #8146: the long-query session's ring-buffer loss. The sentence says it as well, so an empty answer is no plain all-clear (#14235). */
                var loss = await DarlingSystemHealthReader.GetLossRunsInWindowAsync(
                    postgres, resolved.ServerId, LongQueryCompletionsCollector.Instance.Name, windowStart, now, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.StatusForDatabase("empty",
                    emptyNotice.QuietUnlessCut(
                        factual: "No long-running query completions found in the specified time range" + DarlingMcpBlockingTools.ForChosenDatabases(databaseFilter)
                            + (tagFilter.Active ? $" for query tag '{tagFilter.Requested}'" : ""),
                        coveredClaim: loss is { } claimed ? ", but " + RingBufferLossAnswer.Claim(claimed) + "." : ".",
                        tail: emptyNotice.WindowTruncated && loss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : "")
                        + (collectorMayBeOff ? " The long_query_completions collector is opt-in (default OFF): enable it in the collector schedule to capture data." : "")
                        + (include_monitor ? "" : " The monitor's own statements are left out. Pass include_monitor=true to include them."),
                    databaseFilter.Describe(), /* #5244 review L2: the echo rides on an empty answer too */
                    RingBufferLossAnswer.WithLoss(emptyNotice.AsHints(), loss, !databaseFilter.IsAll)), cancellationToken, windowStart);
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* #4966: an event list, so the floor is the earlier of the coverage probe and the oldest event the page shows. The probe
               reads the table on collection_time while the page is ranked by duration, so a first run's backfilled event can be older
               than the probe's floor. The page is the slowest N, so its oldest event depends on limit; that cannot make a false
               notice, as the floor only moves earlier, and a first run reads back 10 minutes, well inside the 90-minute slack. The response
               budget can leave the slowest-ranked tail off the page, so a notice is read for every length it can be cut to. */
            var notices = await DarlingMcpWindowNotice.ReadEventPrefixesAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "long_query_completions", resolved.ServerName, windowStart, now, cancellationToken),
                page.Select(r => r.EventTime).ToList(), windowStart, now, "long_query_completions", logger: logger, cancellationToken: cancellationToken);

            var result = page.Select(r => new
            {
                event_time = McpHelpers.FormatUtcInstant(r.EventTime),
                event_type = r.EventType,
                duration_ms = r.DurationMicroseconds.HasValue ? r.DurationMicroseconds.Value / 1000.0 : (double?)null,
                cpu_ms = r.CpuTimeMicroseconds.HasValue ? r.CpuTimeMicroseconds.Value / 1000.0 : (double?)null,
                logical_reads = r.LogicalReads,
                physical_reads = r.PhysicalReads,
                writes = r.Writes,
                row_count = r.RowCount,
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
                query_hash = r.QueryHash,
                query_identity = r.QueryIdentity
            }).ToList();

            /* #5984: the row's query tag, by its query_hash; an unmapped hash carries no `tag` member. */
            var rowNodes = JsonSerializer.SerializeToNode(result, McpHelpers.JsonOptions)!.AsArray().ToList();
            await QueryTagReadJoin.AttachAsync(postgres, resolved.ServerId, QueryTagReadJoin.HashKind, rowNodes.OfType<JsonObject>(),
                row => row["query_hash"]?.GetValue<string>(), cancellationToken);

            /* #8146: the window's ring-buffer loss is a top-level key when there was any. */
            var lossRuns = await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, resolved.ServerId, LongQueryCompletionsCollector.Instance.Name, windowStart, now, cancellationToken);

            /* The slowest completions that fit the response budget: rows are left off the end whole, never cut, and every field that
               describes the page (the count, the span, the window notice) is that of the rows it kept. `truncated` is true for either cut,
               the row limit or the budget; budget_truncated is the budget alone. */
            string Reply(int kept)
            {
                var notice = notices[kept];
                var payloadNode = JsonSerializer.SerializeToNode(new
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
                    database_name = databaseFilter.Describe(),
                    /* #3541 A3: the page described as a page. Under a duration RANKING the two stamps bound the
                       slowest runs, not the reach — the description says so. */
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
                    completions = rowNodes.Take(kept)
                }, McpHelpers.JsonOptions)!.AsObject();

                /* #5984 round 1: the answer names the tag that cut its population, beside the database echo (present only when a tag was sent). */
                if (tagFilter.Named is { } completionTagName)
                {
                    payloadNode["tag_filter"] = completionTagName;
                }

                var json = payloadNode.ToJsonString(McpHelpers.JsonOptions);

                /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
                return RingBufferLossAnswer.Attach(notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json, lossRuns, !databaseFilter.IsAll);
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_long_query_completions", ex);
        }
    }
}
