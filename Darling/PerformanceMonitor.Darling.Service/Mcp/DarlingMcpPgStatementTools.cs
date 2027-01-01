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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using StatementWaitsRead = PerformanceMonitor.Darling.Storage.DarlingPgWaitSamplingReader.StatementWaitsRead;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for PostgreSQL query statistics, paired with the <c>pg_statement_stats</c>
/// collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgStatementTools
{
    /// <summary>
    /// #6131: the default page's <c>query_text</c> preview length, the same 400 characters get_query_store_top uses
    /// (<c>DarlingMcpDataTools.QueryTextPreviewLength</c>). At default arguments twenty rows each carrying their whole
    /// statement measured 59.6 KB, nearly twice the shared <see cref="McpResponseBudget.DefaultBytes"/>; <c>full_text: true</c>
    /// opts back in.
    /// </summary>
    internal const int QueryTextPreviewLength = 400;

    /// <summary>
    /// #7428: the statement text a PostgreSQL grid row carries beside its query id. A preview unless
    /// <paramref name="fullText"/>; <c>Truncated</c> says the preview cut it. Null in, null out, so a statement the hourly
    /// capture has not reached (or id 0, or a null id) stays null rather than reading as an empty statement.
    /// </summary>
    internal static (string? Text, bool Truncated) StatementTextFor(string? queryText, bool fullText) =>
        (fullText ? queryText : McpHelpers.TruncateStatement(queryText, QueryTextPreviewLength),
         !fullText && queryText != null && queryText.Length > QueryTextPreviewLength);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_top_queries"), Description("Gets top PostgreSQL query shapes by total execution time over the window ending at as_of (default 24h), from pg_stat_statements. Aurora adds an I/O source split and peak memory; elsewhere null, not zero. WAL can be null. query_text is null until hourly capture reaches that queryid (also true right after a major upgrade). queryid is a STRING: JSON doubles silently round a 64-bit value; compare and join as text. The same statement has another queryid on another server: to find it there, pass statement_fingerprint to get_query_fleet_summary. database_name is 'database <id>' if uncollected. limit bounds the page only: pct_of_total_time divides by the WHOLE window's total_exec_time_ms, so shares never sum to 100%. <<GUIDE>> Gets the top PostgreSQL query shapes by total execution time over a time period, wherever pg_stat_statements is installed: on Amazon Aurora the collector reads aurora_stat_statements(), and on any other PostgreSQL the vanilla view, with the Aurora-only columns null rather than zero. On Aurora that includes the I/O source breakdown, which stock PostgreSQL cannot provide: a block 'read' may have come from the distributed storage volume or from the local NVMe Optimized Reads cache, and the two have very different costs. Also reports peak memory per statement (Aurora only), the closest PostgreSQL equivalent of a memory grant, and WAL bytes generated, which has no SQL Server DMV counterpart. wal_bytes is null on every row, with wal_note saying so, when no statement of the window carries a WAL figure above zero, which is also how a server that does not account WAL per statement (Aurora) reads: a zero there would claim that no statement wrote. Returns query_text for each statement, captured hourly and keyed on queryid, or null when none has been captured yet (a statement first seen minutes ago, or a queryid minted by a major-version upgrade). queryid itself is stable within a major version but changes across a major upgrade, which is exactly why the text is STORED rather than fetched live: after an upgrade the live view no longer holds the old ids, so their text would otherwise be unrecoverable and the history would read as a list of integers. queryid is returned as a STRING, not a number: it is a signed 64-bit value spread over the whole int8 range, so most ids exceed what a JSON number survives and a numeric wire form would be silently rounded by any parser that decodes numbers as IEEE-754 doubles, after which it matches nothing. Compare it and join on it as text. This is a separate tool from get_top_queries_by_cpu, which covers SQL Server. EXACT RANGE: window_start and window_end (both, ISO-8601 UTC) answer for exactly (window_start, window_end], the form a brushed chart range takes: a statement whose samples straddle the start counts only the samples after it. hours_back and as_of are refused beside them, the range is at most 168 hours, and a start older than the store keeps for these samples is refused. The answer then also carries window_start and window_end. THE PAGE IS BOUNDED BY limit: queries_returned is how many shapes you got, truncated says the window held more, and the rows are the heaviest so the ones past the cap are lighter. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_time's denominator is total_exec_time_ms, the WHOLE window's execution time across every query shape, computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_exec_time_ms (what the page adds up to) and total_exec_time_ms is the work the cap left out; returned_pct_of_total is that ratio stated once. query_text is a 400-character preview by default (query_text_truncated marks a cut row); full_text=true returns each statement whole. SERVICE STATEMENTS: service_statement is true for a statement the monitoring service itself ran (its collectors' reads). Such rows stay in the list, since a heavy collector is worth seeing, and their time is counted in the total_exec_time_ms denominator behind pct_of_total_time, so shares read lower than the application's own. Filter on the flag to read the application alone. The wait sampler's own sleep between snapshots is idle time, not load, and is left out of the list and out of total_exec_time_ms. JIT AND SPREAD: jit_time_ms is the window's JIT compile time (generation, inlining, optimization and emission, never deform, which PostgreSQL 17 already counts inside generation) and jit_pct_of_exec_time is jit_time_ms over total_exec_time_ms plus jit_time_ms: a lower bound on the share of the statement's time spent compiling, because generation is not part of total_exec_time_ms, and it never passes 100. Both are null where pg_stat_statements has no JIT columns (before version 1.10, PostgreSQL 15), and 0 means JIT was measured and idle. A large share on a short statement means jit_above_cost is too low for it: raise jit_above_cost, or turn jit off for the role or database. stddev_exec_time_ms and mean_exec_time_ms are the window's own, the standard deviation of execution time over the window's calls (pooled over every user and top-level entry of the statement) and their mean, and exec_time_spread is their ratio: a spread above about 1 says one query shape has two very different costs, which is what parameter sensitivity looks like when no plans are captured. STATEMENT FINGERPRINT: statement_fingerprint is a UUID, the first 16 bytes of the sha256 of the statement text with comments removed and whitespace collapsed, the same on every database and server where queryid is not (through PostgreSQL 17 queryid is built from object ids). It is not stable across PostgreSQL major versions (16 normalizes utility statements, 18 shortens IN lists) or over a reset or eviction that gives a queryid a new first text, so one statement can carry two fingerprints. It is null when the text is withheld or not stored yet. group_by=fingerprint sums one fingerprint across the databases of the server: each row adds database_count, the fastest and slowest database mean over databases with at least 50 calls and their ratio, and carries calls, execution time and rows only (no block or WAL figures). Statements with no fingerprint are in no row: without_fingerprint_exec_time_ms totals them. get_query_fleet_summary takes a fingerprint across servers. WAITS PER STATEMENT: each query_id row carries waits, the three wait events the statement was sampled in most (event_type, event, samples, pct_of_statement_samples), with waits_samples the statement's samples of every event and waits_status saying what an empty answer means. The source is the session wait sampler, which get_pg_wait_sampling reads as well unless Performance Insights has rows in the window (the pg_wait_sampling extension where installed, the service's own one-second snapshots elsewhere, Aurora included), so it is SAMPLED: a floor that misses waits shorter than a sample, read it as a ranking, not a duration. A share is of the statement's own samples, and CPU / Running is a sample where the backend was not waiting. waits_status ok: waits is the list. no_samples: the sampler ran and saw this statement in no sample in the window, so waits is null: a short or rare statement, a window of one collection, or a target that does not report a query id (PostgreSQL 13 and older); null is not 'no waits'. sampler_off: no wait sampler has recorded on this server. unreadable: the sampler store could not be read this time. The sampler keeps no database, so a queryid that two databases share shows the same waits on both rows. waits_source names the instrument, and its source is always sampler here. waits_source.performance_insights is null when it claims nothing. not_joined: Performance Insights has rows in this window, and get_pg_wait_sampling answers from them by its own statement id, which is not joined to queryid, so the waits on these rows are the sampler's alone and never added to Performance Insights'. permissions or off: the newest Performance Insights run found the monitoring role lacks a grant or Performance Insights off on the instance. group_by=fingerprint rows carry no waits.")]
    public static Task<string> GetPgTopQueries(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24. Not with window_start and window_end.")] int? hours_back = null,
        [Description("Maximum query shapes to return, heaviest first. Default 20. Bounds the page: read truncated to know whether more exist; shares stay of the whole window regardless.")] int limit = 20,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("query_id (default): one row per queryid and database. fingerprint: one row per statement fingerprint, summed across the server's databases.")] string group_by = "query_id",
        [Description("Optional ISO-8601 UTC start of an exact range, with window_end (a brushed range). The range is (window_start, window_end]. Refused beside hours_back or as_of.")] string? window_start = null,
        [Description("Optional ISO-8601 UTC end of an exact range, with window_start. At most 168 hours after it, and not before the store's retention.")] string? window_end = null,
        ILogger? logger = null,
        [Description("Rows to skip (a page start). Default 0; budget_note names it on a cut page.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => GetPgTopQueriesPage(postgres, server_name, hours_back, limit, full_text, as_of, group_by, window_start, window_end,
            logger, cancellationToken, offset, McpResponseBudget.DefaultBytes);

    /// <summary>#12927: the read behind the tool. The web page passes no budget and keeps every row.</summary>
    #pragma warning disable CA1068 // the page arguments trail the token, as on the tool
    internal static async Task<string> GetPgTopQueriesPage(
        NpgsqlDataSource postgres, string? server_name, int? hours_back, int limit, bool full_text, string? as_of, string group_by,
        string? window_start, string? window_end, ILogger? logger = null, CancellationToken cancellationToken = default,
        int offset = 0, int? responseByteBudget = null)
    {
    #pragma warning restore CA1068
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var groupByFingerprint = string.Equals(group_by, "fingerprint", StringComparison.OrdinalIgnoreCase);
        if (!groupByFingerprint && !string.Equals(group_by, "query_id", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("group_by", $"Invalid group_by value '{group_by}'. Must be query_id or fingerprint.");
        }

        /* #12276: a brushed range names its two ends. The store's retention for the statement samples is read only for a range. */
        var retentionDays = 0;
        if (!string.IsNullOrWhiteSpace(window_start) || !string.IsNullOrWhiteSpace(window_end))
        {
            var overrides = await DailySummaryHorizon.ReadFleetRetentionOverrideDaysAsync(postgres, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
            retentionDays = DarlingRetentionHorizons.ResolveFleetRetentionDays("pg_statement_stats", overrides.TryGetValue("pg_statement_stats", out var days) ? days : null);
        }

        var validation = DarlingReadWindow.ValidateRange(
            window_start, window_end, hours_back, as_of, McpHelpers.MaxHoursBack, retentionDays, DateTime.UtcNow,
            out var isRange, out var rangeStart, out var rangeEnd);
        DateTime windowEnd;
        if (isRange)
        {
            windowEnd = rangeEnd;
            if (validation != null) return validation;
        }
        else
        {
            validation = DarlingReadWindow.Validate(hours_back ?? 24, as_of, out windowEnd);
            if (validation != null) return validation;
        }

        /* A range reads from its own start; a trailing window from its end back. hoursBack is the whole hours the window covers, which the answer's hours_back
           and the retention gates below read. */
        var windowStart = isRange ? rangeStart : windowEnd.AddHours(-(hours_back ?? 24));
        var hoursBack = isRange ? (int)Math.Ceiling((windowEnd - windowStart).TotalHours) : hours_back ?? 24;
        validation = McpHelpers.ValidateTop(limit) ?? McpHelpers.ValidateOffset(offset, limit, "limit");
        if (validation != null) return validation;

        /* #12927: what the cut note names, so the next page reads the same window. */
        var windowArgument = isRange
            ? string.Create(CultureInfo.InvariantCulture, $"window_start {windowStart:yyyy-MM-ddTHH:mm:ss.FFFFFFF'Z'}, window_end {windowEnd:yyyy-MM-ddTHH:mm:ss.FFFFFFF'Z'}")
            : McpResponseBudget.AsOfArgument(windowEnd);
        string Capped(string reply, bool moreThanPage) => responseByteBudget is int budget
            ? CapTopQueries(reply, offset, windowArgument, moreThanPage, budget)
            : reply;

        try
        {
            var now = windowEnd;
            /* #3541 A7 (and the A3 shape it sat on): the caller's limit + 1 as the fetch, the extra row as the
               observed truncation signal. The reader carried LIMIT 50 as a literal under a limit the tool
               accepts up to 1,000, and the tool's Take(limit) on top of it meant a share was computed over
               whichever of the two caps bit - never over the window. */
            if (groupByFingerprint)
            {
                /* #12050: no fingerprinted statement in the window falls through to the default read below, which tells an empty store from
                   a window whose statements all have no fingerprint. */
                var grouped = await DarlingPgStatementReader.GetPgTopFingerprintsPageAsync(
                    postgres, resolved.ServerId, windowStart, now, offset + limit + 1, cancellationToken);
                if (grouped.Rows.Count > 0)
                {
                    var groupedEvictions = await DarlingPgStatementReader.GetEvictionInfoAsync(
                        postgres, resolved.ServerId, windowStart, now, cancellationToken);
                    var groupedNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                        postgres, "get_pg_top_queries", resolved.ServerName, windowStart, now, emptyAnswer: false, logger, cancellationToken);
                    if (grouped.Rows.Count <= offset) return PastOffset(offset, grouped.Rows.Count);
                    var groupedPage = grouped with { Rows = grouped.Rows.Skip(offset).ToList() };
                    return Capped(
                        WithRange(BuildTopFingerprintsJson(resolved.DisplayName, hoursBack, groupedPage, limit, groupedEvictions, groupedNotice, full_text), isRange, windowStart, windowEnd),
                        grouped.Rows.Count > offset + limit);
                }
            }

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(
                postgres, resolved.ServerId, windowStart, now, offset + limit + 1, cancellationToken);

            if (groupByFingerprint && page.Rows.Count > 0)
            {
                /* #12050: statements ran, so this is not a true negative: the text that gives a statement its fingerprint is not stored yet (or is
                   withheld), and a later read can have it. unavailable says the data could exist and does not right now. */
                return McpHelpers.Status(
                    "unavailable",
                    $"No statement with a fingerprint ran on this server in the {CountText.Plural(hoursBack, "hour")} ending {now:yyyy-MM-ddTHH:mm:ssZ}: every statement of the window has no stored text yet or its text is withheld by the sensitive filter. "
                    + "Read without group_by to see them by queryid.");
            }

            if (page.Rows.Count == 0)
            {
                CollectorRunFacts? facts = null;
                async Task<CollectorRunFacts> FactsAsync() => facts ??= await DarlingCollectorRunFactsReader.ReadAsync(
                    postgres, resolved.ServerId, "pg_statement_stats", windowStart, now, cancellationToken);

                /* The capability answer settles the dialect branch and the stock-PostgreSQL branch
                   whenever the store knows the engine (#2532), so this sentence is reached in exactly two
                   states: an Aurora target that produced no rows, which has one genuinely diagnosable
                   cause, and a row whose engine_kind is NULL, where no claim can be made. It names those
                   two rather than repeating the ones that can no longer reach this line. */
                return await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", cancellationToken)
                    /* #2546: the sentence below tells the reader to go and CHECK whether pg_stat_statements
                       is installed in the connected database. The collector has already checked — a 42P01
                       against a database where the extension was never created classifies as a non-fatal
                       skip and stores the CREATE EXTENSION to run. Asking for it here is the whole reason
                       the precondition vocabulary exists on the PostgreSQL side (#2545): the extension is
                       mutable at runtime, so nothing decided at connect time could report it and then stop
                       reporting it when somebody acts on the advice. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", (windowStart, windowEnd), cancellationToken)
                    /* #12963: rows were stored in the window and purged. Asked before the two answers below, which read the runs as an idle
                       window or a setup fault. */
                    ?? await DarlingMcpWindowNotice.NotHeldStatusAsync(
                        postgres, "get_pg_top_queries", resolved, "pg_statement_stats", windowStart, now, "statement", "no statement can be ranked", logger, cancellationToken, await FactsAsync())
                    /* #6226: the collector ran in the window (and has had a baseline: its first run stores nothing by design) and
                       stored no statement, so nothing executed: empty, not a gap. Only inside the raw tier's retention. */
                    ?? (hoursBack <= TimescaleSupport.RawRetentionSpan.TotalHours
                        ? DarlingMcpDataTools.EmptyCollectorRan(
                            await FactsAsync(),
                            "pg_statement_stats", hoursBack, "executed statements", DatabaseFilter.All, requireDeltaBaseline: true,
                            watched: await CollectorWatchReader.JudgeAsync(postgres, resolved.ServerId, null, "pg_statement_stats", windowStart, now, cancellationToken: cancellationToken))
                        : null)
                    ?? await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, resolved.ServerId, windowStart, now, null, cancellationToken)
                    ?? await DarlingServerOfflineNote.UnavailableAsync(
                        postgres, resolved.ServerId, resolved.DisplayName,
                        "No PostgreSQL query statistics for this server and window. Check that "
                        + "pg_stat_statements is installed in the database the collector connects to: it is "
                        + "not installed by default, and on some clusters it exists only in the application "
                        + "database, not in postgres. Also expect an empty window from a SINGLE snapshot: the "
                        + "counters here are per-interval deltas, so the first collection after a restart has "
                        + "nothing to difference against and the window fills on the second. If the server is "
                        + "offline, nothing is being collected from it. Otherwise the store has not yet learned "
                        + "that it is a PostgreSQL server: check list_servers.", cancellationToken);
            }

            if (page.Rows.Count <= offset) return PastOffset(offset, page.Rows.Count);
            var moreThanPage = page.Rows.Count > offset + limit;
            page = page with { Rows = page.Rows.Skip(offset).ToList() };

            var evictions = await DarlingPgStatementReader.GetEvictionInfoAsync(
                postgres, resolved.ServerId, windowStart, now, cancellationToken);
            /* #4966: where the store's coverage of the window starts, probed on the source the web's note probes. Decided after the
               not-collected branch above, which carries no notice. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_top_queries", resolved.ServerName, windowStart, now, emptyAnswer: false, logger, cancellationToken);
            var statementWaits = await DarlingPgWaitSamplingReader.ReadStatementWaitsAsync(
                postgres, resolved.ServerId, windowStart, now, page.Rows.Take(limit).Select(r => r.QueryId).Distinct().ToList(), logger, cancellationToken);
            /* #12055: the newest Performance Insights run's setup state, read only when the window holds no Performance Insights rows (rows say it all). A failed read is null. */
            var insightsStatus = statementWaits.InsightsRows == true
                ? null
                : await DarlingRuntimePrecondition.LatestStatusAsync(postgres, resolved.ServerId, "pg_wait_insights", (windowStart, windowEnd), cancellationToken);
            return Capped(
                WithRange(BuildTopQueriesJson(resolved.DisplayName, hoursBack, page, limit, evictions, notice, full_text, statementWaits, insightsStatus, WatchedRange.IsPast((windowStart, windowEnd))), isRange, windowStart, windowEnd),
                moreThanPage);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2554: a THROW is a miss too, and until now it was the one miss the capability answer could
               not reach. The gate sat inside `if (rows.Count == 0)`, so it only ever spoke when the query
               SUCCEEDED and returned nothing — and a caller on a target that excludes pg_statement_stats got
               a raw SQL error where its sibling get_pg_wait_stats gives the honest "does not run on that
               engine, and never will". (That caller was on stock PostgreSQL until #2625, which gave the
               collector a vanilla pg_stat_statements path; the gate now answers the DIALECT exclusion, and a
               stock-PostgreSQL fault correctly reads as a fault.)

               Consulted HERE rather than moved ahead of the read, which is what it looks like it should be.
               DarlingEngineCapability's contract is explicit that every call site asks AFTER its read came
               back empty, never before: a server whose registry row says one engine while its collected rows
               say another — a re-registration, a restored database — must still get its DATA rather than a
               confident explanation of why it cannot have any. Asking first would trade this defect for that
               one, across every read. On the throw path there is no data to prefer, so the same contract
               points the other way.

               And this stays narrow rather than swallowing failures: NotCollectedStatusAsync returns null
               unless the collector provably cannot run on this server's engine, so a transient error against
               an Aurora target still surfaces as an error. */
            var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", cancellationToken);
            if (gated != null)
            {
                return gated;
            }

            return McpHelpers.FormatError("get_pg_top_queries", ex);
        }
    }

    private static string PastOffset(int offset, int held) =>
        McpHelpers.Status("empty", $"No query shapes past offset {offset}: the window holds {held}.");

    /// <summary>
    /// #12927: the reply held to the budget, lightest rows left off. The page's counts and time follow the rows kept; every share
    /// stays a share of the whole window.
    /// </summary>
    private static string CapTopQueries(string reply, int offset, string windowArgument, bool moreThanPage, int budgetBytes) =>
        McpResponseBudget.CapOffsetReply(reply, "queries", "heaviest first", "query shapes", "limit", offset, windowArgument,
            (payload, kept, inScope) =>
            {
                payload["queries_returned"] = kept;
                payload["truncated"] = moreThanPage || kept < inScope;
                var returnedMs = payload["queries"]!.AsArray().Sum(q => q!["total_exec_time_ms"]!.GetValue<long>());
                var windowMs = payload["total_exec_time_ms"]!.GetValue<long>();
                payload["returned_exec_time_ms"] = returnedMs;
                payload["returned_pct_of_total"] = windowMs > 0 ? Math.Round((double)returnedMs / windowMs * 100, 1) : 0;
            }, budgetBytes);

    /// <summary>
    /// #12276: a range answer names the range it answered, beside the whole-hours <c>hours_back</c> its window covers, so a page that brushed it
    /// reads back the ends it asked for. A trailing window is returned as built.
    /// </summary>
    private static string WithRange(string json, bool isRange, DateTime startUtc, DateTime endUtc)
    {
        if (!isRange || System.Text.Json.Nodes.JsonNode.Parse(json) is not System.Text.Json.Nodes.JsonObject answer)
        {
            return json;
        }

        answer["window_start"] = startUtc.ToString("yyyy-MM-ddTHH:mm:ss.FFFFFFFZ", CultureInfo.InvariantCulture);
        answer["window_end"] = endUtc.ToString("yyyy-MM-ddTHH:mm:ss.FFFFFFFZ", CultureInfo.InvariantCulture);
        return answer.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The response body, split from the tool so a test can assert the wire shape without a store (#2548).
    /// <para><b>The denominator is the window's, not the page's</b> (#3541): every <c>pct_of_total_time</c> divides by
    /// <paramref name="page"/>'s <c>WindowTotalExecTimeMs</c>, so a small limit does not read as everything. The page's own sum
    /// is <c>returned_exec_time_ms</c>, and its share of the window is <c>returned_pct_of_total</c>.</para>
    /// <para>The extra row past <c>limit</c> in <paramref name="page"/> is the truncation signal, cut before the projection.</para>
    /// </summary>
    internal static string BuildTopQueriesJson(
        string serverName,
        int hoursBack,
        DarlingPgStatementReader.PgTopQueriesPage page,
        int limit,
        DarlingPgStatementReader.PgEvictionInfo? evictionInfo = null,
        McpWindowNotice? windowNotice = null,
        bool fullText = false,
        StatementWaitsRead? statementWaits = null,
        string? insightsLatestStatus = null,
        bool pastRange = false)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;
        /* #12055: a caller that did not read the sampler (a test of another field) gets the honest word for it, never an empty list of waits. */
        var waitsRead = statementWaits ?? StatementWaitsRead.Unreadable;

        var windowTotalMs = page.WindowTotalExecTimeMs;
        var returnedMs = rows.Sum(r => r.TotalExecTimeMs);

        var result = rows.Select(r =>
        {
            /* Null when the source did not report the split at all (self-hosted PostgreSQL, #2625), which
               is a different answer from zero and must not become a 0% cache-hit ratio. */
            var storageAndCache = r.StorageBlocksRead + r.OrcacheBlocksHit;
            var statementWait = ShapeStatementWaits(waitsRead, r.QueryId);
            return new
            {
                /* #2548: a STRING, not a number. queryid is a signed int8 whose values are spread over the
                   whole 64-bit range, so most of them are past 2^53 and every parser that decodes JSON
                   numbers as IEEE-754 doubles — JSON.parse, json.loads, most agent tooling — silently
                   rounds one. That is not the same failure as a rounded metric: queryid is the ONLY
                   identity a PostgreSQL statement has, and every use of it (SELECT … WHERE queryid = …,
                   matching this row against the operator's own screen, quoting it in a ticket) is an
                   equality join, which a rounded key loses entirely rather than approximates. A string
                   costs a type change once; a number costs the value on every read. It also matches how
                   SQL Server's query_hash already reaches this surface — as text, never as an integer.
                   database_id stays a number beside it because an oid is unsigned 32-bit and so cannot
                   reach the rounding range. Invariant culture, because a negative id must render with
                   ASCII '-' whatever the host's locale would prefer. */
                queryid = r.QueryId.ToString(CultureInfo.InvariantCulture),
                database_id = r.DatabaseId,
                /* #7731: the name beside the number, so one Query ID in two databases reads as two databases and not as a duplicate. A row
                   stored before the name was collected has none, and says which id it is rather than leaving the field empty. */
                database_name = r.DatabaseName ?? string.Create(CultureInfo.InvariantCulture, $"database {r.DatabaseId}"),
                /* #12273: false when database_name is the "database <id>" label above and not a stored name. The per-query page filters on
                   the name, so its link leaves the database out for a label, and a real database named "database 5" still passes. */
                database_name_known = r.DatabaseName is not null,
                calls = r.Calls,
                total_exec_time_ms = r.TotalExecTimeMs,
                avg_exec_time_ms = r.Calls > 0 ? TrendPayloads.RoundRate((double)r.TotalExecTimeMs / r.Calls, 3) : 0,
                max_exec_time_ms = Math.Round(r.MaxExecTimeMs, 3),
                rows_returned = r.RowsReturned,
                /* Of the WINDOW's total, never of the page's — see the remarks. */
                pct_of_total_time = windowTotalMs > 0 ? Math.Round((double)r.TotalExecTimeMs / windowTotalMs * 100, 1) : 0,
                /* Aurora's I/O split, which is the point of using aurora_stat_statements over the
                   vanilla view. A high orcache share means the reads were cheap local NVMe hits; a
                   high storage share means network round trips to the cluster volume. The community
                   cache-hit ratio cannot distinguish these and so overstates the cost of one and
                   understates the other. */
                shared_blks_hit = r.SharedBlocksHit,
                shared_blks_read = r.SharedBlocksRead,
                storage_blks_read = r.StorageBlocksRead,
                orcache_blks_hit = r.OrcacheBlocksHit,
                orcache_hit_pct_of_reads = storageAndCache > 0
                    ? Math.Round((double)r.OrcacheBlocksHit!.Value / storageAndCache.Value * 100, 1)
                    : (double?)null,
                /* Spills. temp blocks are sort/hash spill to disk, NOT temporary tables - those are
                   the local_blks_* family and a different problem. */
                temp_blks_read = r.TempBlocksRead,
                temp_blks_written = r.TempBlocksWritten,
                wal_bytes = r.WalBytes,
                max_exec_peakmem_bytes = r.MaxPeakMemBytes,
                /* #12054: the window's JIT time and its share, null where the source reports no JIT (pg_stat_statements before 1.10), never 0.
                   The spread is the window's stddev over its mean; a mean of 0 has no spread. */
                jit_time_ms = r.JitTimeMs is { } jitMs ? Math.Round(jitMs, 3) : (double?)null,
                jit_functions = r.JitFunctions,
                /* #12054: over execution plus JIT time, because generation sits outside total_exec_time while optimization and emission sit inside it, so
                   the plain ratio passes 100 for a statement that mostly compiles. This share is a lower bound and never passes 100. It is taken over the
                   intervals whose JIT time could be differenced (a window that straddles V369 leaves the earlier intervals out of both figures). */
                jit_pct_of_exec_time = r.JitTimeMs is { } jitShare && r.JitMeasuredExecTimeMs is { } measuredMs && measuredMs + jitShare > 0
                    ? Math.Round(jitShare / (measuredMs + jitShare) * 100, 1)
                    : (double?)null,
                stddev_exec_time_ms = r.StddevExecTimeMs is { } sd ? Math.Round(sd, 3) : (double?)null,
                mean_exec_time_ms = TrendPayloads.RoundRate(r.MeanExecTimeMs, 3),
                exec_time_spread = r.StddevExecTimeMs is { } sdev && r.MeanExecTimeMs is { } windowMean && windowMean > 0
                    ? Math.Round(sdev / windowMean, 2)
                    : (double?)null,
                // #2219: the statement text, or null when none has been captured for this queryid yet.
                // Null is honest rather than a placeholder — text refreshes hourly, so a statement first
                // seen minutes ago has none, and after a major-version upgrade re-keys queryid the new ids
                // have none until the next refresh. An empty string would read as "the query is blank".
                /* #6131: a preview by default (full_text opts back in), flagged when it cut. */
                query_text = fullText ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, QueryTextPreviewLength),
                query_text_truncated = !fullText && r.QueryText != null && r.QueryText.Length > QueryTextPreviewLength,
                /* #7567: one of the monitoring service's own statements (its collectors' reads, the wait sampler's sleep). Kept
                   in the list, since a heavy collector is worth seeing, but marked so it is not read as the application's. */
                service_statement = r.IsServiceStatement,
                /* #12050: null until the hourly text fetch or the stored text stamp (#12181) reaches the statement, and for a statement whose text the
                   sensitive filter withholds. The key that matches this statement in another database or server (get_query_fleet_summary reads it). */
                statement_fingerprint = r.StatementFingerprint,
                /* #12055: the three events this statement was sampled in most, from the session wait sampler. waits is null, never an empty list,
                   when there is nothing to list, and waits_status says why. */
                waits = statementWait.Waits,
                waits_samples = statementWait.Samples,
                waits_status = statementWait.Status,
            };
        })
        .ToList();

        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            /* #4966: the window floor, right after hours_back. */
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            /* #3541 A3 dialect: the page described as a page. No time bounds — the rows are per-shape
               aggregates over the whole window, so there is no page reach to report, only a cap. */
            queries_returned = result.Count,
            truncated,
            order = "total_exec_time_ms_desc",
            /* The WINDOW's execution time, across every shape that ran — the denominator of every
               pct_of_total_time below. It is NOT the sum of the rows; that is returned_exec_time_ms. */
            total_exec_time_ms = windowTotalMs,
            returned_exec_time_ms = returnedMs,
            returned_pct_of_total = windowTotalMs > 0 ? Math.Round((double)returnedMs / windowTotalMs * 100, 1) : 0,
            /* Every counter here covers the window, so a caller can safely divide one by another.
               Only the two high-water marks are not counters, and saying which is cheaper than
               letting someone assume max_exec_time_ms is a windowed total. */
            note = "All counters cover the requested window: calls, total_exec_time_ms and "
                 + "rows_returned from stored per-interval deltas, and the block and WAL figures "
                 + "differenced across the window's snapshots. max_exec_time_ms and "
                 + "max_exec_peakmem_bytes are high-water marks, not windowed totals. stddev_exec_time_ms and "
                 + "mean_exec_time_ms are the window's own, rebuilt from the differenced sum of squares. The top-level "
                 + "total_exec_time_ms is the WHOLE window's execution time across every query shape, "
                 + "computed in the same statement as the rows; each row's pct_of_total_time divides by it, "
                 + "so the shares on a page do not sum to 100 unless the page is the whole window "
                 + "(offset 0 and truncated = false). returned_exec_time_ms is what the rows returned add up to.",
            /* #12244: set only when no statement of the window carries a WAL figure above zero, which leaves every row's wal_bytes null. */
            wal_note = page.WindowReportsWal
                ? null
                : "No statement in this window has a WAL figure above zero, which is also how a server that does not account WAL per statement (Aurora) reads, so wal_bytes is null rather than 0.",
            evictions = BuildEvictions(evictionInfo),
            waits_source = new
            {
                status = waitsRead.Status,
                instrument = waitsRead.Instrument,
                partial_window = waitsRead.PartialWindow,
                covered_from_utc = waitsRead.CoveredFromUtc,
                /* #12055: the "same rows" claim is made only when the probe saw no Performance Insights rows: with rows, or a probe that failed, get_pg_wait_sampling may answer from Performance Insights. Always the sampler in this answer. Performance Insights is named only in performance_insights, and never added to these waits. */
                source = "sampler",
                performance_insights = ShapePerformanceInsights(waitsRead.InsightsRows, insightsLatestStatus, pastRange),
                note = "waits per statement come from the session wait sampler" + (waitsRead.InsightsRows == false ? " (get_pg_wait_sampling reads the same rows)" : "") + ": sampled, so a floor that misses waits shorter than a sample. "
                     + "Shares are of the statement's own samples; a statement with no sample has waits null and waits_status no_samples. "
                     + "partial_window true means the sampler's first collection in the window came more than one collection interval after its start (covered_from_utc), so the shares cover only the window from there.",
            },
            queries = result,
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// #12055: what this answer says about Performance Insights, or null when it claims nothing. <c>not_joined</c> means Performance Insights has rows in this window (never
    /// that it is on), and get_pg_wait_sampling carries each row's queryid (#12055). <c>permissions</c> and <c>off</c> are the newest Performance Insights run's setup
    /// state, worded by <see cref="DarlingMcpPgWaitSamplingTools.InsightsNote"/> as get_pg_wait_sampling words them.
    /// </summary>
    internal static object? ShapePerformanceInsights(bool? insightsRows, string? latestStatus, bool pastRange = false)
    {
        if (insightsRows == true)
        {
            return new
            {
                status = "not_joined",
                note = "Performance Insights has waits for this window. get_pg_wait_sampling answers from them and carries each row's queryid (Performance Insights' engine statement id) with that statement's calls and total execution ms. "
                     + "The per-statement waits here are the sampler's alone, and the two are never added.",
            };
        }

        var note = DarlingMcpPgWaitSamplingTools.InsightsNote(latestStatus, pastRange);
        return note is null ? null : new { status = latestStatus == "PERMISSIONS" ? "permissions" : "off", note };
    }

    /// <summary>
    /// #12055: one statement's row of the drill-down. The sampled read and its ordering live in <see cref="DarlingPgWaitSamplingReader"/> so the desktop Viewer
    /// reads the same answer (#12201). No sample is <c>waits</c> null with a status that says why, never an empty list, which would read as "this statement never waited".
    /// </summary>
    internal static (object? Waits, long? Samples, string Status) ShapeStatementWaits(StatementWaitsRead read, long queryId)
    {
        var summary = read.For(queryId);
        if (summary.Samples is not { } total)
        {
            return (null, null, summary.Status);
        }

        var top = summary.Top
            .Select(w => new
            {
                event_type = w.EventType,
                @event = w.Event,
                samples = w.SampleCount,
                pct_of_statement_samples = Math.Round((double)w.SampleCount / total * 100, 1), // #12494: a percent, 0 to 100, as on the detail read
            })
            .ToList();
        return (top, total, "ok");
    }

    /// <summary>
    /// #12050: the group_by=fingerprint body. Shares divide by the WINDOW's execution time (statements with no fingerprint included), as the default
    /// body does, so a page never sums to 100% by construction. <paramref name="page"/> holds up to <c>limit + 1</c> rows, the extra one the truncation signal.
    /// </summary>
    internal static string BuildTopFingerprintsJson(
        string serverName,
        int hoursBack,
        DarlingPgStatementReader.PgFingerprintGroupPage page,
        int limit,
        DarlingPgStatementReader.PgEvictionInfo? evictionInfo = null,
        McpWindowNotice? windowNotice = null,
        bool fullText = false)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;
        var windowTotalMs = page.WindowTotalExecTimeMs;
        var returnedMs = rows.Sum(r => r.TotalExecTimeMs);

        var result = rows.Select(r => new
        {
            statement_fingerprint = r.StatementFingerprint,
            database_count = r.DatabaseCount,
            calls = r.Calls,
            total_exec_time_ms = r.TotalExecTimeMs,
            avg_exec_time_ms = r.Calls > 0 ? TrendPayloads.RoundRate((double)r.TotalExecTimeMs / r.Calls, 3) : 0,
            max_exec_time_ms = Math.Round(r.MaxExecTimeMs, 3),
            rows_returned = r.RowsReturned,
            pct_of_total_time = windowTotalMs > 0 ? Math.Round((double)r.TotalExecTimeMs / windowTotalMs * 100, 1) : 0,
            /* Over the databases with at least PgFingerprintSignal.MinCalls calls, null with fewer than two of them. */
            fastest_database_mean_exec_time_ms = TrendPayloads.RoundRate(r.FastestMeanMs, 3),
            slowest_database_mean_exec_time_ms = TrendPayloads.RoundRate(r.SlowestMeanMs, 3),
            slowest_to_fastest_x = r.FastestMeanMs is > 0 && r.SlowestMeanMs is double slowest ? Math.Round(slowest / r.FastestMeanMs.Value, 1) : (double?)null,
            query_text = fullText ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, QueryTextPreviewLength),
            query_text_truncated = !fullText && r.QueryText != null && r.QueryText.Length > QueryTextPreviewLength,
            service_statement = r.IsServiceStatement,
        }).ToList();

        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            group_by = "fingerprint",
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            queries_returned = result.Count,
            truncated,
            order = "total_exec_time_ms_desc",
            total_exec_time_ms = windowTotalMs,
            returned_exec_time_ms = returnedMs,
            returned_pct_of_total = windowTotalMs > 0 ? Math.Round((double)returnedMs / windowTotalMs * 100, 1) : 0,
            /* Statements with no fingerprint (text withheld or not stored yet) are in no row. Their time is in total_exec_time_ms. */
            without_fingerprint_exec_time_ms = page.NoFingerprintExecTimeMs,
            note = "One row per statement fingerprint, summed across the databases of this server. calls, total_exec_time_ms and rows_returned come from the "
                 + "stored per-interval deltas, as in the default read. Block and WAL figures are not in this grouping. total_exec_time_ms at the top is the WHOLE "
                 + "window's execution time, so shares do not sum to 100 unless offset is 0, truncated is false and without_fingerprint_exec_time_ms is 0. The fastest and "
                 + $"slowest database means cover databases with at least {PgFingerprintSignal.MinCalls} calls and are null with fewer than two of them.",
            evictions = BuildEvictions(evictionInfo),
            queries = result,
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// #4677: a full pg_stat_statements evicts its least-used entries (about 5% of its max per pass), so a rare statement can be
    /// missing and a re-admitted one counts only from then. The count is eviction PASSES, not entries. Unknown is
    /// <c>known = false</c> with a null count, never 0: 0 means no pass happened. <c>aurora_without_extension</c> (#8075): the
    /// target is Aurora with pg_stat_statements created in no database, so the web can name that cause.
    /// <c>collector_ran = false</c>: no statement collection run succeeded in the window, so nothing was read.
    /// </summary>
    internal static object BuildEvictions(DarlingPgStatementReader.PgEvictionInfo? info)
    {
        var note = PgStatementEvictionNote.Build(info);
        if (info is null || !info.Known || info.EvictionPasses is null)
        {
            return new
            {
                known = false,
                eviction_passes_in_window = (long?)null,
                max_entries = info?.MaxEntries,
                aurora_without_extension = info is { AuroraWithoutExtension: true },
                collector_ran = info?.CollectorRan ?? true,
                note,
            };
        }

        var passes = info.EvictionPasses.Value;

        return new
        {
            known = true,
            eviction_passes_in_window = (long?)passes,
            max_entries = info.MaxEntries,
            aurora_without_extension = false,
            collector_ran = true,
            note,
        };
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_query_detail"), Description("Gets everything stored about ONE PostgreSQL statement by queryid over the window ending at as_of (default 24h): its text, per-database totals, a time series of calls, execution time, rows, temp blocks and WAL, sampled waits, kernel CPU, captured plan shapes and their changes, the plan-flip regression, sampled predicates and its PG_BAD_ACTOR findings. queryid is a STRING (a 64-bit id, often negative) and belongs to one server: to find the same statement on other servers, pass its statement_fingerprint (from get_pg_top_queries) to get_query_fleet_summary. Every part carries its own status (ok, empty, not_collected, precondition, unavailable, unreadable), so one empty or failed source never blanks the rest. <<GUIDE>> database narrows databases, totals, kcache and predicates only: the series, waits, plans and findings are stored by queryid alone. wal_bytes in databases, totals and series is null where no statement of the window carries a WAL figure above zero, as on Aurora, or where this statement has no statistics row (not measured); on a server that does report WAL, a statement that wrote none reads 0. waits.events are window totals per event, not a time series. insights_waits is the same question answered from AWS Performance Insights (session_seconds per event for this queryid), a separate source never added to waits: not_collected on a target with no Performance Insights collector, empty when the collector ran and stored no wait of this id. kcache needs pg_stat_kcache and is not_collected on Amazon RDS and Aurora. regression compares the mean execution time before the first plan change with the mean after the last, from the stored per-interval deltas. plan_changes lists each plan hash in the order it first appeared. findings holds only cards whose root or leaf fact is this statement's PG_BAD_ACTOR fact from the latest analysis pass. A top-level empty means no statistics row: query_text is still returned when the hourly capture stored it.")]
    public static async Task<string> GetPgQueryDetail(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The queryid from get_pg_top_queries, as a string: PostgreSQL query ids are signed 64-bit and often negative.")] string? queryid = null,
        [Description("Narrow the per-database parts (databases, totals, kcache, predicates) to one database name. Omit for every database that ran the statement.")] string? database = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        /* Taken as TEXT and parsed here, as get_pg_query_duration_trend does: a JSON number rounds a 64-bit id. */
        if (string.IsNullOrWhiteSpace(queryid))
        {
            return McpHelpers.Refusal("queryid", "queryid is required: pass the value from get_pg_top_queries exactly as it appears.");
        }

        if (!long.TryParse(queryid.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedQueryId))
        {
            return McpHelpers.Refusal(
                "queryid",
                $"queryid '{queryid}' is not a 64-bit integer. PostgreSQL query ids are signed and often negative; pass the value from get_pg_top_queries exactly as it appears.");
        }

        var start = windowEnd.AddHours(-hours_back);
        var bucketError = TrendBuckets.Resolve(hours_back, null, 2, TrendBudget.Mcp(TrendBuckets.PgQueryDurationMaxPoints), out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var detail = await PgQueryDetailRead.ReadAsync(
                postgres, resolved.ServerId, parsedQueryId, string.IsNullOrWhiteSpace(database) ? null : database.Trim(), start, windowEnd, bucketMinutes,
                (collector, ct) => QueryDetailGateAsync(postgres, resolved.ServerId, resolved.DisplayName, collector, start, windowEnd, hours_back, ct),
                logger, cancellationToken);
            /* #6984, #4966: the window floor the other windowed reads carry. A SQL Server target answers not_collected at the top, which carries no notice
               (the engine never collects it), as the top-queries read does. */
            var notice = detail.Status == PgQueryDetailStatus.NotCollected
                ? McpWindowNotice.Unavailable
                : await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_query_detail", resolved.ServerName, start, windowEnd, emptyAnswer: detail.Status == PgQueryDetailStatus.Empty, logger, cancellationToken);
            return BuildQueryDetailJson(resolved.DisplayName, hours_back, detail, notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_query_detail", ex);
        }
    }

    /// <summary>
    /// #12273: why a collector has no row for the query in the window, as a status word and a sentence per part. The engine gate first (not_collected, a
    /// permanent gap), then the collector's own recorded precondition, then whether the collector ran in the window at all (empty when it did,
    /// unavailable when it did not). The words are the ones the single-purpose tools answer with.
    /// </summary>
    internal static async Task<(string Status, string Message)?> QueryDetailGateAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collector, DateTime start, DateTime end, int hoursBack, CancellationToken cancellationToken)
    {
        /* #12291: the findings part asks whether an analysis pass finished in the window. The pass writes its own log row, never SUCCESS (AnalysisPassRow),
           so the run-facts read below would always say unavailable. */
        if (collector == PgQueryDetailRead.AnalysisPassCollector)
        {
            return await AnalysisPassRanAsync(postgres, serverId, start, end, cancellationToken)
                ? null
                : (PgQueryDetailStatus.Unavailable, $"No analysis pass finished on {serverName} in this window, so there is nothing to say about this statement's findings from one.");
        }

        if (await DarlingEngineCapability.NotCollectedMessageAsync(postgres, serverId, serverName, collector, cancellationToken) is { } engine)
        {
            return (PgQueryDetailStatus.NotCollected, engine);
        }

        /* #12055: a collector gated to an Aurora or RDS endpoint (pg_wait_insights) is shut out of a self-hosted target, which the kind axis above cannot tell from
           RDS. Its run record can, so a target with no run of it answers not_collected, as the single-purpose reads do (#12289, #12296). */
        if (await DarlingPgRdsOnlyStatus.GapMessageAsync(postgres, serverId, serverName, end, collector, cancellationToken) is { } rdsOnly)
        {
            return (PgQueryDetailStatus.NotCollected, rdsOnly);
        }

        if (await DarlingRuntimePrecondition.MessageAsync(postgres, serverId, serverName, collector, (start, end), cancellationToken) is { } precondition)
        {
            return (PgQueryDetailStatus.Precondition, precondition);
        }

        var facts = await DarlingCollectorRunFactsReader.ReadAsync(postgres, serverId, collector, start, end, cancellationToken);
        var watched = facts.SuccessfulRunsInWindow is > 0
            ? await CollectorWatchReader.JudgeAsync(postgres, serverId, null, collector, start, end, cancellationToken: cancellationToken)
            : null;
        return facts.RanFoundNothing(collector, hoursBack, "rows for this statement", null, false, null, watched) is { } ran
            ? (PgQueryDetailStatus.Empty, ran)
            : (PgQueryDetailStatus.Unavailable, $"The {collector} collector recorded no successful run on {serverName} in this window, so there is nothing to say about this statement from it.");
    }

    /// <summary>#12291: a scheduled analysis pass finished (ANALYZED, which includes one that found too little data to analyze) for the server inside the window.</summary>
    internal const string AnalysisPassRanInWindowSql = """
        SELECT EXISTS (
            SELECT 1
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   status = $3
            AND   collection_time > $4
            AND   collection_time <= $5)
        """;

    private static async Task<bool> AnalysisPassRanAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(AnalysisPassRanInWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.AddWithValue(AnalysisPassRow.CollectorName);
        command.Parameters.AddWithValue(AnalysisPassRow.Analyzed);
        DarlingMcpReadParameters.AddTimestamp(command, start);
        DarlingMcpReadParameters.AddTimestamp(command, end);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static double? Finite(double? value, int digits = 3) =>
        value is { } v && double.IsFinite(v) ? Math.Round(v, digits) : null;

    /// <summary>#12273: the get_pg_query_detail body, split out so the wire shape is asserted without a tool call.</summary>
    internal static string BuildQueryDetailJson(string serverName, int hoursBack, PgQueryDetail d, McpWindowNotice? windowNotice = null)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        var rows = d.Databases;
        /* #12291: the totals are the read's, over every database, not a sum of the listed (capped) rows. */
        var t = d.Totals ?? new PgQueryDetailTotals(0, 0, 0, 0, 0, 0, 0, null);
        var totalCalls = t.Calls;
        var totalMs = t.TotalExecTimeMs;

        /* The duration and the resource buckets share one bucket grid; a bucket either read lacks still shows the other's figures. */
        var resourceAt = d.Series.Value.Resources.ToDictionary(r => r.BucketStartUtc);
        List<(DateTime At, long? Calls, double? Ms, double? Mean, double? Peak, double? CallsPerSecond, DarlingPgTrendReader.PgQueryResourceBucket? Res)> points = d.Series.Value.Duration.Select(p =>
        {
            resourceAt.TryGetValue(p.CollectionTimeUtc, out var res);
            return (At: p.CollectionTimeUtc, Calls: (long?)p.Calls, Ms: (double?)p.TotalExecMs, Mean: p.Calls > 0 ? (double?)p.MeanExecMs : null, Peak: p.PeakMeanExecMs, CallsPerSecond: (double?)p.CallsPerSecond, Res: (DarlingPgTrendReader.PgQueryResourceBucket?)res);
        }).ToList();
        var durationAt = d.Series.Value.Duration.Select(p => p.CollectionTimeUtc).ToHashSet();
        points.AddRange(d.Series.Value.Resources.Where(r => !durationAt.Contains(r.BucketStartUtc))
            .Select(r => (At: r.BucketStartUtc, Calls: (long?)null, Ms: (double?)null, Mean: (double?)null, Peak: (double?)null, CallsPerSecond: (double?)null, Res: (DarlingPgTrendReader.PgQueryResourceBucket?)r)));

        var kcache = d.Kcache.Value;
        var waits = d.Waits.Value;
        var regression = d.Regression.Value;

        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            status = d.Status,
            message = d.Message,
            server = serverName,
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            queryid = d.QueryId.ToString(CultureInfo.InvariantCulture),
            database = d.Database,
            window = new
            {
                start = McpHelpers.FormatUtcInstant(d.StartUtc),
                end = McpHelpers.FormatUtcInstant(d.EndUtc),
                hours_back = hoursBack,
                bucket_minutes = d.BucketMinutes,
            },
            query_text = d.QueryText,
            statement_fingerprint = d.StatementFingerprint,
            service_statement = d.ServiceStatement,
            databases_returned = rows.Count,
            databases_total = d.DatabasesTotal,
            truncated = d.DatabasesTruncated,
            databases = rows.Select(r => new
            {
                database = r.DatabaseName ?? $"database {r.DatabaseId}",
                database_id = r.DatabaseId.ToString(CultureInfo.InvariantCulture),
                calls = r.Calls,
                total_exec_time_ms = r.TotalExecTimeMs,
                mean_exec_time_ms = r.Calls > 0 ? Finite((double)r.TotalExecTimeMs / r.Calls) : null,
                max_exec_time_ms = Finite(r.MaxExecTimeMs),
                rows_returned = r.RowsReturned,
                shared_blks_hit = r.SharedBlocksHit,
                shared_blks_read = r.SharedBlocksRead,
                temp_blks_read = r.TempBlocksRead,
                temp_blks_written = r.TempBlocksWritten,
                wal_bytes = r.WalBytes,
            }),
            totals = new
            {
                calls = totalCalls,
                total_exec_time_ms = totalMs,
                mean_exec_time_ms = totalCalls > 0 ? Finite((double)totalMs / totalCalls) : null,
                rows_returned = t.RowsReturned,
                shared_blks_hit = t.SharedBlocksHit,
                shared_blks_read = t.SharedBlocksRead,
                temp_blks_read = t.TempBlocksRead,
                temp_blks_written = t.TempBlocksWritten,
                wal_bytes = t.WalBytes,
                pct_of_window_time = d.WindowTotalExecTimeMs > 0 ? Finite((double)totalMs / d.WindowTotalExecTimeMs * 100, 2) : null,
            },
            series_status = d.Series.Status,
            series_message = d.Series.Message,
            series = points.OrderBy(p => p.At).Select(p => new
            {
                collection_time = McpHelpers.FormatUtcInstant(p.At),
                calls = p.Calls,
                total_exec_ms = Finite(p.Ms),
                mean_exec_ms = Finite(p.Mean),
                rows = p.Res?.Rows,
                temp_blks_read = p.Res?.TempBlksRead,
                temp_blks_written = p.Res?.TempBlksWritten,
                wal_bytes = p.Res?.WalBytes,
                peak_mean_exec_ms = Finite(p.Peak),
                calls_per_second = Finite(p.CallsPerSecond),
                counter_resets = p.Res?.CounterResets,
            }),
            waits = new
            {
                status = d.Waits.Status,
                message = d.Waits.Message,
                samples = waits?.Samples,
                events = waits is null ? [] : waits.Events.Select(w => new
                {
                    event_type = w.EventType,
                    @event = w.Event,
                    samples = w.SampleCount,
                    pct_of_statement_samples = Finite((double)w.SampleCount / Math.Max(1, waits.Samples) * 100, 1), // #12494: a percent, 0 to 100, as on the top-queries read
                }).ToList(),
            },
            /* #12055: the waits Performance Insights stored for this queryid (its sql_db_id), a source apart from the sampler's waits above, and the two are never added. A
               part the read did not make (a caller built by hand) says nothing. */
            insights_waits = d.InsightsWaits is null ? null : new
            {
                status = d.InsightsWaits.Status,
                message = d.InsightsWaits.Message,
                /* session_seconds is the statement's load over EVERY event of the window, the denominator of each share, and truncated says the listed events are its busiest. */
                session_seconds = d.InsightsWaits.Value is null ? (double?)null : Finite(d.InsightsWaits.Value.SessionSeconds),
                truncated = d.InsightsWaits.Value?.Truncated ?? false,
                events = d.InsightsWaits.Value is null ? [] : d.InsightsWaits.Value.Events.Select(w => new
                {
                    event_type = w.EventType,
                    @event = w.Event,
                    session_seconds = Finite(w.SessionSeconds),
                    pct_of_statement_session_seconds = Finite(w.SessionSeconds / Math.Max(double.Epsilon, d.InsightsWaits.Value.SessionSeconds) * 100, 1),
                }).ToList(),
            },
            kcache = new
            {
                status = d.Kcache.Status,
                message = d.Kcache.Message,
                user_ms = Finite(kcache?.UserMs),
                system_ms = Finite(kcache?.SystemMs),
                read_bytes = kcache?.ReadBytes,
                write_bytes = kcache?.WriteBytes,
                databases = kcache?.Databases,
            },
            plans = new
            {
                status = d.Plans.Status,
                message = d.Plans.Message,
                shapes = d.Plans.Value.Select(s => new
                {
                    plan_hash = s.PlanHash,
                    plan_source = s.PlanSource,
                    plan_note = DarlingMcpPgPlanTools.PlanSourceNote(s.PlanSource),
                    top_node_type = s.TopNodeType,
                    node_count = s.NodeCount,
                    captures = s.Captures,
                    total_duration_ms = Finite(s.TotalDurationMs),
                    max_duration_ms = Finite(s.MaxDurationMs),
                    avg_duration_ms = Finite(s.AvgDurationMs),
                    first_seen = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(s.FirstSeen, DateTimeKind.Utc)),
                    last_seen = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(s.LastSeen, DateTimeKind.Utc)),
                }),
            },
            plan_changes = d.PlanChanges.Select(c => new
            {
                at = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(c.At, DateTimeKind.Utc)),
                from_plan_hash = c.FromPlanHash,
                to_plan_hash = c.ToPlanHash,
            }),
            regression = new
            {
                status = d.Regression.Status,
                message = d.Regression.Message,
                mean_before_ms = Finite(regression?.MeanBeforeMs),
                mean_after_ms = Finite(regression?.MeanAfterMs),
                ratio = Finite(regression?.Ratio),
                calls_before = regression?.CallsBefore,
                calls_after = regression?.CallsAfter,
                flip_time = regression is null ? null : McpHelpers.FormatUtcInstant(regression.FlipTimeUtc),
            },
            predicates = new
            {
                status = d.Predicates.Status,
                message = d.Predicates.Message,
                rows_returned = d.Predicates.Value.Count,
                rows_total = d.PredicatesTotal,
                truncated = d.PredicatesTruncated,
                rows = d.Predicates.Value.Select(p => new
                {
                    database = p.DatabaseName,
                    schema = p.SchemaName,
                    table = p.TableName,
                    column = p.ColumnName,
                    @operator = p.Operator,
                    sample_count = p.SampleCount,
                    rows_evaluated = p.RowsEvaluated,
                    rows_filtered = p.RowsFiltered,
                    filtered_pct = Finite(p.FilteredPct),
                    worst_estimate_error_ratio = Finite(p.WorstEstimateErrorRatio),
                }),
            },
            findings = new
            {
                status = d.Findings.Status,
                message = d.Findings.Message,
                rows = d.Findings.Value.Select(f => new
                {
                    analysis_time = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(f.AnalysisTime, DateTimeKind.Utc)),
                    severity = Finite(f.Severity),
                    confidence = Finite(f.Confidence),
                    category = f.Category,
                    story_path = f.StoryPath,
                    story_text = FactAdvice.ReadableStoryText(f.StoryText),
                    root_fact_key = f.RootFactKey,
                    leaf_fact_key = f.LeafFactKey,
                }),
            },
        }, McpHelpers.JsonOptions), notice);
    }
}
