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
using PerformanceMonitor.Darling.Storage;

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
    [McpServerTool(Name = "get_pg_top_queries"), Description("Gets top PostgreSQL query shapes by total execution time over the window ending at as_of (default 24h), from pg_stat_statements. Aurora adds an I/O source split, peak memory and WAL bytes; elsewhere null, not zero. query_text is null until hourly capture reaches that queryid (also true right after a major upgrade). queryid is a STRING: JSON doubles silently round a 64-bit value; compare and join as text. database_name is 'database <id>' if uncollected. limit bounds the page only: pct_of_total_time divides by the WHOLE window's total_exec_time_ms, so shares never sum to 100%. <<GUIDE>> Gets the top PostgreSQL query shapes by total execution time over a time period, wherever pg_stat_statements is installed: on Amazon Aurora the collector reads aurora_stat_statements(), and on any other PostgreSQL the vanilla view, with the Aurora-only columns null rather than zero. On Aurora that includes the I/O source breakdown, which stock PostgreSQL cannot provide: a block 'read' may have come from the distributed storage volume or from the local NVMe Optimized Reads cache, and the two have very different costs. Also reports peak memory per statement (Aurora only), the closest PostgreSQL equivalent of a memory grant, and WAL bytes generated, which has no SQL Server DMV counterpart. Returns query_text for each statement, captured hourly and keyed on queryid, or null when none has been captured yet (a statement first seen minutes ago, or a queryid minted by a major-version upgrade). queryid itself is stable within a major version but changes across a major upgrade, which is exactly why the text is STORED rather than fetched live: after an upgrade the live view no longer holds the old ids, so their text would otherwise be unrecoverable and the history would read as a list of integers. queryid is returned as a STRING, not a number: it is a signed 64-bit value spread over the whole int8 range, so most ids exceed what a JSON number survives and a numeric wire form would be silently rounded by any parser that decodes numbers as IEEE-754 doubles, after which it matches nothing. Compare it and join on it as text. This is a separate tool from get_top_queries_by_cpu, which covers SQL Server. THE PAGE IS BOUNDED BY limit: queries_returned is how many shapes you got, truncated says the window held more, and the rows are the heaviest so the ones past the cap are lighter. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_time's denominator is total_exec_time_ms, the WHOLE window's execution time across every query shape, computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_exec_time_ms (what the page adds up to) and total_exec_time_ms is the work the cap left out; returned_pct_of_total is that ratio stated once. query_text is a 400-character preview by default (query_text_truncated marks a cut row); full_text=true returns each statement whole. SERVICE STATEMENTS: service_statement is true for a statement the monitoring service itself ran (its collectors' reads). Such rows stay in the list, since a heavy collector is worth seeing, and their time is counted in the total_exec_time_ms denominator behind pct_of_total_time, so shares read lower than the application's own. Filter on the flag to read the application alone. The wait sampler's own sleep between snapshots is idle time, not load, and is left out of the list and out of total_exec_time_ms. JIT AND SPREAD: jit_time_ms is the window's JIT compile time (generation, inlining, optimization and emission, never deform, which PostgreSQL 17 already counts inside generation) and jit_pct_of_exec_time is jit_time_ms over total_exec_time_ms plus jit_time_ms: a lower bound on the share of the statement's time spent compiling, because generation is not part of total_exec_time_ms, and it never passes 100. Both are null where pg_stat_statements has no JIT columns (before version 1.10, PostgreSQL 15), and 0 means JIT was measured and idle. A large share on a short statement means jit_above_cost is too low for it: raise jit_above_cost, or turn jit off for the role or database. stddev_exec_time_ms and mean_exec_time_ms are the window's own, the standard deviation of execution time over the window's calls (pooled over every user and top-level entry of the statement) and their mean, and exec_time_spread is their ratio: a spread above about 1 says one query shape has two very different costs, which is what parameter sensitivity looks like when no plans are captured. STATEMENT FINGERPRINT: statement_fingerprint is a UUID, the first 16 bytes of the sha256 of the statement text with comments removed and whitespace collapsed, the same on every database and server where queryid is not (through PostgreSQL 17 queryid is built from object ids). It is not stable across PostgreSQL major versions (16 normalizes utility statements, 18 shortens IN lists) or over a reset or eviction that gives a queryid a new first text, so one statement can carry two fingerprints. It is null when the text is withheld or not stored yet. group_by=fingerprint sums one fingerprint across the databases of the server: each row adds database_count, the fastest and slowest database mean over databases with at least 50 calls and their ratio, and carries calls, execution time and rows only (no block or WAL figures). Statements with no fingerprint are in no row: without_fingerprint_exec_time_ms totals them. get_query_fleet_summary takes a fingerprint across servers. WAITS PER STATEMENT: each query_id row carries waits, the three wait events the statement was sampled in most (event_type, event, samples, pct_of_statement_samples), with waits_samples the statement's samples of every event and waits_status saying what an empty answer means. The source is the session wait sampler, the same rows get_pg_wait_sampling reads (the pg_wait_sampling extension where installed, the service's own one-second snapshots elsewhere, Aurora included), so it is SAMPLED: a floor that misses waits shorter than a sample, read it as a ranking, not a duration. A share is of the statement's own samples, and CPU / Running is a sample where the backend was not waiting. waits_status ok: waits is the list. no_samples: the sampler ran and saw this statement in no sample in the window, so waits is null: a short or rare statement, a window of one collection, or a target that does not report a query id (PostgreSQL 13 and older); null is not 'no waits'. sampler_off: no wait sampler has recorded on this server. unreadable: the sampler store could not be read this time. The sampler keeps no database, so a queryid that two databases share shows the same waits on both rows. waits_source names the instrument. group_by=fingerprint rows carry no waits.")]
    public static async Task<string> GetPgTopQueries(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum query shapes to return, heaviest first. Default 20. Bounds the page: read truncated to know whether more exist; shares stay of the whole window regardless.")] int limit = 20,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("query_id (default): one row per queryid and database. fingerprint: one row per statement fingerprint, summed across the server's databases.")] string group_by = "query_id",
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var groupByFingerprint = string.Equals(group_by, "fingerprint", StringComparison.OrdinalIgnoreCase);
        if (!groupByFingerprint && !string.Equals(group_by, "query_id", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("group_by", $"Invalid group_by value '{group_by}'. Must be query_id or fingerprint.");
        }

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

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
                    postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, cancellationToken);
                if (grouped.Rows.Count > 0)
                {
                    var groupedEvictions = await DarlingPgStatementReader.GetEvictionInfoAsync(
                        postgres, resolved.ServerId, now.AddHours(-hours_back), now, cancellationToken);
                    var groupedNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                        postgres, "get_pg_top_queries", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);
                    return BuildTopFingerprintsJson(resolved.DisplayName, hours_back, grouped, limit, groupedEvictions, groupedNotice, full_text);
                }
            }

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, cancellationToken);

            if (groupByFingerprint && page.Rows.Count > 0)
            {
                /* #12050: statements ran, so this is not a true negative: the text that gives a statement its fingerprint is not stored yet (or is
                   withheld), and a later read can have it. unavailable says the data could exist and does not right now. */
                return McpHelpers.Status(
                    "unavailable",
                    $"No statement with a fingerprint ran on this server in the {hours_back} hours ending {now:yyyy-MM-ddTHH:mm:ssZ}: every statement of the window has no stored text yet or its text is withheld by the sensitive filter. "
                    + "Read without group_by to see them by queryid.");
            }

            if (page.Rows.Count == 0)
            {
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
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", cancellationToken)
                    /* #6226: the collector ran in the window (and has had a baseline: its first run stores nothing by design) and
                       stored no statement, so nothing executed: empty, not a gap. Only inside the raw tier's retention. */
                    ?? (hours_back <= TimescaleSupport.RawRetentionSpan.TotalHours
                        ? DarlingMcpDataTools.EmptyCollectorRan(
                            await DarlingCollectorRunFactsReader.ReadAsync(postgres, resolved.ServerId, "pg_statement_stats", now.AddHours(-hours_back), now, cancellationToken),
                            "pg_statement_stats", hours_back, "executed statements", DatabaseFilter.All, requireDeltaBaseline: true)
                        : null)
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

            var evictions = await DarlingPgStatementReader.GetEvictionInfoAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, cancellationToken);
            /* #4966: where the store's coverage of the window starts, probed on the source the web's note probes. Decided after the
               not-collected branch above, which carries no notice. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_top_queries", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);
            var statementWaits = await ReadStatementWaitsAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, page.Rows.Take(limit).Select(r => r.QueryId).Distinct().ToList(), logger, cancellationToken);
            return BuildTopQueriesJson(resolved.DisplayName, hours_back, page, limit, evictions, notice, full_text, statementWaits);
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

    /// <summary>
    /// The response body, split out from the tool so the WIRE SHAPE can be asserted directly (#2548). The
    /// tool itself needs a live store and a resolved server, neither of which a serialization guard has any
    /// business standing up — and a guard that re-implements the projection instead would keep passing while
    /// the shipped one drifted underneath it.
    ///
    /// <para><b>The denominator is the window's, not the page's</b> (#3541 A7). <paramref name="page"/> carries
    /// <c>WindowTotalExecTimeMs</c> from the same statement as its rows, and every <c>pct_of_total_time</c> divides
    /// by THAT. The previous shape divided by the sum of the rows fetched, so at <c>limit = 3</c> the three
    /// shares summed to 100% and read as "these three are everything" to any agent holding only the JSON.
    /// The page's own sum still travels, under a name that says what it is (<c>returned_exec_time_ms</c>), and
    /// the ratio of the two is stated once as <c>returned_pct_of_total</c> — the honest form of "the top N
    /// account for X%".</para>
    ///
    /// <para><paramref name="page"/> holds up to <c>limit + 1</c> rows; the extra one is the truncation signal
    /// and is cut before the projection. The window total is unaffected by the cut by construction.</para>
    /// </summary>
    internal static string BuildTopQueriesJson(
        string serverName,
        int hoursBack,
        DarlingPgStatementReader.PgTopQueriesPage page,
        int limit,
        DarlingPgStatementReader.PgEvictionInfo? evictionInfo = null,
        McpWindowNotice? windowNotice = null,
        bool fullText = false,
        StatementWaitsRead? statementWaits = null)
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
                calls = r.Calls,
                total_exec_time_ms = r.TotalExecTimeMs,
                avg_exec_time_ms = r.Calls > 0 ? Math.Round((double)r.TotalExecTimeMs / r.Calls, 3) : 0,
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
                mean_exec_time_ms = r.MeanExecTimeMs is { } mean ? Math.Round(mean, 3) : (double?)null,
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
                 + "(truncated = false). returned_exec_time_ms is what the rows returned add up to.",
            evictions = BuildEvictions(evictionInfo),
            waits_source = new
            {
                status = waitsRead.Status,
                instrument = waitsRead.Instrument,
                partial_window = waitsRead.PartialWindow,
                covered_from_utc = waitsRead.CoveredFromUtc,
                note = "waits per statement come from the session wait sampler (get_pg_wait_sampling reads the same rows): sampled, so a floor that misses waits shorter than a sample. "
                     + "Shares are of the statement's own samples; a statement with no sample has waits null and waits_status no_samples. "
                     + "partial_window true means the sampler's first collection in the window came more than one collection interval after its start (covered_from_utc), so the shares cover only the window from there.",
            },
            queries = result,
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>The most events a statement row lists (#12055).</summary>
    internal const int TopWaitsPerStatement = 3;

    /// <summary>
    /// #12055: the sampler's answer for one page of statements. <see cref="Status"/> is the read's own state: <c>ok</c> (the store was read), <c>sampler_off</c> (it was
    /// read and no sampler has ever recorded on this server) or <c>unreadable</c> (the read failed). A statement absent from <see cref="ByQuery"/> was not seen in the window.
    /// </summary>
    internal sealed record StatementWaitsRead(
        string Status, string? Instrument, IReadOnlyDictionary<long, List<DarlingPgWaitSamplingReader.StatementWait>> ByQuery,
        DateTime? CoveredFromUtc = null, bool PartialWindow = false)
    {
        public static StatementWaitsRead Unreadable { get; } = new("unreadable", null, new Dictionary<long, List<DarlingPgWaitSamplingReader.StatementWait>>());
    }

    /// <summary>
    /// #12055: reads the page's statements' waits and the instrument that fed them. The drill-down is an addition to the statement list, so a failed read here
    /// answers <c>unreadable</c> on every row and the list itself still returns (a cancelled read still cancels).
    /// </summary>
    internal static async Task<StatementWaitsRead> ReadStatementWaitsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyCollection<long> queryIds,
        ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var byQuery = await DarlingPgWaitSamplingReader.GetStatementWaitsAsync(postgres, serverId, startUtc, endUtc, queryIds, cancellationToken);
            var instrument = await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, serverId, cancellationToken);
            var firstReading = await DarlingPgWaitSamplingReader.GetFirstReadingAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
            /* The sampler is off for this window when it made no collection in it and either never recorded an instrument or last recorded one before the
               window began. The instrument row is kept forever, so a sampler that ran once and stopped must not read as one that ran and saw nothing of
               these statements (#12055). Its stamp is refreshed hourly, so a recorded instrument stamped inside the window with no collection means the sampler
               ran and saw nothing. */
            var off = firstReading == null && (instrument == null || instrument.RecordedAtUtc < startUtc);
            /* Collections that begin after the window's start by more than one cadence mean the shares cover part of the window only: the sampler started, or
               its retention begins, partway through it. The default cadence is used, not the server's own override. */
            var partial = firstReading != null
                && firstReading.Value > startUtc.AddMinutes(CollectorScheduleDefaults.All["pg_wait_sampling"].FrequencyMinutes);
            return new StatementWaitsRead(off ? "sampler_off" : "ok", instrument?.Instrument, byQuery, firstReading, partial);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "get_pg_top_queries: the sampled waits of the page's statements could not be read");
            return StatementWaitsRead.Unreadable;
        }
    }

    /// <summary>
    /// #12055: one statement's row of the drill-down. The three events with the most samples (ties by name), each with its share of the statement's samples of
    /// EVERY event, so three shares need not reach 100. No sample is <c>waits</c> null with <c>no_samples</c>, never an empty list, which would read as
    /// "this statement never waited".
    /// </summary>
    internal static (object? Waits, long? Samples, string Status) ShapeStatementWaits(StatementWaitsRead read, long queryId)
    {
        if (read.Status == "unreadable")
        {
            return (null, null, "unreadable");
        }

        /* An event with no sample in the window is no wait that happened in it: a statement whose every counter stayed flat has no samples, and a total of 0
           would make the share below 0 / 0, NaN, which the tool's JSON options cannot write (the whole reply then fails). Dropped here, where both the MCP
           tool and the web read take their shape, so the total is above 0 whenever a share is computed. */
        var all = read.ByQuery.TryGetValue(queryId, out var seen) ? seen.Where(w => w.SampleCount > 0).ToList() : [];
        if (all.Count == 0)
        {
            return (null, null, read.Status == "sampler_off" ? "sampler_off" : "no_samples");
        }

        long total = all.Sum(w => w.SampleCount);
        var top = all
            .OrderByDescending(w => w.SampleCount)
            .ThenBy(w => w.EventType, StringComparer.Ordinal)
            .ThenBy(w => w.Event, StringComparer.Ordinal)
            .Take(TopWaitsPerStatement)
            .Select(w => new
            {
                event_type = w.EventType,
                @event = w.Event,
                samples = w.SampleCount,
                pct_of_statement_samples = Math.Round((double)w.SampleCount / total * 100, 1),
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
            avg_exec_time_ms = r.Calls > 0 ? Math.Round((double)r.TotalExecTimeMs / r.Calls, 3) : 0,
            max_exec_time_ms = Math.Round(r.MaxExecTimeMs, 3),
            rows_returned = r.RowsReturned,
            pct_of_total_time = windowTotalMs > 0 ? Math.Round((double)r.TotalExecTimeMs / windowTotalMs * 100, 1) : 0,
            /* Over the databases with at least PgFingerprintSignal.MinCalls calls, null with fewer than two of them. */
            fastest_database_mean_exec_time_ms = r.FastestMeanMs is double fast ? Math.Round(fast, 3) : (double?)null,
            slowest_database_mean_exec_time_ms = r.SlowestMeanMs is double slow ? Math.Round(slow, 3) : (double?)null,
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
                 + "window's execution time, so shares do not sum to 100 unless truncated is false and without_fingerprint_exec_time_ms is 0. The fastest and "
                 + $"slowest database means cover databases with at least {PgFingerprintSignal.MinCalls} calls and are null with fewer than two of them.",
            evictions = BuildEvictions(evictionInfo),
            queries = result,
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// #4677: pg_stat_statements evicts its least-used entries (about 5% of pg_stat_statements.max per pass) when the
    /// table is full, so a rarely-run statement can be missing and a re-admitted one counts only from then. The count
    /// is eviction PASSES, not entries. Unknown (no run in the window observed the counter) is <c>known = false</c>
    /// with a null count, never 0: 0 means the counter was read and no pass happened. <c>aurora_without_extension</c>
    /// (#8075) is true when the unknown is explained by the Aurora native path: the target is Aurora and the extension
    /// inventory shows pg_stat_statements created in no database, so the web's short sentence can name that cause.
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
            note,
        };
    }
}
