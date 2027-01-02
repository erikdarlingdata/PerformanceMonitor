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
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for PostgreSQL blocking chains, paired with the <c>pg_blocking</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgBlockingTools
{
    /// <summary>
    /// What to do about a root blocker, keyed on the root's own state. Each branch is a different action: killing a mid-query backend loses work,
    /// and tuning a query that is not running fixes nothing.
    /// </summary>
    internal static string RemedyFor(string? rootState, bool idleInTransaction, long xactDurationMs)
    {
        if (idleInTransaction || string.Equals(rootState, "idle in transaction", StringComparison.Ordinal))
        {
            return "The root is IDLE IN TRANSACTION: it holds locks and is running nothing, so there is no "
                 + "query to tune and no work in progress to protect. This is an application defect: a "
                 + "transaction opened and then left open across think time, a missing commit on an error "
                 + "path, or a connection pool handing back a dirty connection. Find the code path from "
                 + "application_name; bound the class of failure with "
                 + "idle_in_transaction_session_timeout so it cannot recur unbounded.";
        }

        if (string.Equals(rootState, "idle in transaction (aborted)", StringComparison.Ordinal))
        {
            return "The root is IDLE IN TRANSACTION (ABORTED): its transaction already failed and every "
                 + "further statement will error, yet it still holds its locks until the client issues "
                 + "ROLLBACK. Nothing it is doing can succeed, so this is the cheapest root to clear. The "
                 + "client is not handling an error it already received, that is the bug.";
        }

        if (string.Equals(rootState, "active", StringComparison.Ordinal))
        {
            return "The root is ACTIVE: a real query holding locks while it runs. Tune the query or shorten "
                 + "the transaction; killing it discards work and the next execution will block the same way. "
                 + "If the statement is fast but the TRANSACTION is long, the lock is being held across "
                 + "statements, and moving the write later in the transaction is usually the fix."
                 + (xactDurationMs > 0
                     ? $" Its transaction had been open {xactDurationMs} ms when sampled."
                     : string.Empty);
        }

        if (string.Equals(rootState, PgBlockingTreeBuilder.PreparedTransactionState, StringComparison.Ordinal))
        {
            return "The root is a PREPARED TRANSACTION: PREPARE TRANSACTION ran and nobody has finished it. It has no "
                 + "session to terminate and holds its locks until then, across a restart too. "
                 + PgBlockingTreeBuilder.PreparedTransactionAction
                 + " Check with the owner of the transaction manager which of the two is right.";
        }

        if (rootState is null)
        {
            return "The root's own state was not captured: it left pg_stat_activity between the blocked "
                 + "backends being read and its own row being looked up, which means the chain resolved on "
                 + "its own. Nothing to act on unless it recurs.";
        }

        return $"The root is in state '{rootState}' while holding locks. Identify it in pg_stat_activity by "
             + "pid and establish what transaction it has open; a root that is neither active nor idle in "
             + "transaction usually means it is waiting on something else: a lock outside this chain, or a "
             + "client that stopped reading.";
    }

    /// <summary>The finding on a window with captures and no blocking in any of them. The count carries the thousands separator the other
    /// counts in the reply text use (#8572: "any of the 1438 captures").</summary>
    internal static string NoBlockingFinding(long capturesTotal) =>
        $"No blocking was present in any of the {capturesTotal.ToString("N0", CultureInfo.InvariantCulture)} captures in this "
        + "window. Note the limit of that statement: captures are periodic, so blocking that "
        + "started and cleared between two of them left no trace. PostgreSQL has no "
        + "engine-side blocked-process recorder to fall back on.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_blocking"), Description("PostgreSQL blocking chains, one entry per chain with its ROOT blocker and a remedy keyed to the root's state (idle in transaction: an application defect; active: a query to tune), in recommended_actions. Query texts are previews unless full_text. This is a periodic SAMPLE, not an event log. Blocking shorter than the interval is never seen; empty means none was SAMPLED, not none happened. Capture counts say how many samples the window held. Cycles (deadlocks) are reported separately, never folded into a chain. root_backend_id is a STRING; compare as text, never as a number. <<GUIDE>> Gets PostgreSQL blocking chains that were captured for a server, assembled from the stored edge list into one entry per chain with its ROOT blocker identified and attributed. Use this when sessions are timing out, waiting, or piling up on a PostgreSQL target, or to check whether a past slowdown involved lock contention. Reports for each captured chain: the root blocker's pid, state, application, username and query text, how many sessions were behind it in total and directly, how deep the chain went, the longest-waiting victim, and how many separate captures that same backend has been the root of - which distinguishes one stuck session from a recurring pattern. worst_victim_wait_ms is how long that victim had waited for its lock (PostgreSQL 14 and later); before 14, on a wait that had only just begun and on older rows it is the duration of the victim's query, which can be longer than its wait. Also returns a specific remedy per root state, because an 'idle in transaction' root is an application defect while an 'active' root is a query-tuning problem and the two need opposite responses. root_pid 0 with root_state 'prepared transaction' is a transaction left by PREPARE TRANSACTION, which only COMMIT PREPARED or ROLLBACK PREPARED ends. This is a periodic SAMPLE, not an event log. Unlike SQL Server's blocked-process report, PostgreSQL records nothing on its own, so blocking shorter than the collection interval is never seen and an empty result means 'none was sampled', not 'none happened' - the capture counts in the response say how many samples the window actually contains. root_backend_id is returned as a STRING, not a number, and it is the value to compare a root blocker across captures with: it is a 64-bit composite of the backend's start time and its pid, always well past what a JSON number survives, so a numeric wire form would round DIFFERENT backends onto the same id rather than merely lose one. root_query and worst_victim_query are 150-character previews unless full_text is true: root_query_truncated and worst_victim_query_truncated say one was cut here, while query_text_may_be_truncated says PostgreSQL may have cut it before it was stored. recommended_actions holds the remedy for each root_state once, instead of on every chain (root_state_not_captured is for a null root_state), and cycles_finding explains a cycle once. The reply is held to the 32,768-byte response budget, with full_text too: when the chains do not fit, the worst whole chains are kept and budget_truncated is true with a budget_note saying how many of how many fit. Cycles are cut the same way, newest kept, under cycles_budget_truncated and cycles_budget_note, and cycles_sampled still counts the cycles read. The worst chain is always returned whole. Works on any PostgreSQL target including standbys.")]
    public static Task<string> GetPgBlocking(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum chains to return, worst-first by victim count. Default 50. Also caps cycles. Read truncated and cycles_truncated to know whether the window held more than were returned.")] int limit = 50,
        [Description("True: one chain per root blocker, its worst sample. Default false: every sample.")] bool one_per_root = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each chain's whole root_query and worst_victim_query instead of 150-character previews. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgBlocking(postgres, server_name, hours_back, limit, one_per_root, as_of, full_text, McpResponseBudget.DefaultBytes, logger, cancellationToken);

    /// <summary>
    /// get_pg_blocking under an explicit <paramref name="responseByteBudget"/>. A null budget keeps every chain with its own
    /// recommended_action, as the web page's <c>/api/read</c> mirror reads it, with <paramref name="full_text"/> for the whole statements.
    /// </summary>
    internal static async Task<string> GetPgBlocking(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, bool one_per_root, string? as_of,
        bool full_text, int? responseByteBudget, ILogger? logger, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitValidation = McpHelpers.ValidateTop(limit);
        if (limitValidation != null) return limitValidation;

        try
        {
            var now = windowEnd;
            var startUtc = now.AddHours(-hours_back);

            /* #7455 (the #3653 dialect): limit + 1 as the fetch for chains and for cycles, so the reply says
               whether the window held more of either than the page. The chain page is the worst chains by
               victim count, and a reader of 50 chains could not tell a quiet window from a cut one. */
            var fetchedChains = one_per_root
                ? await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(
                    postgres, resolved.ServerId, startUtc, now, limit + 1, cancellationToken)
                : await DarlingPgBlockingReader.GetPgBlockingChainsAsync(
                    postgres, resolved.ServerId, startUtc, now, limit + 1, cancellationToken);
            var (chains, chainsTruncated) = McpHelpers.BoundPage(fetchedChains, limit);

            /* The denominator comes first because it is what makes an empty answer honest. */
            var captures = await DarlingPgBlockingReader.GetPgBlockingCaptureCountsAsync(
                postgres, resolved.ServerId, startUtc, now, cancellationToken);

            /* Cycles are read separately and MUST be, because the chain query structurally cannot see them:
               it finds a root by absence, and in a cycle every participant is blocked. Without this the
               tool would report "no blocking" from a capture that recorded a deadlock. */
            var fetchedCycles = await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(
                postgres, resolved.ServerId, startUtc, now, limit + 1, cancellationToken);
            var (cycles, cyclesTruncated) = McpHelpers.BoundPage(fetchedCycles, limit);

            var cycleEntries = BuildCycleEntries(cycles);

            /* #12933: the collection log outlives the blocking rows, so the window's notice is read first and the captures are counted
               from where the kept rows start. A window with no captures at all answers below with no notice. */
            var nothingFound = chains.Count == 0 && cycleEntries.Count == 0;
            var (notice, capturesAfter) = nothingFound && captures.CapturesTotal == 0
                ? (McpWindowNotice.Unavailable, null)
                : await DarlingMcpWindowNotice.ReadForToolWithKeptStartAsync(
                    postgres, "get_pg_blocking", resolved.ServerName, startUtc, now, emptyAnswer: nothingFound, logger, cancellationToken);
            var kept = capturesAfter is DateTime after
                ? await DarlingPgBlockingReader.GetPgBlockingCaptureCountsAsync(postgres, resolved.ServerId, after, now, cancellationToken)
                : captures;

            if (chains.Count == 0 && cycleEntries.Count > 0)
            {
                /* Cycles but no chains. Reporting "no blocking sampled" here would be a flat lie. */
                var cyclesOnly = DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    status = "cycles_only",
                    cycles_truncated = cyclesTruncated,
                    captures_total = kept.CapturesTotal,
                    captures_with_blocking = kept.CapturesWithBlocking,
                    pct_of_captures_with_blocking = PercentWithBlocking(kept),
                    cycles_sampled = cycleEntries.Count,
                    finding =
                        "Blocking was captured, but every participant was itself blocked: a lock cycle "
                        + "(deadlock) rather than a chain with a root. There is no root blocker to name.",
                    cycles = cycleEntries,
                }, McpHelpers.JsonOptions), notice);
                return responseByteBudget is int cyclesBudget
                    ? FitToBudget(cyclesOnly, [], full_text, one_per_root, cyclesBudget)
                    : cyclesOnly;
            }

            if (chains.Count == 0)
            {
                /* THREE, once the store knows the engine (#2532). "No captures exist, check the collector"
                   is the right advice on a PostgreSQL target and the wrong cause on a SQL Server one, where
                   there is no collector to check. Asked only when there are no captures at all: a window
                   with captures is a window this collector ran in, so the engine cannot be in question. */
                if (captures.CapturesTotal == 0)
                {
                    var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_blocking", cancellationToken);
                    if (gated != null)
                    {
                        return gated;
                    }
                }

                /* Two very different nothing answers, and conflating them would be the whole failure mode of
                   a sampled signal. No captures at all means the collector never ran — nothing is known
                   about this window either way, which is `unavailable` (#6130; it was a word of its own,
                   not_sampled, that the MCP instructions do not define). Captures with no blocking is a real
                   all-clear, bounded by the sampling interval: `empty`, with the detail in the finding. */
                if (captures.CapturesTotal == 0)
                {
                    var none = new
                    {
                        server = resolved.DisplayName,
                        hours_back,
                        captures_total = 0,
                        captures_with_blocking = 0,
                    };

                    /* #4966: `unavailable` says the collector never ran in the window and stays bare. */
                    return await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, resolved.ServerId, startUtc, now, none, cancellationToken)
                        ?? await DarlingServerOfflineNote.WithLeadAsync(
                        McpHelpers.Status(
                            "unavailable",
                            "The blocking collector has no captures for this server in this window, so nothing is known "
                            + "about whether blocking occurred. Check that the collector is enabled and that "
                            + "collection is succeeding (get_collection_health) before concluding anything.",
                            none),
                        postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                }

                /* #12933: captures are logged but no rows of this window are kept, so there is no all-clear and no count to give. It holds for an offline server too,
                   so the offline sentence does not replace it (#12963). */
                if (DarlingMcpWindowNotice.HoldsNothing(notice))
                {
                    return JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        hours_back,
                        status = "unavailable",
                        hints = notice.AsHints(),
                        finding = DarlingMcpWindowNotice.NotHeldFinding(
                            "blocking", "no chain can be shown", captures.CapturesTotal,
                            $"{(captures.CapturesWithBlocking == 0 ? "none" : captures.CapturesWithBlocking.ToString(CultureInfo.InvariantCulture))} of them saw blocking"),
                    }, McpHelpers.JsonOptions);
                }

                /* #12933: every successful capture of the window is older than its kept rows, so nobody looked in the kept part. */
                if (kept.CapturesTotal == 0)
                {
                    return await DarlingServerOfflineNote.WithLeadAsync(
                        McpHelpers.Status(
                            "unavailable",
                            "No successful pg_blocking capture is logged in the part of this window whose blocking rows the store still holds, "
                            + "so nothing is known about whether blocking occurred there. "
                            + "Check that collection is succeeding (get_collection_health) before concluding anything.",
                            new
                            {
                                server = resolved.DisplayName,
                                hours_back,
                                captures_total = 0,
                                captures_with_blocking = 0,
                            }),
                        postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                }

                /* #4966: the all-clear (captures, no blocking) is an empty answer that carries the window floor under hints. */
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    status = "empty",
                    hints = notice.AsHints(),
                    captures_total = kept.CapturesTotal,
                    captures_with_blocking = 0,
                    /* #7409: captures and none of them blocked proves these three are zero, so they are sent as 0 and the
                       page draws 0 rather than a dash. The unavailable reply above (no captures at all) proves nothing and
                       keeps them out. */
                    pct_of_captures_with_blocking = 0,
                    worst_chain_victims = 0,
                    cycles_sampled = 0,
                    first_capture_at = McpHelpers.FormatUtcInstant(kept.FirstCaptureAt),
                    last_capture_at = McpHelpers.FormatUtcInstant(kept.LastCaptureAt),
                    finding = NoBlockingFinding(kept.CapturesTotal),
                }, McpHelpers.JsonOptions), notice), cancellationToken, startUtc);
            }

            return BuildBlockingChainsJson(
                resolved.DisplayName, hours_back, chains, cycleEntries, kept, notice,
                chainsTruncated, cyclesTruncated, one_per_root, full_text, responseByteBudget);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_blocking", ex);
        }
    }

    /// <summary>
    /// The cycle rows, projected. Split out with <see cref="BuildBlockingChainsJson"/> so the WIRE SHAPE can
    /// be asserted directly (#2548) without a live store behind it.
    /// </summary>
    internal static List<object> BuildCycleEntries(
        IReadOnlyList<DarlingPgBlockingReader.PgBlockingCycleRow> cycles)
    {
        return cycles.Select(object (c) => new
        {
            captured_at = McpHelpers.FormatUtcInstant(c.CapturedAt),
            participant_count = c.ParticipantCount,
            pids = c.Pids,
            database = c.DatabaseName,
            application = c.ApplicationName,
            /* Sessions queued behind the deadlock without being part of it. Previously invisible to
               BOTH reads — chains cannot see them (no cycle member qualifies as a root) and the cycle
               walk cannot either (their walks never close). This count is usually what decides
               urgency: a two-way deadlock is a bug, a two-way deadlock with forty sessions behind it
               is an outage. */
            blocked_behind_count = c.BlockedBehindCount,
            blocked_behind_pids = c.BlockedBehindPids,
            finding =
                "These backends were each waiting on a lock held by another member of the same set: a "
                + "genuine cycle, which is a deadlock. PostgreSQL's deadlock detector resolves it after "
                + "deadlock_timeout by killing one participant, so this capture landed inside that "
                + "window and is likely the only record that will ever exist. The fix is ordering: make "
                + "every code path acquire these objects in the same sequence.",
        }).ToList();
    }

    private static double PercentWithBlocking(DarlingPgBlockingReader.PgBlockingCaptureCounts captures) =>
        captures.CapturesTotal > 0 ? Math.Round((double)captures.CapturesWithBlocking / captures.CapturesTotal * 100, 1) : 0;

    /// <summary>
    /// The blocking_sampled response body, split out so the wire shape can be asserted without a live store (#2548).
    /// </summary>
    internal static string BuildBlockingChainsJson(
        string serverName,
        int hoursBack,
        IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> chains,
        List<object> cycleEntries,
        DarlingPgBlockingReader.PgBlockingCaptureCounts captures,
        McpWindowNotice? windowNotice = null,
        bool truncated = false,
        bool cyclesTruncated = false,
        bool onePerRoot = false,
        bool fullText = true,
        int? responseByteBudget = null)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        var entries = chains.Select(c => new
        {
            captured_at = McpHelpers.FormatUtcInstant(c.CapturedAt),
            root_pid = c.RootPid,
            /* Surfaced because it is what samples_as_root counts, and a reader comparing pids across
               captures without it can be fooled by pid reuse.
               #2548: a STRING, not a number, and this field is the worst case of that rule rather than a
               precaution. backend_id is built by CONCATENATING the backend's start epoch with its
               zero-padded pid, so it is structurally a 17-digit integer — about 2x past 2^53, in the
               range where consecutive doubles are 2 apart. Half of all backend ids are therefore odd and
               cannot be represented at all: a JSON-number wire form rounds them onto the NEIGHBOURING
               even id, which belongs to a DIFFERENT backend. That is a worse failure than queryid's,
               where a rounded key merely joins to nothing — here it joins to the wrong thing, and this
               is the field the comment above tells a reader to prefer for exactly that comparison. */
            root_backend_id = c.RootBackendId.ToString(CultureInfo.InvariantCulture),
            databases = c.Databases,
            root_username = c.RootUsername,
            root_application = c.RootApplicationName,
            root_state = c.RootState,
            root_is_idle_in_transaction = c.RootIsIdleInTransaction,
            root_query = fullText ? c.RootQuery : McpHelpers.StatementPreview(c.RootQuery, QueryPreviewLength),
            root_query_truncated = !fullText && c.RootQuery?.Length > QueryPreviewLength,
            root_xact_duration_ms = c.RootXactDurationMs,
            root_query_duration_ms = c.RootQueryDurationMs,
            total_victims = c.TotalVictims,
            direct_victims = c.DirectVictims,
            max_chain_depth = c.MaxDepth,
            worst_victim_wait_ms = c.WorstVictimWaitMs,
            worst_victim_query = fullText ? c.WorstVictimQuery : McpHelpers.StatementPreview(c.WorstVictimQuery, QueryPreviewLength),
            worst_victim_query_truncated = !fullText && c.WorstVictimQuery?.Length > QueryPreviewLength,
            /* The one-off vs. pattern discriminator, keyed on the stable backend id. NULL when the
               root's own identity did not resolve — reported as unknown rather than as 1, because a
               fabricated "seen once" reads as a real finding. */
            samples_as_root = c.SamplesAsRoot,
            samples_as_root_note = c.SamplesAsRoot is not null
                ? null
                : c.RootState == PgBlockingTreeBuilder.PreparedTransactionState
                ? "Unknown: a prepared transaction has no backend identity to count appearances of. Not a sign it is new."
                : "Unknown: this root had already left pg_stat_activity when the edge was captured, so "
                + "it has no stable backend identity to count appearances of. Not a sign it is new.",
            /* Chain-wide, not root-only: the stored flag is an OR across both sides of an edge, so it
               answers "some text in this chain may be clipped". */
            query_text_may_be_truncated = c.QueryTextMayBeTruncated,
            chain_may_be_truncated = c.ChainMayBeTruncated,
            chain_truncation_note = c.ChainMayBeTruncated
                ? "This chain hit the read's 32-level walk cap, so total_victims, max_depth and the "
                + "worst victim are computed over a truncated walk and are FLOORS, not totals."
                : null,
            recommended_action = RemedyFor(c.RootState, c.RootIsIdleInTransaction, c.RootXactDurationMs),
        }).ToList();

        var worst = entries[0];

        var reply = JsonSerializer.SerializeToNode(new
        {
            server = serverName,
            hours_back = hoursBack,
            /* #4966: the window floor, right after hours_back. */
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            status = "blocking_sampled",
            captures_total = captures.CapturesTotal,
            captures_with_blocking = captures.CapturesWithBlocking,
            pct_of_captures_with_blocking = PercentWithBlocking(captures),
            /* Lead with the worst chain and what to do about it, the same shape as the xmin tool:
               the cause, then the action for that cause. */
            worst_chain_victims = worst.total_victims,
            worst_chain_root_state = worst.root_state,
            worst_chain_root_application = worst.root_application,
            recommended_action = worst.recommended_action,
            sampling_caveat =
                "These are periodic samples of pg_stat_activity, not an event log. PostgreSQL records "
                + "no blocking on its own, so any episode shorter than the collection interval is "
                + "invisible here and the counts below are a floor, not a total.",
            /* True: each chain is one root's worst sample, and truncated counts roots. Left out when every sample is listed. */
            one_per_root = true,
            /* #7455: the chain page was cut at limit, so the worst chains are here and others are not. */
            truncated,
            chains = entries,
            /* Always present, even when empty, so its absence is never mistaken for "not checked". */
            cycles_sampled = cycleEntries.Count,
            cycles_truncated = cyclesTruncated,
            cycles = cycleEntries,
        }, McpHelpers.JsonOptions)!.AsObject();
        if (!onePerRoot)
        {
            reply.Remove("one_per_root");
        }

        var finished = DarlingMcpWindowNotice.Finish(reply.ToJsonString(McpHelpers.JsonOptions), notice);
        return responseByteBudget is int byteBudget
            ? FitToBudget(finished, chains, fullText, onePerRoot, byteBudget)
            : finished;
    }

    /// <summary>The longest <c>root_query</c> or <c>worst_victim_query</c> without <c>full_text</c>.</summary>
    private const int QueryPreviewLength = 150;

    private const string CycleRemedy = "To read those, read the window in shorter parts with hours_back and as_of.";

    /// <summary>
    /// The agent's reply: the remedy of each root state and the cycle explanation stated once instead of on every row, then the cycles
    /// and the chains cut to <paramref name="budgetBytes"/>. Cycles take what the chains leave, and up to half when both are long, but
    /// never the room of the first chain, which is always returned whole.
    /// </summary>
    private static string FitToBudget(
        string reply, IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> chains, bool fullText, bool onePerRoot, int budgetBytes)
    {
        var payload = JsonNode.Parse(reply)!.AsObject();
        var cycles = payload["cycles"]!.AsArray();
        if (cycles.Count > 0)
        {
            payload["cycles_finding"] = cycles[0]!["finding"]!.DeepClone();
            foreach (var cycle in cycles)
            {
                cycle!.AsObject().Remove("finding");
            }
        }

        if (chains.Count == 0)
        {
            return McpResponseBudget.CapArray(
                payload, "cycles", "newest first", "cycles", _ => CycleRemedy, budgetBytes, "cycles_budget_truncated", "cycles_budget_note", null);
        }

        var remedies = new JsonObject();
        foreach (var state in chains.GroupBy(c => c.RootState ?? "root_state_not_captured"))
        {
            /* No open-transaction figure: each chain carries its own root_xact_duration_ms. */
            remedies[state.Key] = RemedyFor(state.First().RootState, state.First().RootIsIdleInTransaction, 0);
        }

        foreach (var chain in payload["chains"]!.AsArray())
        {
            chain!.AsObject().Remove("recommended_action");
        }

        payload["recommended_actions"] = remedies;

        payload["cycles"] = new JsonArray();
        var share = Math.Max(budgetBytes / 2, budgetBytes - Encoding.UTF8.GetByteCount(payload.ToJsonString(McpHelpers.JsonOptions)));
        /* A budget of 0 keeps the first chain only, with the flag and note of that cut. */
        var room = budgetBytes - Encoding.UTF8.GetByteCount(CapChains(payload.DeepClone().AsObject(), 0));
        var crowded = room < share;
        var cycleRemedy = crowded && fullText ? "Omit full_text to fit more cycles. " + CycleRemedy : CycleRemedy;
        var cyclePart = new JsonObject { ["cycles"] = cycles };
        var cycleText = McpResponseBudget.CapArray(
            cyclePart, "cycles", "newest first", "cycles", _ => cycleRemedy, Math.Min(share, room),
            "cycles_budget_truncated", "cycles_budget_note", null);
        if (crowded && cycles.Count > 0 && Encoding.UTF8.GetByteCount(cycleText) > room)
        {
            /* CapArray keeps one row at least, and here the first chain leaves no room for it. */
            cyclePart["cycles"] = new JsonArray();
            cyclePart["cycles_budget_truncated"] = true;
            cyclePart["cycles_budget_note"] = McpResponseBudget.PageCutNote(
                cycles.Count, 0, "newest first", cycles.Count == 1 ? "cycle" : "cycles", cycleRemedy);
        }

        foreach (var (key, value) in cyclePart)
        {
            payload[key] = value?.DeepClone();
        }

        return CapChains(payload, budgetBytes);

        string CapChains(JsonObject target, int bytes)
        {
            var otherRead = (onePerRoot ? string.Empty : "set one_per_root to true for one chain per root, or ") + McpResponseBudget.ShorterWindows;
            return McpResponseBudget.CapArray(
                target, "chains", "most victims first", "chains",
                kept => (fullText ? "Omit full_text to fit more chains as previews. " : string.Empty) + McpResponseBudget.RestRemedy(kept, chains.Count, otherRead),
                bytes, "budget_truncated", "budget_note", null);
        }
    }
}
