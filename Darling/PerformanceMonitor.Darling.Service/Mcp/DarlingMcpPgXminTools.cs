/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for xmin-horizon attribution, paired with the <c>pg_xmin_horizon</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgXminTools
{
    /// <summary>
    /// The remedy for a source, which is the whole reason attribution matters: the four causes look
    /// identical from the symptom side and each needs a different action.
    /// </summary>
    internal static string RemedyFor(string source) => source switch
    {
        "session" =>
            "A backend is holding an old snapshot. Find it in pg_stat_activity by the holder pid. "
            + "'idle in transaction' means the application opened a transaction and stopped using it: fix "
            + "the client, or bound it with idle_in_transaction_session_timeout. A genuinely long-running "
            + "query is a different problem: make it faster rather than killing it blindly.",
        "replication_slot" =>
            "A replication slot is retaining an old xmin. If it is inactive and nothing consumes it, it is "
            + "abandoned and should be dropped: an inactive slot also retains WAL without limit by default "
            + "and can fill the volume. Common orphan sources: a removed CDC task, a finished blue/green "
            + "deployment, or a failed major-version upgrade.",
        "replication_slot_catalog" =>
            "A logical decoding slot is holding catalog_xmin, which blocks catalog cleanup specifically. "
            + "Check whether its consumer is still running and keeping up; a stalled logical subscriber "
            + "produces exactly this.",
        "standby_feedback" =>
            "A standby with hot_standby_feedback=on is reporting its xmin back, so a long-running query on "
            + "the REPLICA is preventing cleanup on the primary. That trade is deliberate: it stops the "
            + "replica's queries being cancelled, so the fix is usually the replica query, not the setting. "
            + "Note this is expected to be absent on Aurora, whose replicas share the storage volume.",
        "prepared_transaction" =>
            "An orphaned prepared (two-phase) transaction. These survive disconnects and restarts and hold "
            + "their snapshot until explicitly resolved: COMMIT PREPARED or ROLLBACK PREPARED by gid. Almost "
            + "always a distributed transaction coordinator that failed mid-protocol.",
        _ => "Unrecognized holder source.",
    };

    /// <summary>
    /// Whether a session holder's <c>detail</c> says the backend is idle in transaction. The collector writes <c>state=... application=... xact_start=...
    /// query_start=...</c> for the session source and no other source carries a backend state.
    /// </summary>
    internal static bool IsIdleInTransaction(string? detail) =>
        detail is not null && detail.Contains("state=idle in transaction", StringComparison.Ordinal);

    /// <summary>
    /// The remedy for a holder whose own window peak is material, else a sentence (#8322): below
    /// <see cref="DarlingPgSessionStatesReader.MinSustainedHolderHorizonAge"/> (the floor <c>get_pg_session_states</c> grades by,
    /// #8092) every live transaction on a busy server qualifies, so the remedy would blame an innocent client.
    /// <para>The age counts transactions, not the dead rows they left. Only the session sentence names the read that
    /// shows a table kept past its line: the other sources need their own remedy. An idle-in-transaction session can also hold locks, so that shape points at
    /// <c>detail</c>'s <c>state</c> and <c>xact_start</c>. Not shared with <c>LongIdleOtherAxis</c>, which grades a duration this
    /// table lacks.</para>
    /// </summary>
    internal static string RemedyFor(string source, long peakXminAge, string? detail)
    {
        if (peakXminAge >= DarlingPgSessionStatesReader.MinSustainedHolderHorizonAge) return RemedyFor(source);

        var underFloor = "A holder was seen for this source, but its xmin age peaked at "
            + CountText.Plural(peakXminAge, "transaction")
            + " in this window, under the "
            + DarlingPgSessionStatesReader.MinSustainedHolderHorizonAge.ToString("N0", CultureInfo.InvariantCulture)
            + " that makes a hold: at most that many transactions' row versions waited behind it. The age counts "
            + "transactions, not rows, and one of them can leave any number of dead rows. "
            + (source == "session"
                ? "When a table of the same database stays past its line in get_pg_autovacuum_health while this holder stays, this "
                    + "holder can be what keeps the rows. "
                : "")
            + "It becomes a horizon finding if the age climbs.";

        if (source == "session" && IsIdleInTransaction(detail))
        {
            underFloor += " It is a finding on the OTHER axis though: detail says state=idle in transaction, and its xact_start "
                + "is when that transaction was opened. An open transaction nobody is using holds its connection and any locks "
                + "it took whatever its xmin age, so the session is still worth closing; get_pg_session_states grades how long "
                + "it has sat idle. A forgotten commit is still a forgotten commit.";
        }

        return underFloor;
    }

    /// <summary>
    /// The advice for the holder the row names, graded on that holder's own peak (#13453). A window peak that another holder set is
    /// pointed out after it, so nobody acts on the current holder for it. No holder's name is in the text: it can be a client address,
    /// which the masked fields hide.
    /// </summary>
    internal static string RemedyFor(DarlingPgXminReader.PgXminRow row)
    {
        var remedy = RemedyFor(row.Source, row.HolderPeakXminAge ?? row.PeakXminAge, row.Detail);
        return row.PeakIsAnotherHolders
            ? remedy + $" The window's peak xmin age of {CountText.Plural(row.PeakXminAge, "transaction")} was set by another holder "
                + $"at {McpHelpers.FormatUtcInstant(row.PeakMeasuredAt)}, not by the current one."
            : remedy;
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_xmin_horizon"), Description("What holds back PostgreSQL's xmin horizon, by cause: session, replication slot, logical slot (catalog_xmin), standby feedback, or prepared transaction - identical symptoms, different fixes, for bloat growing while autovacuum looks normal. Reports the oldest holder per source and the current winner. pct_of_window_winning = samples_as_winner / captures_in_window: EVERY capture in the window, not just captures with a holder. Blocks freezing; feeds get_pg_wraparound_risk. empty: captured, found nothing - all-clear unless hints.window_truncated. unavailable: no capture in the window. <<GUIDE>> Gets what is holding back the PostgreSQL xmin horizon, attributed by cause. Use this whenever dead tuples or table bloat are growing while autovacuum appears to be running normally - that symptom has four unrelated causes which look identical from the outside, and each needs a completely different fix: a long-running or idle-in-transaction session, an abandoned replication slot, a logical slot holding catalog_xmin, a standby feeding back its xmin, or an orphaned prepared transaction. Reports the oldest holder for each source, which one is currently winning, and how persistent each has been across the window, so a chronic holder can be told apart from a query that merely ran long: pct_of_window_winning is the share of EVERY capture in the window (captures_in_window, from the collector's own log - unheld captures included, the same denominator the vacuum-horizon alert uses), not the share of the captures that happened to record this source. Also relevant to wraparound risk: a pinned horizon blocks freezing, so an unattended holder here is an upstream cause of the risk get_pg_wraparound_risk measures. Works on any PostgreSQL target. Zero holders is reported as empty only when the collector captured in the window; no holders AND no captures is unavailable, not an all-clear.")]
    public static async Task<string> GetPgXminHorizon(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze, used for the persistence figures. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            /* #7878: the collector stores nothing for a source with no holder, so a source whose newest row is not from the
               collector's newest run has cleared since. Only the sources still holding are reported as holders; the rest are
               named in cleared_holders, with no winner flag and no remedy, and never become winning_source. */
            var allRows = await DarlingPgXminReader.GetPgXminHorizonAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, includeCleared: true, cancellationToken: cancellationToken);
            var rows = allRows.Where(r => r.IsCurrent).ToList();
            var clearedHolders = allRows.Where(r => !r.IsCurrent).Select(r => new
            {
                source = r.Source,
                status = "holder_cleared",
                /* The collector's newest capture, which no longer saw this source holding: the clear happened at or before it,
                   and after last_measured_at. */
                cleared_at = McpHelpers.FormatUtcInstant(r.LatestCaptureAt),
                last_holder = r.Holder,
                last_xmin_age = r.XminAge,
                last_detail = r.Detail,
                last_measured_at = McpHelpers.FormatUtcInstant(r.MeasuredAt),
                peak_xmin_age = r.PeakXminAge,
                peak_holder = r.PeakHolder,
            }).ToList();
            var capturesInWindow = await DarlingPgXminReader.GetXminCapturesInWindowAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, cancellationToken);

            /* Nothing holding the horizon is the HEALTHY answer, and saying so plainly matters more here
               than for most tools: an operator arrives at this tool BECAUSE bloat is growing, so "no
               holder" is a real finding that redirects the investigation rather than a dead end. */
            if (rows.Count == 0)
            {
                /* ...but only when this server COULD have a horizon. On a SQL Server target "nothing is
                   holding back the xmin horizon" is a confident all-clear about a mechanism that does not
                   exist there, which is the same defect one engine over (#2532). */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_xmin_horizon", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* Zero holders is a measurement only if the collector looked (#3541 A12): the collector
                   stores nothing on an unheld capture, so an empty holder table is ALSO what a collector
                   that never ran in this window leaves behind. The capture count is the witness. */
                if (capturesInWindow == 0)
                {
                    /* "unavailable" says nothing is known about the window and stays bare. */
                    return await DarlingServerOfflineNote.WithLeadAsync(JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        hours_back,
                        status = "unavailable",
                        captures_in_window = 0,
                        message = $"No holder rows and no successful pg_xmin_horizon captures are logged for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so this is not a report that nothing holds the horizon: the collector did not look (or its collection_log rows are missing). Check get_collection_health for this server before reading the absence as clear.",
                    }, McpHelpers.JsonOptions), postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                }

                /* #4966: the all-clear is an empty answer, and carries the window floor under hints. #12933: the collection log outlives
                   the holder rows, so it speaks only for the captures from where the kept rows start. */
                var (emptyNotice, emptyAfter) = await DarlingMcpWindowNotice.ReadForToolWithKeptStartAsync(
                    postgres, "get_pg_xmin_horizon", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, logger, cancellationToken);
                if (clearedHolders.Count == 0 && DarlingMcpWindowNotice.HoldsNothing(emptyNotice))
                {
                    /* No offline sentence in front (#12963): the rows were recorded, so "nothing was recorded" would be false. */
                    return JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        hours_back,
                        status = "unavailable",
                        hints = emptyNotice.AsHints(),
                        finding = DarlingMcpWindowNotice.NotHeldFinding(
                            "xmin horizon", "no holder can be shown", capturesInWindow),
                    }, McpHelpers.JsonOptions);
                }

                var keptCaptures = emptyAfter is DateTime after
                    ? await DarlingPgXminReader.GetXminCapturesInWindowAsync(postgres, resolved.ServerId, after, now, cancellationToken)
                    : capturesInWindow;
                if (clearedHolders.Count == 0 && keptCaptures == 0)
                {
                    return await DarlingServerOfflineNote.WithLeadAsync(JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        hours_back,
                        status = "unavailable",
                        captures_in_window = 0,
                        message = $"The xmin horizon rows the store holds for this window start at {emptyNotice.EffectiveStart}, and no successful pg_xmin_horizon capture is logged from then to the end of the window, so this is not a report that nothing holds the horizon: the collector did not look. Check get_collection_health for this server before reading the absence as clear.",
                    }, McpHelpers.JsonOptions), postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                }

                if (clearedHolders.Count > 0)
                {
                    emptyNotice = await emptyNotice.OverClearedAsync(postgres, resolved.ServerId, resolved.DisplayName, now.AddHours(-hours_back), now, cancellationToken);
                }

                var answer = DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    status = "empty",
                    hints = emptyNotice.AsHints(),
                    captures_in_window = keptCaptures,
                    cleared_holders = clearedHolders,
                    finding = emptyNotice.QuietUnlessCut(
                        factual: clearedHolders.Count > 0
                            ? "The collector's newest capture in this window found nothing holding back the xmin horizon, and "
                                + $"{CountText.Names(clearedHolders.Select(h => h.source.Replace('_', ' ')).ToList())} held it earlier in the window and "
                                + $"{(clearedHolders.Count == 1 ? "has" : "have")} cleared since"
                            : (emptyNotice.WindowTruncated
                                ? "Nothing is holding back the xmin horizon in the captures the store holds"
                                : "Nothing is holding back the xmin horizon in this window")
                                + $": the collector captured {CountText.Plural(keptCaptures, "time")} and recorded no holder",
                        coveredClaim: ". Vacuum is free to "
                            + "reclaim dead rows, so bloat growth has a different cause: look at whether "
                            + "autovacuum is being triggered at all (per-table thresholds and dead-tuple "
                            + "counts) rather than at whether it is being blocked."),
                }, McpHelpers.JsonOptions), emptyNotice);
                return clearedHolders.Count > 0
                    ? McpHelpers.WatchedStatus(answer)
                    : await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, answer, cancellationToken, now.AddHours(-hours_back));
            }

            /* #4966: the latest holder per source and the window's peak and persistence figures are both read over the window, so the
               answer names where the store's coverage of it starts. #12933: the shares below divide by the captures from where the kept
               rows start. */
            var (notice, capturesAfter) = await DarlingMcpWindowNotice.ReadForToolWithKeptStartAsync(
                postgres, "get_pg_xmin_horizon", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);
            if (capturesAfter is DateTime keptAfter)
            {
                capturesInWindow = await DarlingPgXminReader.GetXminCapturesInWindowAsync(postgres, resolved.ServerId, keptAfter, now, cancellationToken);
            }

            var counted = capturesAfter is null ? "in this window" : "in this window from where the stored rows start";

            var holders = rows.Select(r => new
            {
                source = r.Source,
                is_currently_winning = r.IsWinner,
                xmin_age = r.XminAge,
                holder = r.Holder,
                detail = r.Detail,
                measured_at = McpHelpers.FormatUtcInstant(r.MeasuredAt),
                /* Over every holder of the source in the window; peak_holder says whose it was, holder_peak_xmin_age is the named holder's. */
                peak_xmin_age = r.PeakXminAge,
                peak_holder = r.PeakHolder,
                peak_measured_at = McpHelpers.FormatUtcInstant(r.PeakMeasuredAt),
                holder_peak_xmin_age = r.HolderPeakXminAge,
                /* Persistence, not just presence. A source that won nearly every sample is a standing
                   problem someone must own; one that won twice was a query that ran long and finished. */
                samples_as_winner = r.SamplesAsWinner,
                /* Captures in which THIS source recorded a holder — its own rows, not the window. Named so it
                   cannot be read as the window's capture count, which is captures_in_window above. */
                captures_recording_this_source = r.Samples,
                /* Over EVERY capture in the window (#3541 A12), not over this source's own rows: the collector
                   stores nothing on an unheld capture, so dividing by the source's rows made 2 wins in 2 rows
                   out of 288 captures read as 100% chronic. The same denominator the alert evaluator's
                   horizon arm fractions over (DarlingPostgresAlertReadAdapter.XminSql). Null, never 0, when
                   the log holds no captures to divide by; unclamped, so an undercounting log (a skipped
                   failure-isolated write) shows as a share above 100 rather than being rounded into a lie. */
                pct_of_window_winning = capturesInWindow > 0
                    ? Math.Round((double)r.SamplesAsWinner / capturesInWindow * 100, 1)
                    : (double?)null,
                /* #8322: the remedy only once the named holder's own peak clears the age floor; under it, the sentence
                   says the holder was seen and its age never became material. */
                remedy = RemedyFor(r),
            }).ToList();

            var winner = holders.FirstOrDefault(h => h.is_currently_winning) ?? holders[0];

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor, right after hours_back. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "holder_present",
                /* The window's denominator: successful pg_xmin_horizon runs logged in the window, from
                   collection_log — every time the collector LOOKED, held or not. */
                captures_in_window = capturesInWindow,
                pct_denominator = capturesInWindow > 0
                    ? $"pct_of_window_winning = samples_as_winner / captures_in_window; captures_in_window counts the collector's SUCCESS rows in collection_log {counted}, so it includes captures that found no holder. It can undercount if a log write was skipped, in which case a share can exceed 100: it is not clamped."
                    : $"pct_of_window_winning is null: collection_log holds no successful pg_xmin_horizon capture {counted} to divide by, though holder rows exist, read samples_as_winner as a count, not a share.",
                /* Lead with the actionable pair: which cause, and what to do about that cause. */
                winning_source = winner.source,
                winning_holder = winner.holder,
                winning_xmin_age = winner.xmin_age,
                recommended_action = winner.remedy,
                holders,
                cleared_holders = clearedHolders,
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_xmin_horizon", ex);
        }
    }
}
