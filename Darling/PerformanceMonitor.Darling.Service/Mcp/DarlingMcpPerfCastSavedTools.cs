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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The saved PerfCast projections and the marks of resolved (#10531). <c>get_saved_perfcast_projections</c> lists a server's saved projections
/// with its marks, or one projection in full. <c>mark_perfcast_problem_resolved</c> marks a problem resolved, only for a kind in
/// <see cref="PerfCastProblemKinds"/>, <c>dismiss_perfcast_problem</c> dismisses one that came back and <c>remove_perfcast_problem_mark</c>
/// removes one. The writes run <see cref="PerfCastSavedProjectionStore"/>, are served only with <c>mcp.allowWrites</c>, record
/// who made the call from the caller's token identity (<see cref="DarlingMcpServerActionTools.ActorOf"/>), never from an argument, and are on
/// <see cref="DarlingMcpWritePolicy.NeverAgentTools"/>: a mark hides a problem's highlight, so an agent working an alert never sets one.
/// A mark never changes what a projection holds or computes.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPerfCastSavedTools
{
    /// <summary>The most saved projections the list returns.</summary>
    internal const int MaxListed = 50;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_saved_perfcast_projections"), Description(
        "Lists one server's saved PerfCast projections, newest first, with the server's marks of resolved, or with projection_id one saved projection in full: its inputs, its hourly band, per hour the top consumers and per limit the headroom it reported. A projection appears only once save_perfcast_projection saves one, so the list has none until then, and none on a PostgreSQL target, where PerfCast saves none (a mark made on a valid problem key there is still listed). " +
        "<<GUIDE>>" +
        "Each listed projection: projection_id, saved_at, saved_by, and its inputs (model, lookback_days, lookahead_days, level_shift, queries_multiplier, cpu_count, memory_mb, database (a label longer than 128 characters shows its first 128 and ...), multipliers, detail). " +
        "With projection_id the answer is that projection: hours (metric, hour_start, point, inner_low and inner_high for the 80% band, outer_low and outer_high for the 95% band), consumers (hour_start, kind, rank, name, value, share) and headroom (limit, unit, today_use, limit_value, reached_at_multiplier, not_reached_up_to, reached_on), and ceilings, in get_headroom_projection's ceilings shape, computed only from its saved cpu_p95 hours, cpu limit and consumers (state consumers_not_saved when none were saved, split_not_saved when the SQL Server CPU read failed at save, a failed read named in the sentence and ceilings_note, consumers_on_utc_hours in place of ceilings on a crossing keyed on the server's local clock, as the consumers were saved on UTC hours that can sit an hour off it, and hours_at_what_if on a what-if save already at the limit today or over 1x on a weak 95th percentile fit, as its hours are at the applied multiplier and live judges them at 1x, or crossing under a reach with no date, where live's hours do not), with ceilings_note saying how that differs from live and each consumer's links null with links_note, as a save keeps no findings. " +
        "With projection_id plan_risk is get_headroom_projection's plan_risk section as the save computed it at its as_of, read from the save, not live (state plan_risk_not_saved for a projection saved before saves kept it, failed_at_save with the save's note as its sentence when that read failed at save). The listed detail leaves plan_risk and plan_risk_note out. " +
        "Each projection also carries what_if (true for a projection with no decision, never checked or scored), checks_total and checks_missed (its periods checked against what happened by the hourly check pass, and those that missed: a cpu_p95 hour outside the 80% band, inner_low to inner_high, by more than perfCast.guardrailToleranceCpuPoints, default 2 points, judged from its actual at the tolerance in force now, or a storage day outside it at all. A cpu_p95 band measured at zero width can miss. cpu_mean and the cpu_p95 hours of a projection saved with band_measured false never miss), inner_coverage (the share of its checked cpu_p95 hours, on a projection whose band was measured, that landed inside the 80% band with no tolerance, null with none) and outcome {called_right, at, sentence}: whether its decision (CPU reaching the limit by a date, or not) came true, written once after the date (a crossing decision's window runs through the hour it names). Only whole hours that start at or after saved_at are checked and scored, so a mid-hour save's first hour is neither. A measured hour at or over the limit is a crossing and scores the window once 90% of its hours are measured. With no measured crossing the window is scored only when every hour of it was measured, else it is not scored (called_right null). An unmeasured period has no check. The list carries success {scored, called_right, not_scored, what_ifs, not_decided_yet, sentence} over every saved projection of the server, the same on every page. With projection_id the checks (metric, period_start, actual, missed, checked_at) follow the consumers in the paged sequence, counted by checks_total. " +
        "Its hours, then its consumers, are one sequence cut to the response budget: hours_total and consumers_total count them, offset is where the page starts, and when truncated is true next_offset and budget_note give the call that reads the rest. The marks are in the list, without projection_id. " +
        "Without projection_id the listed projections, then the marks, are one sequence cut to the response budget the same way: count is how many saved projections the list holds (the newest 50 at most), projections_total is the server's count of saved projections and projections_truncated is true when it has more than the list holds, offset is where the page starts, and when truncated is true next_offset and budget_note give the call that reads the rest. " +
        "Continuation is best effort: offset is a position in the sequence as it stands at each call, so a projection saved, a mark made, removed or seen, or a check recorded between pages shifts what follows, and the next page can repeat or skip an entry. " +
        "Each mark: mark_id, problem_key, marked_at, marked_by, reason, last_seen_at, last_checked_at, and state, which is hidden while the problem has not been in the data 7 days after the mark, came_back once it has (with the sentence marked resolved on MM-DD, still in the data since MM-DD), or dismissed_again after a second dismissal with a reason. " +
        "marks lists at most 500 marks, newest activity (mark, sighting or second dismissal) first. marks_total is the server's count of marks and marks_truncated is true when there are more than the list holds. " +
        "confirmed_by_data is true when the data confirms the resolution: the rule that raised the problem checked the data at or after 7 days from the mark and has not seen the problem since. It is false when that rule saw the problem at or after day 7, and null while no check at or after day 7 has run, however old the mark is. The service's hourly rule pass checks each CPU and storage mark, a mark dismissed again included, about once every 20 hours, and confirmation states the rule. A check means the rule evaluated the mark's key and did not raise it: a mark whose key it did not evaluate (no counted CPU hour in the last 3 days, a file left out of the projection, such as one with no size sample in the last 3 days, a file with no date, or a key no rule makes) is not checked, so a gap in collection never confirms a resolution. marks_summary counts the marks the list holds, on every page: confirmed_by_data, and not_confirmed_yet for every other mark. " +
        "A mark changes only what is highlighted. A saved projection keeps every problem's effect. Reads only the store's configuration.")]
    public static Task<string> GetSavedPerfCastProjections(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("Optional: one saved projection's id, for it in full. Omit to list the server's saved projections.")] long? projection_id = null,
        [Description("Optional: where the page starts, in the projection's hours, consumers, then checks with projection_id, or in the projections then marks without it. A cut answer gives next_offset.")] int offset = 0,
        PerfCastGuardrailSetting? guardrailSetting = null,
        CancellationToken cancellationToken = default) =>
        GetSavedPerfCastProjectionsAsync(postgres, server_name, projection_id, () => DateTime.UtcNow, cancellationToken, offset,
            toleranceCpuPoints: DarlingMcpPerfCastGuardrail.ToleranceOf(guardrailSetting));

    /// <summary>The read behind get_saved_perfcast_projections at a fixed <paramref name="now"/>.</summary>
    internal static Task<string> GetSavedPerfCastProjectionsAsync(
        NpgsqlDataSource postgres, string server_name, long? projection_id, DateTime now, CancellationToken cancellationToken,
        int offset = 0, int responseByteBudget = McpResponseBudget.DefaultBytes,
        double toleranceCpuPoints = PerfCastProjectionCheckRules.DefaultToleranceCpuPoints) =>
        GetSavedPerfCastProjectionsAsync(postgres, server_name, projection_id, () => now, cancellationToken, offset, responseByteBudget, toleranceCpuPoints);

    /// <summary>The read behind get_saved_perfcast_projections. checks_missed and each check's missed are judged at
    /// <paramref name="toleranceCpuPoints"/>, the tolerance in force now, from each check's stored actual and its saved band (#10531).</summary>
    /// <param name="clock">The time the marks are judged at, read after the marks read (#10690): a check the rule pass commits while the call
    /// runs is never later than the time it is judged at, so a confirmed mark never reads as null.</param>
    /// <param name="beforeMarksRead">Runs before the marks read, so a test can commit a check there. Null in the tool.</param>
    internal static async Task<string> GetSavedPerfCastProjectionsAsync(
        NpgsqlDataSource postgres, string server_name, long? projection_id, Func<DateTime> clock, CancellationToken cancellationToken,
        int offset = 0, int responseByteBudget = McpResponseBudget.DefaultBytes,
        double toleranceCpuPoints = PerfCastProjectionCheckRules.DefaultToleranceCpuPoints,
        Func<CancellationToken, Task>? beforeMarksRead = null,
        Func<CancellationToken, Task<(string? Kind, int? Edition)>>? ceilingsEngineRead = null)
    {
        ArgumentNullException.ThrowIfNull(clock);
        try
        {
            if (offset < 0)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "offset is 0 or more: where the page starts, in a projection's hours, consumers, then checks, or in the list's projections then marks.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (error is not null)
            {
                return error;
            }

            if (projection_id is { } id)
            {
                var detail = await PerfCastSavedProjectionStore.GetAsync(postgres, resolved.ServerId, id, McpCommandDeadlines.ReadSeconds, cancellationToken);
                if (detail is null)
                {
                    return DarlingMcpAlertTools.Outcome("empty", $"Server '{resolved.DisplayName}' has no saved projection {id}.");
                }

                var checks = await PerfCastProjectionCheckStore.ReadChecksAsync(postgres, id, toleranceCpuPoints, McpCommandDeadlines.ReadSeconds, cancellationToken);
                var detailFacts = await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [id], toleranceCpuPoints, McpCommandDeadlines.ReadSeconds, cancellationToken);
                /* #10533: the ceilings from the consumers this projection saved, the baseline the user saw. Only the one-projection detail has them. */
                var ceilings = await DarlingMcpSavedCeilings.ReadAsync(
                    postgres, resolved.DisplayName, detail, DarlingMcpHeadroomCeilings.ReadSeconds, null, cancellationToken, ceilingsEngineRead);
                return DetailReply(resolved.DisplayName, detail, offset, responseByteBudget, checks, detailFacts.GetValueOrDefault(id), ceilings);
            }

            if (beforeMarksRead is not null)
            {
                await beforeMarksRead(cancellationToken);
            }

            var read = await PerfCastSavedProjectionStore.ReadMarksAsync(
                postgres, resolved.ServerId, PerfCastSavedProjectionStore.MaxMarksRead, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var now = PerfCastSavedProjectionStore.Utc(clock());
            var listed = await PerfCastSavedProjectionStore.ListAsync(postgres, resolved.ServerId, MaxListed, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (listed.Total == 0 && read.Total == 0)
            {
                return DarlingMcpAlertTools.Outcome("empty", await EmptyListMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken));
            }

            var facts = await PerfCastProjectionCheckStore.ReadFactsAsync(
                postgres, listed.Projections.Select(p => p.ProjectionId).ToList(), toleranceCpuPoints, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var success = await PerfCastProjectionCheckStore.ReadSuccessAsync(postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, cancellationToken);
            return ListReply(resolved.DisplayName, listed, read, now, offset, responseByteBudget, facts, success);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_saved_perfcast_projections", ex);
        }
    }

    /// <summary>The sentence every marks answer carries: the stored rule behind confirmed_by_data (#10531).</summary>
    internal const string ConfirmationSentence =
        "A mark is confirmed by the data when the rule that raised its problem checked the data at or after 7 days from the mark and has not seen the problem since. The service's rule pass checks each CPU and storage mark about once every 20 hours, so until a check at or after day 7 confirmed_by_data is null. A mark whose key the rule did not evaluate (no recent counted CPU hour, its file left out of the projection or given no date, or a key no rule makes) is not checked and stays null.";

    /// <summary>The list: the server's newest <see cref="MaxListed"/> saved projections, then its marks newest activity first, as one sequence
    /// from <paramref name="offset"/>, as many as fit <paramref name="budgetBytes"/> (at least one when any is left), with the call that reads the
    /// rest when the page is cut. The totals, the caps' truncated flags and the marks summary count the whole read, not the page.</summary>
    private static string ListReply(
        string server, PerfCastProjectionsRead listed, PerfCastMarksRead read, DateTime now, int offset, int budgetBytes,
        IReadOnlyDictionary<long, PerfCastProjectionCheckFacts> facts, PerfCastSuccessCounts success)
    {
        var projections = listed.Projections.Select(p => ListedNode(p, facts.GetValueOrDefault(p.ProjectionId))).ToList();
        var successNode = new
        {
            scored = success.Scored,
            called_right = success.CalledRight,
            not_scored = success.NotScored,
            what_ifs = success.WhatIfs,
            not_decided_yet = Math.Max(0, success.Total - success.Scored - success.NotScored - success.WhatIfs),
            sentence = PerfCastProjectionCheckRules.SuccessSentence(success.Scored, success.CalledRight, success.NotScored, success.WhatIfs),
        };
        var marks = read.Marks.Select(m => MarkNode(m, now)).ToList();
        var all = projections.Count + marks.Count;
        var start = Math.Min(offset, all);
        var left = all - start;

        /* #10531: the stored rule (PerfCastProblemMark.ConfirmedByDataAt) over every mark the read holds, confirmed apart from the rest, each
           judged at the time its row is (#10690, JudgedAt), so the summary and the rows agree. */
        var confirmed = read.Marks.Count(m => m.ConfirmedByDataAt(JudgedAt(m, now)));
        var marksSummary = new
        {
            confirmed_by_data = confirmed,
            not_confirmed_yet = read.Marks.Count - confirmed,
        };

        string Reply(int n)
        {
            var end = start + n;
            var projectionFrom = Math.Min(start, projections.Count);
            var projectionTo = Math.Min(end, projections.Count);
            var markFrom = Math.Max(start - projections.Count, 0);
            var markTo = Math.Max(end - projections.Count, 0);
            var cut = n < left;
            return JsonSerializer.Serialize(new
            {
                server,
                count = projections.Count,
                projections_total = listed.Total,
                projections_truncated = listed.Truncated,
                marks_total = read.Total,
                marks_truncated = read.Truncated,
                offset = start,
                projections = projections.Skip(projectionFrom).Take(projectionTo - projectionFrom),
                marks = marks.Skip(markFrom).Take(markTo - markFrom),
                success = successNode,
                marks_summary = marksSummary,
                confirmation = ConfirmationSentence,
                truncated = cut,
                next_offset = cut ? end : (int?)null,
                budget_note = cut
                    ? McpResponseBudget.PageCutNote(left, n, "saved projections newest first, then marks by newest activity", "saved projections and marks",
                        string.Create(CultureInfo.InvariantCulture,
                            $"Call get_saved_perfcast_projections without projection_id and with offset {end} to read the rest."))
                    : null,
            }, McpHelpers.JsonOptions);
        }

        return McpResponseBudget.FitPrefix(left, Reply, budgetBytes).Json;
    }

    /// <summary>One saved projection, its hours then its consumers as one sequence from <paramref name="offset"/>, as many as fit
    /// <paramref name="budgetBytes"/> (at least one when any is left), with the call that reads the rest when the page is cut.</summary>
    private static string DetailReply(
        string server, PerfCastSavedProjectionDetail detail, int offset, int budgetBytes, IReadOnlyList<PerfCastProjectionCheck> checks, PerfCastProjectionCheckFacts? facts,
        DarlingMcpSavedCeilings.SavedCeilings ceilings)
    {
        var hoursTotal = detail.Hours.Count;
        var consumersTotal = detail.Consumers.Count;
        var checksTotal = checks.Count;
        var all = hoursTotal + consumersTotal + checksTotal;
        var start = Math.Min(offset, all);
        var left = all - start;
        var projection = ListedNode(detail.Header, facts);
        var planRisk = DarlingMcpSavedPlanRisk.Of(detail.Header.Inputs.Detail);
        var headroom = detail.Headroom.Select(l => new
        {
            limit = l.LimitName,
            unit = l.Unit,
            today_use = l.TodayUse,
            limit_value = l.LimitValue,
            reached_at_multiplier = l.ReachedAtMultiplier,
            not_reached_up_to = l.NotReachedUpTo,
            reached_on = l.ReachedOn,
        }).ToList();

        string Reply(int n)
        {
            var end = start + n;
            var hourFrom = Math.Min(start, hoursTotal);
            var hourTo = Math.Min(end, hoursTotal);
            var consumerFrom = Math.Min(Math.Max(start - hoursTotal, 0), consumersTotal);
            var consumerTo = Math.Min(Math.Max(end - hoursTotal, 0), consumersTotal);
            var checkFrom = Math.Max(start - hoursTotal - consumersTotal, 0);
            var checkTo = Math.Max(end - hoursTotal - consumersTotal, 0);
            var cut = n < left;
            return JsonSerializer.Serialize(new
            {
                server,
                projection,
                hours_total = hoursTotal,
                consumers_total = consumersTotal,
                checks_total = checksTotal,
                offset = start,
                hours = detail.Hours.Skip(hourFrom).Take(hourTo - hourFrom).Select(h => new
                {
                    metric = h.Metric,
                    hour_start = h.HourStart,
                    point = h.Point,
                    inner_low = h.InnerLow,
                    inner_high = h.InnerHigh,
                    outer_low = h.OuterLow,
                    outer_high = h.OuterHigh,
                }),
                consumers = detail.Consumers.Skip(consumerFrom).Take(consumerTo - consumerFrom).Select(c => new
                {
                    hour_start = c.HourStart,
                    kind = c.Kind,
                    rank = c.Rank,
                    name = c.Name,
                    value = c.Value,
                    share = c.Share,
                }),
                checks = checks.Skip(checkFrom).Take(checkTo - checkFrom).Select(c => new
                {
                    metric = c.Metric,
                    period_start = c.PeriodStart,
                    actual = c.Actual,
                    missed = c.Missed,
                    checked_at = c.CheckedAt,
                }),
                headroom,
                ceilings = ceilings.Node,
                ceilings_note = ceilings.Note,
                plan_risk = planRisk,
                truncated = cut,
                next_offset = cut ? end : (int?)null,
                budget_note = cut
                    ? McpResponseBudget.PageCutNote(left, n, "hours by metric and hour, then consumers by hour, kind and rank, then checks by metric and period", "hours, consumers and checks",
                        string.Create(CultureInfo.InvariantCulture,
                            $"Call get_saved_perfcast_projections with projection_id {detail.Header.ProjectionId} and offset {end} to read the rest."))
                    : null,
            }, McpHelpers.JsonOptions);
        }

        return McpResponseBudget.FitPrefix(left, Reply, budgetBytes).Json;
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "mark_perfcast_problem_resolved"), Description(
        "Marks one PerfCast problem on one server resolved, with an optional reason (fixed, accepted risk, known batch job): its highlight is hidden, and who marked it comes from the token the call was made with. Changes shared configuration. Returns the mark." +
        "<<GUIDE>>" +
        "The projection still uses the data and keeps the problem's effect. When the rule that raised the problem records it still in the data 7 days after the mark, it comes back once, as marked resolved on MM-DD, still in the data since MM-DD. The service's hourly rule pass records sightings for CPU and storage problems, so a mark of another kind stays hidden until its rule is wired. " +
        "dismiss_perfcast_problem with a reason then dismisses it for good. One mark per problem: marking a problem already marked changes nothing and answers the mark as it stands. A new mark answers the row the call wrote. " +
        "A reason is one line with no control characters. A dismissed mark stays dismissed while its problem is still seen, and goes once the problem has not been seen for a year. " +
        "A key is kind:detail: a bare kind, an empty detail and a kind that is not one of " + PerfCastProblemKinds.Listed + " are refused. " +
        "remove_perfcast_problem_mark removes a mark made by mistake. " +
        "Writes only config.perfcast_problem_marks, one row. Answer: {status:\"marked\"|\"unchanged\", mark}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> MarkPerfCastProblemResolved(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The problem's key, kind:detail, as the projection names it (e.g. cpu:crossed). 1-200 of A-Za-z0-9._:/- and %XX")] string problem_key,
        [Description("Optional: why it is resolved, e.g. 'fixed', 'accepted risk' or 'known batch job'. At most 500 characters.")] string? reason = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        MarkPerfCastProblemResolvedAsync(postgres, server_name, problem_key, reason, DateTime.UtcNow, logger, cancellationToken);

    /// <param name="afterWrite">Runs between the write of the mark and the answer, so a test can change the mark there. Null in the tool.</param>
    internal static async Task<string> MarkPerfCastProblemResolvedAsync(
        NpgsqlDataSource postgres, string server_name, string problem_key, string? reason, DateTime now, ILogger? logger, CancellationToken cancellationToken,
        Func<CancellationToken, Task>? afterWrite = null)
    {
        try
        {
            var key = problem_key?.Trim() ?? "";
            if (!PerfCastProblemKinds.IsWellFormed(key))
            {
                return DarlingMcpAlertTools.Outcome("invalid", "problem_key must be " + PerfCastProblemKinds.ShapeText + ", as the projection names it. Nothing was changed.");
            }

            if (!PerfCastProblemKinds.IsKnown(key))
            {
                return DarlingMcpAlertTools.Outcome("invalid", PerfCastProblemKinds.RefusalOf(key));
            }

            if (!PerfCastProblemKinds.HasDetail(key))
            {
                return DarlingMcpAlertTools.Outcome("invalid", PerfCastProblemKinds.NoDetailRefusalOf(key));
            }

            var why = string.IsNullOrWhiteSpace(reason) ? null : reason.Trim();
            if (why is not null && (why.Length > PerfCastSavedProjectionStore.MaxReasonLength || why.Any(char.IsControl)))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"reason is one line of at most {PerfCastSavedProjectionStore.MaxReasonLength} characters, with no control characters. Nothing was changed.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var by = DarlingMcpServerActionTools.ActorOf();
            /* #10631: a new mark is answered from the INSERT's own row, so a remove and re-mark by another call after the write never puts
               that call's mark in this answer. Only a problem already marked reads the mark as it stands. */
            var written = await PerfCastSavedProjectionStore.MarkAsync(
                postgres, resolved.ServerId, key, now, by, why, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (written is not null)
            {
                logger?.LogInformation("MCP write mark_perfcast_problem_resolved by {Identity}: {Server} {Problem}", ReadCaller.WriteIdentity(), resolved.DisplayName, key);
            }

            if (afterWrite is not null)
            {
                await afterWrite(cancellationToken);
            }

            var mark = written ?? await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, resolved.ServerId, key, McpCommandDeadlines.ReadSeconds, cancellationToken);
            return JsonSerializer.Serialize(new
            {
                status = written is not null ? "marked" : "unchanged",
                server = resolved.DisplayName,
                mark = mark is null ? null : MarkNode(mark, now),
                message = written is not null
                    ? "The problem's highlight is hidden. The projection keeps its effect. It comes back once if the rule that raised it records it still in the data 7 days from now."
                    : mark is not null
                        ? "The problem was already marked. Nothing changed."
                        : "The problem was already marked when the call ran, and that mark was removed by another call before it was read. Nothing changed. Mark it again to start a new mark.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("mark_perfcast_problem_resolved", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "dismiss_perfcast_problem"), Description(
        "Dismisses a marked PerfCast problem that came back (still in the data 7 days after its mark), with a reason: it stays dismissed and does not come back again. Who dismissed it comes from the token the call was made with. Changes shared configuration. Returns the mark." +
        "<<GUIDE>>" +
        "Only a mark in the came_back state is dismissed. A mark still hidden, one already dismissed again, or a problem with no mark changes nothing and the answer says why. " +
        "The dismissal is of the mark the call read, by its mark_id: when that mark is removed, marked again or dismissed by another call before the dismissal is written, nothing is done and the answer says the mark changed. The projection still keeps the problem's effect. " +
        "Writes only config.perfcast_problem_marks, one row. Answer: {status:\"dismissed\"|\"unchanged\", mark}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> DismissPerfCastProblem(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The problem's key, as the mark shows it.")] string problem_key,
        [Description("Why it stays dismissed. Required, at most 500 characters.")] string reason,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        DismissPerfCastProblemAsync(postgres, server_name, problem_key, reason, DateTime.UtcNow, logger, cancellationToken);

    /// <param name="afterRead">Runs between the read of the mark and its dismissal, so a test can change the mark there. Null in the tool.</param>
    internal static async Task<string> DismissPerfCastProblemAsync(
        NpgsqlDataSource postgres, string server_name, string problem_key, string reason, DateTime now, ILogger? logger, CancellationToken cancellationToken,
        Func<CancellationToken, Task>? afterRead = null)
    {
        try
        {
            var key = problem_key?.Trim() ?? "";
            if (!PerfCastProblemKinds.IsWellFormed(key))
            {
                return DarlingMcpAlertTools.Outcome("invalid", "problem_key must be " + PerfCastProblemKinds.ShapeText + ", as the mark shows it. Nothing was changed.");
            }

            var why = reason?.Trim() ?? "";
            if (why.Length == 0 || why.Length > PerfCastSavedProjectionStore.MaxReasonLength || why.Any(char.IsControl))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"reason is required, one line of at most {PerfCastSavedProjectionStore.MaxReasonLength} characters with no control characters: a second dismissal keeps the problem dismissed for good. Nothing was changed.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var before = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, resolved.ServerId, key, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (before is null)
            {
                return DarlingMcpAlertTools.Outcome("unchanged", $"Problem '{key}' on server '{resolved.DisplayName}' has no mark. Mark it with mark_perfcast_problem_resolved. Nothing was changed.");
            }

            /* #10690: the mark is judged at the time its node is (JudgedAt), so a sighting the rule pass recorded after the call took its time
               decides the answer, its message and its mark alike, and the dismissal is written at that time. */
            var at = JudgedAt(before, now);
            var state = before.StateAt(at);
            if (state != PerfCastMarkState.CameBack)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "unchanged",
                    server = resolved.DisplayName,
                    mark = MarkNodeAt(before, at),
                    message = state == PerfCastMarkState.DismissedAgain
                        ? "The problem was already dismissed a second time. Nothing changed."
                        : "The mark has not come back, so its highlight is already hidden. Nothing changed.",
                }, McpHelpers.JsonOptions);
            }

            if (afterRead is not null)
            {
                await afterRead(cancellationToken);
            }

            /* The dismissal is of the mark just read, by its mark_id, and only while it still came back: a remove, a new mark of the same
               problem or another dismissal in between leaves the store as it is. */
            var dismissed = await PerfCastSavedProjectionStore.DismissAgainAsync(
                postgres, resolved.ServerId, key, before.MarkId, at, DarlingMcpServerActionTools.ActorOf(), why, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (dismissed)
            {
                logger?.LogInformation("MCP write dismiss_perfcast_problem by {Identity}: {Server} {Problem}", ReadCaller.WriteIdentity(), resolved.DisplayName, key);
            }

            var after = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, resolved.ServerId, key, McpCommandDeadlines.ReadSeconds, cancellationToken);
            return JsonSerializer.Serialize(new
            {
                status = dismissed ? "dismissed" : "unchanged",
                server = resolved.DisplayName,
                mark = after is null ? null : MarkNode(after, at),
                message = dismissed
                    ? "The problem stays dismissed. The projection keeps its effect."
                    : string.Create(CultureInfo.InvariantCulture,
                        $"The mark changed after it was read (mark {before.MarkId} was removed, marked again or dismissed by another call), so nothing was done. mark is the problem's mark as it stands now, if any."),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("dismiss_perfcast_problem", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "remove_perfcast_problem_mark"), Description(
        "Removes one server's mark of one PerfCast problem, so its highlight shows again. Who removed it comes from the token the call was made with. Changes shared configuration. Returns the mark it removed." +
        "<<GUIDE>>" +
        "For a mark made by mistake. It deletes only that server's mark of that problem: the same key on another server keeps its mark. A problem with no mark changes nothing and the answer says so. " +
        "A mark never changes a projection, so removing one changes none either. Marking the problem again starts a new mark. " +
        "Writes only config.perfcast_problem_marks, one row. Answer: {status:\"removed\"|\"unchanged\", removed_by, mark}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> RemovePerfCastProblemMark(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The problem's key, as the mark shows it.")] string problem_key,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        RemovePerfCastProblemMarkAsync(postgres, server_name, problem_key, DateTime.UtcNow, logger, cancellationToken);

    internal static async Task<string> RemovePerfCastProblemMarkAsync(
        NpgsqlDataSource postgres, string server_name, string problem_key, DateTime now, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            /* The key's kind is not checked here: a mark whose kind a later build no longer raises can still be removed. */
            var key = problem_key?.Trim() ?? "";
            if (!PerfCastProblemKinds.IsWellFormed(key))
            {
                return DarlingMcpAlertTools.Outcome("invalid", "problem_key must be " + PerfCastProblemKinds.ShapeText + ", as the mark shows it. Nothing was changed.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var by = DarlingMcpServerActionTools.ActorOf();
            var removed = await PerfCastSavedProjectionStore.RemoveMarkAsync(postgres, resolved.ServerId, key, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (removed is null)
            {
                return DarlingMcpAlertTools.Outcome("unchanged", $"Problem '{key}' on server '{resolved.DisplayName}' has no mark, so there is nothing to remove. Nothing was changed.");
            }

            logger?.LogInformation("MCP write remove_perfcast_problem_mark by {Identity}: {Server} {Problem}", ReadCaller.WriteIdentity(), resolved.DisplayName, key);
            return JsonSerializer.Serialize(new
            {
                status = "removed",
                server = resolved.DisplayName,
                removed_by = by,
                mark = MarkNode(removed, now),
                message = "The mark is removed, so the problem's highlight shows again. The projection is unchanged.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("remove_perfcast_problem_mark", ex);
        }
    }

    /// <summary>A projection's header with its checks (#10531): checks_total and checks_missed over every metric, inner_coverage (the share of its
    /// checked cpu_p95 hours saved with a band inside the 80% band with no tolerance, null with none), what_if, and the outcome of its decision
    /// (null on a what-if).</summary>
    private static object ListedNode(PerfCastSavedProjection p, PerfCastProjectionCheckFacts? facts)
    {
        var decision = PerfCastDecision.FromDetail(p.Inputs.Detail);
        return new
        {
            projection_id = p.ProjectionId,
            saved_at = p.SavedAt,
            saved_by = p.SavedBy,
            model = p.Inputs.Model,
            lookback_days = p.Inputs.LookbackDays,
            lookahead_days = p.Inputs.LookaheadDays,
            level_shift = p.Inputs.LevelShift,
            queries_multiplier = p.Inputs.QueriesMultiplier,
            cpu_count = p.Inputs.CpuCount,
            memory_mb = p.Inputs.MemoryMb,
            database = ShownDatabase(p.Inputs.DatabaseName),
            multipliers = JsonOf(p.Inputs.Multipliers),
            /* #10977: the saved plan_risk is the one-projection answer's plan_risk section, never carried twice. */
            detail = DarlingMcpSavedPlanRisk.DetailWithoutPlanRisk(JsonOf(p.Inputs.Detail)),
            what_if = decision is null,
            checks_total = facts?.ChecksTotal ?? 0,
            checks_missed = facts?.ChecksMissed ?? 0,
            inner_coverage = facts?.InnerCoverage is { } share ? Math.Round(share, 4) : (double?)null,
            outcome = decision is null ? null : new
            {
                called_right = facts?.OutcomeCalledRight,
                at = facts?.OutcomeAt,
                sentence = facts?.OutcomeAt is null
                    ? string.Create(CultureInfo.InvariantCulture,
                        $"Not decided yet: the decision is read once {PerfCastProjectionCheckRules.WindowEnd(decision):yyyy-MM-dd HH:mm} UTC has passed and its hours are checked or 3 days past.")
                    : PerfCastProjectionCheckRules.OutcomeSentence(facts.OutcomeCalledRight, decision.Crosses),
            },
        };
    }

    /// <summary>#11073: the empty list's message. A PostgreSQL target never gets a projection: save_perfcast_projection projects from the
    /// SQL Server CPU collection (cpu_utilization), which that engine does not collect, and answers not_collected there. A registry read
    /// that fails gives the SQL Server message.</summary>
    internal static async Task<string> EmptyListMessageAsync(NpgsqlDataSource postgres, int serverId, string displayName, CancellationToken cancellationToken)
    {
        var none = $"Server '{displayName}' has no saved PerfCast projection and no mark of resolved.";
        string? engineKind = null;
        try
        {
            (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            engineKind = null;
        }

        return MonitoredEngineKind.IsPostgres(engineKind)
            ? $"{none} It runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, and PerfCast projects only from the SQL Server CPU collection, which this engine does not collect, so save_perfcast_projection saves no projection for it, and the list holds only the marks made for it. get_pg_cpu_utilization reads its CPU on Amazon Aurora."
            : $"{none} A projection appears only once save_perfcast_projection saves one, so the list is empty until then.";
    }

    /// <summary>The longest database label save_perfcast_projection takes and the answers show: a database name's 128 characters.</summary>
    internal const int MaxDatabaseLabelLength = DarlingWebEndpoints.MaxDatabaseNameLength;

    /// <summary>#10690: a saved projection's database label as the answers show it, in every page's header: whole up to
    /// <see cref="MaxDatabaseLabelLength"/> characters, else its first ones and "...", never cut between the halves of a surrogate pair. A label
    /// saved before the save took at most that many can be any length.</summary>
    internal static string? ShownDatabase(string? database)
    {
        if (database is not { Length: > MaxDatabaseLabelLength })
            return database;
        var cut = char.IsHighSurrogate(database[MaxDatabaseLabelLength - 1]) ? MaxDatabaseLabelLength - 1 : MaxDatabaseLabelLength;
        return database[..cut] + "...";
    }

    private static JsonElement JsonOf(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    internal static string StateWord(PerfCastMarkState state) => state switch
    {
        PerfCastMarkState.CameBack => "came_back",
        PerfCastMarkState.DismissedAgain => "dismissed_again",
        _ => "hidden",
    };

    /// <summary>#10690: the time a mark a call read is judged at: the call's <paramref name="now"/>, or the mark's latest sighting or check when
    /// the rule pass recorded one after the call took its time and before its read, so a fact the read holds is never later than the time it is
    /// judged at and a confirmed mark never reads as null.</summary>
    internal static DateTime JudgedAt(PerfCastProblemMark m, DateTime now)
    {
        var at = now;
        if (m.LastCheckedAt is { } checkedAt && checkedAt > at)
            at = checkedAt;
        if (m.LastSeenAt is { } seenAt && seenAt > at)
            at = seenAt;
        return at;
    }

    private static object MarkNode(PerfCastProblemMark m, DateTime callNow)
    {
        var now = JudgedAt(m, callNow);
        return MarkNodeAt(m, now);
    }

    private static object MarkNodeAt(PerfCastProblemMark m, DateTime now) => new
    {
        mark_id = m.MarkId,
        problem_key = m.ProblemKey,
        state = StateWord(m.StateAt(now)),
        text = m.CameBackText(now),
        marked_at = m.MarkedAt,
        marked_by = m.MarkedBy,
        reason = m.Reason,
        seen_since = m.SeenSince,
        last_seen_at = m.LastSeenAt,
        last_checked_at = m.LastCheckedAt,
        dismissed_again_at = m.DismissedAgainAt,
        dismissed_again_by = m.DismissedAgainBy,
        dismissed_again_reason = m.DismissedAgainReason,
        confirmed_by_data = ConfirmedByData(m, now),
    };

    /// <summary>#10531: true when the stored rule confirms the resolution (<see cref="PerfCastProblemMark.ConfirmedByDataAt"/>), false when the
    /// rule saw the problem at or after 7 days from the mark, and null while no check at or after day 7 has run.</summary>
    internal static bool? ConfirmedByData(PerfCastProblemMark m, DateTime now) =>
        m.ConfirmedByDataAt(now) ? true
        : m.LastSeenAt is { } seen && seen >= m.MarkedAt + PerfCastProblemMark.ComeBackAfter && now >= seen ? false
        : null;
}
