/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #6979: a report whose route asks for a notice and that has none yet. <see cref="ReportNotice"/> is the route's
/// <c>report_notice</c> word (never <c>off</c> here), <see cref="HasChange"/> says the request has at least one agent change
/// (an <c>action_called</c> row), and <see cref="RootCause"/> is the report's text as stored (the caller masks it).
/// </summary>
public sealed record ReportNoticeCandidate(
    Guid RequestId, int RouteId, int ServerId, string ServerName, string Verdict, string Metric, string RootCause,
    string ReportNotice, DateTime ReportedAtUtc, bool HasChange);

/// <summary>#6979: one agent change of a request, as a report notice lists it: the tool, the object the call named
/// (<c>target.id</c>, and <c>target.database</c> when the tool gave one) as the journal holds it, and how the call ended.</summary>
public sealed record RequestChangeRow(long CalledId, string Tool, string TargetId, string? Database, AgentChangeResult Result);

/// <summary>#10345: one report correction whose report's notice went to a channel and that has no notice of its own yet. <see cref="Text"/> is
/// the correction's text as stored (the caller masks it), <see cref="CorrectedAtUtc"/> its time.</summary>
public sealed record ReportCorrectionNoticeCandidate(
    long CorrectionId, Guid RequestId, int RouteId, int ServerId, string ServerName, string Verdict, string Metric,
    DateTime CorrectedAtUtc, string Text);

public sealed partial class InvestigationRequestStore
{
    /* #6979: the reports whose route asks for a notice, reported after $1, with no notice mark yet, oldest first. The window runs
       on the `reported` journal row, which SubmitAsync writes in the same transaction and with the same time as reported_at (the
       only writer of it): config.investigation_requests has no index on reported_at, and ix_investigation_journal_time bounds the
       read to the last 30 minutes of journal rows whatever the table holds. The request, its report and its route are then
       primary-key or unique-key lookups, and the mark test is the unique once_key index. r.reported_at > $1 is repeated so the
       window is the one the setting names. A practice request is a drill and sends no notice, as it sends no fallback. A report that
       does not qualify under its route's setting (the same test as InvestigationEventDelivery.ReportNoticeQualifies) and a report
       on a disabled route write no mark, so they are filtered here, before the LIMIT: left to the caller, over a batch of them
       would hold the page for the whole window and push a later needs_person report out of it with no notice. */
    internal const string PendingReportNoticesSql = @"
SELECT r.request_id, r.route_id, r.server_id, COALESCE(sv.display_name, sv.server_name, r.server_name),
       p.verdict, COALESCE(p.metric_name, r.first_metric), p.root_cause, rt.report_notice, r.reported_at,
       EXISTS (SELECT 1 FROM config.investigation_journal AS c
               WHERE c.request_id = r.request_id AND c.event = 'action_called')
FROM config.investigation_journal AS j
JOIN config.investigation_requests AS r ON r.request_id = j.request_id
JOIN config.investigation_reports AS p ON p.request_id = r.request_id
JOIN config.config_notification_routes AS rt ON rt.route_id = r.route_id
LEFT JOIN collect.servers AS sv ON sv.server_id = r.server_id
WHERE j.event = 'reported'
  AND j.event_time > $1
  AND r.reported_at > $1
  AND r.practice_of IS NULL
  AND rt.report_notice <> 'off'
  AND rt.enabled
  AND (rt.report_notice = 'all'
       OR p.verdict = 'needs_person'
       OR EXISTS (SELECT 1 FROM config.investigation_journal AS c
                  WHERE c.request_id = r.request_id AND c.event = 'action_called'))
  AND NOT EXISTS (SELECT 1 FROM config.investigation_journal AS m
                  WHERE m.once_key = 'report_notice:' || r.request_id::text)
ORDER BY j.journal_id
LIMIT $2";

    /// <summary>
    /// #6979: up to <paramref name="limit"/> reports made after <paramref name="sinceUtc"/> whose route's <c>report_notice</c> is
    /// not <c>off</c>, that is enabled and that qualifies under it (<c>all</c>, a <c>needs_person</c> verdict, or at least one agent change),
    /// and that have no notice mark (<see cref="InvestigationEvents.ReportNoticeOnceKey"/>), oldest first. Writes nothing.
    /// The filter is in the SQL so a run of reports that never qualify cannot fill the page (the caller still checks).
    /// </summary>
    public async Task<IReadOnlyList<ReportNoticeCandidate>> PendingReportNoticesAsync(
        DateTime sinceUtc, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, PendingReportNoticesSql,
            P(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc)), P(limit));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<ReportNoticeCandidate>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ReportNoticeCandidate(
                reader.GetGuid(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(3), reader.GetString(4),
                reader.GetString(5), reader.GetString(6), reader.GetString(7), reader.GetFieldValue<DateTime>(8), reader.GetBoolean(9)));
        }

        return rows;
    }

    /// <summary>
    /// #6979: the agent changes of <paramref name="requestId"/>, oldest first, each with its tool, object and result. A call with
    /// no <c>action_done</c> or <c>action_failed</c> row is <see cref="AgentChangeResult.Unknown"/>. Writes nothing.
    /// </summary>
    public async Task<IReadOnlyList<RequestChangeRow>> ChangesForRequestAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        /* One filtered read: AgentChangeUndo.ListSql by request_id, the same rows the web page lists (#6979). */
        var rows = await new AgentChangeUndo(_dataSource, _commandTimeoutSeconds).ChangesOfRequestAsync(requestId, cancellationToken);
        var result = new List<RequestChangeRow>(rows.Count);
        foreach (var row in rows)
        {
            var target = JsonNode.Parse(row.DetailJson) is JsonObject o ? o["target"] as JsonObject : null;
            var id = target?["id"] is JsonValue i && i.TryGetValue(out string? idText) ? idText : "";
            /* The create tools journal a null target id: the created rule's id is in the action_done row's after image, as
               AgentChangeUndo reads it. */
            if (string.IsNullOrWhiteSpace(id))
            {
                var after = AgentChangeUndo.AfterImageNode(row.Kind ?? "", (row.ResultJson is null ? null : JsonNode.Parse(row.ResultJson)) is JsonObject done ? done["after"] : null);
                id = after is JsonObject a && a["id"] is JsonNode idNode ? idNode.ToString() : "";
            }

            var database = target?["database"] is JsonValue d && d.TryGetValue(out string? dbText) ? dbText : null;
            result.Add(new RequestChangeRow(row.CalledId, row.Tool ?? "", id, string.IsNullOrWhiteSpace(database) ? null : database, row.Result));
        }

        return result;
    }

    /// <summary>
    /// #6979: writes the request's report-notice mark (once key <see cref="InvestigationEvents.ReportNoticeOnceKey"/>) with
    /// <paramref name="reason"/> and answers whether THIS call wrote it. The caller sends only on true, so a report is announced
    /// at most once however often the pass reads it.
    /// </summary>
    public Task<bool> MarkReportNoticeAsync(ReportNoticeCandidate candidate, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        return MarkOnceAsync(candidate.RequestId, candidate.RouteId, candidate.ServerId, InvestigationEvents.ReportNoticeSent, reason,
            InvestigationEvents.ReportNoticeOnceKey(candidate.RequestId), cancellationToken);
    }

    /* #10345: the corrections made after $1 to a report whose notice was sent, with no notice of their own yet, oldest first (the id breaks a tie
       of the clock). A report's notice is sent when its once mark exists with a reason other than no_destination (that mark says the route had
       nowhere to send, so the channel never saw the report): the mark is the unique once_key index, as is each correction's own mark, so both
       tests are index probes. A correction on a disabled or gone route is filtered here, before the LIMIT, as PendingReportNoticesSql does:
       left to the caller it would hold the page. The same holds for a route whose report_notice is now off: the setting is read as it is now,
       as the report notice read does, so switching a route to off stops its corrections too. A practice request has no report notice mark, so its corrections never match. The window
       runs on corrected_at, which has no index of its own (the corrections index leads on report_id), so the read reads the whole corrections
       index once and the journal and the report are reached only for the rows inside the window. */
    internal const string PendingReportCorrectionNoticesSql = @"
SELECT c.correction_id, r.request_id, r.route_id, r.server_id, COALESCE(sv.display_name, sv.server_name, r.server_name),
       p.verdict, COALESCE(p.metric_name, r.first_metric), c.corrected_at, c.text
FROM config.investigation_report_corrections AS c
JOIN config.investigation_reports AS p ON p.report_id = c.report_id
JOIN config.investigation_requests AS r ON r.request_id = p.request_id
JOIN config.config_notification_routes AS rt ON rt.route_id = r.route_id
LEFT JOIN collect.servers AS sv ON sv.server_id = r.server_id
WHERE c.corrected_at > $1
  AND rt.enabled
  AND rt.report_notice <> 'off'
  AND EXISTS (SELECT 1 FROM config.investigation_journal AS s
              WHERE s.once_key = 'report_notice:' || r.request_id::text
                AND s.reason IS DISTINCT FROM 'no_destination')
  AND NOT EXISTS (SELECT 1 FROM config.investigation_journal AS m
                  WHERE m.once_key = 'report_correction_notice:' || c.correction_id::text)
ORDER BY c.corrected_at, c.correction_id
LIMIT $2";

    /// <summary>
    /// #10345: up to <paramref name="limit"/> corrections made after <paramref name="sinceUtc"/> to a report whose notice was sent (its mark,
    /// <see cref="InvestigationEvents.ReportNoticeOnceKey"/>, exists and is not the no-destination one), on an enabled route whose report_notice is not off, that have no
    /// notice mark of their own (<see cref="InvestigationEvents.ReportCorrectionNoticeOnceKey"/>), oldest first. Writes nothing.
    /// </summary>
    public async Task<IReadOnlyList<ReportCorrectionNoticeCandidate>> PendingReportCorrectionNoticesAsync(
        DateTime sinceUtc, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, PendingReportCorrectionNoticesSql,
            P(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc)), P(limit));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<ReportCorrectionNoticeCandidate>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ReportCorrectionNoticeCandidate(
                reader.GetInt64(0), reader.GetGuid(1), reader.GetInt32(2), reader.GetInt32(3), reader.GetString(4), reader.GetString(5),
                reader.GetString(6), reader.GetFieldValue<DateTime>(7), reader.GetString(8)));
        }

        return rows;
    }

    /// <summary>
    /// #10345: writes the correction's notice mark (once key <see cref="InvestigationEvents.ReportCorrectionNoticeOnceKey"/>) with
    /// <paramref name="reason"/> and answers whether THIS call wrote it. The caller sends only on true, so a correction is announced at
    /// most once however often the pass reads it.
    /// </summary>
    public Task<bool> MarkReportCorrectionNoticeAsync(ReportCorrectionNoticeCandidate candidate, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        return MarkOnceAsync(candidate.RequestId, candidate.RouteId, candidate.ServerId, InvestigationEvents.ReportCorrectionNoticeSent, reason,
            InvestigationEvents.ReportCorrectionNoticeOnceKey(candidate.CorrectionId), cancellationToken);
    }
}
