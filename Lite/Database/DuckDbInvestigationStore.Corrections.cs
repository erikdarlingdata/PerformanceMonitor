/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Database;

/// <summary>What <see cref="IInvestigationReportCorrectionStore.CorrectReportAsync"/> answered (#10245), the twin of Darling's outcome of the same name.</summary>
public enum InvestigationCorrectionOutcome
{
    /// <summary>The correction was stored.</summary>
    Corrected,

    /// <summary>No request has that id.</summary>
    NotFound,

    /// <summary>The request has no report yet: it is still open, so the report path is the one to use.</summary>
    NotReported,

    /// <summary>The claim_id is not the one the report was submitted under.</summary>
    NotYours,

    /// <summary>The report already holds <see cref="InvestigationRules.MaxReportCorrections"/> corrections.</summary>
    Capped,
}

/// <summary>Who a report belongs to (#10245): the claim it was submitted under and the agent that wrote it. <see cref="HasReport"/> is false for a
/// request with no report, <see cref="RequestExists"/> for an unknown id.</summary>
public sealed record InvestigationReportOwner(bool RequestExists, bool HasReport, Guid? ClaimId, string? AgentId);

/// <summary>
/// The correction write of Lite's investigation store (#10245), apart from <see cref="IInvestigationRequestStore"/> because that contract is
/// shared with Darling's store. <see cref="DuckDbInvestigationStore"/> implements both; the correct tool takes this one.
/// </summary>
public interface IInvestigationReportCorrectionStore
{
    /// <summary>Whether the request exists, whether it has a report, and the report's claim and agent. Writes nothing.</summary>
    Task<InvestigationReportOwner> ReadReportOwnerAsync(Guid requestId, CancellationToken cancellationToken = default);

    /// <summary>Appends one dated correction to the request's report, in one transaction that checks the report is there, its claim is
    /// <paramref name="claimId"/> and it holds fewer than <see cref="InvestigationRules.MaxReportCorrections"/> corrections. The report row never changes.</summary>
    Task<InvestigationCorrectionOutcome> CorrectReportAsync(Guid requestId, Guid claimId, string text, CancellationToken cancellationToken = default);
}

public sealed partial class DuckDbInvestigationStore : IInvestigationReportCorrectionStore
{
    /* #10245, Darling's ReportOwnerSql: the report of one request, with its id, claim and agent. $1 request. */
    internal const string ReportOwnerSql = @"
SELECT rq.request_id, rp.report_id, rp.claim_id, rp.agent_id
FROM investigation_requests AS rq
LEFT JOIN investigation_reports AS rp ON rp.request_id = rq.request_id
WHERE rq.request_id = $1";

    /* #10245, Darling's ReportCorrectionsSql: the corrections of the reports of the requests in $1, oldest first (the id breaks a tie of the clock). */
    internal const string ReportCorrectionsSql = @"
SELECT rp.request_id, c.corrected_at, c.text
FROM investigation_report_corrections AS c
JOIN investigation_reports AS rp ON rp.report_id = c.report_id
WHERE list_contains($1::VARCHAR[], rp.request_id::VARCHAR)
ORDER BY c.corrected_at, c.correction_id";

    internal const string CorrectionCountSql = "SELECT count(*) FROM investigation_report_corrections WHERE report_id = $1";

    internal const string CorrectionInsertSql = @"
INSERT INTO investigation_report_corrections (correction_id, report_id, corrected_at, agent_id, text)
VALUES ((SELECT coalesce(max(correction_id), 0) + 1 FROM investigation_report_corrections), $1, $2, $3, $4)";

    /* #10245: a request's corrections go before its report, as the report goes before its request (no ON DELETE CASCADE in DuckDB). The
       report is still there when this runs, which is how the join finds the corrections of a doomed request. */
    internal const string RetentionCorrectionsSql =
        "DELETE FROM investigation_report_corrections WHERE report_id IN (SELECT report_id FROM investigation_reports WHERE request_id IN ("
        + RetentionDoomedRequests + "))";

    /// <inheritdoc />
    public async Task<InvestigationReportOwner> ReadReportOwnerAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        using var readLock = _db.AcquireReadLock(cancellationToken);
        using var connection = await OpenAsync(cancellationToken);
        return (await ReadOwnerAsync(connection, requestId, cancellationToken)).Owner;
    }

    private static async Task<(InvestigationReportOwner Owner, long ReportId)> ReadOwnerAsync(
        DuckDBConnection connection, Guid requestId, CancellationToken cancellationToken)
    {
        using var command = Command(connection, ReportOwnerSql, requestId);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
            return (new InvestigationReportOwner(false, false, null, null), 0);
        return reader.IsDBNull(1)
            ? (new InvestigationReportOwner(true, false, null, null), 0)
            : (new InvestigationReportOwner(true, true, reader.GetGuid(2), reader.GetString(3)), reader.GetInt64(1));
    }

    /// <inheritdoc />
    public async Task<InvestigationCorrectionOutcome> CorrectReportAsync(Guid requestId, Guid claimId, string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        var now = Now();
        /* The write lock held for the whole transaction is what makes two corrections on one report count in turn (Darling locks the request row). */
        using var writeLock = _db.AcquireWriteLock(_lockBudget);
        using var connection = await OpenAsync(cancellationToken);
        using var transaction = connection.BeginTransaction();

        var (owner, reportId) = await ReadOwnerAsync(connection, requestId, cancellationToken);
        if (!owner.RequestExists)
            return InvestigationCorrectionOutcome.NotFound;
        if (!owner.HasReport)
            return InvestigationCorrectionOutcome.NotReported;
        if (owner.ClaimId != claimId)
            return InvestigationCorrectionOutcome.NotYours;

        long held;
        using (var count = Command(connection, CorrectionCountSql, reportId))
        {
            held = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
        }

        if (held >= InvestigationRules.MaxReportCorrections)
            return InvestigationCorrectionOutcome.Capped;

        await ExecAsync(connection, CorrectionInsertSql, cancellationToken, reportId, now, owner.AgentId, text);
        transaction.Commit();
        return InvestigationCorrectionOutcome.Corrected;
    }

    /// <summary>The corrections of the reports of the requests in <paramref name="ids"/> (request ids in "D" form), by request id, oldest first (#10245).
    /// A request with none is absent. Writes nothing.</summary>
    internal static async Task<Dictionary<Guid, List<InvestigationReportCorrection>>> ReadCorrectionsAsync(
        DuckDBConnection connection, IReadOnlyList<string> ids, CancellationToken cancellationToken)
    {
        var map = new Dictionary<Guid, List<InvestigationReportCorrection>>();
        using var command = Command(connection, ReportCorrectionsSql, ids.ToList());
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetGuid(0);
            if (!map.TryGetValue(id, out var list))
                map[id] = list = [];
            list.Add(new InvestigationReportCorrection(Utc(reader.GetDateTime(1)), reader.GetString(2)));
        }

        return map;
    }
}
