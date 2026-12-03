/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What <see cref="InvestigationRequestStore.CorrectReportAsync"/> answered (#10245).</summary>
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

/// <summary>Who a report belongs to (#10245): the claim it was submitted under and the agent that wrote it. <see cref="HasReport"/> is false
/// for a request with no report, <see cref="RequestExists"/> for an unknown id.</summary>
public sealed record InvestigationReportOwner(bool RequestExists, bool HasReport, Guid? ClaimId, string? AgentId);

public sealed partial class InvestigationRequestStore
{
    /* #10245: the report of one request: its id, the claim it was submitted under and its agent. $1 request. */
    internal const string ReportOwnerSql = @"
SELECT rq.request_id, rp.report_id, rp.claim_id, rp.agent_id
FROM config.investigation_requests AS rq
LEFT JOIN config.investigation_reports AS rp ON rp.request_id = rq.request_id
WHERE rq.request_id = $1";

    /* #10245: the corrections of the reports of the requests in $1, oldest first (the id breaks a tie of the clock). The index on
       (report_id, corrected_at) serves the join. */
    internal const string ReportCorrectionsSql = @"
SELECT rp.request_id, c.corrected_at, c.text
FROM config.investigation_report_corrections AS c
JOIN config.investigation_reports AS rp ON rp.report_id = c.report_id
WHERE rp.request_id = ANY($1)
ORDER BY c.corrected_at, c.correction_id";

    /* #10245: the request's row lock, which makes two corrections on one report count in turn. The mcp login may lock the request row (the report
       itself it may only insert and read, and FOR UPDATE needs an UPDATE privilege). $1 request. */
    internal const string CorrectionLockSql = "SELECT 1 FROM config.investigation_requests WHERE request_id = $1 FOR UPDATE";

    internal const string CorrectionCountSql = "SELECT count(*) FROM config.investigation_report_corrections WHERE report_id = $1";

    internal const string CorrectionInsertSql = @"
INSERT INTO config.investigation_report_corrections (report_id, corrected_at, agent_id, text)
VALUES ($1, $2, $3, $4)";

    /// <summary>
    /// Who a request's report belongs to (#10245): whether the request exists, whether it has a report, and the report's claim and agent. The
    /// correct tool checks the claim and the token against it before it writes. Writes nothing.
    /// </summary>
    public async Task<InvestigationReportOwner> ReadReportOwnerAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, ReportOwnerSql, P(requestId));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
            return new InvestigationReportOwner(false, false, null, null);
        return reader.IsDBNull(1)
            ? new InvestigationReportOwner(true, false, null, null)
            : new InvestigationReportOwner(true, true, reader.GetGuid(2), reader.GetString(3));
    }

    /// <summary>
    /// Appends one correction to the report of <paramref name="requestId"/> (#10245), in one transaction: the request's row is locked, the report
    /// is read, its claim must be <paramref name="claimId"/>, the corrections it already holds are counted against
    /// <see cref="InvestigationRules.MaxReportCorrections"/> and the row is inserted. Two calls on one report therefore count in turn and
    /// cannot both pass the cap. The report row is never touched and the correction is attributed to the report's own agent. The caller has
    /// validated <paramref name="text"/> (1 to <see cref="InvestigationRules.MaxReportCorrectionChars"/> characters).
    /// </summary>
    public async Task<InvestigationCorrectionOutcome> CorrectReportAsync(Guid requestId, Guid claimId, string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await ExecAsync(connection, transaction, CorrectionLockSql, cancellationToken, P(requestId));

        long? reportId = null;
        Guid? reportClaim = null;
        string? agent = null;
        var requestExists = false;
        await using (var command = Command(connection, transaction, ReportOwnerSql, P(requestId)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                requestExists = true;
                if (!reader.IsDBNull(1))
                {
                    reportId = reader.GetInt64(1);
                    reportClaim = reader.GetGuid(2);
                    agent = reader.GetString(3);
                }
            }
        }

        if (!requestExists)
            return InvestigationCorrectionOutcome.NotFound;
        if (reportId is null)
            return InvestigationCorrectionOutcome.NotReported;
        if (reportClaim != claimId)
            return InvestigationCorrectionOutcome.NotYours;

        long held;
        await using (var count = Command(connection, transaction, CorrectionCountSql, P(reportId.Value)))
        {
            held = (long)(await count.ExecuteScalarAsync(cancellationToken))!;
        }

        if (held >= InvestigationRules.MaxReportCorrections)
            return InvestigationCorrectionOutcome.Capped;

        await ExecAsync(connection, transaction, CorrectionInsertSql, cancellationToken, P(reportId.Value), P(Now()), P(agent!), P(text));
        await transaction.CommitAsync(cancellationToken);
        return InvestigationCorrectionOutcome.Corrected;
    }

    /// <summary>
    /// <see cref="ReadCorrectionsAsync"/> for the readers that list a report beside its feedback or detail (the Viewer and the feedback list, #10245).
    /// A store that has not run V332 has no table, so it answers no corrections: a Viewer updated before its service reads such a store, and its
    /// detail pane and Feedback tab must keep showing the report as they did. Writes nothing.
    /// </summary>
    public async Task<Dictionary<Guid, List<InvestigationReportCorrection>>> ReadCorrectionsOrNoneAsync(
        NpgsqlConnection connection, Guid[] requestIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(requestIds);
        if (requestIds.Length == 0)
            return [];
        try
        {
            return await ReadCorrectionsAsync(connection, requestIds, cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return [];
        }
    }

    /// <summary>The corrections of the reports of the requests in <paramref name="ids"/>, by request id, oldest first (#10245). A request with none
    /// is absent. Writes nothing.</summary>
    internal async Task<Dictionary<Guid, List<InvestigationReportCorrection>>> ReadCorrectionsAsync(
        NpgsqlConnection connection, Guid[] ids, CancellationToken cancellationToken)
    {
        var map = new Dictionary<Guid, List<InvestigationReportCorrection>>();
        await using var command = Command(connection, null, ReportCorrectionsSql, P(ids));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetGuid(0);
            if (!map.TryGetValue(id, out var list))
                map[id] = list = [];
            list.Add(new InvestigationReportCorrection(reader.GetFieldValue<DateTime>(1), reader.GetString(2)));
        }

        return map;
    }
}
