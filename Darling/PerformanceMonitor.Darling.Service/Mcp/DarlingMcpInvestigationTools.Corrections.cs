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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpInvestigationTools
{
    /// <summary>The tool's name (#10245), listed in <see cref="InvestigationToolNames.StateChanging"/> so only the investigations arm serves it.</summary>
    internal const string CorrectReportToolName = "correct_investigation_report";

    [DarlingToolAccess(ToolAccess.Investigation)]
    [McpServerTool(Name = "correct_investigation_report"), Description(
        "Adds a dated correction to the report you submitted, after its request has closed. Writes only investigation state. " +
        "status corrected, invalid, not_found, not_reported, not_yours, claim_not_token or corrections_capped. <<GUIDE>> " +
        "Use it when you find your report was wrong: get_investigation_reports and the next brief show the correction beside the report, " +
        "with its time. Corrections only append: the report itself never changes, and a correction cannot be edited or removed. " +
        "claim_id must be the one you submitted the report under; another agent's report, or a claim_id that is not the report's, answers " +
        "not_yours. not_reported means the request has no report yet, so submit_investigation_report is the call. Where the host serves named agent " +
        "tokens, claim_not_token means the claim_id belongs to another token. text is 1 to 4,000 characters. A report takes at most " +
        "10 corrections (then corrections_capped).")]
    public static Task<string> CorrectInvestigationReport(
        NpgsqlDataSource postgres,
        [Description("The request whose report you are correcting.")] string request_id,
        [Description("The claim_id you submitted the report under.")] string claim_id,
        [Description("The correction, 1 to 4,000 characters.")] string text,
        DarlingMcpServedPolicy? served = null,
        CancellationToken cancellationToken = default) =>
        CorrectReportAsync(Store(postgres), request_id, claim_id, text, cancellationToken, served?.Policy.AgentTokenName, served?.NamedAgentNames);

    /// <summary>The correction over a given store (#10245): the report must exist, its claim must be the caller's and, where named tokens are served, the
    /// token that made the claim. Nothing is reopened, and nothing is journaled: a refusal writes no row, so a wrong claim_id cannot fill the request's
    /// journal cap.</summary>
    internal static async Task<string> CorrectReportAsync(InvestigationRequestStore store, string request_id, string claim_id, string text,
        CancellationToken cancellationToken, string? tokenName = null, IReadOnlySet<string>? namedAgentNames = null)
    {
        if (!Guid.TryParse(request_id, out var requestId))
            return InvestigationToolCore.Status("invalid", $"request_id '{request_id}' is not a request id.");
        if (!Guid.TryParse(claim_id, out var claimId))
            return InvestigationToolCore.Status("invalid", $"claim_id '{claim_id}' is not a claim id.");
        var trimmed = text?.Trim();
        if (string.IsNullOrEmpty(trimmed))
            return InvestigationToolCore.Status("invalid", "text is required: what was wrong in the report, and what is true.");
        if (trimmed.Length > InvestigationRules.MaxReportCorrectionChars)
            return InvestigationToolCore.Status("invalid",
                $"text is {trimmed.Length} characters, over the {InvestigationRules.MaxReportCorrectionChars} a correction may take.");

        try
        {
            var owner = await store.ReadReportOwnerAsync(requestId, cancellationToken);
            if (!owner.RequestExists)
                return InvestigationToolCore.Status("not_found", $"No investigation request has id {requestId}.");
            if (!owner.HasReport)
                return InvestigationToolCore.Status("not_reported", "The request has no report yet. Submit it with submit_investigation_report.");
            if (owner.ClaimId != claimId)
                return InvestigationToolCore.Status("not_yours", "That claim_id is not the one this report was submitted under. Only the agent that submitted a report can correct it.");

            /* The claim is the report's own, so its holder is the report's agent: a named token that presents another token's claim_id is refused as it is
               on a message, and the legacy token is refused a claim a named token made. */
            if (ClaimTokenRefusal(tokenName, namedAgentNames, owner.AgentId) is { } notYours)
                return InvestigationToolCore.Status(notYours.Status, notYours.Message);

            return await store.CorrectReportAsync(requestId, claimId, trimmed, cancellationToken) switch
            {
                InvestigationCorrectionOutcome.Corrected => new JsonObject
                {
                    ["status"] = "corrected",
                    ["request_id"] = requestId.ToString(),
                    ["note"] = "The correction is stored beside the report with its time. The report itself is unchanged.",
                }.ToJsonString(McpHelpers.JsonOptions),
                InvestigationCorrectionOutcome.NotFound => InvestigationToolCore.Status("not_found", $"No investigation request has id {requestId}."),
                InvestigationCorrectionOutcome.NotReported => InvestigationToolCore.Status("not_reported", "The request has no report yet. Submit it with submit_investigation_report."),
                InvestigationCorrectionOutcome.NotYours => InvestigationToolCore.Status("not_yours", "That claim_id is not the one this report was submitted under. Only the agent that submitted a report can correct it."),
                _ => InvestigationToolCore.Status("corrections_capped",
                    $"The report already holds {InvestigationRules.MaxReportCorrections} corrections; this one was refused."),
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError(CorrectReportToolName, ex);
        }
    }
}
