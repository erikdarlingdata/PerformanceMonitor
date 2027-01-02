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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Investigations;

/// <summary>One line of the investigations panel's list (#5904): what <c>list_investigation_requests</c> answers, with the
/// times as local text. The claim time itself is in the journal, so the list carries the agent and the lease end and the
/// detail carries the claim time, as the Darling page does. <see cref="ServerName"/> is the name the request was opened with, with the
/// server's address when another server has that name (#14157).</summary>
internal sealed record InvestigationPanelRequest(InvestigationRequestRow Row, string ServerName)
{
    public Guid RequestId => Row.RequestId;
    public string State => Row.State;
    public string FirstMetric => Row.FirstMetric;
    public string Family => Row.Family;
    public int RouteId => Row.RouteId;
    public string Agent => Row.ClaimedBy ?? "";
    public int ClaimCount => Row.ClaimCount;
    public int AlertCount => Row.AlertCount;
    /* The UTC times are what the grid's time columns sort by (SortMemberPath), never their local text. */
    public DateTime OpenedAtUtc => Row.OpenedAtUtc;
    public DateTime? LeaseUntilUtc => Row.LeaseUntilUtc;
    public DateTime? ReportedAtUtc => Row.ReportedAtUtc;
    public string Opened => InvestigationPanelReader.LocalText(Row.OpenedAtUtc);
    public string LeaseUntil => InvestigationPanelReader.LocalText(Row.LeaseUntilUtc);
    public string Reported => InvestigationPanelReader.LocalText(Row.ReportedAtUtc);
}

/// <summary>One report under a request, as the data-detail masker left it. The fields are text for a read-only box: a
/// masked field is its JSON. <see cref="Corrections"/> (#10245) is the agent's dated corrections, each with its local time, oldest first;
/// empty when there are none.</summary>
internal sealed record InvestigationPanelReport(
    string AgentId, string Submitted, string Verdict, bool RootCauseFound, string Summary, string RootCause, string Evidence, string Corrections = "")
{
    /// <summary>Whether the report carries a correction, which the view shows beside the report.</summary>
    public bool HasCorrections => Corrections.Length > 0;
}

/// <summary>One journal row under a request (claims, releases, lapses, limits, refusals), newest first.</summary>
internal sealed record InvestigationPanelJournalRow(string Time, string Event, string Actor, string Reason, string Detail, DateTime TimeUtc);

/// <summary>The detail pane of one request: its reports, journal and stored brief, all at full detail. <see cref="Claimed"/> is the newest <c>claimed</c> journal time, or empty when never claimed.</summary>
internal sealed record InvestigationPanelDetail(
    InvestigationRequestRow Request,
    string Claimed,
    IReadOnlyList<InvestigationPanelReport> Reports,
    IReadOnlyList<InvestigationPanelJournalRow> Journal,
    string? Brief,
    bool JournalTruncated)
{
    /// <summary>The server's name as the list shows it (<see cref="InvestigationPanelRequest.ServerName"/>).</summary>
    public string ServerName { get; init; } = Request.ServerName;
}

/// <summary>
/// The read side of Lite's investigations panel (#5904), read-only over <see cref="IInvestigationRequestStore"/>: the list in the MCP list order
/// (<c>opened_at DESC, request_id</c>, which the store's list read gives) and, per request, the <c>ReportsAnswer</c> the <c>get_investigation_reports</c>
/// tool builds, at <see cref="McpDataDetail.Full"/>. The panel is the operator's own window, so <c>mcp_data_detail</c> (which masks agents over MCP only)
/// is never consulted. Each call is its own store connection. Nothing here claims, releases or reports.
/// </summary>
internal sealed class InvestigationPanelReader
{
    /// <summary>The most requests one list shows (the MCP list tool's cap).</summary>
    internal const int ListLimit = InvestigationToolCore.MaxLimit;

    private readonly IInvestigationRequestStore _store;
    private readonly Func<DateTime> _utcNow;
    private readonly Func<SharedServerNames> _sharedNames;

    /// <param name="store">The request store.</param>
    /// <param name="utcNow">The clock. Null is the machine's.</param>
    /// <param name="sharedNames">The labels of the server list, asked at each read. Null leaves every name as stored.</param>
    internal InvestigationPanelReader(IInvestigationRequestStore store, Func<DateTime>? utcNow = null, Func<SharedServerNames>? sharedNames = null)
    {
        _sharedNames = sharedNames ?? (() => SharedServerNames.None);
        _store = store;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>The store's answer about a pending restore of the requests, for a read that found none (#14655).</summary>
    internal string? PendingRestoreMessage() => _store.PendingRestoreMessage();

    /// <summary>The requests, newest opened first, optionally by state and family; <c>Truncated</c> says more than
    /// <see cref="ListLimit"/> matched.</summary>
    internal async Task<(IReadOnlyList<InvestigationPanelRequest> Requests, bool Truncated)> ListAsync(
        string? state, string? family, CancellationToken cancellationToken = default)
    {
        var rows = await _store.ListAsync(
            string.IsNullOrEmpty(state) ? null : state, null, string.IsNullOrEmpty(family) ? null : family,
            ListLimit + 1, cancellationToken);
        var truncated = rows.Count > ListLimit;
        var names = _sharedNames();
        return (rows.Take(ListLimit).Select(r => new InvestigationPanelRequest(r, names.LabelOf(r.ServerId, r.ServerName))).ToList(), truncated);
    }

    /// <summary>One request's detail, or null when it is gone (purged between the list and the pick).</summary>
    internal async Task<InvestigationPanelDetail?> ReadDetailAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        var read = await _store.ReadReportsAsync(
            requestId, null, _utcNow(), 1, InvestigationToolCore.JournalLimit, cancellationToken);
        if (read.Requests.Count == 0) return null;
        var request = read.Requests[0];
        return Detail(read, McpDataDetail.Full) with { ServerName = _sharedNames().LabelOf(request.ServerId, request.ServerName) };
    }

    /// <summary>The detail of the first request of <paramref name="read"/> at <paramref name="mode"/>. The masked text comes
    /// from <see cref="InvestigationToolCore.ReportsAnswer"/>; the times and event names come from the read itself, row for row.</summary>
    internal static InvestigationPanelDetail Detail(InvestigationReportsRead read, McpDataDetail mode)
    {
        var answer = JsonNode.Parse(InvestigationToolCore.ReportsAnswer(read, null, mode))!.AsObject();
        var reportNodes = answer["reports"]!.AsArray();
        var journalNodes = answer["journal"]!.AsArray();

        var reports = new List<InvestigationPanelReport>();
        for (var i = 0; i < read.Reports.Count; i++)
        {
            var r = read.Reports[i];
            var node = reportNodes[i]!.AsObject();
            reports.Add(new InvestigationPanelReport(
                r.AgentId, LocalText(r.SubmittedAtUtc), Text(node["verdict"]), r.RootCauseFound,
                Withheld(node, Text(node["summary"])), Text(node["root_cause"]), EvidenceText(node), CorrectionsText(r, node)));
        }

        var journal = new List<InvestigationPanelJournalRow>();
        for (var i = 0; i < read.Journal.Count; i++)
        {
            var j = read.Journal[i];
            var node = journalNodes[i]!.AsObject();
            journal.Add(new InvestigationPanelJournalRow(
                LocalText(j.EventTimeUtc), j.Event, Text(node["actor"]), Withheld(node, Text(node["reason"])), Text(node["detail"]), j.EventTimeUtc));
        }

        var claimed = read.Journal.Where(j => j.Event == "claimed").Select(j => (DateTime?)j.EventTimeUtc).Max();
        var brief = answer["brief"];
        return new InvestigationPanelDetail(
            read.Requests[0], LocalText(claimed), reports, journal, brief is null ? null : Text(brief), read.JournalTruncated);
    }

    /// <summary>#10245: a report's corrections as the panel shows them, one block each: the time from the read, then the text the answer masked
    /// (the answer lists them oldest first, as the read does). Empty when the report has none.</summary>
    internal static string CorrectionsText(InvestigationReportRow report, JsonObject node)
    {
        if (report.Corrections is not { Count: > 0 } corrections || node["corrections"] is not JsonArray masked)
            return "";
        var blocks = new List<string>();
        var ordered = corrections.OrderBy(c => c.CorrectedAtUtc).ToList();
        for (var i = 0; i < ordered.Count && i < masked.Count; i++)
            blocks.Add(LocalText(ordered[i].CorrectedAtUtc) + "\n" + Withheld(masked[i]!.AsObject(), Text(masked[i]!["text"])));
        return string.Join("\n\n", blocks);
    }

    /// <summary>#6011: a report's evidence as the panel shows it. The answer serves it as <c>evidence_verified</c>,
    /// <c>evidence_inferred</c> and, for items stored before the basis was required, <c>evidence_unlabelled</c>; each non-empty
    /// list is shown under its own heading. An answer that still carries one <c>evidence</c> list is shown as it is.</summary>
    internal static string EvidenceText(JsonObject report)
    {
        if (report["evidence"] is { } single) return Text(single);
        var parts = new List<string>();
        foreach (var (key, title) in new[] { ("evidence_verified", "Verified"), ("evidence_inferred", "Inferred"), ("evidence_unlabelled", "Unlabelled") })
        {
            if (report[key] is JsonArray { Count: > 0 } list)
                parts.Add(title + ":\n" + Text(list));
        }

        return string.Join("\n\n", parts);
    }

    /// <summary>A node as text: a string as it is, nothing as empty, anything else (a masked field is an object) as indented JSON.</summary>
    internal static string Text(JsonNode? node) => node switch
    {
        null => "",
        JsonValue v when v.TryGetValue(out string? s) => s ?? "",
        _ => node.ToJsonString(new JsonSerializerOptions { WriteIndented = true }),
    };

    /// <summary>A node the masker could not read comes back as <c>{"withheld": reason}</c>; the panel says so in the free-text field.</summary>
    private static string Withheld(JsonObject node, string text) =>
        node["withheld"] is { } w ? "(withheld) " + Text(w) : text;

    /// <summary>A UTC time as local text, empty when null.</summary>
    internal static string LocalText(DateTime? utc) =>
        utc is null ? "" : DateTime.SpecifyKind(utc.Value, DateTimeKind.Utc).ToLocalTime().ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
}
