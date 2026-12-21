/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The seam through which the shared <see cref="AnalysisNotificationService"/> dispatches a composed finding alert and seeds its
/// per-finding cooldown. Implemented by each app's <c>EmailAlertService</c>. The shared service composes the message and manages
/// the cooldown, and the implementation decides which alert-history rows to write:
/// <list type="bullet">
///   <item>Lite writes one combined <c>config_alert_log</c> row.</item>
///   <item>Dashboard writes per-channel rows and, when no channel is configured, a "tray" fallback row. The fallback belongs to
///   the analysis path only, because the threshold-alert path records its own "tray" row.</item>
/// </list>
/// </summary>
public interface IFindingAlertSender
{
    /// <summary>
    /// Latest <c>alert_time</c> for (serverId, metricName) over rows that were a delivered page, seeding the analysis per-finding
    /// #2054 hold across restarts. #3916: a row that reached no one seeds nothing. Forwards to
    /// <see cref="IAlertHistoryStore.GetLastDeliveredPageUtcAsync"/>.
    /// </summary>
    Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName);

    /// <summary>
    /// Sends a composed analysis-finding alert through this app's channels and records it per this app's alert-history cadence.
    /// Never throws.
    /// <para>#3712: when <see cref="FindingAlert.Route"/> is <see cref="FindingRoute.Digest"/> the implementation consults no
    /// channel and records the row with <see cref="AlertDelivery.RoutedToDigest"/>. The routing record
    /// (<see cref="AlertContext.Routing"/>) is already on the context.</para>
    /// <para>#3916: returns the <see cref="AlertDelivery"/> the row recorded, so the service can tell a page that reached someone
    /// from one that reached no one: only the former may arm the #2054 hold. Null only when the sender caught an exception, which
    /// reads as not delivered.</para>
    /// </summary>
    Task<AlertDelivery?> SendFindingAlertAsync(FindingAlert alert);

    /// <summary>
    /// #3916: sends one message naming every page in <paramref name="named"/> (ordered newest first, then by severity), the over-the-cap
    /// arm of a hold-back window, and records one row per named incident under its own metric name. Each carries the summary's real
    /// <see cref="AlertDelivery"/>, so the restart seed (<see cref="GetLastDeliveredPageUtcAsync"/>) finds every named story. Returns
    /// that delivery, null only when the sender caught. Never throws.
    /// </summary>
    Task<AlertDelivery?> SendFindingSummaryAsync(IReadOnlyList<FindingAlert> named);
}

/// <summary>
/// The shared composition of a #3916 page summary: one message naming every held page, and the row each named page records.
/// Every <see cref="IFindingAlertSender.SendFindingSummaryAsync"/> composes through here so summaries cannot drift.
/// </summary>
public static class FindingSummary
{
    /// <summary>The summary message's metric name (the send core's cooldown/budget key alongside the
    /// per-incident fingerprints on the context).</summary>
    public const string MetricName = "Analysis: page summary";

    /// <summary>The fingerprint kind each named page carries on the summary's context.</summary>
    public const string IncidentKind = "analysis";

    /// <summary>Composes the one summary message. The headline says how many incidents across how many servers, with one detail item
    /// per named page in the order given (newest first by AnalysisTime, then severity). The context carries one dedup incident per
    /// named page, so the per-fingerprint cooldown (#1154) and repeat budget (#3430) treat each page individually.</summary>
    public static (string ServerName, string CurrentValue, AlertContext Context) Compose(IReadOnlyList<FindingAlert> named)
    {
        var servers = named.Select(a => a.ServerName).Distinct(StringComparer.Ordinal).ToList();
        var serverName = servers.Count == 1 ? servers[0] : $"{servers.Count} servers";
        var currentValue = Heading(named.Count, servers.Count);
        var context = new AlertContext { Incidents = new List<AlertIncident>() };
        foreach (var a in named)
        {
            var story = StoryOf(a);
            var item = new AlertDetailItem { Heading = $"{a.ServerName} — {story}" };
            item.Fields.Add(("Server", a.ServerName));
            item.Fields.Add(("Story", story));
            item.Fields.Add(("Severity", a.Severity.ToString("F2", CultureInfo.InvariantCulture)));
            item.Fields.Add(("Finding", a.CurrentValue));
            item.Fields.Add(("Alert", a.MetricName));
            context.Details.Add(item);
            var incident = AlertFingerprint.ForKey(a.ServerName, IncidentKind, $"{a.ServerId}:{a.MetricName}",
                new[] { a.MetricName });
            if (incident is not null)
                context.Incidents.Add(incident);
        }
        return (serverName, currentValue, context);
    }

    /// <summary>"N incidents across M servers", singular-aware.</summary>
    public static string Heading(int incidents, int servers) =>
        $"{incidents} {(incidents == 1 ? "incident" : "incidents")} across {servers} {(servers == 1 ? "server" : "servers")}";

    /// <summary>The page's story path, read from the "Story" field its composed context already carries
    /// (the Diagnosis item); the metric name when a page has none.</summary>
    private static string StoryOf(FindingAlert alert)
    {
        foreach (var item in alert.Context?.Details ?? new List<AlertDetailItem>())
            foreach (var (label, value) in item.Fields)
                if (string.Equals(label, "Story", StringComparison.Ordinal) && !string.IsNullOrWhiteSpace(value))
                    return value;
        return alert.MetricName;
    }

    /// <summary>The detail text a named page's own row persists: its own prose, noting the summary.</summary>
    public static string RowDetailText(FindingAlert alert, int summaryCount) =>
        $"{alert.DetailText}\n  Delivered in a summary of {summaryCount}.";
}

/// <summary>
/// A composed analysis-finding alert, ready to dispatch. Carries both the display strings and the numeric severity/threshold so
/// each app's <see cref="IFindingAlertSender"/> can persist its native row shape.
/// <para>
/// The prose has two destinations. <c>DetailText</c> is what the alert-history row persists (<c>config_alert_log.detail_text</c>,
/// read by the MCP alert reader, the triage endpoint, the Viewer's detail pane and the Dashboard's no-channel tray row, and parsed
/// by <c>AlertMuteContext.PopulateFromDetailText</c>). <see cref="DeliveredProse"/> is what a delivery channel renders, so a
/// producer whose prose restates its context stops delivering the facts twice without changing that column.
/// </para>
/// </summary>
/// <param name="DeliverDetailText">
/// Whether a delivery channel renders <c>DetailText</c> as its own prose section. False when the prose restates <c>Context</c>
/// under different labels, which would print every fact twice. The producer answers this:
/// <c>AlertDetailText.ProseForDelivery</c> compares the texts and cannot see a restatement when labels and separators differ.
/// </param>
/// <param name="Route">
/// #3712: where the corroboration gate sent this finding. <see cref="FindingRoute.Page"/> runs the channels and the row records
/// what they did. <see cref="FindingRoute.Digest"/> consults no channel and the row records
/// <see cref="AlertDelivery.RoutedToDigest"/>. Defaults to Page for callers that bypass the gate (the deprecated Dashboard, the
/// test-send paths).
/// </param>
/// <param name="StoryPathHash">
/// #5632: the lead finding's full story path hash. <c>MetricName</c> carries only its first eight characters, so the
/// investigation request a page opens takes the whole hash from here. Null when the producer has none (Lite opens no request).
/// </param>
/// <param name="RecurringAtThisHour">
/// #6596: the lead finding's story carries the analysis pass's "recurring at this hour" label (<c>RecurrenceLabeler</c>).
/// Such a page opens no investigation request. Its severity, row and send are unchanged (#3653).
/// </param>
public sealed record FindingAlert(
    string MetricName,
    string ServerName,
    string CurrentValue,
    string ThresholdValue,
    string ServerId,
    AlertContext Context,
    double Severity,
    double NotifyThreshold,
    string DetailText,
    bool DeliverDetailText,
    FindingRoute Route = FindingRoute.Page,
    string? StoryPathHash = null,
    bool RecurringAtThisHour = false)
{
    /// <summary>
    /// The prose a delivery channel should render for this alert, or null when the structured <c>Context</c> already carries every
    /// fact it states. Resolved once here so both SKUs read one answer.
    /// </summary>
    public string? DeliveredProse => DeliverDetailText ? DetailText : null;
}
