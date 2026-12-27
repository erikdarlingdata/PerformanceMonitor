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
/// The seam through which <see cref="AnalysisNotificationService"/> sends a finding alert and seeds its cooldown,
/// implemented by each app's <c>EmailAlertService</c>, which decides the history rows: Lite one combined row, Dashboard
/// per-channel rows plus a "tray" fallback on the analysis path only (the threshold path records its own).
/// </summary>
public interface IFindingAlertSender
{
    /// <summary>
    /// Latest <c>alert_time</c> for (serverId, metricName) over rows that were a delivered page, seeding the analysis per-finding
    /// #2054 hold across restarts. #3916: a row that reached no one seeds nothing. Forwards to
    /// <see cref="IAlertHistoryStore.GetLastDeliveredPageUtcAsync"/>.
    /// </summary>
    Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName);

    /// <summary>The same for one incident. Forwards to <see cref="IAlertHistoryStore.GetLastIncidentPageUtcAsync"/> (#13710).</summary>
    Task<DateTime?> GetLastIncidentPageUtcAsync(string serverId, string metricName, string dedupKey) =>
        GetLastDeliveredPageUtcAsync(serverId, metricName);

    /// <summary>
    /// Sends a composed analysis-finding alert through this app's channels and records it. Never throws.
    /// <para>A <see cref="FindingRoute.Digest"/> route consults no channel and records
    /// <see cref="AlertDelivery.RoutedToDigest"/> (#3712).</para>
    /// <para>Returns the recorded <see cref="AlertDelivery"/>: only a page that reached someone may arm the #2054 hold (#3916).
    /// Null means the sender caught an exception, which reads as not delivered.</para>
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
            var story = FieldOf(a, "Story") ?? a.MetricName;
            var item = new AlertDetailItem { Heading = $"{a.ServerName} — {story}" };
            item.Fields.Add(("Server", a.ServerName));
            item.Fields.Add(("Story", story));
            if (FieldOf(a, "Database") is { } database)
                item.Fields.Add(("Database", database));
            item.Fields.Add(("Severity", a.Severity.ToString("F2", CultureInfo.InvariantCulture)));
            item.Fields.Add(("Finding", a.CurrentValue));
            item.Fields.Add(("Alert", a.MetricName));
            context.Details.Add(item);
            var naturalKey = $"{a.ServerId}:{a.MetricName}";
            if (a.IncidentKey is not null)
                naturalKey += $":{a.IncidentKey}";
            var incident = AlertFingerprint.ForKey(a.ServerName, IncidentKind, naturalKey,
                new[] { a.MetricName });
            if (incident is not null)
                context.Incidents.Add(incident);
        }
        return (serverName, currentValue, context);
    }

    /// <summary>"N incidents across M servers", singular-aware.</summary>
    public static string Heading(int incidents, int servers) =>
        $"{incidents} {(incidents == 1 ? "incident" : "incidents")} across {servers} {(servers == 1 ? "server" : "servers")}";

    /// <summary>A field of the Diagnosis item the page's composed context starts with, or null.</summary>
    private static string? FieldOf(FindingAlert alert, string name)
    {
        foreach (var (label, value) in alert.Context?.Details.FirstOrDefault()?.Fields ?? [])
            if (string.Equals(label, name, StringComparison.Ordinal) && !string.IsNullOrWhiteSpace(value))
                return value;
        return null;
    }

    /// <summary>The detail text a named page's own row persists: its own prose, noting the summary.</summary>
    public static string RowDetailText(FindingAlert alert, int summaryCount) =>
        $"{alert.DetailText}\n  Delivered in a summary of {summaryCount}.";
}

/// <summary>
/// A composed analysis-finding alert, with display strings and numeric severity and threshold.
/// <para><c>DetailText</c> is what the history row persists (<c>config_alert_log.detail_text</c>, which
/// <c>AlertMuteContext.PopulateFromDetailText</c> parses). <see cref="DeliveredProse"/> is what a channel renders.</para>
/// </summary>
/// <param name="DeliverDetailText">
/// False when <c>DetailText</c> restates <c>Context</c> under other labels, which would print every fact twice. The producer
/// decides: <c>AlertDetailText.ProseForDelivery</c> cannot see that.
/// </param>
/// <param name="Route">
/// Where the corroboration gate sent the finding (#3712). <see cref="FindingRoute.Page"/> runs the channels and
/// <see cref="FindingRoute.Digest"/> none. Defaults to Page for callers that bypass the gate.
/// </param>
/// <param name="StoryPathHash">
/// The lead finding's full story path hash (#5632), since <c>MetricName</c> carries only a prefix. Null when the producer
/// has none.
/// </param>
/// <param name="RecurringAtThisHour">
/// The story carries the "recurring at this hour" label (<c>RecurrenceLabeler</c>, #6596). Such a page opens no
/// investigation request. Its severity, row and send are unaffected (#3653).
/// </param>
/// <param name="IncidentKey">
/// The dedup key of the page's incident when several incidents share <c>MetricName</c> (#13710), else null.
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
    bool RecurringAtThisHour = false,
    string? IncidentKey = null)
{
    /// <summary>
    /// The prose a delivery channel should render for this alert, or null when the structured <c>Context</c> already carries every
    /// fact it states. Resolved once here so both SKUs read one answer.
    /// </summary>
    public string? DeliveredProse => DeliverDetailText ? DetailText : null;
}
