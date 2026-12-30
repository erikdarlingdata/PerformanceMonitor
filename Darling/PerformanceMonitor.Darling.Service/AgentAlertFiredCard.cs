/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>The words, severity and incident key of one Agent Alert Fired message (#14043).</summary>
internal static class AgentAlertFiredCard
{
    /// <summary>What the message says it was judged against.</summary>
    internal const string ThresholdText = "Any new firing";

    /// <summary>Critical for what the Severe Error alert calls critical, so one error has one severity on both. Error 825 is severity 10: a warning.</summary>
    internal static AlertSeverityLevel Severity(AgentAlertFiring firing) =>
        SevereErrorAlertRule.IsCritical(firing.Newest.MessageId ?? 0, firing.Newest.Severity ?? 0)
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    internal static string CurrentValue(AgentAlertFiring firing) => (firing.AtLeast ? "at least " : "") + CountText.Plural(firing.Firings, "new firing");

    internal static string Summary(AgentAlertFiring firing) =>
        $"SQL Server Agent alert \"{Name(firing)}\" fired ({CurrentValue(firing)})";

    /// <param name="judge">Masks a value that carries a secret.</param>
    internal static AlertContext BuildContext(string serverName, int serverId, AgentAlertFiring firing, Func<string?, string?> judge)
    {
        var newest = firing.Newest;
        var item = new AlertDetailItem { Heading = Name(firing), Fields = new() };
        item.Fields.Add(("Agent Alert", Name(firing)));
        if (newest.MessageId is > 0 and int error)
        {
            item.Fields.Add(("Error", error.ToString(CultureInfo.InvariantCulture)));
        }

        if (newest.Severity is > 0 and int severity)
        {
            item.Fields.Add(("Severity", severity.ToString(CultureInfo.InvariantCulture)));
        }

        if (!string.IsNullOrWhiteSpace(newest.PerformanceCondition))
        {
            item.Fields.Add(("Performance Condition", ReportFailureAlert.Display(judge(newest.PerformanceCondition))));
        }

        item.Fields.Add(("New Firings", (firing.AtLeast ? "at least " : "") + firing.Firings.ToString(CultureInfo.InvariantCulture)));
        item.Fields.Add(("Occurrence Count", (newest.OccurrenceCount ?? 0).ToString(CultureInfo.InvariantCulture)));
        if (newest.LastOccurrence is { } last)
        {
            item.Fields.Add(("Last Occurrence (server local time)", last.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)));
        }

        item.Fields.Add(("Next Step", string.IsNullOrWhiteSpace(newest.PerformanceCondition)
            ? "Read the SQL Server error log around that time for the full message."
            : "Check the performance counter the alert watches."));

        var context = new AlertContext { Details = { item } };
        /* The name is hashed as it is: two alerts can differ by case only. The server id keeps servers with one display name apart. */
        AlertContextBuilders.KeyBySubject(context, serverName, SevereErrorCoverage.FiredMetricName,
            string.Create(CultureInfo.InvariantCulture, $"{serverId}:{firing.Alert.AlertId}:{firing.Alert.AlertName}"));
        return context;
    }

    private static string Name(AgentAlertFiring firing) =>
        string.IsNullOrWhiteSpace(firing.Alert.AlertName)
            ? string.Create(CultureInfo.InvariantCulture, $"alert {firing.Alert.AlertId}")
            : ReportFailureAlert.Display(firing.Alert.AlertName);
}
