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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One gap of the Agent Alerts tab: the sentence, and the alerts or the severities and errors it is about.</summary>
public sealed record ViewerAgentAlertGapRow(string Message, string Which);

/// <summary>One alert row of the Agent Alerts tab, in the web page's columns and words.</summary>
public sealed record ViewerAgentAlertRow(
    string Name, string Enabled, string Severity, string Error, string Database, string Operators,
    string FiredInWindow, string TimesFired, string LastFired, DateTime? LastFiredAt = null);

/// <summary>
/// The words of the Agent Alerts tab (#6874), as functions of <see cref="ViewerAgentAlertsRead"/>. They match the Configuration
/// tab on the web page: the same empty sentences, the same column words, "yes" and "no" for a flag and a dash for an unknown. The last
/// fired time is the monitored server's own clock, as msdb stores it and the web page shows it, so it carries no zone and is written in the current culture's date and time format (#7243), sorted by the time itself.
/// </summary>
public static class ViewerAgentAlertsText
{
    /// <summary>What the gaps list says when the status is ok.</summary>
    public const string NoGaps = "No gaps. Every severity from 19 to 25 and every error from 823 to 825 has an enabled alert that tells an operator.";

    /// <summary>What the gaps list says when the status is ok and the Severe Error alert covers some of the list (#11361).</summary>
    public const string NoGapsBesideCoverage = "No gaps. Every other required severity and error has an enabled alert that tells an operator.";

    /// <summary>What the alert list says when the newest capture holds no alert.</summary>
    public const string NoAlertsDefined = "No SQL Server Agent alert is defined on this instance.";

    /// <summary>What the tab says when the read holds no capture and gave no sentence of its own.</summary>
    public const string NoCapture = "No SQL Server Agent alert capture yet.";

    /// <summary>
    /// #6907: the grid note when the read holds no capture. The status line above the grids already gives the reason (the read's
    /// own sentence), so the grids say only that they hold no data instead of repeating it.
    /// </summary>
    public const string NoData = "No data for this server.";

    private const string Dash = "—";

    /// <summary>
    /// The status line: the alert setup word, the alerts defined and when the newest capture was taken. The capture time is stored
    /// naive UTC and is stamped to the second with its zone's label on the same clock as the tab's "Last refreshed" stamp (#8576), through
    /// <see cref="ViewerTimeHelper.FormatFleetWide(DateTime, string, TimeDisplayMode)"/>: this machine's zone in Local mode, UTC in every
    /// other mode. It used to read the server's own offset next to a refresh stamp in UTC, so one tab showed two clocks.
    /// </summary>
    public static string StatusLine(ViewerAgentAlertsRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (read.Read is not { HasCapture: true } capture || read.InstanceStatus is null)
        {
            return read.Message ?? NoCapture;
        }

        var captured = capture.NewestCapture is { } t
            ? ViewerTimeHelper.FormatFleetWide(t, "yyyy-MM-dd HH:mm:ss", ViewerTimeHelper.CurrentDisplayMode)
            : Dash;
        var line = string.Create(CultureInfo.InvariantCulture,
            $"Alert setup: {SetupWord(read.InstanceStatus)}   Alerts defined: {capture.Alerts.Count}   Captured: {captured}");
        return CoveredLine(read.InstanceStatus) is { Length: > 0 } covered ? line + Environment.NewLine + covered : line;
    }

    /// <summary>What the Severe Error alert covers in place of an Agent alert (#11361), or empty when it covers nothing. Under the status line, so the
    /// reason a severity or error is not in the gap list is on the tab.</summary>
    public static string CoveredLine(AgentAlertInstanceStatus status)
    {
        ArgumentNullException.ThrowIfNull(status);
        var severities = status.CoveredSeverities.Count > 0 ? "severity " + string.Join(", ", status.CoveredSeverities) : "";
        var errors = status.CoveredErrors.Count > 0 ? "error " + string.Join(", ", status.CoveredErrors) : "";
        // One sentence with an "and" between the two lists, no semicolon.
        var covered = severities.Length > 0 && errors.Length > 0 ? severities + " and " + errors : severities + errors;
        return covered.Length == 0 ? "" : "Covered by the Severe Error alert: " + covered + ".";
    }

    /// <summary>
    /// The setup word the web tile shows (#7416): "OK" for ok, and the number of gaps ("1 gap", "3 gaps") for gaps, the count of the rows of the gap list
    /// below. A gaps word with no gap row falls back to the word.
    /// </summary>
    public static string SetupWord(AgentAlertInstanceStatus status)
    {
        ArgumentNullException.ThrowIfNull(status);
        var word = status.Word;
        if (string.Equals(word, "ok", StringComparison.OrdinalIgnoreCase))
        {
            return "OK";
        }

        if (string.Equals(word, "gaps", StringComparison.OrdinalIgnoreCase) && status.Gaps.Count > 0)
        {
            return string.Create(CultureInfo.InvariantCulture, $"{status.Gaps.Count} {(status.Gaps.Count == 1 ? "gap" : "gaps")}");
        }

        return word.Length > 0 ? char.ToUpperInvariant(word[0]) + word[1..] : word;
    }

    /// <summary>The gaps, one row each. Empty when the status is ok or the read holds no capture.</summary>
    public static IReadOnlyList<ViewerAgentAlertGapRow> GapRows(ViewerAgentAlertsRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.InstanceStatus is null
            ? []
            : read.InstanceStatus.Gaps.Select(g => new ViewerAgentAlertGapRow(g.Message, GapWhich(g))).ToList();
    }

    /// <summary>The alerts the gap is about, empty when it is about severities or errors that have no alert (#7416): the sentence beside it already
    /// lists those numbers, so a second column repeating them said nothing new.</summary>
    public static string GapWhich(AgentAlertGap gap)
    {
        ArgumentNullException.ThrowIfNull(gap);
        return string.Join(", ", gap.Alerts);
    }

    /// <summary>The sentence under the gaps list when it has no row: the all-clear for ok, <see cref="NoData"/> otherwise (the status line has the reason).</summary>
    public static string GapsEmptyText(ViewerAgentAlertsRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.InstanceStatus is null ? NoData
            : CoveredLine(read.InstanceStatus).Length > 0 ? NoGapsBesideCoverage : NoGaps;
    }

    /// <summary>The sentence under the alerts list when it has no row.</summary>
    public static string AlertsEmptyText(ViewerAgentAlertsRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.InstanceStatus is null ? NoData : NoAlertsDefined;
    }

    /// <summary>The alerts of the newest capture, one row each.</summary>
    public static IReadOnlyList<ViewerAgentAlertRow> AlertRows(ViewerAgentAlertsRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.Read is null ? [] : read.Read.Alerts.Select(Row).ToList();
    }

    private static ViewerAgentAlertRow Row(AgentAlertFact a) => new(
        a.Name ?? string.Create(CultureInfo.InvariantCulture, $"alert {a.AlertId}"),
        YesNo(a.Enabled),
        Number(a.Severity),
        Number(a.MessageId),
        a.DatabaseName ?? "",
        Number(a.OperatorCount),
        YesNo(a.FiredInWindow),
        Number(a.OccurrenceCount),
        a.LastOccurrence is { } t ? t.ToString("G", CultureInfo.CurrentCulture) : "",
        a.LastOccurrence);

    private static string YesNo(bool? value) => value is true ? "yes" : value is false ? "no" : Dash;

    private static string Number(int? value) => value is { } v ? v.ToString("N0", CultureInfo.CurrentCulture) : Dash;
}
