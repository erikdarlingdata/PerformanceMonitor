using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The axis label of a blocking chart, one place for both apps (#5244). A read answers from the blocked-process-report XE
/// session when it holds a row in the window for the chosen databases, else from the DMV snapshot, so filtering [A] can
/// show a DMV-only event that [A, B] drops. The trend chooses for each minute instead (#14516), and on Azure SQL Database each database chooses for itself (#13667), so
/// one chart can hold both. The MCP answers name the same in <c>source</c>.
/// </summary>
internal static class BlockingSourceLabel
{
    /// <summary>The tag on rows the blocked-process-report XE session answered (the same text as <c>BlockedProcessAlertRow.XeReportSource</c>).</summary>
    internal const string BlockedProcessReport = "blocked-process-report";

    /// <summary>The tag on rows the always-on DMV snapshot answered (the same text as <c>BlockedProcessAlertRow.DmvSnapshotSource</c>).</summary>
    internal const string DmvSnapshot = "DMV snapshot";

    /// <summary>The tag where both kinds of row were counted.</summary>
    internal const string Mixed = BlockingWaits.MixedSource;

    /// <summary>#12805: the words a screen shows for a source tag. The stored and compared tag stays as it is.</summary>
    internal static string? Words(string? source) => source switch
    {
        BlockedProcessReport => "blocked process report",
        Mixed => "blocked process reports and DMV snapshots",
        _ => source,
    };

    /// <summary>#14264: a filter's typed text on the raw tag, whole or a part of it, as text that finds the same rows by their <see cref="Words"/>.</summary>
    internal static string WordsForPart(string text) =>
        Words(text) is { } words && words != text ? words : text.Replace('-', ' ');

    /// <summary>
    /// <paramref name="baseLabel"/> with what the points count appended (<see cref="BlockingWaits.Combine"/>). No rows or no recognized tag (deadlock reads leave it null) returns <paramref name="baseLabel"/>.
    /// </summary>
    /// <param name="baseLabel">The chart's usual axis label.</param>
    /// <param name="sources">The <c>Source</c> of each drawn point.</param>
    internal static string For(string baseLabel, IEnumerable<string?> sources)
    {
        ArgumentNullException.ThrowIfNull(baseLabel);

        return BlockingWaits.Combine(sources) is { } source ? baseLabel + " (" + Words(source) + ")" : baseLabel;
    }
}

/// <summary>
/// Labels for the blocking trend chart, which counts blocked-process REPORT rows per minute, not blocked sessions (#7219).
/// In a minute with no report for the chosen databases it counts the blocked sessions of each DMV snapshot (AWS RDS, database filters), so
/// every screen names the arm. Each <c>...For</c> member takes the points' <c>Source</c>. No rows or no recognized tag read as reports.
/// </summary>
internal static class BlockingTrendLabels
{
    /// <summary>The full label: chart legend, and the axis title where the plot is tall enough to carry it.</summary>
    internal const string PerMinute = "Blocked-process reports per minute";

    /// <summary>The shorter form for a hover name or a legend with less room.</summary>
    internal const string Reports = "Blocked-process reports";

    /// <summary>The left-axis title on the shortest chart row, in both apps (88 px at 9 pt holds about 16 characters, see <c>ChartAxisTitle.Fit</c>); the legend carries the full <see cref="PerMinute"/>.</summary>
    internal const string AxisShort = "Reports per min";

    /// <summary>The unit after a value on a hover or a crosshair lane when the reports answered.</summary>
    internal const string ReportsUnit = "reports";

    /// <summary>The full label when the DMV snapshot answered.</summary>
    internal const string SnapshotPerMinute = "Blocked sessions per minute";

    /// <summary>The hover name when the DMV snapshot answered.</summary>
    internal const string SnapshotSessions = "Blocked sessions";

    /// <summary>The short axis title when the DMV snapshot answered (inside the 16 characters <see cref="AxisShort"/> is held to).</summary>
    internal const string SnapshotAxisShort = "Blocked/min";

    /// <summary>The unit after a value when the DMV snapshot answered.</summary>
    internal const string SnapshotUnit = "blocked sessions";

    /// <summary>The full label when some points count reports and others blocked sessions (#13667).</summary>
    internal const string MixedPerMinute = "Reports or blocked sessions per minute";

    /// <summary>The hover name when both were counted.</summary>
    internal const string MixedRows = "Blocking rows";

    /// <summary>The short axis title when both were counted.</summary>
    internal const string MixedAxisShort = "Blocking rows/min";

    /// <summary>The unit after a value when both were counted.</summary>
    internal const string MixedUnit = "rows";

    private static string Pick(IEnumerable<string?> sources, string reports, string snapshots, string mixed) => BlockingWaits.Combine(sources) switch
    {
        BlockingSourceLabel.DmvSnapshot => snapshots,
        BlockingSourceLabel.Mixed => mixed,
        _ => reports,
    };

    /// <summary>The unit a Blocking tab chart draws as its axis title, short enough for the shortest chart row.</summary>
    internal static string AxisUnitFor(IEnumerable<string?> sources) => Pick(sources, "reports/min", "blocked/min", "rows/min");

    /// <summary>The legend entry: the full per-minute label for the arm that answered, with the arm's tag appended.</summary>
    internal static string LegendFor(IEnumerable<string?> sources) =>
        BlockingSourceLabel.For(Pick(sources, PerMinute, SnapshotPerMinute, MixedPerMinute), sources);

    /// <summary>The short left-axis title for the arm that answered.</summary>
    internal static string AxisTitleFor(IEnumerable<string?> sources) => Pick(sources, AxisShort, SnapshotAxisShort, MixedAxisShort);

    /// <summary>The series name on a hover for the arm that answered.</summary>
    internal static string HoverNameFor(IEnumerable<string?> sources) => Pick(sources, Reports, SnapshotSessions, MixedRows);

    /// <summary>The unit after a value on a hover or a crosshair lane for the arm that answered.</summary>
    internal static string UnitFor(IEnumerable<string?> sources) => Pick(sources, ReportsUnit, SnapshotUnit, MixedUnit);
}
