using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The axis label of a blocking chart, one place for both apps (#5244). A read answers from the blocked-process-report XE
/// session when it holds a row in the window for the chosen databases, else from the DMV snapshot, so filtering [A] can
/// show a DMV-only event that [A, B] drops. The MCP answers name the arm in <c>source</c>.
/// </summary>
internal static class BlockingSourceLabel
{
    /// <summary>The tag on rows the blocked-process-report XE session answered (the same text as <c>BlockedProcessAlertRow.XeReportSource</c>).</summary>
    internal const string BlockedProcessReport = "blocked-process-report";

    /// <summary>The tag on rows the always-on DMV snapshot answered (the same text as <c>BlockedProcessAlertRow.DmvSnapshotSource</c>).</summary>
    internal const string DmvSnapshot = "DMV snapshot";

    /// <summary>#12805: the words a screen shows for a source tag. The stored and compared tag stays as it is.</summary>
    internal static string? Words(string? source) => source == BlockedProcessReport ? "blocked process report" : source;

    /// <summary>
    /// <paramref name="baseLabel"/> with the answering arm appended. Reads answer from one arm, so the first recognized tag
    /// names the chart. No rows or no recognized tag (deadlock reads leave it null) returns <paramref name="baseLabel"/>.
    /// </summary>
    /// <param name="baseLabel">The chart's usual axis label.</param>
    /// <param name="sources">The <c>Source</c> of each drawn point.</param>
    internal static string For(string baseLabel, IEnumerable<string?> sources)
    {
        ArgumentNullException.ThrowIfNull(baseLabel);
        ArgumentNullException.ThrowIfNull(sources);

        foreach (var source in sources)
        {
            if (source is BlockedProcessReport or DmvSnapshot)
                return baseLabel + " (" + Words(source) + ")";
        }

        return baseLabel;
    }
}

/// <summary>
/// Labels for the blocking trend chart, which counts blocked-process REPORT rows per minute, not blocked sessions (#7219).
/// With no reports for the chosen databases it counts DMV blocking SNAPSHOT rows (AWS RDS, database filters), so every
/// screen names the arm. Each <c>...For</c> member takes the points' <c>Source</c>. No rows or no recognized tag read as reports.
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
    internal const string SnapshotPerMinute = "Blocking snapshot rows per minute";

    /// <summary>The hover name when the DMV snapshot answered.</summary>
    internal const string SnapshotRows = "Blocking snapshot rows";

    /// <summary>The short axis title when the DMV snapshot answered (13 characters, inside the 16 <see cref="AxisShort"/> is held to).</summary>
    internal const string SnapshotAxisShort = "Snapshots/min";

    /// <summary>The unit after a value when the DMV snapshot answered.</summary>
    internal const string SnapshotUnit = "snapshot rows";

    /// <summary>True when the first recognized tag is the DMV snapshot, the same "one arm per answer" reading <see cref="BlockingSourceLabel.For"/> uses.</summary>
    internal static bool AnsweredBySnapshot(IEnumerable<string?> sources)
    {
        ArgumentNullException.ThrowIfNull(sources);
        foreach (var source in sources)
        {
            if (source is BlockingSourceLabel.BlockedProcessReport) return false;
            if (source is BlockingSourceLabel.DmvSnapshot) return true;
        }

        return false;
    }

    /// <summary>The legend entry: the full per-minute label for the arm that answered, with the arm's tag appended.</summary>
    internal static string LegendFor(IEnumerable<string?> sources) =>
        BlockingSourceLabel.For(AnsweredBySnapshot(sources) ? SnapshotPerMinute : PerMinute, sources);

    /// <summary>The short left-axis title for the arm that answered.</summary>
    internal static string AxisTitleFor(IEnumerable<string?> sources) => AnsweredBySnapshot(sources) ? SnapshotAxisShort : AxisShort;

    /// <summary>The series name on a hover for the arm that answered.</summary>
    internal static string HoverNameFor(IEnumerable<string?> sources) => AnsweredBySnapshot(sources) ? SnapshotRows : Reports;

    /// <summary>The unit after a value on a hover or a crosshair lane for the arm that answered.</summary>
    internal static string UnitFor(IEnumerable<string?> sources) => AnsweredBySnapshot(sources) ? SnapshotUnit : ReportsUnit;
}
