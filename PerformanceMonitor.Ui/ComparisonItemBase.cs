/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Ui;

/// <summary>What a change against the baseline says. The cell styles in SharedStyles.xaml pick the color (#13312).</summary>
public enum ComparisonDeltaState
{
    /// <summary>There is no change to show: the baseline is 0 or unknown, as on a new row.</summary>
    None,

    /// <summary>A change inside the thresholds.</summary>
    Within,

    /// <summary>A rise over the threshold.</summary>
    Worse,

    /// <summary>A drop over the threshold.</summary>
    Better,
}

public abstract class ComparisonItemBase
{
    public string DatabaseName { get; set; } = "";

    // Current period
    public long ExecutionCount { get; set; }
    public double AvgDurationMs { get; set; }
    public double AvgCpuMs { get; set; }
    /// <summary>Null when the source of the window holds no reads (an hourly rollup without them, #13253).</summary>
    public double? AvgReads { get; set; }

    // Baseline period
    public long BaselineExecutionCount { get; set; }
    public double BaselineAvgDurationMs { get; set; }
    public double BaselineAvgCpuMs { get; set; }
    public double? BaselineAvgReads { get; set; }

    /// <summary>#13800: the averages as the grids bind them. Null, drawn as a dash, for a query that did not run in that period: nothing was measured.
    /// A measured 0 stays 0.</summary>
    public double? KnownDurationMs => ExecutionCount > 0 ? AvgDurationMs : null;

    /// <inheritdoc cref="KnownDurationMs"/>
    public double? KnownCpuMs => ExecutionCount > 0 ? AvgCpuMs : null;

    /// <inheritdoc cref="KnownDurationMs"/>
    public double? KnownReads => ExecutionCount > 0 ? AvgReads : null;

    /// <inheritdoc cref="KnownDurationMs"/>
    public double? KnownBaselineDurationMs => BaselineExecutionCount > 0 ? BaselineAvgDurationMs : null;

    /// <inheritdoc cref="KnownDurationMs"/>
    public double? KnownBaselineCpuMs => BaselineExecutionCount > 0 ? BaselineAvgCpuMs : null;

    /// <inheritdoc cref="KnownDurationMs"/>
    public double? KnownBaselineReads => BaselineExecutionCount > 0 ? BaselineAvgReads : null;

    /// <summary>
    /// #11995: hours the current and the baseline window were really read over (the baseline after <c>ShiftComparisonRange</c>
    /// ended it where the window starts, and from the first stored data on when only a part is held, #13201). 0 is unknown, and then <see cref="ExecutionDeltaPct"/> compares the raw counts.
    /// </summary>
    public double WindowHours { get; set; }
    public double BaselineWindowHours { get; set; }

    /// <summary>#13437: where the baseline this row was read over ends, null when not stamped. A database can have a window of its own.</summary>
    internal DateTime? BaselineWindowEnd { get; private set; }

    /// <summary>The column tooltip for Exec Delta (#11995).</summary>
    public const string ExecutionDeltaToolTip =
        "Change in executions between the window and the baseline. When the two differ in length (Past week against Yesterday, "
        + "or older history that is read in whole hours) or only a part of one of them is known, the delta compares executions per hour of each, and the counts shown stay the raw totals. It is blank when too much of one was not watched or stored.";

    /// <summary>
    /// #11995: records the lengths of the two windows a comparison read covered, so the execution delta compares like with like
    /// when they differ.
    /// </summary>
    public static void StampWindows(IEnumerable<ComparisonItemBase> items, DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd)
    {
        var hours = (currentEnd - currentStart).TotalHours;
        var baselineHours = (baselineEnd - baselineStart).TotalHours;
        foreach (var item in items)
        {
            item.WindowHours = hours;
            item.BaselineWindowHours = baselineHours;
            item.BaselineWindowEnd = baselineEnd;
        }
    }

    /// <summary>#13437: the baseline is held from <paramref name="heldFrom"/> on: each row's length runs from there to the end of its own baseline.</summary>
    internal static void StampHeldFrom(IEnumerable<ComparisonItemBase> items, (DateTime From, DateTime To) current, (DateTime From, DateTime To) baseline, DateTime heldFrom)
    {
        foreach (var item in items)
        {
            if (item.BaselineWindowEnd is null)
            {
                StampWindows([item], current.From, current.To, baseline.From, baseline.To);
            }

            item.BaselineWindowHours = Math.Max(0, (item.BaselineWindowEnd!.Value - heldFrom).TotalHours);
        }
    }

    /// <summary>#13988: the baseline was watched until <paramref name="watchedTo"/> only, for <paramref name="hours"/>: this row's baseline ends there,
    /// unless it ends earlier, and is no longer than that.</summary>
    internal void EndBaselineAt(DateTime watchedTo, double hours)
    {
        BaselineWindowHours = Math.Min(BaselineWindowHours, hours);
        if (BaselineWindowEnd > watchedTo)
        {
            BaselineWindowEnd = watchedTo;
        }
    }

    /// <summary>#13253: true while nothing shows that the baseline was watched and is still stored, so a row without one is not NEW.</summary>
    public bool BaselineUnknown { get; set; }

    /// <summary>#13665: true while nothing shows that the Query Store of this row's database stored through the whole baseline. Always false on the
    /// grids that do not read Query Store.</summary>
    public bool DatabaseBaselineUnknown { get; set; }

    /// <summary>#13522: true while nothing shows that the whole current range was watched, so a query without a row in it is not GONE and has no change.
    /// #13665: also when the Query Store of this row's database stopped in it.</summary>
    public bool CurrentUnknown { get; set; }

    /// <summary>#13522: true when too much of a period was not watched or stored to compare the count of this row with anything.</summary>
    public bool ExecutionsUnknown { get; set; }

    private bool OnlyInBaseline => ExecutionCount == 0 && BaselineExecutionCount > 0;

    private bool OnlyInCurrent => ExecutionCount > 0 && BaselineExecutionCount == 0;

    /// <summary>The baseline has this query, and nobody knows whether it ran in the current range.</summary>
    private bool NotKnownGone => OnlyInBaseline && CurrentUnknown;

    // Flags
    public bool IsNew => OnlyInCurrent && !BaselineUnknown && !DatabaseBaselineUnknown;
    public bool IsGone => OnlyInBaseline && !CurrentUnknown;

    // Delta percentages (null when the baseline is zero, or when the current range is not known to hold none)
    public double? DurationDeltaPct => NotKnownGone ? null : ComputeDelta(AvgDurationMs, BaselineAvgDurationMs);
    public double? CpuDeltaPct => NotKnownGone ? null : ComputeDelta(AvgCpuMs, BaselineAvgCpuMs);
    public double? ReadsDeltaPct => NotKnownGone ? null : ComputeDelta(AvgReads, BaselineAvgReads);
    /* #11995: a baseline shorter than the window (Yesterday against Past week) holds fewer executions of even a steady
       query, so lengths that differ compare executions per hour. Equal lengths, or lengths not known, compare the counts. */
    public double? ExecutionDeltaPct =>
        NotKnownGone || ExecutionsUnknown ? null
        : WindowHours > 0 && BaselineWindowHours > 0 && Math.Abs(WindowHours - BaselineWindowHours) > 1e-9
            ? ComputeDelta(ExecutionCount / WindowHours, BaselineExecutionCount / BaselineWindowHours)
            : ComputeDelta(ExecutionCount, BaselineExecutionCount);

    // Display helpers for grid binding
    public string DurationDeltaDisplay => FormatDelta(DurationDeltaPct);
    public string CpuDeltaDisplay => FormatDelta(CpuDeltaPct);
    public string ReadsDeltaDisplay => FormatDelta(ReadsDeltaPct);
    public string ExecutionDeltaDisplay => FormatDelta(ExecutionDeltaPct);

    public string StatusBadge => IsNew ? "NEW" : IsGone ? "GONE" : "";

    // Sort key: rows of the current range alone at top (0), normal by delta (1), rows of the baseline alone at the bottom (2). NEW, GONE or not, so a late verdict moves none
    public int SortGroup => OnlyInCurrent ? 0 : OnlyInBaseline ? 2 : 1;
    public double SortableDurationDelta => DurationDeltaPct ?? (OnlyInCurrent ? double.MaxValue : double.MinValue);

    // What each change says (a rise over the threshold is worse, a drop over it is better)
    public ComparisonDeltaState DurationDeltaState => GetDeltaState(DurationDeltaPct, 25);
    public ComparisonDeltaState CpuDeltaState => GetDeltaState(CpuDeltaPct, 25);
    public ComparisonDeltaState ReadsDeltaState => GetDeltaState(ReadsDeltaPct, 50, 25);
    public ComparisonDeltaState ExecutionDeltaState => GetDeltaState(ExecutionDeltaPct, 100, 50);

    private static ComparisonDeltaState GetDeltaState(double? delta, double worseThreshold, double betterThreshold = 25)
    {
        if (!delta.HasValue) return ComparisonDeltaState.None;
        if (delta.Value > worseThreshold) return ComparisonDeltaState.Worse;
        if (delta.Value < -betterThreshold) return ComparisonDeltaState.Better;
        return ComparisonDeltaState.Within;
    }

    private static double? ComputeDelta(double? current, double? baseline)
    {
        if (baseline is null or 0) return null;
        return (current - baseline) / baseline * 100.0;
    }

    private static string FormatDelta(double? delta)
    {
        if (!delta.HasValue) return "—";
        var sign = delta.Value >= 0 ? "+" : "";
        return $"{sign}{delta.Value:N1}%";
    }
}
