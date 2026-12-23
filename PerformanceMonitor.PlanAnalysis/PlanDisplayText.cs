using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// One row of the runtime summary card. <c>ColorKey</c> is a theme brush key (null = default color).
/// <c>Nested</c> marks a detail of the row above it (the early abort reason under Optimization).
/// </summary>
public readonly record struct RuntimeSummaryRow(string Label, string Value, string? ColorKey = null, bool Nested = false);

/// <summary>
/// Pure display-text helpers shared by every plan-analysis surface. No WPF here, so tests run on
/// non-Windows hosts (<c>PerformanceMonitor.Ui</c> is net10.0-windows-only).
/// </summary>
public static class PlanDisplayText
{
    /// <summary>The message shown in place of the empty state when <see cref="ParsedPlan.ParseError"/> is set, else null.</summary>
    public static string? ParseErrorMessage(ParsedPlan plan) =>
        plan.ParseError == null ? null : $"This plan couldn't be parsed: {plan.ParseError}";

    /// <summary>
    /// <summary>The Wait Stats card's header text: the total wait time.</summary>
    public static string WaitStatsHeaderText(long totalWaitMs) => string.Create(CultureInfo.InvariantCulture, $"Wait Stats \u2014 {totalWaitMs:N0}ms total");

    /// <summary>One wait row: its time and how many times it was waited on.</summary>
    public static string WaitRowText(long waitTimeMs, long waitCount) => string.Create(CultureInfo.InvariantCulture, $"{waitTimeMs:N0} ms ({CountText.Plural(waitCount, "wait")})");

    /// The Wait Stats card's header tooltip, matching erikdarlingdata/PerformanceStudio's desktop viewer:
    /// shown only when there are waits to describe.
    /// </summary>
    public static string? WaitStatsHeaderTooltip(int waitCount, long totalWaitMs) =>
        waitCount > 0 ? string.Create(CultureInfo.InvariantCulture, $"{totalWaitMs:N0} ms of waits across {CountText.Plural(waitCount, "wait type")}") : null;

    /// <summary>
    /// CPU time minus external-wait time (<see cref="BenefitScorer.IsExternalWait"/>) over elapsed time,
    /// as in erikdarlingdata/PerformanceStudio@28d4c74. Null when elapsed time is not positive.
    /// </summary>
    public static double? CpuElapsedRatio(PlanStatement statement)
    {
        var stats = statement.QueryTimeStats;
        if (stats == null || stats.ElapsedTimeMs <= 0)
            return null;

        long externalWaitMs = 0;
        foreach (var w in statement.WaitStats)
            if (BenefitScorer.IsExternalWait(w.WaitType))
                externalWaitMs += w.WaitTimeMs;

        var effectiveCpu = Math.Max(0L, stats.CpuTimeMs - externalWaitMs);
        return (double)effectiveCpu / stats.ElapsedTimeMs;
    }

    /// <summary>
    /// The text "Copy Query Text" returns: the plan's own copy, or the captured query when the plan's copy
    /// hit the 4,000-character showplan cap (<see cref="PlanStatement.IsTextTruncated"/>).
    /// Single-statement plans only: showplan records no statement offsets, so with more than one statement
    /// the captured batch cannot be sliced to the picked row. <paramref name="statementCount"/> descends
    /// into procedure and UDF bodies (not <c>Batches.Sum</c>, which would call <c>EXEC dbo.SomeProc</c> single).
    /// </summary>
    public static string CopyQueryText(PlanStatement statement, int statementCount, string? capturedQueryText) =>
        statement.IsTextTruncated && statementCount == 1 && !string.IsNullOrEmpty(capturedQueryText)
            ? capturedQueryText
            : statement.StatementText;

    /// <summary>
    /// "Plan properties" when the statement has no <see cref="PlanStatement.QueryTimeStats"/>, else
    /// "Runtime Summary". An estimated plan holds compile facts, not a predicted runtime (#6653).
    /// </summary>
    public static string RuntimeSummaryTitle(PlanStatement statement) =>
        statement.QueryTimeStats == null ? "Plan properties" : "Runtime Summary";

    /// <summary>
    /// True when any node warning type ends in " Spill" (PerformanceStudio@40ade29 <c>HasSpillInPlanTree</c>).
    /// A plan-wide spill forces the memory grant row to at best its warning tier.
    /// </summary>
    public static bool HasSpillInPlanTree(PlanNode? node)
    {
        if (node == null)
            return false;

        foreach (var w in node.Warnings)
            if (w.WarningType.EndsWith(" Spill", StringComparison.Ordinal))
                return true;

        foreach (var child in node.Children)
            if (HasSpillInPlanTree(child))
                return true;

        return false;
    }

    /// <summary>
    /// Theme brush key for a utilization percentage (PerformanceStudio@5731ae9 <c>EfficiencyColor</c>):
    /// 40% and up is the default (null), 20-39% warning, below 20% error.
    /// </summary>
    public static string? EfficiencyColorKey(double pct) =>
        pct >= 40 ? null : pct >= 20 ? "WarningBrush" : "ErrorBrush";

    /// <summary>
    /// Brush key for the memory grant row (PerformanceStudio@40ade29 <c>MemoryGrantBrushKey</c>): over 100% is
    /// error, any spill in the plan is at best warning, else <see cref="EfficiencyColorKey"/>'s thresholds.
    /// </summary>
    public static string? MemoryGrantColorKey(double pctUsed, bool hasSpill)
    {
        if (pctUsed > 100)
            return "ErrorBrush";
        if (hasSpill)
            return "WarningBrush";
        return EfficiencyColorKey(pctUsed);
    }

    /// <summary>
    /// A memory value given in KB: KB, MB (1 decimal) or GB (2 decimals). The unit goes up where the number, rounded
    /// as it prints, would reach 1,024 of the smaller one.
    /// </summary>
    public static string FormatMemoryGrantKB(long kb)
    {
        if (kb < 1024)
            return $"{kb:N0} KB";
        if (kb < 1023.95 * 1024)
            return $"{kb / 1024.0:N1} MB";
        return $"{kb / (1024.0 * 1024.0):N2} GB";
    }

    /// <summary>A data size in bytes for the operator tooltip, with the unit chosen from the rounded number.</summary>
    public static string FormatBytes(double bytes)
    {
        if (bytes < 1023.5) return $"{bytes:N0} B";
        if (bytes < 1023.5 * 1024) return $"{bytes / 1024:N0} KB";
        if (bytes < 1023.5 * 1024 * 1024) return $"{bytes / (1024 * 1024):N0} MB";
        return $"{bytes / (1024L * 1024 * 1024):N1} GB";
    }

    /// <summary>
    /// Builds the runtime summary card's rows in PerformanceStudio@40ade29's order, with CE model,
    /// Optimization and Early abort last (PerformanceStudio#613, #614). Early abort is
    /// <see cref="RuntimeSummaryRow.Nested"/> under Optimization when that row exists. A row is omitted
    /// when its value is absent.
    /// </summary>
    public static IReadOnlyList<RuntimeSummaryRow> BuildRuntimeSummaryRows(
        PlanStatement statement)
    {
        var rows = new List<RuntimeSummaryRow>();
        var stats = statement.QueryTimeStats;

        if (stats != null)
        {
            rows.Add(new RuntimeSummaryRow("Elapsed", $"{stats.ElapsedTimeMs:N0}ms"));

            var cpuElapsedRatio = CpuElapsedRatio(statement);
            if (cpuElapsedRatio != null)
                rows.Add(new RuntimeSummaryRow("CPU:Elapsed", cpuElapsedRatio.Value.ToString("N2")));
        }

        if (statement.DegreeOfParallelism > 0)
        {
            var dopText = statement.DegreeOfParallelism.ToString();
            string? dopColorKey = null;
            if (stats != null && stats.ElapsedTimeMs > 0 && stats.CpuTimeMs > 0 && statement.DegreeOfParallelism > 1)
            {
                long externalWaitMs = 0;
                foreach (var w in statement.WaitStats)
                    if (BenefitScorer.IsExternalWait(w.WaitType))
                        externalWaitMs += w.WaitTimeMs;

                var effectiveCpu = Math.Max(0L, stats.CpuTimeMs - externalWaitMs);
                var speedup = (double)effectiveCpu / stats.ElapsedTimeMs;
                var efficiency = Math.Min(100.0, (speedup - 1.0) / (statement.DegreeOfParallelism - 1.0) * 100.0);
                efficiency = Math.Max(0.0, efficiency);
                dopText += $" ({efficiency:N0}% efficient)";
                dopColorKey = EfficiencyColorKey(efficiency);
            }
            rows.Add(new RuntimeSummaryRow("DOP", dopText, dopColorKey));
        }
        else if (statement.NonParallelPlanReason != null)
            rows.Add(new RuntimeSummaryRow("Serial", statement.NonParallelPlanReason));

        if (stats != null)
        {
            rows.Add(new RuntimeSummaryRow("CPU", $"{stats.CpuTimeMs:N0}ms"));
            if (statement.QueryUdfCpuTimeMs > 0)
                rows.Add(new RuntimeSummaryRow("UDF CPU", $"{statement.QueryUdfCpuTimeMs:N0}ms"));
            if (statement.QueryUdfElapsedTimeMs > 0)
                rows.Add(new RuntimeSummaryRow("UDF elapsed", $"{statement.QueryUdfElapsedTimeMs:N0}ms"));
        }

        if (statement.CompileTimeMs > 0)
            rows.Add(new RuntimeSummaryRow("Compile", $"{statement.CompileTimeMs:N0}ms"));
        if (statement.CachedPlanSizeKB > 0)
            rows.Add(new RuntimeSummaryRow("Cached plan size", $"{statement.CachedPlanSizeKB:N0} KB"));

        if (statement.MemoryGrant != null)
        {
            var mg = statement.MemoryGrant;
            var hasSpillInTree = HasSpillInPlanTree(statement.RootNode);
            var spillTag = hasSpillInTree ? " \u26a0 spill" : "";
            string grantText;
            string? grantColorKey;

            // GrantedMemory="0" means the query never asked for (or never got) a memory grant \u2014 there
            // is no "used" fraction to report, so don't fake one up as 100% (#4628).
            if (mg.GrantedMemoryKB > 0)
            {
                var grantPct = (double)mg.MaxUsedMemoryKB / mg.GrantedMemoryKB * 100;
                grantColorKey = MemoryGrantColorKey(grantPct, hasSpillInTree);
                grantText = $"{FormatMemoryGrantKB(mg.GrantedMemoryKB)} granted, {FormatMemoryGrantKB(mg.MaxUsedMemoryKB)} used ({grantPct:N0}%){spillTag}";
            }
            else
            {
                grantColorKey = hasSpillInTree ? "WarningBrush" : null;
                grantText = $"No memory grant{spillTag}";
            }

            rows.Add(new RuntimeSummaryRow("Memory grant", grantText, grantColorKey));

            if (mg.GrantWaitTimeMs > 0)
                rows.Add(new RuntimeSummaryRow("Grant wait", $"{mg.GrantWaitTimeMs:N0}ms", "ErrorBrush"));
        }

        if (statement.ThreadStats != null)
        {
            var ts = statement.ThreadStats;
            rows.Add(new RuntimeSummaryRow("Branches", ts.Branches.ToString()));

            var totalReserved = ts.Reservations.Sum(r => r.ReservedThreads);
            if (totalReserved > 0)
            {
                var threadPct = (double)ts.UsedThreads / totalReserved * 100;
                var threadColorKey = EfficiencyColorKey(threadPct);
                var threadText = ts.UsedThreads == totalReserved
                    ? $"{ts.UsedThreads} used ({totalReserved} reserved)"
                    : $"{ts.UsedThreads} used of {totalReserved} reserved ({totalReserved - ts.UsedThreads} inactive)";
                rows.Add(new RuntimeSummaryRow("Threads", threadText, threadColorKey));
            }
            else
            {
                rows.Add(new RuntimeSummaryRow("Threads", $"{ts.UsedThreads} used"));
            }
        }

        if (statement.CardinalityEstimationModelVersion > 0)
            rows.Add(new RuntimeSummaryRow("CE model", statement.CardinalityEstimationModelVersion.ToString()));
        var hasOptimizationRow = !string.IsNullOrEmpty(statement.StatementOptmLevel);
        if (hasOptimizationRow)
            rows.Add(new RuntimeSummaryRow("Optimization", statement.StatementOptmLevel!));
        if (!string.IsNullOrEmpty(statement.StatementOptmEarlyAbortReason))
            rows.Add(new RuntimeSummaryRow("Early abort", statement.StatementOptmEarlyAbortReason, Nested: hasOptimizationRow));

        return rows;
    }
}
