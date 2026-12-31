/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>Pure health-score math (Utilization + Server Inventory). Copied verbatim from Lite.</summary>
public static class FinOpsHealthCalculator
{
    public static int CpuScore(decimal p95Pct)
    {
        if (p95Pct <= 70) return (int)(100 - p95Pct * 50 / 70);
        return (int)Math.Max(0, 50 - (p95Pct - 70) * 50 / 30);
    }

    public static int MemoryScore(decimal bufferPoolRatio)
    {
        if (bufferPoolRatio <= 0.30m) return 60;
        if (bufferPoolRatio <= 0.85m) return 100;
        if (bufferPoolRatio <= 0.95m) return (int)(100 - (bufferPoolRatio - 0.85m) * 800);
        return (int)Math.Max(0, 20 - (bufferPoolRatio - 0.95m) * 400);
    }

    public static int StorageScore(decimal freeSpacePct)
    {
        if (freeSpacePct >= 30) return 100;
        if (freeSpacePct >= 10) return (int)(50 + (freeSpacePct - 10) * 2.5m);
        return (int)(freeSpacePct * 5);
    }

    /// <summary>
    /// The overall score: CPU 40%, memory 30%, storage 30%. A null <paramref name="cpu"/> means the window held no CPU sample, and scoring the 0 it reads as would give a
    /// full 100 made from nothing. The term is left out and memory and storage keep their weights over their own total (30:30 over 60).
    /// </summary>
    public static int Overall(int? cpu, int memory, int storage)
    {
        if (cpu is int cpuScore)
            return (cpuScore * 40 + memory * 30 + storage * 30) / 100;

        /* integer weights, so no floating-point error can truncate 100 to 99 */
        return (memory * 30 + storage * 30) / 60;
    }

    /// <summary>The badge color of a health score that does not exist (no CPU sample in the window).</summary>
    public const string NoScoreColor = "#7F8C8D";

    /// <summary>The tooltip on the dash shown in place of a health score when the last 24 hours hold no CPU sample.</summary>
    public const string NoScoreNote = "No health score: the last 24 hours hold no CPU sample.";
    /// <summary>The note on an MCP Server Inventory row with no health score. That score is null for two reasons: the last 24 hours hold no
    /// CPU sample, or no memory sample (memory_stats off in the schedule, or not yet run on a new server), and the note
    /// names both. The Viewer's grid names the one that applies (<see cref="PerformanceMonitor.Common.ProvisioningVerdict.NoHealthScoreNote"/>).
    /// The Utilization view names the one that applies.</summary>
    public const string NoInventoryScoreNote = "No health score: the last 24 hours hold no CPU sample, or no memory sample.";

    public static string ScoreColor(int score) => score switch
    {
        >= 80 => "#27AE60",
        >= 60 => "#F39C12",
        _ => "#E74C3C"
    };
}

/// <summary>The window's totals over every query hash, the denominators of the High Impact shares (#13749).</summary>
public sealed record HighImpactTotals(decimal? Cpu, decimal? Duration, decimal? Reads, decimal? Writes, decimal? Memory, decimal? Executions);

/// <summary>
/// Identifies top-N queries per resource dimension, computes PERCENT_RANK and share percentages, and
/// returns the "interesting" set sorted by impact score. Copied verbatim from Lite's HighImpactScorer.
/// </summary>
public static class HighImpactScorer
{
    /// <summary>The band for an impact score: high at 80 or more, medium at 60 or more, else low. These are the
    /// cut points the desktop viewer colors the score by.</summary>
    public static string HighImpactBand(int score) => score >= 80 ? "high" : score >= 60 ? "medium" : "low";

    public static List<HighImpactQuery> Score(List<HighImpactQuery> allRows, int topN = 10)
    {
        if (allRows.Count == 0) return allRows;

        var interesting = new HashSet<string>();
        foreach (var hash in allRows.OrderByDescending(r => r.TotalCpuMs).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalDurationMs).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalReads).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalWrites).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.PeakMemoryMb ?? 0m).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);
        foreach (var hash in allRows.OrderByDescending(r => r.TotalExecutions).Take(topN).Select(r => r.QueryHash)) interesting.Add(hash);

        var filtered = allRows.Where(r => interesting.Contains(r.QueryHash)).ToList();

        if (filtered.Count == 0) return filtered;

        var cpuValues = filtered.Select(r => r.TotalCpuMs).OrderBy(v => v).ToList();
        var durationValues = filtered.Select(r => r.TotalDurationMs).OrderBy(v => v).ToList();
        var readsValues = filtered.Select(r => (decimal)r.TotalReads).OrderBy(v => v).ToList();
        var writesValues = filtered.Select(r => (decimal)r.TotalWrites).OrderBy(v => v).ToList();
        var memoryValues = filtered.Select(r => r.PeakMemoryMb ?? 0m).OrderBy(v => v).ToList();
        var execValues = filtered.Select(r => (decimal)r.TotalExecutions).OrderBy(v => v).ToList();

        /* #13749: a share is of every query of the window, not of the kept rows. A read that cut its list carries the totals on its rows. */
        var totals = allRows[0].WindowTotals ?? new HighImpactTotals(
            allRows.Sum(r => r.TotalCpuMs),
            allRows.Sum(r => r.TotalDurationMs),
            allRows.Sum(r => (decimal)r.TotalReads),
            allRows.Sum(r => (decimal)r.TotalWrites),
            allRows.Sum(r => r.PeakMemoryMb ?? 0m),
            allRows.Sum(r => (decimal)r.TotalExecutions));

        foreach (var row in filtered)
        {
            var cpuPctl = PercentRank(cpuValues, row.TotalCpuMs);
            var durationPctl = PercentRank(durationValues, row.TotalDurationMs);
            var readsPctl = PercentRank(readsValues, (decimal)row.TotalReads);
            var writesPctl = PercentRank(writesValues, (decimal)row.TotalWrites);
            var memoryPctl = PercentRank(memoryValues, row.PeakMemoryMb ?? 0m);
            var execsPctl = PercentRank(execValues, (decimal)row.TotalExecutions);

            row.CpuShare = Share(row.TotalCpuMs, totals.Cpu);
            row.DurationShare = Share(row.TotalDurationMs, totals.Duration);
            row.ReadsShare = Share(row.TotalReads, totals.Reads);
            row.WritesShare = Share(row.TotalWrites, totals.Writes);
            row.MemoryShare = row.PeakMemoryMb is decimal grantMb ? Share(grantMb, totals.Memory) : null;
            row.ExecutionsShare = Share(row.TotalExecutions, totals.Executions);

            var pctlSum = cpuPctl + durationPctl + readsPctl + writesPctl + memoryPctl + execsPctl;
            row.ImpactScore = (int)(pctlSum / 6m * 100m);
        }

        return filtered.OrderByDescending(r => r.ImpactScore).ToList();
    }

    private static decimal? Share(decimal value, decimal? total) =>
        total is > 0 ? Math.Round(100m * value / total.Value, 1) : null;

    internal static decimal PercentRank(List<decimal> sortedValues, decimal value)
    {
        if (sortedValues.Count <= 1) return 0;
        int rank = sortedValues.Count(v => v < value);
        return Math.Min(1.0m, (decimal)rank / (sortedValues.Count - 1));
    }
}
