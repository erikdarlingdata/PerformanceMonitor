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
