/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>The FinOps health score (Utilization and Server Inventory), the same in Lite and Darling.</summary>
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
    /// names both. The Viewer's grid names the one that applies (<see cref="ProvisioningVerdict.NoHealthScoreNote"/>).
    /// The Utilization view names the one that applies.</summary>
    public const string NoInventoryScoreNote = "No health score: the last 24 hours hold no CPU sample, or no memory sample.";

    /// <summary>Free space as a percent of allocated; 100 when nothing is allocated (no snapshot, or an empty one).</summary>
    public static decimal FreeSpacePct(decimal allocatedMb, decimal freeMb) =>
        allocatedMb > 0 ? freeMb / allocatedMb * 100m : 100m;

    /// <summary>The one health score for the FinOps Utilization badge and the Server Inventory Health column: CPU 24-hour p95,
    /// the buffer pool's share of physical memory, and the free share of the newest database-size snapshot. No CPU sample
    /// (<paramref name="hasCpuSample"/> false) leaves the CPU term out, because its 0 would give a full 100.</summary>
    public static int Score(bool hasCpuSample, decimal p95CpuPct, long physicalMemoryMb, long bufferPoolMb, decimal freeSpacePct)
    {
        var bpRatio = physicalMemoryMb > 0 ? (decimal)bufferPoolMb / physicalMemoryMb : 0m;
        int? cpuScore = hasCpuSample ? CpuScore(p95CpuPct) : null;
        return Overall(cpuScore, MemoryScore(bpRatio), StorageScore(freeSpacePct));
    }

    public static string ScoreColor(int score) => score switch
    {
        >= 80 => "#27AE60",
        >= 60 => "#F39C12",
        _ => "#E74C3C"
    };
}
