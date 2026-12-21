/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One database file's current size, its growth over a lookback window, and the volume it sits on (#2349).
///
/// <para>It sits between two alerts that look at disk. <c>tempdb Space</c> fires on reserved / (reserved + unallocated), and
/// autogrowth adds unallocated extents, so the percentage FALLS as tempdb balloons. <c>Volume Free Space</c> fires only when the
/// drive is nearly full, and cannot attribute the space to one file.</para>
///
/// <para>Both gates come from one read. <see cref="GrowthMb"/> is measured against a sample from the lookback window rather than
/// tracked in memory, so there is no per-file state to keep.</para>
///
/// <para><b>A row is an observation and carries its own identity (#3636).</b> "Grew at least X MB inside the lookback" is a fact
/// about two COLLECTIONS, and <c>database_size_stats</c> lands one per HOUR. The engine re-reads the same rows every ~30 s with a
/// 5-minute cooldown, so without <see cref="ObservedAtUtc"/> the rise arm could not tell "still growing" from "no new data yet":
/// one hourly observation could give up to twelve cards (#3579 found the same mechanism in the forced-plan alert). The level gate
/// does not use it: a file at 80% of its volume IS still at 80% every pass, and re-fires on the cooldown by design.</para>
/// </summary>
public class DatabaseFileGrowthInfo
{
    public string DatabaseName { get; set; } = "";
    public string FileName { get; set; } = "";
    public string PhysicalName { get; set; } = "";
    public string FileTypeDesc { get; set; } = "";

    /// <summary>Current size. Since #2169 this is the in-database current size where the probe got it, so it
    /// does not lag autogrowth — which tempdb, the motivating case, is guaranteed to do.</summary>
    public double TotalSizeMb { get; set; }

    /// <summary>Growth over the lookback window: current minus the oldest sample in it. Zero when the window
    /// holds only one sample, which reads as "no rise observed" rather than as a rise of the whole file.</summary>
    public double GrowthMb { get; set; }

    /// <summary>How wide the window actually was, so a rise can be reported as a rate rather than a bare number
    /// and a short window cannot masquerade as a slow one.</summary>
    public double GrowthWindowMinutes { get; set; }

    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public string? VolumeMountPoint { get; set; }
    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public double? VolumeTotalMb { get; set; }
    /// <summary>Null on Azure SQL Database, where the volume is not readable.</summary>
    public double? VolumeFreeMb { get; set; }

    /// <summary>Null when growth is by PERCENT — the collector reports it that way on purpose, and a percent
    /// autogrowth on a large file is itself the misconfiguration worth surfacing.</summary>
    public double? AutoGrowthMb { get; set; }
    public bool IsPercentGrowth { get; set; }
    public double? GrowthPct { get; set; }

    /// <summary>-1 means unlimited, which the collector normalizes; carried so the payload can say so.</summary>
    public double? MaxSizeMb { get; set; }

    /// <summary>The file as a share of its volume — the self-scaling level gate. One global threshold behaves
    /// correctly across a fleet whose servers have very different normal sizes, which an absolute MB threshold
    /// cannot: set it low enough for the small instances and the large ones alert constantly.</summary>
    public double VolumePercent => VolumeTotalMb is double total && total > 0 ? TotalSizeMb / total * 100 : 0;

    public double TotalSizeGb => TotalSizeMb / 1024.0;
    public double GrowthGb => GrowthMb / 1024.0;

    /// <summary>Growth per hour over the MEASURED span, for a message that distinguishes "80 GB in an hour" from
    /// "80 GB since Tuesday". Display only: the rise gate holds <see cref="GrowthMb"/> to the threshold scaled
    /// to the CONFIGURED window (<see cref="AlertContextBuilders.FileGrowthRiseBarMb"/>), because this figure
    /// extrapolates — one autogrowth inside a five-minute span reads as twelve an hour (#3539 A8c).</summary>
    public double GrowthMbPerHour =>
        GrowthWindowMinutes > 0 ? GrowthMb / (GrowthWindowMinutes / 60.0) : 0;

    /// <summary>
    /// The <c>collection_time</c> of the NEWEST sample for this file (the collector's clock), which is the identity of the
    /// observation this row reports (#3636). The same stamp for the same file is one observation surfacing twice, not two growth
    /// events. The engine keeps the stamp it last alerted on per (server, database, file) and does not re-fire the RISE gate on
    /// the same one regardless of cooldown (the guard of <c>ForcePlanFailureInfo.ObservedAtUtc</c>, #3579). The LEVEL gate never
    /// consults it.
    ///
    /// <para>Nullable so an adapter that does not supply it degrades to the cooldown repeat rather than to silence: a <c>null</c>
    /// never equals a remembered stamp, so the cooldown alone rate-limits it. Both shipped adapters supply it.</para>
    /// </summary>
    public DateTime? ObservedAtUtc { get; set; }
}
