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
/// One database file's size, growth over a lookback window and volume (#2349). It covers what <c>tempdb Space</c> misses (its
/// percentage FALLS as autogrowth adds unallocated extents) and what <c>Volume Free Space</c> misses (only near full, no file named).
/// <see cref="GrowthMb"/> compares with a stored sample, so there is no per-file state in memory.
/// <para>Growth is an observation about two COLLECTIONS (<c>database_size_stats</c> lands hourly), so the row carries its identity
/// (<see cref="ObservedAtUtc"/>, #3636): without it the rise arm cannot tell "still growing" from "no new data", and one
/// observation gives many cards. The level gate does not use it: a full file stays full and re-fires on the cooldown by design.</para>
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
    /// The <c>collection_time</c> of the NEWEST sample for this file (the collector's clock): the identity of the observation this row
    /// reports (#3636). The engine keeps the stamp it last alerted on per (server, database, file) and does not re-fire the RISE gate on
    /// the same one, whatever the cooldown (the guard of <c>ForcePlanFailureInfo.ObservedAtUtc</c>, #3579). The LEVEL gate never
    /// consults it.
    /// <para>Nullable so an adapter without it repeats on the cooldown instead of going silent. Both shipped adapters supply it.</para>
    /// </summary>
    public DateTime? ObservedAtUtc { get; set; }
}
