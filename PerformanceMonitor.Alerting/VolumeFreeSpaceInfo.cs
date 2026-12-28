/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Free space for a single distinct volume (mount point) on a monitored server, used by the low-disk alert.
/// Azure SQL DB has no volume stats, so no rows are produced there and the alert never fires.
/// </summary>
public class VolumeFreeSpaceInfo
{
    public string MountPoint { get; set; } = "";
    public double TotalMb { get; set; }
    public double FreeMb { get; set; }

    /// <summary>True for a fixed drive that holds no database files (#13309): its source has no total size, so only the GB
    /// thresholds judge it and no text shows a percent.</summary>
    public bool SizeUnknown { get; set; }

    /// <summary>The instant this row's source data was last collected (UTC), or null when the host does not
    /// have a UTC instant for it (#5642). Feeds the alert's newest-sample age line
    /// (<c>AlertContext.NewestSample</c>). Read from the same <c>MAX(collection_time)</c> the check already
    /// reads; a pre-UTC local stamp is never put here, so null means "no age line", not "unknown age".</summary>
    public System.DateTime? NewestSampleUtc { get; set; }

    /// <summary>NaN when <see cref="SizeUnknown"/>, so it is under no percent threshold.</summary>
    public double FreePercent => SizeUnknown ? double.NaN : TotalMb > 0 ? FreeMb / TotalMb * 100 : 0;
    public double FreeGb => FreeMb / 1024.0;

    /// <summary>The volume and its free space in one line, for the alert's value and its toast.</summary>
    public string FreeText => SizeUnknown
        ? $"{MountPoint} {FreeGb:F1} GB free"
        : $"{MountPoint} {FreePercent:F0}% free ({FreeGb:F1} GB)";
}
