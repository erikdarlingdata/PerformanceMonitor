/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Decides whether a "Version Store (PVS)" alert re-fires, so a standing breach does not re-notify every cooldown
/// (#1984). PVS stays large after the cleaner runs, so it alerts only on a new or worsening breach
/// (<see cref="LowDiskAlertGate"/> with the direction flipped).
/// </summary>
public static class PvsAlertGate
{
    /// <summary>
    /// Minimum rise, in PVS-percent-of-database points above the last-alerted level, to re-alert. Wider than the
    /// low-disk margin (1.0) because pvs_stats collects hourly and a growing version store moves whole points per hour.
    /// </summary>
    public const double DefaultWorseningMarginPercent = 5.0;

    /// <summary>
    /// Returns true when a PVS alert should fire this cycle.
    /// </summary>
    /// <param name="currentWorstPvsPercent">PVS percent-of-database of the worst breached database.</param>
    /// <param name="lastAlertedPvsPercent">
    /// Percent when the alert last fired, or <c>null</c> for a fresh breach (the caller clears it on resolve).
    /// </param>
    /// <param name="worseningMarginPercent">
    /// Required worsening in points. Defaults to <see cref="DefaultWorseningMarginPercent"/>.
    /// </param>
    public static bool ShouldAlert(
        double currentWorstPvsPercent,
        double? lastAlertedPvsPercent,
        double worseningMarginPercent = DefaultWorseningMarginPercent)
    {
        if (lastAlertedPvsPercent is null)
        {
            return true;
        }

        return currentWorstPvsPercent >= lastAlertedPvsPercent.Value + worseningMarginPercent;
    }
}
