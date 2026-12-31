/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Decides whether a low-disk ("Volume Free Space") alert should (re-)fire, so a standing breach does not re-notify and add a history row
/// every cooldown. Notifies on a new or worsening breach, like <c>RollingCountAlertGate</c> (#1091). Shared by Lite and Dashboard.
/// </summary>
public static class LowDiskAlertGate
{
    /// <summary>
    /// Minimum drop, in free-space percentage points below the last-alerted level, required to re-alert. Keeps free-space jitter
    /// from re-tripping the alert while still catching a genuine decline.
    /// </summary>
    public const double DefaultWorseningMarginPercent = 1.0;

    /// <summary>
    /// Free-space percentage at or below which a breach is "critically low" (#1136), a second tier beneath the configured fire
    /// threshold. Below it the database cannot grow data or log files, so transactions fail and the database can go into
    /// recovery or suspect: CRITICAL, not WARNING.
    /// </summary>
    public const double CriticalFreePercent = PerformanceMonitor.Common.DiskCriticalCut.FreePercent;

    /// <summary>
    /// Free-space GB at or below which a breach is "critically low" regardless of percentage: a large volume at a few GB free has no
    /// room for a single autogrow. See <see cref="CriticalFreePercent"/>.
    /// </summary>
    public const double CriticalFreeGb = PerformanceMonitor.Common.DiskCriticalCut.FreeGb;

    /// <summary>
    /// True when the worst breached volume is critically low on either dimension (the breach test is also an OR): free space at or
    /// below <see cref="CriticalFreePercent"/> or <see cref="CriticalFreeGb"/>. Drives the CRITICAL tier (#1136).
    /// </summary>
    public static bool IsCriticallyLow(double freePercent, double freeGb) =>
        IsCriticallyLow(freePercent, freeGb, CriticalFreePercent, CriticalFreeGb);

    /// <summary>#2107: the configurable form — both apps pass their settings' critical floors; the
    /// parameterless overload keeps the shipped constants for callers with no settings in reach
    /// (and for the tests pinning the defaults).</summary>
    public static bool IsCriticallyLow(double freePercent, double freeGb, double criticalFreePercent, double criticalFreeGb) =>
        PerformanceMonitor.Common.DiskCriticalCut.IsCriticallyLow(freePercent, freeGb, criticalFreePercent, criticalFreeGb);

    /// <summary>Returns true when a low-disk alert should fire this cycle.</summary>
    /// <param name="currentWorstFreePercent">Free percentage of the lowest-free breached volume this cycle.</param>
    /// <param name="lastAlertedFreePercent">Free percentage when the alert last fired, or <c>null</c> with no active alert
    /// (the caller clears its watermark when the condition resolves).</param>
    /// <param name="worseningMarginPercent">Required worsening, in percentage points.</param>
    public static bool ShouldAlert(
        double currentWorstFreePercent,
        double? lastAlertedFreePercent,
        double worseningMarginPercent = DefaultWorseningMarginPercent)
    {
        /* Fresh breach (no active alert) always notifies. */
        if (lastAlertedFreePercent is null)
        {
            return true;
        }

        /* Otherwise only when free space has fallen at least the margin below the last-alerted
           level — i.e. the breach got meaningfully worse. */
        return currentWorstFreePercent <= lastAlertedFreePercent.Value - worseningMarginPercent;
    }

    /// <summary>The part of the last-alerted free GB that a drive without a known size must lose before it alerts again (#13309).</summary>
    public const double WorseningShareOfFreeGb = 0.1;

    /// <summary>The worsening test for a drive without a known size, which has no free percentage (#13309).</summary>
    /// <param name="currentFreeGb">Free GB this cycle.</param>
    /// <param name="lastAlertedFreeGb">Free GB when the alert last fired, or <c>null</c> with no active alert.</param>
    public static bool ShouldAlertOnFreeGb(double currentFreeGb, double? lastAlertedFreeGb) =>
        lastAlertedFreeGb is not { } last
        || (currentFreeGb < last && currentFreeGb <= last * (1 - WorseningShareOfFreeGb));
}
