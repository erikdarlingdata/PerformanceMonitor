/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// What one <see cref="AlertEngine.EvaluateServerAsync"/> sweep OBSERVED, not what it delivered: the two STANDING
/// conditions behind an interactive host's server-tab badge (Lite #754/#749), independent of edge-trigger, cooldown,
/// suppression and mute gates. Headless hosts ignore it.
/// </summary>
/// <param name="Evaluated">
/// False when the <see cref="IAlertEngineSettings.AlertsEnabled"/> master switch is off: leave badge flags untouched.
/// </param>
/// <param name="LowDiskConditionPresent">
/// True when the low-disk check ran and saw a breached volume. False when disabled or its read failed, so a stale badge
/// clears (#1128).
/// </param>
/// <param name="FailedJobConditionPresent">
/// True when the failed-jobs check found a failure in the lookback, before watermark and cooldown gates. False when
/// disabled, the server is offline or Azure SQL DB, or the fetch failed.
/// </param>
public sealed record AlertSweepResult(
    bool Evaluated,
    bool LowDiskConditionPresent,
    bool FailedJobConditionPresent)
{
    /// <summary>No check ran, because alerts are off or the owed clears could not be read yet. Hosts leave badge state untouched.</summary>
    public static readonly AlertSweepResult NotEvaluated = new(false, false, false);
}
