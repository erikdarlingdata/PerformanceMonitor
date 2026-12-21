/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// What one <see cref="AlertEngine.EvaluateServerAsync"/> sweep OBSERVED, as opposed to what it delivered. It carries
/// the two STANDING conditions an interactive host's server-tab badge is computed from (Lite #754/#749). A badge
/// lights whenever the condition is present, independent of the edge-trigger, cooldown, suppression and mute gates.
/// Headless hosts ignore the result.
/// </summary>
/// <param name="Evaluated">
/// False when the sweep did not run (the <see cref="IAlertEngineSettings.AlertsEnabled"/> master switch is off), so
/// the host leaves its badge flags untouched.
/// </param>
/// <param name="LowDiskConditionPresent">
/// True when the low-disk check ran and saw at least one breached volume. False when the check is disabled or its
/// read failed, so a stale badge clears (#1128).
/// </param>
/// <param name="FailedJobConditionPresent">
/// True when the failed-jobs check ran and found at least one failure in the lookback window, before the
/// watermark and cooldown gates. False when the check is disabled, the server is offline or Azure SQL DB, or the
/// fetch failed.
/// </param>
public sealed record AlertSweepResult(
    bool Evaluated,
    bool LowDiskConditionPresent,
    bool FailedJobConditionPresent)
{
    /// <summary>The master-switch-off result: nothing ran, hosts leave badge state untouched.</summary>
    public static readonly AlertSweepResult NotEvaluated = new(false, false, false);
}
