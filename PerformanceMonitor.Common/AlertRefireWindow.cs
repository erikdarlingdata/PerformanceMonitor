/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The one "standing condition gone unannounced long enough to say again" window (#1659, #1674), shared by
/// <see cref="ConnectionAlertPolicy"/> and <see cref="AgAlertPolicy"/> (#2426). A non-positive interval means off. A NULL last-alert
/// stamp means due now, so an outage survives a restart. Pure: stamp on delivery, never on decision, so a suppressed alert does
/// not consume the window.
/// </summary>
public static class AlertRefireWindow
{
    /// <param name="interval">The configured re-fire interval. Null or non-positive = off.</param>
    /// <param name="lastAlertUtc">When this condition was last ANNOUNCED, or null if it never has been.</param>
    /// <param name="nowUtc">The caller's clock, injected so the decision pins under test.</param>
    public static bool IsDue(TimeSpan? interval, DateTime? lastAlertUtc, DateTime nowUtc) =>
        interval is TimeSpan window
        && window > TimeSpan.Zero
        && (lastAlertUtc is not DateTime last || nowUtc - last >= window);
}
