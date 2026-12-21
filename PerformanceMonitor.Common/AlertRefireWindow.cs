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
/// The one definition of "has this standing condition gone unannounced long enough to say it again", the #1659 / #1674
/// re-fire window shared by <see cref="ConnectionAlertPolicy"/> and <see cref="AgAlertPolicy"/> (#2426).
///
/// <para>A non-positive interval means off, not "every sweep". A NULL last-alert stamp means due now. That carries a
/// standing outage across a restart, because an app that re-baselines on launch has no stamp for a condition already true.</para>
///
/// <para>Pure: the caller passes its clock and owns the stamp. The stamp belongs on delivery, never on the decision,
/// so an alert a master switch or acknowledgement suppressed does not consume the window.</para>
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
