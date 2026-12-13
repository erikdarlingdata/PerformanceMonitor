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
/// The Report Failure alert's lookback bounds (#1119), here so the service, its threshold override registry and the Viewer's Settings window
/// read one set of numbers. The alert itself is the service's <c>ReportFailureAlert</c>.
/// </summary>
public static class ReportFailureLookback
{
    /// <summary>The shipped lookback, in minutes.</summary>
    public const int DefaultMinutes = 60;

    public const int MinMinutes = 1;

    public const int MaxMinutes = 1440;

    /// <summary>The lookback as the alert reads it: <see cref="MinMinutes"/> to <see cref="MaxMinutes"/>.</summary>
    public static int Clamp(int minutes) => Math.Clamp(minutes, MinMinutes, MaxMinutes);
}
