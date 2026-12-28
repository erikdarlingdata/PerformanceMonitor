/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>When a server's newest database size snapshot is old, and what Storage Growth says about it (#13906). Both products use it.</summary>
public static class SizeSnapshotAge
{
    /// <summary>A snapshot is current for at least this long, whatever its collector's interval.</summary>
    public const int FloorMinutes = 180;

    /// <summary>How many of the collector's intervals a snapshot stays current for.</summary>
    public const int IntervalMultiplier = 3;

    /// <summary>The count line of the database level: the count alone, or with the time of an old newest snapshot.</summary>
    /// <param name="count">The databases listed.</param>
    /// <param name="oldSnapshot">The old snapshot's time as display text, or null when the newest snapshot is current.</param>
    public static string CountLine(int count, string? oldSnapshot)
    {
        if (count == 0) return "";
        var databases = CountText.Plural(count, "database");
        return oldSnapshot is null ? databases : $"{databases}. Growth is counted back from the newest snapshot, collected {oldSnapshot}.";
    }
}
