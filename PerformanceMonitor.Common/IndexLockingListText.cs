/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>The FinOps Locking &amp; Contention list both desktop apps show: its cap, and the count line over it.</summary>
public static class IndexLockingListText
{
    /// <summary>The indexes the list reads, those with the most lock and latch wait first.</summary>
    public const int Top = 200;

    /// <summary>The line for a read of <paramref name="rows"/> rows. A read that fills the cap can have left indexes out, so it is named as a top list.</summary>
    public static string Count(int rows) => rows switch
    {
        0 => "",
        >= Top => $"Top {Top} indexes by lock and latch wait",
        _ => CountText.Plural(rows, "index", "indexes")
    };
}
