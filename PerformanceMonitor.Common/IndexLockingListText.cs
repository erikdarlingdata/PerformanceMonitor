/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>The FinOps Locking &amp; Contention list both desktop apps show: its cap, the count line over it, and its empty text.</summary>
public static class IndexLockingListText
{
    /// <summary>The indexes the list reads, those with the most lock and latch wait first.</summary>
    public const int Top = 200;

    /// <summary>The text of a list with no row. It names the picked database, else the database filter (#13957): the server can hold
    /// rows of other databases, so a filtered list does not say "yet".</summary>
    public static string Empty(string? database, IReadOnlyList<string>? filter)
    {
        IReadOnlyList<string>? names = database is null ? filter : [database];
        return names is not { Count: > 0 }
            ? "No locking/contention data recorded yet"
            : $"No locking/contention data recorded for {(names.Count == 1 ? "database" : "databases")} {string.Join(", ", names.Select(n => $"'{n}'"))}";
    }

    /// <summary>The line for a read of <paramref name="rows"/> rows. A read that fills the cap can have left indexes out, so it is named as a top list.</summary>
    public static string Count(int rows) => rows switch
    {
        0 => "",
        >= Top => $"Top {Top} indexes by lock and latch wait",
        _ => CountText.Plural(rows, "index", "indexes")
    };
}
