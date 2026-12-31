/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Alerting;

/// <summary>The times the Database File Growth alert works with (#13788): how old a size may be, and what its rise is held to.</summary>
public static class FileGrowthWindow
{
    /// <summary>The scheduled interval of <c>database_size_stats</c>.</summary>
    private const int CollectionIntervalMinutes = 60;

    /// <summary>How late a collection may come before the last size stops counting.</summary>
    private const int LateCollectionMinutes = 30;

    private const int DatabasesNamed = 3;

    /// <summary>The age in minutes up to which a file's newest size counts.</summary>
    public static int ReachMinutes(int lookbackMinutes) =>
        Math.Max(lookbackMinutes, CollectionIntervalMinutes) + LateCollectionMinutes;

    /// <summary>
    /// How far back in minutes the earlier size is searched: after one missed collection the two sizes are two intervals apart, and the
    /// newest one is up to <see cref="ReachMinutes"/> old (#13785).
    /// </summary>
    public static int EarlierSizeReachMinutes(int lookbackMinutes) =>
        (2 * ReachMinutes(lookbackMinutes)) + LateCollectionMinutes;

    /// <summary>The minutes the rise bar covers for one file: the measured time, and never less than the lookback.</summary>
    public static double BarMinutes(DatabaseFileGrowthInfo file, int lookbackMinutes)
    {
        ArgumentNullException.ThrowIfNull(file);
        return Math.Max(lookbackMinutes, file.GrowthWindowMinutes);
    }

    /// <summary>
    /// Why an alert that ends could not be re-checked, or null when the read answers for it. <paramref name="breachedDatabases"/> are the
    /// databases of the files that breached at the newest check, <paramref name="files"/> is the read that shows no breach.
    /// </summary>
    public static string? UnreadReason(
        IReadOnlyCollection<string>? breachedDatabases, IReadOnlyList<DatabaseFileGrowthInfo> files, int lookbackMinutes)
    {
        ArgumentNullException.ThrowIfNull(files);

        var read = new HashSet<string>(files.Select(f => f.DatabaseName), StringComparer.Ordinal);
        var unread = (breachedDatabases ?? []).Where(d => !read.Contains(d)).Order(StringComparer.Ordinal).ToList();
        if (files.Count > 0 && unread.Count == 0)
        {
            return null;
        }

        var more = unread.Count > DatabasesNamed ? $" and {unread.Count - DatabasesNamed} more" : "";
        var where = unread.Count == 0 ? "" : $" in {string.Join(", ", unread.Take(DatabasesNamed))}{more}";
        return string.Create(CultureInfo.InvariantCulture,
            $"no file sizes were collected{where} for {ReachMinutes(lookbackMinutes)} minutes, so file growth could not be re-checked");
    }
}
