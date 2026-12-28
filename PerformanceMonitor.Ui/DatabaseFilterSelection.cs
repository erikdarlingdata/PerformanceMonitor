/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Ui;

/// <summary>
/// What the Databases filter stores for the boxes ticked in its popup (Lite and the Darling Viewer share the rule). An empty
/// selection means "All" so a database collected later is included. Ticking every box, by hand or with Select All, is also
/// "All": storing every name would be a real filter that left out a database collected later.
/// </summary>
public static class DatabaseFilterSelection
{
    /// <summary>One value for the same set of databases in any order, "" for all of them, to tell whether rows were read under the filter of now (#13934).</summary>
    public static string Key(IEnumerable<string>? databases) =>
        databases is null ? "" : string.Concat(System.Linq.Enumerable.Select(
            System.Linq.Enumerable.Order(databases, System.StringComparer.Ordinal), name => $"{name.Length}:{name}")); // a name can hold any character

    /// <summary>
    /// The names to store: the ticked names, or none when every COLLECTED database is ticked. The comparison is against the
    /// collected names the read returned, not the list on screen, which also holds the sticky names of a filter for databases not
    /// collected yet. When the read failed (<paramref name="collectedNames"/> null or empty) the list is only those sticky names,
    /// and "every box ticked" would widen a narrow filter to All (#5554).
    /// </summary>
    public static List<string> Stored(IReadOnlyList<(string Name, bool IsSelected)> items, IReadOnlyCollection<string>? collectedNames)
    {
        var ticked = new List<string>();
        foreach (var (name, isSelected) in items)
        {
            if (isSelected)
            {
                ticked.Add(name);
            }
        }

        if (collectedNames == null || collectedNames.Count == 0)
        {
            return ticked;
        }

        var tickedSet = new HashSet<string>(ticked, System.StringComparer.Ordinal);
        foreach (var name in collectedNames)
        {
            if (!tickedSet.Contains(name))
            {
                return ticked;
            }
        }

        return new List<string>();
    }
}
