/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The every-process rule for deadlock graphs: a deadlock belongs to a set of databases only when every process in its
/// graph ran in one of them. Used by the alert sweep's excluded-database check and the Azure SQL Database master facts.
/// </summary>
public static class DeadlockGraphDatabases
{
    /// <summary>
    /// True when every non-empty <c>process/@currentdbname</c> is in <paramref name="databases"/> (case-insensitive).
    /// An empty list, a graph with no database names, an empty graph or unparseable XML is never "all in".
    /// </summary>
    public static bool AllIn(string? graphXml, IReadOnlyList<string> databases) =>
        AllMatch(graphXml, db => databases.Any(e => string.Equals(e, db, StringComparison.OrdinalIgnoreCase)));

    /// <summary>
    /// The same rule over an excluded-databases list, where an entry holding <c>*</c> is a pattern (#9050,
    /// <see cref="DatabaseNamePattern"/>). Separate from <see cref="AllIn"/> so the Azure sibling-database lists keep
    /// their exact-name meaning.
    /// </summary>
    public static bool AllInExcluded(string? graphXml, IReadOnlyList<string> excludedDatabases) =>
        AllMatch(graphXml, db => DatabaseNamePattern.MatchesAny(excludedDatabases, db));

    /// <summary>The <c>currentdbname</c> of every process in the graph that has one. Empty for a graph that does not parse.</summary>
    public static IReadOnlyList<string> Names(string? graphXml)
    {
        if (string.IsNullOrEmpty(graphXml)) return Array.Empty<string>();
        try
        {
            var doc = System.Xml.Linq.XElement.Parse(graphXml);
            return doc.Descendants("process")
                .Select(p => p.Attribute("currentdbname")?.Value)
                .Where(n => !string.IsNullOrEmpty(n))
                .Cast<string>()
                .ToList();
        }
        catch { return Array.Empty<string>(); }
    }

    private static bool AllMatch(string? graphXml, Func<string, bool> isIn)
    {
        var dbNames = Names(graphXml);
        return dbNames.Count > 0 && dbNames.All(isIn);
    }
}
