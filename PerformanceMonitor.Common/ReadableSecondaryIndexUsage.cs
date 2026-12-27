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

/// <summary>#13735: what every index usage and index cleanup surface says about a database that is a readable secondary here.</summary>
public static class ReadableSecondaryIndexUsage
{
    /// <summary>The one sentence, the same words in both apps, the web page and the MCP replies.</summary>
    public const string Note =
        "Index usage for a database that is a readable secondary here counts only this replica's reads, "
        + "so check the primary before you disable or drop an index.";

    /// <summary>The reply member that carries <see cref="Note"/>. A reply without such a database has no such member.</summary>
    public const string NoteKey = "readable_secondary_note";

    /// <summary><see cref="Note"/> when <paramref name="databaseNames"/> holds a name in <paramref name="secondaryDatabases"/>, else null.</summary>
    public static string? NoteFor(IReadOnlySet<string> secondaryDatabases, IEnumerable<string?> databaseNames) =>
        secondaryDatabases.Count > 0 && databaseNames.Any(n => n is not null && secondaryDatabases.Contains(n)) ? Note : null;

    /// <summary>
    /// Whether one database is a secondary copy here. A database with no local row in the newest Availability Group snapshot
    /// (<paramref name="inLocalGroup"/> false) is one only when its own Query Store state says so.
    /// </summary>
    /// <param name="replicaRole">The server's stored role. Secondary means that no group here is primary.</param>
    /// <param name="inLocalGroup">Whether the database is in a group here, null when no snapshot says.</param>
    /// <param name="ownSecondaryBit">The readable-secondary bit of its own Query Store capture, null without a row.</param>
    /// <param name="judgedSecondary">The answer of the Query Store tools' test, asked with this database's row.</param>
    public static bool IsSecondaryCopy(string? replicaRole, bool? inLocalGroup, bool? ownSecondaryBit, bool judgedSecondary) => inLocalGroup switch
    {
        true when string.Equals(replicaRole?.Trim(), "Secondary", StringComparison.OrdinalIgnoreCase) => true,
        false => judgedSecondary && ownSecondaryBit == true,
        _ => judgedSecondary,
    };
}
