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
    /// Whether an index row of <paramref name="database"/> holds a secondary copy's reads: the roles now or at the index snapshot say so,
    /// or, where the group rows do not answer, the server's Query Store does.
    /// </summary>
    /// <param name="atSnapshot">The roles at the time of the index snapshot, null for a live read.</param>
    /// <param name="queryStoreSaysSecondary">The answer of the Query Store tools' readable-secondary test for the server.</param>
    public static bool IsSecondaryCopy(string database, LocalReplicaRoles now, LocalReplicaRoles? atSnapshot, bool queryStoreSaysSecondary = false) =>
        now.IsSecondaryCopy(database)
        || atSnapshot?.IsSecondaryCopy(database) == true
        || (queryStoreSaysSecondary && !now.GroupsAnswer(database));

    /// <summary>What Lite adds to <see cref="Note"/> where the summary rows of sp_IndexCleanup are on screen.</summary>
    public const string ProcedureTotalsNote =
        "The summary's removable indexes and saved space still include them, as sp_IndexCleanup counted them.";
}
