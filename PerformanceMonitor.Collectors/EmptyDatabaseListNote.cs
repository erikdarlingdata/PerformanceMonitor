/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The collection-log note (shared by Lite and Darling) for a per-database run with an empty database list (#4961): every user
/// database is monitored as its own server, or every database is excluded. The status stays SUCCESS. Neither note carries the
/// empty-enumeration marker, or health bands would add "target has user databases".
/// </summary>
public static class EmptyDatabaseListNote
{
    /// <summary>Every database the server lists is monitored as its own server, so this registration reads none.</summary>
    public const string EverySeparatelyMonitored = "no database read: every user database is monitored as its own server";

    /// <summary>Every database on the server is excluded, so there is none to read.</summary>
    public const string EveryExcluded = "no database read: every database is excluded";

    /// <summary>
    /// The note, or null when a database was read or the cause cannot be named (no exclusions, or a database scope narrowed the list).
    /// </summary>
    /// <param name="listed">Databases listed after exclusions and scope, before the separately monitored were left out. A read that never
    /// opens <c>master</c> omits it.</param>
    /// <param name="read">Databases the run reads: <paramref name="listed"/> less the separately monitored.</param>
    /// <param name="skipsSeparatelyMonitored">Whether this collector leaves out databases monitored as their own servers.</param>
    /// <param name="exclusionsConfigured">Whether the server has any excluded database.</param>
    /// <param name="databaseScoped">Whether this collector is scoped to named databases.</param>
    public static string? For(int listed, int read, bool skipsSeparatelyMonitored, bool exclusionsConfigured, bool databaseScoped)
    {
        if (read > 0)
        {
            return null;
        }

        if (skipsSeparatelyMonitored && listed > 0)
        {
            return EverySeparatelyMonitored;
        }

        return listed == 0 && exclusionsConfigured && !databaseScoped ? EveryExcluded : null;
    }
}
