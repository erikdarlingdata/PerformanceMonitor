/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #5245: the databases the store has collected for one server. The desktop viewer's Excluded Databases picker and the web viewer's
/// database filter (<c>GET /api/server-databases</c>) both run <see cref="NamesSql"/>, so the two lists cannot drift.
/// </summary>
public static class CollectedDatabases
{
    /// <summary>
    /// DISTINCT user-database names collected for one server, from the database config snapshot or the per-file size stats, system databases
    /// removed, ordered by name. $1 server_id.
    /// <para>Each arm is DISTINCT on its own: a bare <c>UNION</c> makes the planner sort every retained row (about 2.2 million
    /// <c>v_database_size_stats</c> rows for 500 databases, a 4.4 s median), while deduplicating inside each arm hash-aggregates to the few
    /// hundred names first (0.26 s). Bounding the arms to the retention window gains almost nothing, because that window is the table. #5245.</para>
    /// </summary>
    public const string NamesSql = NamesBody + "\nORDER BY lower(database_name), database_name";

    /// <summary>
    /// The names query up to, and not including, its ORDER BY: the one copy <see cref="NamesSql"/> and
    /// <see cref="NamesSearchLimitedSql"/> are both built from, so the search read cannot drift from the full list. #5314.
    /// </summary>
    private const string NamesBody = """
        SELECT database_name
        FROM (
            SELECT DISTINCT database_name FROM v_database_config WHERE server_id = $1
            UNION
            SELECT DISTINCT database_name FROM v_database_size_stats WHERE server_id = $1
        ) AS d
        WHERE database_name IS NOT NULL
        AND   database_name NOT IN ('master', 'model', 'msdb', 'tempdb')
        """;

    /// <summary>
    /// <see cref="NamesSql"/> with a row limit, $2 (the web route passes its cap plus one, so an extra row says the list was cut). #5245.
    /// </summary>
    public const string NamesLimitedSql = NamesSql + "\nLIMIT $2";

    /// <summary>
    /// <see cref="NamesLimitedSql"/> narrowed to names containing a search text: $3 is the pattern <see cref="SearchPattern"/> builds, matched with
    /// <c>ILIKE</c> and PostgreSQL's default backslash escape, so <c>%</c>, <c>_</c> and <c>\</c> match only themselves. No ESCAPE clause is written,
    /// because the log reader withholds a statement with one (#9236). The narrowing runs BEFORE the row limit, so a database past the cap is
    /// found by its text. #5314.
    /// </summary>
    public const string NamesSearchLimitedSql = NamesBody
        + "\nAND   database_name ILIKE $3"
        + "\nORDER BY lower(database_name), database_name"
        + "\nLIMIT $2";

    /// <summary>
    /// The LIKE pattern for "the name contains <paramref name="search"/>": the text with <c>\</c>, <c>%</c> and <c>_</c>
    /// escaped by a backslash and wrapped in <c>%</c>. A name is never matched by a wildcard the reader typed. #5314.
    /// </summary>
    public static string SearchPattern(string search)
    {
        var escaped = search.Replace("\\", "\\\\", System.StringComparison.Ordinal)
            .Replace("%", "\\%", System.StringComparison.Ordinal)
            .Replace("_", "\\_", System.StringComparison.Ordinal);
        return "%" + escaped + "%";
    }
}
