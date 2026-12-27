/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>The names and numbers of the commands the advice prints (#13475).</summary>
public static partial class PgTargetAdvice
{
    /// <summary>
    /// The quoted name for a command, from the parts the read carried. A joined name without parts is used only when it has at most
    /// one dot. With more dots the schema cannot be told from the name, and the answer is null.
    /// </summary>
    private static string? CommandName(string? joined, PgRelationName? parts)
    {
        if (parts is not null)
            return PgCommandName.Qualify(parts.Schema, parts.Name);
        if (string.IsNullOrEmpty(joined) || joined.Count(c => c == '.') > 1)
            return null;
        var dot = joined.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? PgCommandName.Quote(joined) : PgCommandName.Qualify(joined[..dot], joined[(dot + 1)..]);
    }

    /// <summary>True for a TOAST table, which autovacuum vacuums in a run of its own and whose settings are set through the table that owns it.</summary>
    public static bool IsToastTable(string? joined) => joined is not null && joined.StartsWith("pg_toast.", StringComparison.Ordinal);

    /// <summary>
    /// True for a table in <c>pg_catalog</c> and for its TOAST table, on which PostgreSQL refuses ALTER TABLE. A TOAST table's name ends in its owner's OID,
    /// and a catalog has a fixed OID under 10000.
    /// </summary>
    private static bool IsSystemCatalog(string? joined) => joined is not null && (joined.StartsWith("pg_catalog.", StringComparison.Ordinal)
        || (joined.StartsWith("pg_toast.pg_toast_", StringComparison.Ordinal)
            && long.TryParse(joined.AsSpan("pg_toast.pg_toast_".Length), NumberStyles.None, CultureInfo.InvariantCulture, out var owner) && owner < 10_000));

    /// <summary>The fact's own table for a command, a placeholder when its name is not known.</summary>
    private static string CommandTable(Fact fact) => CommandName(fact.ObjectName, fact.Relation) ?? "<schema>.<table>";

    /// <summary>A setting's value for a command: a decimal point and no group separator, whatever the culture of the process.</summary>
    private static string CommandNumber(double value) => value.ToString("0.###", CultureInfo.InvariantCulture);

    /// <summary>
    /// The text as a SQL literal that reads the same whatever <c>standard_conforming_strings</c> is in the session that runs it:
    /// a backslash takes the <c>E''</c> form (https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS-ESCAPE).
    /// </summary>
    private static string Literal(string text)
    {
        var quoted = text.Replace("'", "''", StringComparison.Ordinal);
        return quoted.Contains('\\', StringComparison.Ordinal) ? $"E'{quoted.Replace("\\", "\\\\", StringComparison.Ordinal)}'" : $"'{quoted}'";
    }
}
