/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// PostgreSQL identifier quoting for relation names Darling prints into commands an operator is invited to run (<c>pgstatindex</c>, <c>pgstattuple</c>).
/// It lives here because the Darling storage readers and the service MCP tools already reference this project and it avoids widening Storage's dependencies.
/// The index and table bloat surfaces each concatenated raw catalog text into a quoted literal, so the rule is shared.
/// </summary>
public static class PgIdentifier
{
    /// <summary>
    /// A schema-qualified relation name, each part quoted and the whole escaped for its single-quoted SQL literal. Both matter:
    /// <c>regclass</c> folds unquoted names to lower case, and a quoted name may hold a single quote that would close the literal
    /// and append text to a command an operator pastes into a privileged session. Quoting is unconditional, so folding and keyword
    /// rules are not reimplemented.
    /// </summary>
    public static string Qualify(string? schemaName, string? relationName) =>
        (Quote(schemaName ?? "public") + "." + Quote(relationName))
            .Replace("'", "''", StringComparison.Ordinal);

    /// <summary><c>quote_ident</c>'s rule: wrap in double quotes, double any embedded double quote.</summary>
    public static string Quote(string? part) =>
        "\"" + (part ?? string.Empty).Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
