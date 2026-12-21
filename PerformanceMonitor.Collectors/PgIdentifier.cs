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
    /// A schema-qualified relation name, each part quoted as an identifier and the whole escaped for the single-quoted SQL literal it sits inside.
    ///
    /// <para>Both levels are required. <c>regclass</c> text input folds an unquoted part to lower case, so a camelCase or reserved-word relation resolves
    /// to a different object or none. A name created with a double-quoted <c>CREATE</c> may contain a single quote, which would close the literal and append text
    /// to a command an operator pastes into a privileged session.</para>
    ///
    /// <para>Quoting is unconditional: deciding when a name needs it means reimplementing PostgreSQL's folding rules and keyword list, and omitting quotes wrongly
    /// silently resolves to the wrong object.</para>
    /// </summary>
    public static string Qualify(string? schemaName, string? relationName) =>
        (Quote(schemaName ?? "public") + "." + Quote(relationName))
            .Replace("'", "''", StringComparison.Ordinal);

    /// <summary><c>quote_ident</c>'s rule: wrap in double quotes, double any embedded double quote.</summary>
    public static string Quote(string? part) =>
        "\"" + (part ?? string.Empty).Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
