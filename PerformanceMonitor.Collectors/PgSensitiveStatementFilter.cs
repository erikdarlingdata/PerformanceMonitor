/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The one pattern that names a statement whose text can carry a credential (#4348), shared by every place that stores
/// PostgreSQL statement text: <c>StoreStatementStats</c> and the two collectors that store a monitored target's text,
/// <c>PgStatementText</c> and <c>PgBlockingCollector</c>. The pattern lives in <see cref="SensitiveStatements"/>, and
/// this class keeps the PostgreSQL helpers that embed it in SQL.
///
/// <para>A PostgreSQL regex, not a .NET one: the pattern uses POSIX ARE syntax (<c>[[:&lt;:]]</c>, <c>[[:&gt;:]]</c>,
/// <c>[[:space:]]</c>) that only PostgreSQL understands, and it has no backslash so it means the same under either
/// <c>standard_conforming_strings</c> setting. Callers evaluate it in SQL with a
/// <c>CASE WHEN text ~* pattern THEN placeholder ELSE text END</c>, so there is no divergent .NET copy.</para>
/// </summary>
public static class PgSensitiveStatementFilter
{
    /// <summary>
    /// The statements whose text can carry a credential, as a case-insensitive PostgreSQL regular expression: an alias of
    /// <see cref="SensitiveStatements.Pattern"/> (#4348). A const alias, so no second definition can drift.
    /// </summary>
    public const string SensitiveStatementPattern = SensitiveStatements.Pattern;

    /// <summary>What a collector or reader stores/returns in place of a statement <see cref="SensitiveStatementPattern"/>
    /// names, in place of its text: an alias of <see cref="SensitiveStatements.PlaceholderText"/>. Fixed, so a
    /// reader never has to distinguish "withheld" from "not captured yet" by anything other than this
    /// literal.</summary>
    public const string PlaceholderText = SensitiveStatements.PlaceholderText;

    /// <summary>
    /// A value as a single-quoted SQL string literal with its quote characters doubled, the one rule every caller applies
    /// to <see cref="SensitiveStatementPattern"/> and <see cref="PlaceholderText"/>.
    /// </summary>
    public static string SqlLiteral(string value) => "'" + value.Replace("'", "''", System.StringComparison.Ordinal) + "'";

    /// <summary>
    /// The <c>CASE WHEN ... ~* pattern THEN placeholder ELSE column END</c> expression that withholds
    /// <paramref name="column"/>'s text when <see cref="SensitiveStatementPattern"/> names it, built once so
    /// <c>PgStatementText</c> and <c>PgBlockingCollector</c> embed the identical expression.
    /// </summary>
    public static string SqlPredicate(string column) => SqlPredicate(column, SensitiveStatementPattern);

    /// <summary>The same expression with an explicit pattern, for a caller that must stay on a frozen one
    /// (the stored-text scrub keeps its version 1 pattern); the placeholder stays the shared one.</summary>
    public static string SqlPredicate(string column, string pattern) =>
        "CASE WHEN " + column + " ~* " + SqlLiteral(pattern) +
        " THEN " + SqlLiteral(PlaceholderText) +
        " ELSE " + column + " END";
}
