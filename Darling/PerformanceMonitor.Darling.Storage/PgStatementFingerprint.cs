/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V371 (#12050): <c>collect.pg_statement_text.statement_fingerprint</c>, the first 16 bytes of the sha256 of the normalized
/// text (<see cref="NormalizedTextExpression"/>) as a <c>uuid</c>, so one statement matches across databases and servers.
/// <para>Not <c>queryid</c>, which is built from OIDs through PostgreSQL 17. <c>sha256</c>, unlike <c>md5</c>, works under FIPS.</para>
/// <para>Not stable across major versions, nor over a reset or eviction. Comments go first so sqlcommenter tags do not split
/// callers.</para>
/// <para>Withheld text (<see cref="PgSensitiveStatementFilter.PlaceholderText"/>) is NULL, or all of it would share one fingerprint.</para>
/// <para>No migration backfill: it would rewrite millions of rows in one transaction. <see cref="PgStatementText.UpsertSql"/> and
/// <see cref="PgStatementTextStamp"/> fill NULL rows. A row from an older build after its server's stamp stays NULL until refetched.</para>
/// </summary>
public static class PgStatementFingerprint
{
    /// <summary>The store schema version that has <see cref="ColumnName"/>.</summary>
    public const int Version = 371;

    public const string ColumnName = "statement_fingerprint";

    public const string IndexName = "ix_pg_statement_text_fingerprint";

    /// <summary>
    /// How many levels of nested block comment <see cref="CommentOrLiteralPattern"/> follows (#12121). An ARE has no recursion, so the pattern is
    /// written out to a fixed depth. A comment nested deeper is not removed (its markers stay in the hashed text), and nothing throws.
    /// </summary>
    internal const int BlockCommentDepth = 6;

    /// <summary>One character of a comment body that is neither part of a delimiter: any other character, a <c>*</c> not followed by <c>/</c>, a <c>/</c> not followed by <c>*</c>.</summary>
    private const string BlockCommentPlain = @"[^*/]|\*(?!/)|/(?!\*)";

    /// <summary>A block comment that closes, holding comments nested up to <paramref name="depth"/> more levels (<c>/* a /* b */ c */</c> is one comment).</summary>
    private static string ClosedBlockComment(int depth) =>
        depth == 0
            ? @"/\*(?:" + BlockCommentPlain + @")*\*/"
            : @"/\*(?:" + BlockCommentPlain + "|" + ClosedBlockComment(depth - 1) + @")*\*/";

    /// <summary>
    /// The regex <see cref="NormalizedTextExpression"/> uses. Group 1 keeps literals, quoted identifiers and dollar-quoted bodies,
    /// and comments are dropped. Block comments nest, matched to <see cref="BlockCommentDepth"/> levels (#12121), unclosed to the end.
    /// No non-greedy quantifier: an ARE with alternation is always greedy. A dollar body holding another dollar tag is not
    /// matched as a body, so its comments are removed (an ARE cannot backreference inside a lookahead).
    /// </summary>
    internal static readonly string CommentOrLiteralPattern =
        @"('(?:[^']|'')*'|""(?:[^""]|"""")*""|\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$(?:[^$]|\$(?![A-Za-z_]|\$))*\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$)"
        + @"|--[^\n]*|" + ClosedBlockComment(BlockCommentDepth)
        + @"|/\*(?:" + BlockCommentPlain + "|" + ClosedBlockComment(BlockCommentDepth - 1) + @")*$";

    /// <summary>
    /// The text as the fingerprint sees it (#12050): comments removed outside literals and quoted identifiers, whitespace collapsed and trimmed.
    /// <paramref name="textExpression"/> is spliced as given, so it must be a column or a cast parameter.
    /// </summary>
    public static string NormalizedTextExpression(string textExpression) =>
        "btrim(regexp_replace(regexp_replace(" + textExpression + ", '" + CommentOrLiteralPattern.Replace("'", "''", System.StringComparison.Ordinal) + "', '\\1 ', 'g'), '\\s+', ' ', 'g'))";

    /// <summary>
    /// The fingerprint of a text column or parameter expression: sha256 of <see cref="NormalizedTextExpression"/>, NULL for the withheld-statement
    /// placeholder. Every writer takes it from here, so one text has one fingerprint. <paramref name="textExpression"/> is spliced as given.
    /// </summary>
    public static string Expression(string textExpression) =>
        "CASE WHEN " + textExpression + " = '" + PgSensitiveStatementFilter.PlaceholderText.Replace("'", "''", System.StringComparison.Ordinal)
        + "' THEN NULL ELSE encode(substring(sha256(convert_to(" + NormalizedTextExpression(textExpression) + ", 'UTF8')) from 1 for 16), 'hex')::uuid END";

    /// <summary>
    /// True when the normalized text is transaction control or session housekeeping (#12050), or <c>SELECT $1</c> alone. These time the flush or round trip,
    /// not a plan, so the slower-database candidates leave them out and the fleet listing keeps them.
    /// <paramref name="normalizedTextExpression"/> is spliced as given.
    /// </summary>
    public static string UtilityStatementTest(string normalizedTextExpression) =>
        normalizedTextExpression + " ~* '^((commit|begin|rollback|savepoint|release|set|show|discard|start transaction|end|abort)\\y|select \\$1;?$)'";

    /// <summary>
    /// The rung's script: one nullable column, the fingerprint index, then the empty hourly rollup and its state table
    /// (<see cref="PgStatementFingerprintHourly.CreateSql"/>). Nothing is scanned. All idempotent.
    /// </summary>
    public const string MigrationSql = ColumnSql + "\n" + PgStatementFingerprintHourly.CreateSql;

    private const string ColumnSql = """
/* V371 (#12050): the first 16 bytes of the sha256 of the statement text with comments removed, as a uuid, so one statement matches across databases and servers. NULL until the hourly text fetch fills it. */
ALTER TABLE collect.pg_statement_text
    ADD COLUMN IF NOT EXISTS statement_fingerprint uuid;
CREATE INDEX IF NOT EXISTS ix_pg_statement_text_fingerprint
    ON collect.pg_statement_text (statement_fingerprint, server_id)
    WHERE statement_fingerprint IS NOT NULL;
""";
}
