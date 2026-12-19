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
/// V371 (#12050): <c>collect.pg_statement_text.statement_fingerprint</c>, the first 16 bytes of the sha256 of the statement text the store already keeps, stored as a <c>uuid</c> (comments
/// removed, whitespace collapsed, see <see cref="NormalizedTextExpression"/>), so one statement can be recognised across databases and across servers.
///
/// <para><b>Why a hash of the text and not the <c>queryid</c>.</b> Through PostgreSQL 17 the query id is computed from object OIDs, which differ
/// per database and per server, so the same statement has a different <c>queryid</c> in every database. The text is the same everywhere, so its
/// hash is the one key that matches across them. <c>sha256</c> is built in (no extension) and, unlike <c>md5</c>, works on a store in FIPS mode. The
/// text is already normalized by <c>pg_stat_statements</c> (constants are <c>$n</c> placeholders). It is computed from text, so it does not depend on
/// the engine of the target.</para>
///
/// <para><b>What the fingerprint is not.</b> It is not stable across PostgreSQL major versions: PostgreSQL 16 started normalizing utility statements
/// and PostgreSQL 18 shortens <c>IN</c> lists, so one statement can carry a different fingerprint on a server of another major version. It is not
/// stable over a reset or an eviction either: the stored text is the first one seen for a <c>queryid</c>, and a <c>queryid</c> that left
/// <c>pg_stat_statements</c> and came back can arrive with another first text. A sqlcommenter tag or a trailing <c>--</c> comment would otherwise
/// give every caller of one statement its own fingerprint, so comments are removed before hashing.</para>
///
/// <para><b>Withheld text has no fingerprint.</b> A statement the sensitive filter withholds is stored as one shared placeholder
/// (<see cref="PgSensitiveStatementFilter.PlaceholderText"/>). Hashing it would put every withheld statement of the fleet under one
/// fingerprint, so the column is NULL for that text and the statement does not group.</para>
///
/// <para><b>No backfill in the migration.</b> The table holds one row per statement per server and can reach millions of rows, and a
/// backfill is a rewrite of every row (and of the indexes on <c>last_seen</c>) in one transaction. The rung adds a nullable column
/// (a catalog change) and an index, and the hourly text fetch fills the column: <see cref="PgStatementText.UpsertSql"/> writes the fingerprint
/// of every fetched row whose stored fingerprint is still NULL, so a statement still in a target's <c>pg_stat_statements</c> is filled by the
/// first fetch after the upgrade. A statement that already left the target's view keeps a NULL fingerprint until it is seen again, and ages
/// out of the table on its own.</para>
///
/// <para>An older build ignores the column, so a rollback reads nothing differently.</para>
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
    /// The regex that finds what <see cref="NormalizedTextExpression"/> acts on, as plain regex text (<see cref="NormalizedTextExpression"/> doubles its
    /// single quotes for the SQL string literal). At each position scanning left to right it matches, in the kept group 1, a string literal, a quoted
    /// identifier or a dollar-quoted body (<c>$$ ... $$</c> or <c>$tag$ ... $tag$</c>), or else a comment, which is dropped: <c>--</c> to the end of
    /// the line, or a <c>/* */</c> block. A comment marker inside a literal or a dollar-quoted body is part of it (the scan reaches the opening
    /// quote first). PostgreSQL nests block comments, so a block comment is matched to <see cref="BlockCommentDepth"/> levels (#12121), and one that
    /// never closes runs to the end of the text. The block comment is written without a non-greedy quantifier because an ARE with alternation is
    /// always greedy. A dollar-quoted body is matched up to the next dollar tag (the tags of one body are not compared, because an ARE cannot put a
    /// backreference inside a lookahead), so a body that holds another dollar tag is not matched as a body and its comments are removed.
    /// </summary>
    internal static readonly string CommentOrLiteralPattern =
        @"('(?:[^']|'')*'|""(?:[^""]|"""")*""|\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$(?:[^$]|\$(?![A-Za-z_]|\$))*\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$)"
        + @"|--[^\n]*|" + ClosedBlockComment(BlockCommentDepth)
        + @"|/\*(?:" + BlockCommentPlain + "|" + ClosedBlockComment(BlockCommentDepth - 1) + @")*$";

    /// <summary>
    /// The text as the fingerprint sees it (#12050): comments removed outside string literals and quoted identifiers, runs of whitespace collapsed to
    /// one space, trimmed. A kept literal gets one space after it and a removed comment leaves one, so the whitespace collapse makes the result
    /// the same whatever followed. <paramref name="textExpression"/> is spliced as given, so it must be a column or a cast parameter.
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
    /// A boolean test: the normalized text is transaction control or session housekeeping (#12050): COMMIT, BEGIN, ROLLBACK, SAVEPOINT, RELEASE, SET,
    /// SHOW, DISCARD (and START TRANSACTION, END, ABORT), or <c>SELECT $1</c> alone. These run on every server, so they group across the fleet, but their
    /// time is the flush or the round trip and not a plan, so a server that is slower at them is not a statistics or index problem. The slower-database
    /// candidates leave them out and the fleet listing keeps them. <paramref name="normalizedTextExpression"/> is spliced as given.
    /// </summary>
    public static string UtilityStatementTest(string normalizedTextExpression) =>
        normalizedTextExpression + " ~* '^((commit|begin|rollback|savepoint|release|set|show|discard|start transaction|end|abort)\\y|select \\$1;?$)'";

    /// <summary>
    /// The rung's script: one nullable column, the index the fleet read looks a fingerprint up through, then the empty hourly rollup keyed by the
    /// fingerprint with its state table (<see cref="PgStatementFingerprintHourly.CreateSql"/>, new empty tables and an index on an empty table,
    /// so nothing is scanned). All idempotent.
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
