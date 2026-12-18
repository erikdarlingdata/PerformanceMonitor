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
/// V367 (#12050): <c>collect.pg_statement_text.statement_fingerprint</c>, the md5 of the normalized statement text the store already keeps,
/// so one statement can be recognised across databases and across servers.
///
/// <para><b>Why a hash of the text and not the <c>queryid</c>.</b> Through PostgreSQL 17 the query id is computed from object OIDs, which differ
/// per database and per server, so the same statement has a different <c>queryid</c> in every database. The normalized text is the same
/// everywhere, so its md5 is the one key that matches across them. <c>md5</c> is built in (no extension), and the text is
/// already normalized by <c>pg_stat_statements</c> (constants are <c>$n</c> placeholders). It is computed from text, so it does not depend on
/// the engine or the version of the target.</para>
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
    public const int Version = 367;

    public const string ColumnName = "statement_fingerprint";

    public const string IndexName = "ix_pg_statement_text_fingerprint";

    /// <summary>
    /// The fingerprint of a text column or parameter expression: md5 of the text, NULL for the withheld-statement placeholder.
    /// <paramref name="textExpression"/> is spliced as given, so it must be a column or a cast parameter.
    /// </summary>
    public static string Expression(string textExpression) =>
        "CASE WHEN " + textExpression + " = '" + PgSensitiveStatementFilter.PlaceholderText.Replace("'", "''", System.StringComparison.Ordinal)
        + "' THEN NULL ELSE md5(" + textExpression + ") END";

    /// <summary>
    /// The rung's script: one nullable column, the index the fleet read looks a fingerprint up through, then the empty hourly rollup keyed by the
    /// fingerprint with its state table (<see cref="PgStatementFingerprintHourly.CreateSql"/>, new empty tables and an index on an empty table,
    /// so nothing is scanned). All idempotent.
    /// </summary>
    public const string MigrationSql = ColumnSql + "\n" + PgStatementFingerprintHourly.CreateSql;

    private const string ColumnSql = """
/* V367 (#12050): the md5 of the normalized statement text, so one statement matches across databases and servers. NULL until the hourly text fetch fills it. */
ALTER TABLE collect.pg_statement_text
    ADD COLUMN IF NOT EXISTS statement_fingerprint text;
CREATE INDEX IF NOT EXISTS ix_pg_statement_text_fingerprint
    ON collect.pg_statement_text (statement_fingerprint, server_id)
    WHERE statement_fingerprint IS NOT NULL;
""";
}
