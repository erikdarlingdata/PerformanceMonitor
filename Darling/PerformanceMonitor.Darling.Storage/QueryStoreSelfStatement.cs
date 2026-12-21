/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one read-side predicate that hides the monitor's own Query Store statement from every reader that ranks Query Store
/// queries (#6654, #6665).
///
/// <para>The collector drops a row whose text carries <see cref="QueryStoreCollector.SelfQueryMarker"/>, but it tests
/// <c>row.QueryText</c>, which is NULL on Darling: the text is fetched separately (<c>FetchQueryTextSeparately</c>) and landed in
/// <c>collect.query_store_text</c>, which has no marker check. The collector is left alone because a server-side <c>NOT LIKE</c>
/// cost 75% of the read's time (#1565) and stored rows stay for the retention window.</para>
///
/// <para>Fail-open: a query with no known text passes. The marker is a plain word, so it is spliced into the SQL as a literal.</para>
/// </summary>
public static class QueryStoreSelfStatement
{
    /// <summary>The marker the monitor puts in the text of every statement it sends to a monitored server.</summary>
    public const string Marker = QueryStoreCollector.SelfQueryMarker;

    private const string Open = "strpos(COALESCE(";
    private const string Close = ", ''), '" + Marker + "')";

    /// <summary>The column <see cref="NotSelfOfLateralText"/> tests: the text a Query Store top read has already resolved
    /// in its <c>LEFT JOIN LATERAL (...) AS t</c>.</summary>
    public const string LateralTextColumn = "t.query_text";

    /// <summary>The predicate for a read that has already resolved the text as <c>t.query_text</c>, usable inside a constant SQL string.</summary>
    public const string NotSelfOfLateralText = Open + LateralTextColumn + Close + " = 0";

    /// <summary>The same test, true for the monitor's own statement, over <c>x.query_sql_text</c> of a
    /// <c>query_store_text AS x</c> row. For a read that already probes <c>query_store_text</c> by key (a <c>NOT EXISTS</c>), so it adds
    /// no second probe, and usable inside a constant SQL string.</summary>
    public const string SelfOfStoredText = Open + "x.query_sql_text" + Close + " > 0";

    /// <summary>
    /// #7730 on the read side: the key-table test, true for the monitor's own statement (the marker, or an old statement). <c>x</c>
    /// is the <c>query_store_text</c> row the read already probes by key. It reads no text.
    /// </summary>
    public const string SelfOfStoredKey = "EXISTS (SELECT 1 FROM " + QueryStoreSelfKeys.TableName + " AS sk WHERE sk.server_id = x.server_id AND sk.database_name = x.database_name AND sk.query_id = x.query_id)";

    /// <summary>
    /// #7730: <paramref name="sql"/> with <see cref="SelfOfStoredText"/> replaced by <see cref="SelfOfStoredKey"/>, for the reads that
    /// probe <c>query_store_text AS x</c> by key. Pass it only when <see cref="QueryStoreSelfKeys.ReadyAsync"/> answered true,
    /// because before the backfill the key table misses the text stored earlier. The key table holds the marker keys too, so it hides
    /// everything the text test hid.
    /// </summary>
    public static string WithStoredTextKeyTest(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return sql.Replace(SelfOfStoredText, SelfOfStoredKey, StringComparison.Ordinal);
    }

    /// <summary>The slot in a read that compares two windows by hash (the Viewer's Query Store comparison), kept in each window's
    /// stats CTE, ahead of the top-100 cut that decides which hashes the comparison lists.</summary>
    public const string ComparisonStatsSlot = "/*SELFKEY:stats*/";

    /// <summary>#7730: <paramref name="sql"/> with the key-table test in each <see cref="ComparisonStatsSlot"/>, for a store whose backfill
    /// has run. The tail's text test stays for the marker texts of a store the backfill has not reached.</summary>
    public static string WithComparisonKeyTest(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return sql.Replace(ComparisonStatsSlot, "AND   " + NotSelfOfKey("$1", "query_store_stats.database_name", "query_store_stats.query_id"), StringComparison.Ordinal);
    }

    /// <summary>The predicate over a text expression the read has already resolved.</summary>
    public static string NotSelfOfText(string textExpression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(textExpression);
        return Open + textExpression + Close + " = 0";
    }

    /// <summary>The same test, true for the monitor's own statement, over a text expression. The self-statement key writers
    /// (<see cref="QueryStoreSelfKeys"/>) use it, so the keys they record and the text probe they replace are one definition (#6750).</summary>
    public static string SelfOfText(string textExpression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(textExpression);
        return Open + textExpression + Close + " > 0";
    }

    /// <summary>
    /// #7730: the marker test OR the old-statement test (<see cref="SqlServerOwnStatement"/>) over a text expression: one that carries
    /// the marker, or one of the closed list of texts that builds before #7463 sent with no marker. The old-statement test hashes the
    /// text with its ASCII whitespace removed, behind a length bound (no large text goes through the regular expression) and behind
    /// <see cref="SqlServerOwnStatement.RawPrefilter"/>. The expression is repeated, so pass a column reference, not a subquery.
    /// NULL is not the monitor's own.
    /// </summary>
    public static string SelfOrOldOfText(string textExpression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(textExpression);
        var text = "COALESCE(" + textExpression + ", '')";
        var digests = string.Join(", ", System.Linq.Enumerable.Select(SqlServerOwnStatement.StrippedDigests, d => "'" + d + "'"));
        return "(" + Open + textExpression + Close + " > 0 OR (length(" + text + ") <= "
            + SqlServerOwnStatement.MaxRawLength.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + " AND strpos(" + text + ", '" + SqlServerOwnStatement.RawPrefilter + "') > 0"
            + " AND encode(sha256(convert_to(regexp_replace(" + text + ", '" + SqlServerOwnStatement.WhitespaceClassForPostgres + "+', '', 'g'), 'UTF8')), 'hex') IN (" + digests + ")))";
    }

    /// <summary>
    /// The predicate for a read that has not resolved the text: the text is looked up in <c>query_store_text</c> by its key,
    /// falling back to <paramref name="inlineTextExpression"/> when that table has no row. A read whose rows can only carry inline
    /// text from before the separate-fetch cutover passes <c>null</c>.
    /// </summary>
    public static string NotSelfOfKeyedText(string serverIdExpression, string databaseExpression, string queryIdExpression, string? inlineTextExpression = null)
    {
        var lookup = $"(SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = {serverIdExpression} AND x.database_name = {databaseExpression} AND x.query_id = {queryIdExpression})";
        return NotSelfOfText(inlineTextExpression is null ? lookup : $"COALESCE({lookup}, {inlineTextExpression})");
    }

    /// <summary>
    /// #6750 part 3: the predicate over the key table (<see cref="QueryStoreSelfKeys"/>), true when the query is not one of the
    /// monitor's own. Use it only once <see cref="QueryStoreSelfKeys.ReadyAsync"/> says the backfill has run.
    /// </summary>
    public static string NotSelfOfKey(string serverIdExpression, string databaseExpression, string queryIdExpression) =>
        $"NOT EXISTS (SELECT 1 FROM {QueryStoreSelfKeys.TableName} AS sk WHERE sk.server_id = {serverIdExpression} AND sk.database_name = {databaseExpression} AND sk.query_id = {queryIdExpression})";

    /// <summary>
    /// #7736: the slots a Query Store top read keeps in <c>ranked</c>'s WHERE, one per row source (<c>deduped</c> for the raw and
    /// interval-table reads, <c>parts</c> for the daily read). The candidate limit is applied in <c>ranked</c>, so the monitor's own
    /// statements must be gone before it, or a page can come back with none of the real rows. A slot is a comment, so a statement
    /// never given <see cref="WithRankedKeyTest"/> runs unchanged.
    /// </summary>
    public const string RankedDedupedSlot = "/*SELFKEY:deduped*/";

    /// <summary>The slot of the daily read's <c>parts</c> source (see <see cref="RankedDedupedSlot"/>). It stands in that read's
    /// <c>top_keys</c>, the step that applies its candidate limit.</summary>
    public const string RankedPartsSlot = "/*SELFKEY:parts*/";

    /// <summary>
    /// #7736: <paramref name="sql"/> with the key-table test in each ranked slot, as <see cref="NotSelfOfKey"/>. Pass it only when
    /// <see cref="QueryStoreSelfKeys.ReadyAsync"/> answered true inside the read's own snapshot. The tail's text test stays in every
    /// case. The server id is <c>$1</c> in every one of these statements. The row source's columns are qualified because an
    /// unqualified name in the subquery would resolve to the key table's own column.
    /// </summary>
    public static string WithRankedKeyTest(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return sql
            .Replace(RankedDedupedSlot, "AND   " + NotSelfOfKey("$1", "deduped.database_name", "deduped.query_id"), StringComparison.Ordinal)
            .Replace(RankedPartsSlot, "AND   " + NotSelfOfKey("$1", "parts.database_name", "parts.query_id"), StringComparison.Ordinal);
    }
}
