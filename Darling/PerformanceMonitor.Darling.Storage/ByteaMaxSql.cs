/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The largest <c>bytea</c> per group, in SQL every supported store runs (#9802). <c>max(bytea)</c> needs PostgreSQL 18 and Linux stores
/// run 16 or 17. <c>max(anyarray)</c> compares one-element arrays by element, and stays partial and parallel.
/// <para>An array orders a NULL element above every value, so <c>NULLIF</c> turns it into a NULL array the aggregate skips, matching
/// <c>MAX</c>.</para>
/// </summary>
public static class ByteaMaxSql
{
    /// <summary>
    /// The aggregate over <paramref name="expression"/>, a <c>bytea</c> expression, restricted to the rows that pass
    /// <paramref name="filter"/> (a <c>FILTER (WHERE ...)</c> condition) when one is given. The answer is a <c>bytea</c>.
    /// </summary>
    public static string Of(string expression, string? filter = null) =>
        filter is null ? Before + expression + After : $"({AggregateBefore}{expression}{AggregateAfter} FILTER (WHERE {filter}))[1]";

    private const string AggregateBefore = "MAX(NULLIF(ARRAY[";

    private const string AggregateAfter = "], '{NULL}'::bytea[]))";

    /// <summary>The text before the expression of an unfiltered aggregate, for a statement that is a constant: <c>Before + expression + After</c> is <see cref="Of"/> with no filter.</summary>
    public const string Before = "(" + AggregateBefore;

    /// <summary>The text after the expression of an unfiltered aggregate. See <see cref="Before"/>.</summary>
    public const string After = AggregateAfter + ")[1]";

    /// <summary>
    /// The byte key of the newest text-bearing row of a group of <c>query_stats</c> rows, which the top-queries statements and the hourly
    /// host rollup pick a group's text by (#8136). The key sorts like the text lookup: collection time (<c>timestamp_send</c>, big-endian),
    /// then collection id, then a flag byte and payload (0x00 and the inline text, else 0x01 and the 32-byte digest). Only rows with a text or
    /// digest take part. <paramref name="alias"/> is the rows' alias with its dot (<c>"q."</c>), or empty.
    /// </summary>
    public static string LatestTextKey(string alias) => Of(
        $"timestamp_send({alias}collection_time) || int8send({alias}collection_id)"
        + $" || CASE WHEN {alias}query_text IS NOT NULL THEN '\\x00'::bytea || convert_to({alias}query_text, 'UTF8') ELSE '\\x01'::bytea || {alias}query_text_digest END",
        $"{alias}query_text IS NOT NULL OR {alias}query_text_digest IS NOT NULL");
}
