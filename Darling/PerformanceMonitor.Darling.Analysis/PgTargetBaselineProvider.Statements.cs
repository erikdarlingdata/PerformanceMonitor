/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The statement family's keyed baselines (#3691): one hour x day-of-week series per (server, metric,
/// <c>queryid</c>), for a whole candidate set (#3901). Both arms read the stored deltas and give one row per
/// <c>collection_time</c>, so statement and server buckets have the same sample count.
/// <para>One read of <c>pg_statement_stats</c> per metric, not per statement: one <c>FILTER</c> per member slot
/// (<see cref="MemberSlots"/>). Grouping by <c>(collection_time, queryid)</c> loses the parallel streaming aggregate.
/// Cast the <c>$7</c> keys, never the column.</para>
/// <para>One cache entry per (server, queryid): the consumer bounds the population.</para>
/// </summary>
public sealed partial class PgTargetBaselineProvider
{
    /// <summary>
    /// The statement arms' member set (#3901): one row per <c>$7</c> key, numbered by its 1-based position — the
    /// <c>member</c> <see cref="PgBaselineProvider.PerMemberScaffold"/> returns, the provider maps back to its key, and
    /// the arm uses as the key's slot in the arrays <see cref="MemberSlots"/> builds.
    /// </summary>
    private const string StatementMembers = @"
WITH members AS (
    SELECT n::INT AS member
    FROM unnest($7::TEXT[]) WITH ORDINALITY AS k(member_key, n)
),";

    /// <summary>
    /// One aggregate per member slot (#3901) as <c>ARRAY[…]</c> elements. Unused slots hold a NULL key that matches no
    /// row. Built, so the arms cannot differ in slot count from the provider.
    /// </summary>
    private static string MemberSlots(Func<string, string> aggregate)
        => string.Join(",\r\n               ", Enumerable.Range(1, KeyedSetWidth).Select(i => aggregate($"queryid = ($7::BIGINT[])[{i}]")));

    /// <summary>
    /// <c>pg_statement_share</c>, keyed: the statement's share of each collection's total execution time, the
    /// <c>PG_BAD_ACTOR</c> fact's <c>share_of_window_time</c>.
    /// <para>A collection where nothing ran is not a sample. One where this statement did not run is a sample at 0, so
    /// <c>coalesce</c> is needed. No unkeyed arm: the server's share is 1.0.</para>
    /// </summary>
    private static partial string? StatementShareKeyedBaselineQuery() => StatementMembers + @"
per_collection AS MATERIALIZED (
    SELECT collection_time,
           SUM(delta_total_exec_time_ms)::DOUBLE PRECISION AS total_ms,
           ARRAY[
               " + MemberSlots(isMember => $"CAST(SUM(delta_total_exec_time_ms) FILTER (WHERE {isMember}) AS DOUBLE PRECISION)") + @"
           ] AS stmt_ms
    FROM pg_statement_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + @"
    GROUP BY collection_time
    HAVING SUM(delta_total_exec_time_ms) > 0
)" + PerMemberScaffold(@"
    SELECT collection_time, coalesce(stmt_ms[mem.member], 0) / total_ms AS v
    FROM per_collection");

    /// <summary>
    /// <c>pg_statement_mean_ms</c>, keyed: mean ms per call per collection, pooled across database, user and toplevel to
    /// <c>queryid</c>. A collection with no calls is not a sample, and that guard also stops a divide by zero (#3901).
    /// The unkeyed arm (<c>PgTargetBaselineProvider.Plans.cs</c>) is the cold fallback.
    /// </summary>
    private static partial string? StatementMeanMsKeyedBaselineQuery() => StatementMembers + @"
per_collection AS MATERIALIZED (
    SELECT collection_time,
           ARRAY[
               " + MemberSlots(isMember => $"CASE WHEN SUM(delta_calls) FILTER (WHERE {isMember}) > 0 THEN CAST(SUM(delta_total_exec_time_ms) FILTER (WHERE {isMember}) AS DOUBLE PRECISION) / SUM(delta_calls) FILTER (WHERE {isMember}) END") + @"
           ] AS mean_ms,
           ARRAY[
               " + MemberSlots(isMember => $"SUM(delta_calls) FILTER (WHERE {isMember})") + @"
           ] AS calls
    FROM pg_statement_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   queryid = ANY($7::BIGINT[])
    GROUP BY collection_time
)" + PerMemberScaffold(@"
    SELECT collection_time, mean_ms[mem.member] AS v
    FROM per_collection
    WHERE calls[mem.member] > 0");
}
