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
/// The statement family's keyed baseline arms (#3691): one hour×day-of-week series per (server, metric,
/// <c>queryid</c>), reached through <see cref="PgBaselineProvider.GetBaselinesAsync"/> for a detector's whole candidate
/// set (#3901), or one <c>queryid</c> through the five-argument
/// <see cref="PgBaselineProvider.GetBaselineAsync(int, string, string?, DateTime, System.Threading.CancellationToken)"/>,
/// the key as text. The bad-actor share is graded against the statement's own hour-of-week share baseline, which one
/// series per (server, metric) cannot express. Pinned by <c>PgBaselineProviderKeyedTests</c>, the census in
/// <c>LocalClockBucketKeyTests</c> and <c>PgStatementKeyedSetLiveTests</c>.
///
/// <para>Both arms read the collector's stored deltas (<c>delta_total_exec_time_ms</c>, <c>delta_calls</c>) and never
/// re-difference the cumulative columns, so a statement's series is built from the numbers the
/// <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> fact states. Both give one row per <c>collection_time</c>, so a statement's bucket
/// and the server's bucket over a window have the same sample count.</para>
///
/// <para><b>One read of <c>pg_statement_stats</c> per metric, not per statement (#3901).</b> The keys are <c>$7</c>, a
/// <c>text[]</c> of up to <see cref="PgBaselineProvider.KeyedSetWidth"/> statements. One read per statement re-read the
/// server's whole 30-day slice each time (the statement predicate is a heap filter on a (server_id, collection_time)
/// index) and was about 70 % of a cold <c>analyze_server</c> on the production store. Each arm now does one
/// <c>GROUP BY collection_time</c> over the slice with one <c>FILTER</c> per member slot (<see cref="MemberSlots"/>) and
/// hands each member's column to <see cref="PgBaselineProvider.PerMemberScaffold"/>. Grouping by
/// <c>(collection_time, queryid)</c> instead forfeits the parallel streaming aggregate for a serial hash one and was
/// measured no faster than the reads it replaced. Keys are cast from the array (<c>($7::BIGINT[])[slot]</c>, folded to
/// constants at planning), never the column, because <c>queryid::text</c> would cast tens of millions of rows. A
/// non-numeric key fails the cast and gives "no baseline this pass" for the set. Detectors only pass a <c>long</c>.</para>
///
/// <para><b>Cardinality.</b> One cache entry per (server, queryid) per cache period and one 30-day read per (server,
/// metric) per compute. The consumer bounds the population, since these arms cannot know which statements matter.</para>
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
    /// One aggregate per member SLOT (#3901), <c>1..</c><see cref="PgBaselineProvider.KeyedSetWidth"/>, as the elements
    /// of an <c>ARRAY[…]</c>: slot <c>i</c> is <paramref name="aggregate"/> over the predicate naming the statement
    /// <c>($7::BIGINT[])[i]</c>.
    /// A set narrower than the width leaves its last slots on a NULL key, whose <c>FILTER</c> matches no row and which no
    /// member reads. Built, not typed out, so the arms cannot carry a different number of slots than the provider
    /// packs keys into.
    /// </summary>
    private static string MemberSlots(Func<string, string> aggregate)
        => string.Join(",\r\n               ", Enumerable.Range(1, KeyedSetWidth).Select(i => aggregate($"queryid = ($7::BIGINT[])[{i}]")));

    /// <summary>
    /// <c>pg_statement_share</c>, keyed: the statement's share of the collection's total execution time, a fraction in
    /// [0, 1]. Σ <c>delta_total_exec_time_ms</c> for the keyed <c>queryid</c> (a <c>FILTER</c> over the same rows) over Σ
    /// for every statement row with that <c>collection_time</c>. It is the <c>PG_BAD_ACTOR</c> fact's
    /// <c>share_of_window_time</c> taken per collection, so a window share far above the bucket's mean is a deviation from
    /// the statement's own habit. Since #3901 the numerator is one <c>FILTER</c> per member slot beside the one total.
    ///
    /// <para>A collection whose statements ran nothing (<c>HAVING SUM(delta_total_exec_time_ms) &gt; 0</c>) is not a
    /// sample. A collection where other statements ran and this one did not is a sample at 0, so <c>coalesce(…, 0)</c> is
    /// needed: a NULL filtered sum would drop the row and inflate the statement's usual share. There is no unkeyed arm
    /// because the server's share of its own total is 1.0.</para>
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
    /// <c>pg_statement_mean_ms</c>, keyed: one statement's mean execution ms per call per collection, Σ
    /// <c>delta_total_exec_time_ms</c> over Σ <c>delta_calls</c> across the keyed <c>queryid</c>'s rows with one
    /// <c>collection_time</c>. Several rows can exist when the shape ran under more than one database, user or toplevel
    /// flag, and they are pooled to the <c>queryid</c> grain the fact family, text store and <c>pg_plan_capture</c> share.
    /// The unkeyed arm (<c>PgTargetBaselineProvider.Plans.cs</c>) is the cold fallback. A collection with no calls is not a
    /// sample (<c>SUM(delta_calls) &gt; 0</c>), so an idle hour does not drag the bucket down with a zero.
    ///
    /// <para>Per slot (#3901): the per-statement <c>HAVING SUM(delta_calls) &gt; 0</c> is applied per member. The calls sum
    /// rides beside the mean (<c>calls</c>) and a member's <c>clean</c> keeps a collection only where it is positive. Each
    /// mean is guarded by the same test, because a member with no calls in a collection another member ran in would
    /// otherwise divide by zero.</para>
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
