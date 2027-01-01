/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Whether the interval between two samples of cumulative checkpointer counters spans a postmaster restart (#3955). The one rule for every
/// reader that differences them, in C# (<see cref="Spans"/>) and SQL (<see cref="SpansSql"/>). A shutdown checkpoint, like crash
/// recovery's, counts as requested, so a spanning interval's requested count, write time, sync time and buffers are
/// UNKNOWN: never zero, never evidence of pressure (<c>num_timed</c> and <c>num_done</c> do not move). A whole-window
/// difference withholds them when the window holds a restart.
/// <para>Both samples carry the start time: spanned when they differ, so skew cannot matter. Only the newer (older predates V139): spanned
/// when the older was taken before that start, comparing the collector's clock with the server's. Newer lacks it: unknown, not
/// different.</para>
/// </summary>
public static class PostmasterRestart
{
    /// <summary>
    /// The rule in C#. The previous sample time is the collecting host's clock and both start times are the server's
    /// <c>pg_postmaster_start_time()</c> (naive UTC), null where the sample predates the column. <see cref="DateTime"/>
    /// comparison ignores <see cref="DateTime.Kind"/>, so stamps already marked UTC give the same answer.
    /// </summary>
    public static bool Spans(DateTime previousSampleTime, DateTime? previousStart, DateTime? newestStart)
    {
        if (newestStart is not DateTime newest)
        {
            return false;
        }

        return previousStart is DateTime previous
            ? previous != newest
            : previousSampleTime < newest;
    }

    /// <summary>
    /// Both samples carry a start time and the two are equal (#9500): the one case where the server is KNOWN to have stayed up.
    /// Not the inverse of <see cref="Spans"/>, which answers false when the newer start is NULL, so "<see cref="Spans"/> is
    /// false" is not positive evidence of "no restart".
    /// </summary>
    public static bool BothKnownAndEqual(DateTime? previousStart, DateTime? newestStart) =>
        previousStart is DateTime previous && newestStart is DateTime newest && previous == newest;

    /// <summary>
    /// The rule in SQL: a boolean over the CURRENT row and the row before it, for a read that differences a series under
    /// <c>WINDOW series AS (ORDER BY collection_time)</c>. Never NULL: the first row of a window has no predecessor and is
    /// coalesced to false, because the interval that ends there started outside the window.
    /// </summary>
    public const string SpansSql =
        "coalesce(CASE WHEN postmaster_start_time IS NOT NULL AND LAG(postmaster_start_time) OVER series IS NOT NULL "
        + "THEN postmaster_start_time <> LAG(postmaster_start_time) OVER series "
        + "ELSE LAG(collection_time) OVER series < postmaster_start_time END, false)";

    /// <summary>
    /// The current row's postmaster already ran while another one answered the row before it, so the two rows are two nodes of a cluster
    /// endpoint that failed over (#13421) and not one server that restarted. Same window as <see cref="SpansSql"/>, never NULL.
    /// </summary>
    public const string OtherNodeSql =
        "coalesce(postmaster_start_time <> LAG(postmaster_start_time) OVER series "
        + "AND postmaster_start_time < LAG(collection_time) OVER series, false)";

    /// <summary>
    /// The CTE <c>node_changes</c>: one row whose <c>spans</c> holds the time between each pair of <c>pg_write_stats</c> samples that is a step to
    /// another node (<see cref="OtherNodeSql"/>), NULL when there is none. For a read whose own samples carry no start time.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). Used with <see cref="NotAcrossNodesSql"/>.
    /// </summary>
    public const string NodeChangesCte = @"node_changes AS MATERIALIZED (
    /* The extra day finds the sample before the window. */
    SELECT range_agg(tsrange(previous_sample, changed_by)) AS spans
    FROM (
        SELECT
            collection_time AS changed_by,
            LAG(collection_time) OVER series AS previous_sample,
            " + OtherNodeSql + @" AS other_node
        FROM pg_write_stats
        WHERE server_id = $1
        AND   collection_time >= $2::timestamp - interval '1 day'
        AND   collection_time <= $3
        AND   postmaster_start_time IS NOT NULL
        WINDOW series AS (ORDER BY collection_time)
    ) AS samples
    WHERE other_node
)";

    /// <summary>
    /// The step from <c>s.previous_time</c> to <c>s.collection_time</c> does not touch a span of <see cref="NodeChangesCte"/>. True for a first
    /// sample, whose <c>previous_time</c> is NULL. The multirange is searched by halves: an endpoint that answers from several nodes in turn has
    /// a change at nearly every sample, and a join would compare each step with all of them (#14456).
    /// </summary>
    public const string NotAcrossNodesSql =
        "(s.previous_time IS NULL OR NOT coalesce(tsrange(s.previous_time, s.collection_time) && (SELECT spans FROM node_changes), false))";

    /// <summary>
    /// The step to the current row touches a span of <see cref="NodeChangesCte"/>, for a read under <c>WINDOW series</c> whose rows are minutes
    /// apart: a node that restarted after the row before and then took over looks like a restart there. Never NULL. The first row is tested
    /// by itself because <c>tsrange(NULL, x)</c> is unbounded.
    /// </summary>
    public const string AcrossNodesSql =
        "coalesce(LAG(collection_time) OVER series IS NOT NULL "
        + "AND tsrange(LAG(collection_time) OVER series, collection_time) && (SELECT spans FROM node_changes), false)";

    /// <summary>
    /// The same from a <c>stats_reset</c> column: the stamp moved to a time before the previous sample. A reset on one server always
    /// stamps a later time, so the counters belong to another node and their step counts nothing (#13421).
    /// </summary>
    public static string OtherNodeByStampSql(string stamp) =>
        $"coalesce({stamp} <> LAG({stamp}) OVER series AND {stamp} < LAG(collection_time) OVER series, false)";

    /// <summary><see cref="OtherNodeByStampSql"/> over <c>stats_reset</c>, as a constant for the statements that are constants.</summary>
    public const string OtherNodeByStatsResetSql =
        "coalesce(stats_reset <> LAG(stats_reset) OVER series AND stats_reset < LAG(collection_time) OVER series, false)";

    /// <summary>
    /// A step to another node in <c>pg_database_stats</c>. <c>pg_stat_database.stats_reset</c> is NULL until the first reset, so the start time
    /// decides there. Two rows without a start time (stored before V424) keep the stats_reset rule.
    /// </summary>
    public const string OtherNodeDatabaseSql = "(" + OtherNodeByStatsResetSql + " OR " + OtherNodeSql + ")";

    /// <summary>A step to another node in the checkpointer counters of <c>pg_write_stats</c>, by their stamp or by the start time.</summary>
    public const string OtherNodeCheckpointerSql =
        "(coalesce(checkpointer_stats_reset <> LAG(checkpointer_stats_reset) OVER series "
        + "AND checkpointer_stats_reset < LAG(collection_time) OVER series, false) OR " + OtherNodeSql + ")";

    /// <summary>The same for the WAL counters.</summary>
    public const string OtherNodeWalSql =
        "(coalesce(wal_stats_reset <> LAG(wal_stats_reset) OVER series "
        + "AND wal_stats_reset < LAG(collection_time) OVER series, false) OR " + OtherNodeSql + ")";

    /// <summary>The same for the background writer counters.</summary>
    public const string OtherNodeBgwriterSql =
        "(coalesce(bgwriter_stats_reset <> LAG(bgwriter_stats_reset) OVER series "
        + "AND bgwriter_stats_reset < LAG(collection_time) OVER series, false) OR " + OtherNodeSql + ")";
}
