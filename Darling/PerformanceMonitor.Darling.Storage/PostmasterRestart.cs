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
/// Whether the interval between two samples of a PostgreSQL server's cumulative checkpointer counters SPANS a postmaster restart
/// (#3955). One rule for every reader that differences those counters: <c>DarlingStoreMetricsReader.CheckpointerReading</c>,
/// <c>PgTargetFactCollector.PgTargetCheckpointSql</c> and <see cref="DarlingPgWriteStatsReader.PgWriteStatsSql"/>. Written in
/// C# (<see cref="Spans"/>) and SQL (<see cref="SpansSql"/>), held to one truth table by test.
///
/// <para>A SHUTDOWN checkpoint is counted in <c>pg_stat_checkpointer.num_requested</c> (<c>pg_stat_bgwriter.checkpoints_req</c>
/// through 16) and the statistics survive a clean shutdown (measured on 18.6 and 17.10), while a crash counts the end-of-recovery
/// checkpoint as requested on fresh counters. The shutdown checkpoint's write and sync time and buffers land in the same
/// counters. So an interval that spans a restart has an UNKNOWN requested count, write time, sync time and buffer count: never
/// zero, never evidence of WAL or I/O pressure. <c>num_timed</c> (and <c>num_done</c>, 18+) does not move. The cost is one
/// skipped interval per restart, and a read that differences a whole window's edges (<see cref="DarlingPgWriteStatsReader"/>)
/// withholds those figures for any window that holds a restart.</para>
///
/// <para>Every sample carries <c>pg_postmaster_start_time()</c> (naive UTC) in the <c>postmaster_start_time</c> column V139 added to
/// <c>collect.store_metrics</c> (<c>checkpointer</c> row) and <c>collect.pg_write_stats</c>.
/// <list type="bullet">
/// <item>Both carry it: the interval spans a restart when the two differ. One clock compares with itself, so skew cannot matter.</item>
/// <item>Only the newer carries it (the older predates V139, so on a managed store the first interval after the upgrade IS a
/// restart): it spans one when the older sample was taken before the newer's postmaster started. This compares the collecting
/// host's clock with the server's, so off a managed store a large skew could misjudge one interval per server.</item>
/// <item>The newer does not carry it: no evidence either way. Unknown is not different (the <c>ServerEpoch.IsNewEpoch</c> discipline).</item>
/// </list></para>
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
}
