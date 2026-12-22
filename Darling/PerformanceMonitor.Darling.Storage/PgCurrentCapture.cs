/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one rule for "current" in the PostgreSQL state reads (#7878, #7910): a stored row is current only if it came from the collector's
/// newest successful run for the server. A row from an earlier run is the last thing seen before the state cleared or the object was
/// dropped, and must not be presented as present.
///
/// <para>The log, not the data table: these collectors write no row for an absent state (xmin and autovacuum store nothing when nothing is
/// wrong), so the newest data row cannot say whether a later capture found nothing. Only <c>collection_log</c> has one row per run.</para>
///
/// <para>The second-newest run, not the newest: a row is stamped when its run starts and the run's <c>collection_log</c> row when it ends
/// (<c>DarlingObservability.LogCollectionAsync</c>), so comparing with the newest run's log time would call every row of the newest run
/// stale. A row belongs to the newest run exactly when it was written after the run before it ended, so the cut is the second-newest
/// SUCCESS run's log time. With fewer than two SUCCESS runs in the window every row is current. A skipped log write only makes the rule keep
/// a row, never drop one.</para>
///
/// <para>Runs that skipped a database do not count: the per-database autovacuum collector logs SUCCESS when some databases failed to read
/// and records the loss only in the run's note. Counting such a run would call every table of the skipped database cleared, so a database
/// that fails every cycle leaves fewer than two eligible runs and every row is current.</para>
///
/// <para>The window end is the caller's <c>$3</c>, so an as-of read judges "current" at that instant. $1 server_id, $2/$3 window (naive
/// UTC): the parameters every reader here binds.</para>
/// </summary>
public static class PgCurrentCapture
{
    private const string Head = """
        capture_window AS (
            SELECT MAX(collection_time) AS newest_at,
                   CASE WHEN COUNT(*) = 2 THEN MIN(collection_time) END AS previous_at
            FROM (
                SELECT collection_time
                FROM collection_log
                WHERE server_id = $1
                AND   collector_name = '
        """;

    /* A run that recorded the partial-database-failure note still logs SUCCESS, but it did not read every database, so a
       row missing from it proves nothing for the databases it skipped. Such a run is not a capture for this rule. The LIKE
       is built from the writer's own marker (the one CollectionHealthRollupSupport.PartialFailureRunPredicateSql uses), so a
       reworded note moves the writer and this rule together. The three server-level collectors never write the note.
       A run that enumerated no database read nothing at all, so it is not a capture either (#12636). */
    private const string Filters = $"""
        '
                AND   status = 'SUCCESS'
                AND   (error_message IS NULL OR error_message NOT LIKE '%{PartialDatabaseFailureNote.Marker}%')
                AND   (error_message IS NULL OR error_message NOT LIKE '%{EnumeratedCollectorDriver.EmptyEnumerationMessage}%')
                AND   collection_time <= $3
        """;

    private const string Newest = """

                ORDER BY collection_time DESC
                FETCH FIRST 2 ROWS ONLY
            ) AS runs
        )
        """;

    private const string Tail = Filters + " AND collection_time > $2" + Newest;

    /// <summary>The CTE for the xmin horizon collector. Join it as <c>cw</c>.</summary>
    public const string XminCte = Head + "pg_xmin_horizon" + Tail;

    /// <summary>The CTE for the autovacuum collector. Join it as <c>cw</c>.</summary>
    public const string AutovacuumCte = Head + "pg_autovacuum_stats" + Tail;

    /// <summary>The CTE for the replication slot collector. Join it as <c>cw</c>.</summary>
    public const string SlotsCte = Head + "pg_replication_slots" + Tail;

    /// <summary>The CTE for the wraparound collector. Join it as <c>cw</c>.</summary>
    public const string WraparoundCte = Head + "pg_wraparound_stats" + Tail;

    /* The collectors below write a new snapshot on every run, so an object with no row since the cut was not in the newest
       run (#12636). A run that found nothing still counts, and with fewer than two eligible runs nothing is dropped.
       pg_column_stats keeps only the columns under PgColumnStatsCollector's per-database cap, largest tables first, so a column outside it leaves too. */

    /// <summary>The CTE for the index bloat collector.</summary>
    public const string IndexBloatCte = Head + "pg_index_bloat" + Tail;

    /// <summary>The CTE for the column statistics collector.</summary>
    public const string ColumnStatsCte = Head + "pg_column_stats" + Tail;

    /* The table bloat collector stores only tables above 1 MB, so a table that shrank below that leaves the list as a dropped one does. */

    /// <summary>The CTE for the table bloat collector.</summary>
    public const string TableBloatCte = Head + "pg_table_bloat_stats" + Tail;

    /// <summary><see cref="TableBloatCte"/> for a read that looks back <c>$4</c> days before <c>$2</c>.</summary>
    public const string TableBloatLookbackCte = Head + "pg_table_bloat_stats" + Filters + " AND collection_time > $2 - make_interval(days => $4)" + Newest;

    /// <summary>The CTE for the extension availability collector.</summary>
    public const string ExtensionsCte = Head + "pg_extension_availability" + Tail;

    /// <summary>The instant an object's newest row must be later than, read from the <c>capture_window</c> CTE.</summary>
    public const string CutSql = "COALESCE((SELECT previous_at FROM capture_window), '-infinity'::timestamp)";

    /// <summary>
    /// The current test for a row aliased <c>l</c> beside the <c>cw</c> CTE. NULL <c>previous_at</c> (fewer than two runs)
    /// reads as current.
    /// </summary>
    public const string IsCurrentSql = "l.collection_time > COALESCE(cw.previous_at, '-infinity'::timestamp)";
}
