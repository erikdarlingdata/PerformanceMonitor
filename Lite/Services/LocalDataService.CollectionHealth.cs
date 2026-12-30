/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>Re-probe at most this often per server (#4226): the scan is slow enough to memoize against a 30 s floor on
    /// the auto-refresh timer (<c>ServerTab.AutoRefreshSecondsForIndex</c>). A benignly racy TTL, as Darling's
    /// <c>GetFleetCollectionHealthByServerAsync</c> uses, not a lock: a refresh racing a cold entry may run the scan twice.</summary>
    private static readonly TimeSpan PermissionDeniedCountMemoLifetime = TimeSpan.FromSeconds(20);

    /// <summary>The clock the memo's age is read from. A test sets it.</summary>
    internal Func<DateTime> PermissionDeniedMemoUtcNow { get; set; } = () => DateTime.UtcNow;

    private readonly Dictionary<int, (List<string> Collectors, DateTime AtUtc)> _permissionDeniedCollectorsByServer = new();

    /// <summary>
    /// #1591, #7241: the header count of collectors refused since their last success
    /// (<see cref="CollectorHealthClassifier.DeniedSinceLastSuccess"/>). Any ERROR excludes one. A narrow memoized read so it
    /// shows from any tab. <paramref name="isEngineGated"/> names collectors this engine does not run, which are not counted.
    /// </summary>
    public async Task<int> GetPermissionDeniedCollectorCountAsync(int serverId, Func<string, bool>? isEngineGated = null)
    {
        if (!_permissionDeniedCollectorsByServer.TryGetValue(serverId, out var cached) ||
            PermissionDeniedMemoUtcNow() - cached.AtUtc >= PermissionDeniedCountMemoLifetime)
        {
            var collectors = await ReadDeniedSinceLastSuccessCollectorsAsync(serverId);
            cached = (collectors, PermissionDeniedMemoUtcNow());
            _permissionDeniedCollectorsByServer[serverId] = cached;
        }

        return isEngineGated is null ? cached.Collectors.Count : cached.Collectors.Count(name => !isEngineGated(name));
    }

    private async Task<List<string>> ReadDeniedSinceLastSuccessCollectorsAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT
    collector_name,
    COUNT(*) FILTER (WHERE status = 'PERMISSIONS') AS permission_denied_count,
    COUNT(*) FILTER (WHERE status = 'ERROR') AS error_count,
    MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
    MAX(CASE WHEN status = 'PERMISSIONS' THEN collection_time END) AS last_denied_time
FROM v_collection_log
WHERE server_id = $1
AND   collection_time >= $2
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
GROUP BY collector_name
HAVING COUNT(*) FILTER (WHERE status = 'PERMISSIONS') > 0";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        /* #8533: the Collection Health window, so this covers the same days as the rows beside it. */
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days) });

        var denied = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var lastSuccess = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);
            var lastDenied = reader.IsDBNull(4) ? (DateTime?)null : reader.GetDateTime(4);
            if (CollectorHealthClassifier.DeniedSinceLastSuccess(
                    Convert.ToInt64(reader.GetValue(1)), Convert.ToInt64(reader.GetValue(2)), lastSuccess, lastDenied))
            {
                denied.Add(reader.GetString(0));
            }
        }

        return denied;
    }

    /// <summary>
    /// The 7-day per-collector aggregate behind the Collection Health grid. A named constant so <c>Lite.Tests</c> can pin its
    /// shape by reference (#2926). Byte-parity with Darling's <c>CollectionHealthSql</c> is the contract: both MCP surfaces
    /// read this result set positionally.
    /// </summary>
    internal const string CollectionHealthSql = $@"
WITH health AS
(
    SELECT
        collector_name,
        COUNT(*) AS total_runs,
        -- #2926: SUCCESS excludes an abandonment that predates #2803, so the Success column beside
        -- Abandoned cannot count the same run twice. Post-#2803 rows need no exclusion - ABANDONED
        -- is not SUCCESS - and an ordinary empty run stays counted, which is what the COALESCE in
        -- the shared predicate is for: NULL under this NOT would have dropped it.
        SUM(CASE WHEN status = 'SUCCESS'
                  AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
                 THEN 1 ELSE 0 END) AS success_count,
        SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_count,
        AVG(duration_ms) AS avg_duration_ms,
        -- #2460: the mean above describes a collector whose runs all cost about the same, and says
        -- nothing true about one whose runs come in two sizes. query_store on a dense shard reported a
        -- 13,834 ms average over 1,155 runs where 958 of them yielded nothing and cost ~36 ms, which
        -- puts the other 197 at ~80,900 ms EACH — each one on its own larger than the whole 60,000 ms
        -- sweep budget. duration_ms has been written per run since the table existed; nothing had ever
        -- read it as anything but a mean.
        --
        -- p95 rather than the max for the number a decision is made from: a max is one run, so a single
        -- pathological cycle would make a collector look permanently terrible for the rest of the
        -- window. p95 also scales itself to the sample — over 3,500 runs it discards the one bad cycle,
        -- and over the six runs a daily collector gets in a week it lands on the max, which is right,
        -- because with six samples there is no outlier anyone can afford to throw away. DISC rather
        -- than CONT so the answer is a duration some run actually took instead of an interpolation
        -- between the two modes, which would be a number describing no run at all — the exact defect
        -- this column exists to end. Both engines ignore NULL duration_ms here, as AVG already does.
        MAX(duration_ms) AS max_duration_ms,
        PERCENTILE_DISC(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p95_duration_ms,
        -- SKIPPED counts as a healthy run (dedup / version-gated collectors no-op without being stale)
        MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
        MAX(collection_time) AS last_run_time,
        -- The newest failure OUTRIGHT, text or not: when did this last FAIL is about the run, not the
        -- message. It can only name a different row than last_error if a failure was written with no text.
        -- #3240: EXTENSION_MISSING is in the exemplar set for twin-parity with Darling's reads — its stored
        -- sentence IS the remedy there. Lite's SQL Server collectors never write the status, so on this SKU
        -- the branch is inert.
        MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING') THEN collection_time END) AS last_error_time,
        SUM(CASE WHEN status = 'PERMISSIONS' THEN 1 ELSE 0 END) AS permission_denied_count,
        -- YIELDED = the 1s LOCK_TIMEOUT guard fired (#1805): deliberate, benign for collection,
        -- counted apart from errors because clustering here is a signal about the TARGET's lock
        -- contention rather than a monitoring fault.
        SUM(CASE WHEN status = 'YIELDED' THEN 1 ELSE 0 END) AS yield_count,
        -- #1837: how many of the window's runs carried a note (an enumeration that yielded 0 items, items
        -- whose enumeration probe failed). Gated on SUCCESS specifically, rather than on every non-failure
        -- status: the runners attach a note only to the SUCCESS write, and the looser complement would drag
        -- SESSION_MISSING and CANCELLED messages into a column whose whole claim is that it is NOT an
        -- error. note_count = total_runs is the persistently-empty signal the operator is actually looking
        -- for: EVERY run this week came back with nothing. Display text only: no band, no count, no
        -- threshold reads it, and a legitimately empty target (no user databases, no AGs) stays HEALTHY.
        COUNT(CASE WHEN status = 'SUCCESS' THEN error_message END) AS note_count,
        -- #2804: runs the #2673 wall-clock budget abandoned. APPENDED, never inserted — this result set
        -- is read positionally and Darling's CollectionHealthSql mirrors these ordinals, so a mid-list
        -- insert would silently re-map every later column in whichever surface was not edited with it.
        --
        -- #2926: keyed on the ROW, not on the status alone. collection_log is append-only, so a
        -- window can still hold cycles written before #2803 gave abandonment its own status:
        -- status = 'SUCCESS' beside rows_collected = 0 and the budget note. Counted by status
        -- alone this read 0 for them, and the collector banded HEALTHY while losing cycles - a
        -- filter correct against current writes and silently wrong against older ones, failing in
        -- the reassuring direction. The pattern is one LIKE because the budget is INTERPOLATED and
        -- the shipped values differ (120 s for procedure_stats/query_stats/plan_correction, 600 s
        -- for query_store), so equality against one rendered sentence matches one collector.
        SUM(CASE WHEN {EnumeratedCollectorDriver.AbandonedRunPredicateSql}
                 THEN 1 ELSE 0 END) AS abandoned_count,
        -- #3010: the newest DENIAL on its own, which is what dates the last_error slot below.
        -- last_error_time cannot stand in for it -- that column is a MAX over ERROR and PERMISSIONS
        -- together, so on a collector carrying both it hands a reader an error's instant and lets them
        -- call it a denial. Compared against last_success_time this separates a collector still being
        -- refused from one whose refusals all predate a later success. APPENDED, and Darling's
        -- CollectionHealthSql mirrors the ordinal, because both are read positionally.
        MAX(CASE WHEN status = 'PERMISSIONS' THEN collection_time END) AS last_denied_time,
        -- #3017: what the spend BOUGHT. Every other statistic on a health row describes cost -- total_runs,
        -- the three durations, and the sweep-pressure roll-up built from them -- and the rows figure lived
        -- on a different tool over a different (hourly, fleet-wide) series, so correlating spend against
        -- output was a join a reader had to know to make. Read from THIS query's own window so cost and
        -- output cannot describe different runs, the same reason #3010's two instants come out of one
        -- aggregate. COALESCE so a zero is unambiguous at the store: without it a collector whose every
        -- rows_collected is NULL returns NULL, which a reader would have to guess between not-measured and
        -- stored-nothing, and the whole point is that the second becomes a fact rather than an absence.
        -- APPENDED, and Darling's CollectionHealthSql mirrors both ordinals, because both are read
        -- positionally.
        COALESCE(SUM(rows_collected), 0) AS rows_stored,
        -- The denominator's partner, and the honest half of a cost/output pair: 12 rows over 3 of 79,333
        -- runs is a different collector from 12 rows over all of them. get_pg_blocking already reports
        -- captures_with_blocking beside captures_total off this same rows_collected > 0 test.
        SUM(CASE WHEN rows_collected > 0 THEN 1 ELSE 0 END) AS runs_with_rows,
        -- #3240: runs skipped because a PostgreSQL extension the collector DECLARES is not installed — the
        -- EXTENSION_MISSING status Darling's fault mapper split out of PERMISSIONS. Lite's SQL Server
        -- collectors never write it, so this counts 0 on this SKU; selected anyway because the two health
        -- reads are ordinal twins and the shared classifier takes the count. APPENDED, read positionally.
        SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END) AS extension_missing_count,
        -- #3754: runs whose XE session was missing or could not be created - Darling's SESSION_MISSING
        -- status. Lite never writes it: its long-query XE reader swallows a permission-denied session read to
        -- zero rows, and an ensure failure (and, since #4731, a blocked-process or deadlock read failure)
        -- classifies PERMISSIONS / ERROR through XeSessionEnsureException,
        -- so this counts 0 on this SKU; selected anyway because the two health reads are ordinal twins and
        -- the shared output finding takes the count beside error_count as the runs that could not read.
        -- Counted apart from error_count on purpose - it is not fed to the band. APPENDED, read positionally.
        SUM(CASE WHEN status = 'SESSION_MISSING' THEN 1 ELSE 0 END) AS session_missing_count,
        -- #3819: the instant the current skip streak began AFTER: the newest run that was NOT a named skip.
        -- The vocabulary is interpolated from CollectorRuntimePrecondition, which is where each of those
        -- statuses is declared, so this cannot ask about three of four after a fourth is split out. A NULL
        -- status counts as non-skip: it is not one of the declared skip words, and reading it as one would
        -- let an unwritten status manufacture a streak.
        MAX(CASE WHEN status IS NULL
                  OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
                 THEN collection_time END) AS last_non_skip_time,
        -- The newest run that stored anything. Off the same rows_collected > 0 test as runs_with_rows above,
        -- so productive means one thing on this row. Compared against last_non_skip_time it says the
        -- productivity sits BEFORE the streak rather than inside it, which is the ORDER that makes this a
        -- regression rather than two unrelated facts.
        MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time,
        -- #5646: the success flags of the NEWEST three runs, newest first (the recovery rule's input). max_by with a
        -- count is a top-3 aggregate: DuckDB keeps three rows while it makes the pass this CTE already makes, so
        -- it neither sorts the window (the cost #5371 removed) nor reads it a second time. The order is the full
        -- timestamp (DuckDB keeps microseconds), then log_id, the unique id, compared as one struct (field by
        -- field), so two runs at the same instant are ordered the same way every time. The success test is
        -- success_count's own (SUCCESS, not an abandoned cycle) over the rows total_runs counts. Fewer than three
        -- runs leave the list short, and the CASE below reads the missing flags as not-success.
        max_by(CASE WHEN status = 'SUCCESS'
                     AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
                    THEN 1 ELSE 0 END,
               struct_pack(t := collection_time, i := log_id), 3) AS recent_flags,
        -- #5371: the instants the keyed lookups below read at. The statement used to rank every run of the
        -- window four times (ROW_NUMBER over each collector, sorted on collection_time and a VARCHAR) to
        -- reach the newest row of four classes; that sorts the whole window. These are plain aggregates, so
        -- the single pass over the window needs no sort, and each lookup then reads only the rows AT one
        -- instant. Twins Darling's CollectionHealthSql (#4955), except the lookups here are aggregates
        -- rather than ORDER BY ... LIMIT 1, which DuckDB plans as a ROW_NUMBER window of its own.
        MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
                  AND error_message IS NOT NULL
                 THEN collection_time END) AS last_failure_text_time,
        MAX(CASE WHEN status = 'SUCCESS' AND error_message IS NOT NULL THEN collection_time END) AS last_note_time,
        MAX(slowest_item_ms) AS dearest_item_ms,
        -- #3885: the newest run that BREAKS the zero-row-success streak, and the status the first of them
        -- carries at that instant (the greater status sorts first at an exact tie, as it always did). The
        -- abandonment exclusion is success_count's own (#2926): a pre-#2803 abandoned cycle is stored as
        -- SUCCESS with zero rows plus the budget note, which is data LOSS rather than a source that went
        -- quiet. status is NOT NULL in the table, so the arg_max below never skips a row on a NULL argument.
        MAX(CASE WHEN NOT (status = 'SUCCESS'
                           AND COALESCE(rows_collected, 0) = 0
                           AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})
                 THEN collection_time END) AS last_streak_break_time,
        arg_max(status, (collection_time, status))
            FILTER (WHERE NOT (status = 'SUCCESS'
                               AND COALESCE(rows_collected, 0) = 0
                               AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})) AS last_streak_break_status
    FROM v_collection_log
    WHERE server_id = $1
    AND   collection_time >= $2
    -- #5643: the loop's skipped-slots row is not a collector run; as a collector it would show a row here and its
    -- SKIPPED status would count as a healthy run (last_success_time).
    AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
    GROUP BY collector_name
)
SELECT
    h.collector_name,
    h.total_runs,
    h.success_count,
    h.error_count,
    h.avg_duration_ms,
    h.max_duration_ms,
    h.p95_duration_ms,
    h.last_success_time,
    h.last_run_time,
    -- #1855: the message from the NEWEST failing run, not MAX()'s lexicographically greatest one: the
    -- failing rows AT the newest failing-with-text instant, the greater message first at an exact tie
    -- (error_message DESC, which breaks it identically on DuckDB and Postgres where binary-vs-locale
    -- collation would not). A failure written with no text is not a candidate, so no such run means
    -- no row and a NULL here - and a SUCCESS row's note can never surface as a fake last error.
    failed.error_message AS last_error,
    h.last_error_time,
    h.permission_denied_count,
    h.yield_count,
    -- The newest SUCCESS run that carried a note (the same instant-then-greater-message rule). Text
    -- does not sort like the number #1837's probe note carries: 12 item(s) sorts below 9 item(s), so
    -- collection_time settles it and the message only breaks an exact-timestamp tie.
    noted.error_message AS last_note,
    h.note_count,
    -- #1852: the one thing that makes a persistently-empty enumeration interesting — does this target
    -- actually HAVE user databases? Zero items on a server with none is legitimate and stays quiet;
    -- zero items on a server that HAS them is a login that cannot enter any, or a filter that
    -- swallowed everything. database_size_stats rather than database_config for three reasons: it runs
    -- on the scheduled loop (60 min) where database_config is on-load and can age past this window on
    -- a long-running install; it is indexed on (server_id, collection_time) where database_config has
    -- no index at all; and it reads sys.master_files, so it still sees databases the monitoring login
    -- cannot ENTER — which is exactly the case being diagnosed. database_id > 4 excludes the system
    -- databases, tempdb included: the size collector takes every ONLINE database, so a bare row check
    -- would be true on every server alive. A NULL database_id is an Azure sibling row (#2643/#3262):
    -- sys.resource_stats carries no id, and it bills only USER databases, so those rows are inventory
    -- too — without the IS NULL arm a master-connected Azure target with fifty user databases would
    -- read as having none.
    --
    -- The inventory window is the health read's OWN ($2) — no second parameter, and an inventory that
    -- aged out says nothing rather than something stale. Uncorrelated, so both engines evaluate it
    -- once per query (a Postgres InitPlan) instead of per row, and it needs no GROUP BY entry and no
    -- join. Feeds display text only, through the shared formatter; the banding never sees it.
    CASE
        WHEN EXISTS
             (
                 SELECT 1
                 FROM v_database_size_stats
                 WHERE server_id = $1
                 AND   collection_time >= $2
                 AND   (database_id > 4 OR database_id IS NULL)
             )
        THEN 1
        ELSE 0
    END AS has_user_databases,
    -- #2472: the per-database fan-out, described for ONE run — the dearest one in the window. Five
    -- collectors run once per database and the run writes a single blended duration_ms, so eight
    -- databases at 10.1s and one at 62s beside seven at 2.7s are the same 80,900 ms and want
    -- opposite fixes. (No double quotes anywhere in this string: it is a verbatim literal, where a
    -- lone quote ends it.) The four parts compose into slowest_item_ms * fanout_items /
    -- slowest_run_duration_ms, which is 1.0 for an even fan-out and 6.1 for the dominated example.
    -- All four come from the SAME row (one struct out of one lookup): parts taken from different runs
    -- would compose into a ratio describing no run that ever happened. Ranked on slowest_item_ms rather
    -- than duration_ms because the question is which database is expensive, not which cycle was.
    -- A collector that never fans out has no dearest item, and the lookup then reads the NEWEST run,
    -- which is where the rank this replaces fell through: fanout_items and slowest_item are that run's
    -- own (NULL for a collector that never fans out, which is most of them), slowest_item_ms is NULL, and
    -- slowest_run_duration_ms is that run's duration. Twins Darling's read.
    CASE WHEN h.dearest_item_ms IS NULL THEN newest.pick.fanout_item_count ELSE dearest.pick.fanout_item_count END AS fanout_items,
    CASE WHEN h.dearest_item_ms IS NULL THEN newest.pick.slowest_item ELSE dearest.pick.slowest_item END AS slowest_item,
    CASE WHEN h.dearest_item_ms IS NULL THEN newest.pick.slowest_item_ms ELSE dearest.pick.slowest_item_ms END AS slowest_item_ms,
    CASE WHEN h.dearest_item_ms IS NULL THEN newest.pick.duration_ms ELSE dearest.pick.duration_ms END AS slowest_run_duration_ms,
    h.abandoned_count,
    h.last_denied_time,
    h.rows_stored,
    h.runs_with_rows,
    h.extension_missing_count,
    h.session_missing_count,
    -- #3819: current_status is what the collector is reporting NOW, for the finding's prose. Taken from
    -- the NEWEST run rather than as a MAX over the skip rows: MAX is lexicographic, so on a streak whose
    -- status changed it would name whichever word sorts highest instead of the one being reported.
    -- status DESC only breaks an exact-timestamp tie, and breaks it identically on DuckDB and Postgres.
    newest.pick.status AS current_status,
    h.last_non_skip_time,
    h.last_productive_time,
    -- #3885: how many runs, counting back from the NEWEST, were SUCCESS with zero rows and nothing else.
    -- The second regression class, and the one #3819 could not see: it keys on a skip STATUS, and a
    -- collector whose source went away while its query stayed VALID records the most reassuring word the
    -- vocabulary has. Exact: the newest run that BREAKS the streak is found by the aggregate above, every
    -- run ahead of it is by construction a zero-row success, and the lookup COUNTS the runs after that
    -- instant (plus, at the instant itself, the ones whose status sorts ahead of the first breaker's).
    -- NULL (no run breaks it -- every run in the window is a zero-row success) falls back to the window's
    -- run count, which is that same count. A streak broken by an error, a denial, a skip or a productive
    -- run therefore reads 0 rather than reaching past it, because what this measures is the collector's
    -- CURRENT state and any of those is a different current state. APPENDED, read positionally.
    CASE WHEN h.last_streak_break_time IS NULL THEN h.total_runs ELSE streak.runs_ahead_of_break END AS trailing_zero_row_success_runs,
    -- #4748: the note the collector's NEWEST run left, which is not last_note above. last_note is the newest
    -- run that CARRIED a note, so a clean run after a partial-failure cycle still shows the
    -- older cycle's note there; the band must not read that, because the loss it names is not the
    -- collector's current state. The newest run of any status, and the SUCCESS gate matches last_note's
    -- (only the SUCCESS write carries a note). APPENDED, read positionally; Darling's twin carries it at
    -- the same ordinal.
    CASE WHEN newest.pick.status = 'SUCCESS' THEN newest.pick.error_message END AS latest_run_note,
    -- #5646: how many of the NEWEST runs in a row succeeded, counted to 3 and no further (the recovery rule's
    -- input). The window's runs ordered newest first on the FULL timestamp (DuckDB keeps microseconds), then
    -- log_id DESC, the unique id, so two runs at the same instant are ordered the same way every time. The
    -- success test is success_count's own (SUCCESS, not an abandoned cycle) over the rows total_runs counts.
    -- APPENDED, read positionally; Darling's twin carries it at the same ordinal.
    CASE WHEN h.recent_flags[1] = 1 AND h.recent_flags[2] = 1 AND h.recent_flags[3] = 1 THEN 3
         WHEN h.recent_flags[1] = 1 AND h.recent_flags[2] = 1 THEN 2
         WHEN h.recent_flags[1] = 1 THEN 1
         ELSE 0 END AS trailing_success_runs
FROM health h
-- #5371: the keyed lookups. Each reads ONE collector's rows at an instant the aggregate above already
-- found, so the scan of v_collection_log carries an equality on collection_time (the hot table's
-- (server_id, collection_time) index and the parquet row-group statistics both prune on it) instead of
-- ranking every run of the window. Every lookup is a plain aggregate: ORDER BY ... LIMIT 1 here would be
-- planned as a ROW_NUMBER window per lookup, which is the shape being removed. The window bound ($2) is
-- repeated on each so an archive file older than the window is skipped.
--
-- The newest run: the rows at the window's newest instant, the greater status first. arg_max skips a
-- NULL argument, so the columns travel as one struct: a NULL error_message on the winning row must stay
-- NULL rather than hand back another row's note, and every column comes from the SAME row. The fan-out
-- columns ride along because this row is also what a collector with no dearest item reports.
LEFT JOIN LATERAL
(
    SELECT arg_max(struct_pack(status := n.status,
                               error_message := n.error_message,
                               fanout_item_count := n.fanout_item_count,
                               slowest_item := n.slowest_item,
                               slowest_item_ms := n.slowest_item_ms,
                               duration_ms := n.duration_ms), n.status) AS pick
    FROM v_collection_log n
    WHERE n.server_id = $1
    AND   n.collector_name = h.collector_name
    AND   n.collection_time >= $2
    AND   n.collection_time = h.last_run_time
) newest ON TRUE
-- The newest failing run that carried text. No such run: the aggregate is NULL, and so is last_error.
LEFT JOIN LATERAL
(
    SELECT MAX(f.error_message) AS error_message
    FROM v_collection_log f
    WHERE f.server_id = $1
    AND   f.collector_name = h.collector_name
    AND   f.collection_time >= $2
    AND   f.collection_time = h.last_failure_text_time
    AND   f.status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
    AND   f.error_message IS NOT NULL
) failed ON TRUE
-- The newest SUCCESS run that carried a note.
LEFT JOIN LATERAL
(
    SELECT MAX(t.error_message) AS error_message
    FROM v_collection_log t
    WHERE t.server_id = $1
    AND   t.collector_name = h.collector_name
    AND   t.collection_time >= $2
    AND   t.collection_time = h.last_note_time
    AND   t.status = 'SUCCESS'
    AND   t.error_message IS NOT NULL
) noted ON TRUE
-- The run that carried the window's dearest item, the newest of any tied on it. A collector with no dearest
-- item reads nothing here (the outer CASE takes the newest run's columns instead).
LEFT JOIN LATERAL
(
    SELECT arg_max(struct_pack(fanout_item_count := d.fanout_item_count,
                               slowest_item := d.slowest_item,
                               slowest_item_ms := d.slowest_item_ms,
                               duration_ms := d.duration_ms), d.collection_time) AS pick
    FROM v_collection_log d
    WHERE d.server_id = $1
    AND   d.collector_name = h.collector_name
    AND   d.collection_time >= $2
    AND   h.dearest_item_ms IS NOT NULL
    AND   d.slowest_item_ms = h.dearest_item_ms
) dearest ON TRUE
-- The runs ahead of the newest streak break, in the order the old rank used: collection_time, then the
-- greater status first. Every run ahead of the first breaker is a non-breaker, so the count needs no
-- re-test of the breaker predicate. A non-breaker that shares BOTH its instant and its status with the
-- first breaker has no defined order against it (the rank this replaces ordered such a pair arbitrarily)
-- and is counted as behind it. With no break the aggregate's instant is NULL and nothing is read.
LEFT JOIN LATERAL
(
    SELECT COUNT(*) AS runs_ahead_of_break
    FROM v_collection_log s
    WHERE s.server_id = $1
    AND   s.collector_name = h.collector_name
    AND   s.collection_time >= $2
    AND   h.last_streak_break_time IS NOT NULL
    AND   (s.collection_time > h.last_streak_break_time
           OR (s.collection_time = h.last_streak_break_time
               AND s.status > h.last_streak_break_status))
) streak ON TRUE
ORDER BY h.collector_name";

    /// <summary>How long a memoized Collection Health result is reused when the caller names no lifetime (#5371). The tab
    /// names the auto-refresh interval it is on (30, 60 or 300 seconds). The window is a fixed seven days, so the toolbar's
    /// range does not enter the key.</summary>
    internal static readonly TimeSpan CollectionHealthMemoLifetime = TimeSpan.FromSeconds(30);

    private readonly object _collectionHealthMemoGate = new();
    /* StartedAtUtc is when the read that produced the rows BEGAN, not when it finished: a read that took 20 seconds must not
       count as a 20-second-younger answer, or a timer tick one interval after it started would still find it fresh. */
    private readonly Dictionary<int, (List<CollectorHealthRow> Rows, DateTime StartedAtUtc)> _collectionHealthMemo = new();
    private long _collectionHealthMemoGeneration;

    /// <summary>Replaces the Health statement for ONE service instance. A test's seam (#5371): the cancellation tests need a
    /// statement that runs for seconds, which the real aggregate over a test-sized store never does. Production leaves it null.</summary>
    internal string? CollectionHealthSqlOverride { get; set; }

    /// <summary>The clock the memo ages by. A test's seam; production reads the wall clock.</summary>
    internal Func<DateTime> CollectionHealthMemoClock { get; set; } = () => DateTime.UtcNow;

    /// <summary>Where a slow Collection Health or Collection Log read's phase line goes (and a cancelled read's one line).
    /// Null is the profiler's own log; a test's seam.</summary>
    internal Action<string, double, string>? CollectionHealthPhaseSink { get; set; }

    /// <summary>
    /// Drops every memoized Collection Health result (#5371). The auto-refresh tick calls it before a read, so a tick at any
    /// refresh setting, a manual refresh, or a range or filter change reads fresh data. The memo absorbs only a second
    /// request inside one interval from another trigger (a tab switch, a replay). A read that began before the call does
    /// not store its result: its generation is stale.
    /// </summary>
    internal void InvalidateCollectionHealthMemo()
    {
        lock (_collectionHealthMemoGate)
        {
            _collectionHealthMemo.Clear();
            _collectionHealthMemoGeneration++;
        }
    }

    /// <summary>
    /// Collection health per collector for a server. Cancellable (#5371) through the lock wait, open, execute and drain.
    /// <paramref name="allowMemo"/> reuses a result for <paramref name="memoLifetime"/> from when its read started, per
    /// server. Callers get copies, and a hit re-applies current frequencies (<see cref="ApplyScheduledFrequencies"/>).
    /// </summary>
    public async Task<List<CollectorHealthRow>> GetCollectionHealthAsync(int serverId, bool allowMemo = false, TimeSpan? memoLifetime = null, CancellationToken cancellationToken = default)
    {
        /* #11847: a read that fills the memo answers the next caller too, so it takes only the token it was handed, never a refresh
           pass's scope: a stop that is not the caller's own could leave a partial result (a swallowed read-source or quiet-gaps
           read) in the memo. The tab hands its pass token, which cancels the read and stores nothing. */
        if (allowMemo)
        {
            ReadScope.Clear();
        }

        cancellationToken.ThrowIfCancellationRequested();

        long generation;
        List<CollectorHealthRow>? memoCopies = null;
        var startedAtUtc = CollectionHealthMemoClock();
        lock (_collectionHealthMemoGate)
        {
            generation = _collectionHealthMemoGeneration;
            if (allowMemo
                && _collectionHealthMemo.TryGetValue(serverId, out var memo)
                && startedAtUtc - memo.StartedAtUtc < (memoLifetime ?? CollectionHealthMemoLifetime))
            {
                memoCopies = memo.Rows.ConvertAll(row => row.Copy());
            }
        }

        if (memoCopies is not null)
        {
            /* The schedule is never memoized: it is a pure lookup, so a hit stamps the cadence in force now. */
            ApplyScheduledFrequencies(memoCopies, serverId, CollectorFrequencyMinutes);
            ApplyScheduledEnabled(memoCopies, serverId, CollectorEnabled);
            return memoCopies;
        }

        var items = await TimedReadAsync("GetCollectionHealthAsync", timer => ReadCollectionHealthAsync(serverId, timer, cancellationToken));
        await ApplyReadSourceAsync(items, serverId, cancellationToken);
        await ApplyObservedQuietGapsAsync(items, serverId, cancellationToken);

        if (allowMemo)
        {
            lock (_collectionHealthMemoGate)
            {
                if (generation == _collectionHealthMemoGeneration)
                {
                    _collectionHealthMemo[serverId] = (items.ConvertAll(row => row.Copy()), startedAtUtc);
                }
            }
        }

        return items;
    }

    /// <summary>
    /// #13491: the newest run (any status), the newest success and the newest run that was not cancelled (#14060) of each named
    /// collector, however old. A collector the log does not hold has no entry.
    /// </summary>
    public async Task<Dictionary<string, (DateTime LastRun, DateTime? LastSuccess, DateTime? LastFinished)>> GetCollectorLastRunsAsync(
        int serverId, IReadOnlyList<string> collectors, CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<string, (DateTime, DateTime?, DateTime?)>(StringComparer.OrdinalIgnoreCase);
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT collector_name, MAX(collection_time), MAX(collection_time) FILTER (WHERE status IN ('SUCCESS', 'SKIPPED')),
    MAX(collection_time) FILTER (WHERE status <> '{RemoteCollectorService.CancelledStatus}')
FROM v_collection_log
WHERE server_id = $1
AND   collector_name IN ({string.Join(", ", collectors.Select((_, i) => "$" + (i + 2)))})
GROUP BY collector_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        foreach (var name in collectors)
        {
            command.Parameters.Add(new DuckDBParameter { Value = name });
        }

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            result[reader.GetString(0)] = (
                reader.GetDateTime(1), reader.IsDBNull(2) ? null : reader.GetDateTime(2), reader.IsDBNull(3) ? null : reader.GetDateTime(3));
        }

        return result;
    }

    /// <summary>
    /// #6254: the newest Query Store run's <c>read_source</c> in the trailing 7 days. The newest run, not the newest with one,
    /// so turning the replica setting off clears it.
    /// </summary>
    internal const string CollectionHealthReadSourceSql = @"
SELECT read_source
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #6254: stamps the Query Store row with <see cref="CollectionHealthReadSourceSql"/>'s value before the rows are
    /// memoized. A failed read leaves the rows unstamped. A cancellation is not swallowed.
    /// </summary>
    private async Task ApplyReadSourceAsync(List<CollectorHealthRow> rows, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = CollectionHealthReadSourceSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            /* #8533: the Collection Health window, shared by every read of these rows and by the sentence that words it. */
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days) });
            ApplyReadSource(rows, await command.ExecuteScalarAsync(cancellationToken) as string);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("CollectionHealth", $"#6254 collection health could not read the Query Store read source for server {serverId}; it is shown without one: {ex.GetType().Name}");
        }
    }

    /// <summary>
    /// #7242: gaps between the runs of the trailing zero-row streak, for rows the activity quiet bar decides
    /// (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>). $1 server id, $2 window start, then collector names.
    /// No interval is in the gaps, so rows can be memoized.
    /// </summary>
    internal static string ObservedQuietGapsSql(int collectorCount)
    {
        var names = string.Join(", ", Enumerable.Range(3, collectorCount).Select(i => "$" + i));
        var floor = ObservedQuietGaps.GapFloorMinutes.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return $@"
WITH w AS
(
    SELECT collector_name,
           collection_time,
           (status = 'SUCCESS' AND COALESCE(rows_collected, 0) = 0
            AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}) AS is_zero_row_success
    FROM v_collection_log
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collector_name IN ({names})
),
b AS
(
    SELECT collector_name,
           MAX(collection_time) FILTER (WHERE NOT is_zero_row_success) AS break_time
    FROM w
    GROUP BY collector_name
),
s AS
(
    SELECT w.collector_name,
           w.collection_time,
           b.break_time
    FROM w
    JOIN b ON b.collector_name = w.collector_name
    WHERE w.collection_time > b.break_time
),
g AS
(
    SELECT collector_name,
           date_diff('microsecond', COALESCE(LAG(collection_time) OVER (PARTITION BY collector_name ORDER BY collection_time), break_time), collection_time)::DOUBLE / 60000000.0 AS gap_minutes
    FROM s
)
SELECT collector_name,
       COUNT(*) AS runs,
       COALESCE(SUM(gap_minutes) FILTER (WHERE gap_minutes <= {floor}), 0) AS short_minutes,
       string_agg(CAST(gap_minutes AS VARCHAR), ',') FILTER (WHERE gap_minutes > {floor}) AS long_gaps
FROM g
GROUP BY collector_name";
    }

    /// <summary>
    /// #7242: stamps <see cref="CollectorHealthRow.ObservedQuietGaps"/> on the rows the activity quiet bar decides, before
    /// the rows are memoized. A failed read leaves them unstamped, which falls back to runs times the interval. A
    /// cancellation is not swallowed.
    /// </summary>
    private async Task ApplyObservedQuietGapsAsync(List<CollectorHealthRow> rows, int serverId, CancellationToken cancellationToken)
    {
        var nowUtc = DateTime.UtcNow;
        var needing = rows
            .Where(r => CollectorHealthClassifier.NeedsObservedQuietRuns(r.CollectorName, r.LastProductiveTime, nowUtc))
            .ToList();
        if (needing.Count == 0)
        {
            return;
        }

        try
        {
            using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = ObservedQuietGapsSql(needing.Count);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            /* #8533: the Collection Health window, shared by every read of these rows and by the sentence that words it. */
            command.Parameters.Add(new DuckDBParameter { Value = nowUtc.AddDays(-CollectionHealthWindow.Days) });
            foreach (var row in needing)
            {
                command.Parameters.Add(new DuckDBParameter { Value = row.CollectorName });
            }

            var gapsByCollector = new Dictionary<string, ObservedQuietGaps>(StringComparer.Ordinal);
            using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    var longGaps = reader.IsDBNull(3)
                        ? new List<double>()
                        : reader.GetString(3).Split(',').Select(g => double.Parse(g, System.Globalization.CultureInfo.InvariantCulture)).ToList();
                    gapsByCollector[reader.GetString(0)] = new ObservedQuietGaps(
                        ToInt64(reader.GetValue(1)), Convert.ToDouble(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture), longGaps);
                }
            }

            foreach (var row in needing)
            {
                if (gapsByCollector.TryGetValue(row.CollectorName, out var gaps))
                {
                    row.ObservedQuietGaps = gaps;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("CollectionHealth", $"#7242 collection health could not read the quiet streak's gaps for server {serverId}; the quiet bar uses runs times the interval: {ex.GetType().Name}");
        }
    }

    /// <summary>#6254: puts <paramref name="readSource"/> on the <c>query_store</c> row. Blank or null changes nothing. Pure, so a test needs no store.</summary>
    internal static void ApplyReadSource(IEnumerable<CollectorHealthRow> rows, string? readSource)
    {
        if (string.IsNullOrWhiteSpace(readSource))
        {
            return;
        }

        foreach (var row in rows)
        {
            if (string.Equals(row.CollectorName, "query_store", StringComparison.Ordinal))
            {
                row.ReadSource = readSource;
            }
        }
    }

    private async Task<T> TimedReadAsync<T>(string readName, Func<ReadPhaseTimer, Task<T>> read)
    {
        var timer = new ReadPhaseTimer();
        var cancelled = false;
        try
        {
            return await read(timer);
        }
        catch (OperationCanceledException)
        {
            cancelled = true;
            throw;
        }
        finally
        {
            timer.Report(readName, CollectionHealthPhaseSink, cancelled);
        }
    }

    private async Task<List<CollectorHealthRow>> ReadCollectionHealthAsync(int serverId, ReadPhaseTimer timer, CancellationToken cancellationToken)
    {
        using var connection = await OpenConnectionAsync(timer, cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = CollectionHealthSqlOverride ?? CollectionHealthSql;

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        /* #8533: the Collection Health window, shared by every read of these rows and by the sentence that words it. */
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days) });

        var items = new List<CollectorHealthRow>();
        System.Data.Common.DbDataReader reader;
        /* No separate prepare step: DuckDB.NET's Prepare() parses and binds nothing, so the bind and plan cost lands here. */
        using (timer.Measure(ReadPhaseTimer.Execute))
        {
            reader = await command.ExecuteReaderAsync(cancellationToken);
        }
        using var readerScope = reader;
        using var rowReadScope = timer.Measure(ReadPhaseTimer.RowRead);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CollectorHealthRow
            {
                CollectorName = reader.GetString(0),
                TotalRuns = reader.IsDBNull(1) ? 0 : ToInt64(reader.GetValue(1)),
                SuccessCount = reader.IsDBNull(2) ? 0 : ToInt64(reader.GetValue(2)),
                ErrorCount = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                MaxDurationMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                P95DurationMs = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                LastSuccessTime = reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                LastRunTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                LastError = reader.IsDBNull(9) ? null : reader.GetString(9),
                LastErrorTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                PermissionDeniedCount = reader.IsDBNull(11) ? 0 : ToInt64(reader.GetValue(11)),
                YieldCount = reader.IsDBNull(12) ? 0 : ToInt64(reader.GetValue(12)),
                LastNote = reader.IsDBNull(13) ? null : reader.GetString(13),
                NoteCount = reader.IsDBNull(14) ? 0 : ToInt64(reader.GetValue(14)),
                TargetHasUserDatabases = !reader.IsDBNull(15) && ToInt64(reader.GetValue(15)) != 0,
                /* Ordinals are positional and these four were APPENDED (#2472) — never inserted. */
                FanoutItems = reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16)),
                SlowestItem = reader.IsDBNull(17) ? null : reader.GetString(17),
                SlowestItemMs = reader.IsDBNull(18) ? null : Convert.ToInt32(reader.GetValue(18)),
                SlowestRunDurationMs = reader.IsDBNull(19) ? null : Convert.ToInt32(reader.GetValue(19)),
                /* Appended (#2804), for the same reason the four above were. */
                AbandonedCount = reader.IsDBNull(20) ? 0 : ToInt64(reader.GetValue(20)),
                /* Appended (#3010), for the same reason every column before it was. */
                LastDeniedTime = reader.IsDBNull(21) ? null : reader.GetDateTime(21),
                /* Appended (#3017), for the same reason every column before it was. ToInt64 rather than
                   Convert: DuckDB widens SUM over an INTEGER column to HUGEINT, which arrives as a
                   BigInteger and which Convert.ToInt64 cannot take. */
                RowsStored = reader.IsDBNull(22) ? 0 : ToInt64(reader.GetValue(22)),
                RunsWithRows = reader.IsDBNull(23) ? 0 : ToInt64(reader.GetValue(23)),
                /* Appended (#3240), for the same reason every column before it was. Always 0 on this
                   SKU — SQL Server collectors never write EXTENSION_MISSING. */
                ExtensionMissingCount = reader.IsDBNull(24) ? 0 : ToInt64(reader.GetValue(24)),
                /* Appended (#3754), for the same reason every column before it was. */
                SessionMissingCount = reader.IsDBNull(25) ? 0 : ToInt64(reader.GetValue(25)),
                /* Appended (#3819), for the same reason every column before it was. */
                CurrentStatus = reader.IsDBNull(26) ? null : reader.GetString(26),
                LastNonSkipTime = reader.IsDBNull(27) ? null : reader.GetDateTime(27),
                LastProductiveTime = reader.IsDBNull(28) ? null : reader.GetDateTime(28),
                /* Appended (#3885), for the same reason every column before it was. ToInt64 rather than
                   Convert, like RowsStored above: DuckDB widens the COUNT(*) fallback to HUGEINT, which
                   arrives as a BigInteger that Convert.ToInt64 cannot take. */
                TrailingZeroRowSuccessRuns = reader.IsDBNull(29) ? 0 : ToInt64(reader.GetValue(29)),
                /* Appended (#4748), for the same reason every column before it was. */
                LatestRunNote = reader.IsDBNull(30) ? null : reader.GetString(30),
                /* Appended (#5646): the newest runs' success streak, the band's recovery input. */
                TrailingSuccessRuns = reader.IsDBNull(31) ? 0 : ToInt64(reader.GetValue(31))
            });
        }

        ApplyScheduledFrequencies(items, serverId, CollectorFrequencyMinutes);
        ApplyScheduledEnabled(items, serverId, CollectorEnabled);
        return items;
    }

    private Func<int, string, int?>? _collectorFrequencyMinutes;

    /// <summary>
    /// #4999: a server's effective interval per collector, keyed by storage server id. Null means no schedule store, so rows
    /// keep the shipped cadence. An instance value wins, else <see cref="DefaultCollectorFrequencyMinutes"/> (the Collection
    /// Health tab is never handed a resolver).
    /// </summary>
    internal Func<int, string, int?>? CollectorFrequencyMinutes
    {
        get => _collectorFrequencyMinutes ?? DefaultCollectorFrequencyMinutes;
        set => _collectorFrequencyMinutes = value;
    }

    /// <summary>
    /// #4999: the schedule store's answer for every <see cref="LocalDataService"/> in the process, set once at startup. It is
    /// read where used, not copied at construction, so an instance built before it is set judges a collector by its schedule
    /// too. Null, as in a test, leaves every row on its shipped cadence. Process-wide, like
    /// <c>AnalysisService.SeparatelyMonitoredDatabasesProvider</c>, so a test that sets it runs alone.
    /// </summary>
    internal static Func<int, string, int?>? DefaultCollectorFrequencyMinutes { get; set; }

    private Func<int, string, bool?>? _collectorEnabled;

    /// <summary>
    /// #9139: whether one collector is switched on for a server (<c>ScheduleManager.IsCollectorEnabledForStorageServer</c>),
    /// keyed by the storage server id, or null for an unknown server or collector. Null means the schedule cannot say, which
    /// every reader takes as enabled. As <see cref="CollectorFrequencyMinutes"/>: an instance's own value wins, else
    /// <see cref="DefaultCollectorEnabled"/>.
    /// </summary>
    internal Func<int, string, bool?>? CollectorEnabled
    {
        get => _collectorEnabled ?? DefaultCollectorEnabled;
        set => _collectorEnabled = value;
    }

    /// <summary>
    /// #9139: the schedule store's enabled answer for every <see cref="LocalDataService"/> in the process, set once at startup
    /// beside <see cref="DefaultCollectorFrequencyMinutes"/>. Process-wide, so a test that sets it runs alone.
    /// </summary>
    internal static Func<int, string, bool?>? DefaultCollectorEnabled { get; set; }

    /// <summary>#13511: marks each row whose collector the schedule has switched off on <paramref name="serverId"/>.</summary>
    internal static void ApplyScheduledEnabled(
        IEnumerable<CollectorHealthRow> rows, int serverId, Func<int, string, bool?>? collectorEnabled)
    {
        foreach (var row in rows)
        {
            row.SwitchedOff = collectorEnabled?.Invoke(serverId, row.CollectorName) == false;
        }
    }

    /// <summary>
    /// #4999: stamps each catalog row with its scheduled interval, resolved as the scheduler does, so an on-load collector
    /// reads as its daily recapture. Unknown names are left unstamped.
    /// </summary>
    internal static void ApplyScheduledFrequencies(
        IEnumerable<CollectorHealthRow> rows, int serverId, Func<int, string, int?>? collectorFrequencyMinutes)
    {
        if (collectorFrequencyMinutes is null)
        {
            return;
        }

        foreach (var row in rows)
        {
            if (!CollectorScheduleDefaults.All.ContainsKey(row.CollectorName))
            {
                continue;
            }

            row.EffectiveFrequencyMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                CollectorScheduleDefaults.ResolveFrequencyMinutes(
                    row.CollectorName, collectorFrequencyMinutes(serverId, row.CollectorName), fleetOverride: null));
        }
    }

    /// <summary>
    /// Whether this server has ever recorded a collector run, ignoring any window.
    /// <para>"No runs in the last N hours" is true both of a quiet window and of a server that never collected, and those
    /// want opposite responses: widen the window, or find out why collection is not running. Darling's twin is
    /// <c>DarlingDataReader.HasAnyCollectionLogAsync</c> and the two must stay in step.</para>
    /// </summary>
    public async Task<bool> HasAnyCollectionLogAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = $@"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// The Collection Log grid's row cap (#4989): the default <c>maxRows</c> of <see cref="GetRecentCollectionLogAsync"/>.
    /// The grid's "Showing since" notice reads it too (<c>ServerTab.RefreshCappedGridBannerAsync</c>), so the read's
    /// <c>LIMIT</c> and the notice's cap are one value.
    /// </summary>
    public const int CollectionLogGridCap = 500;

    /// <summary>
    /// Recent collection log entries, most recent first. A custom range is naive UTC (#4766). The collector, duration and
    /// status filters run in SQL ahead of <paramref name="maxRows"/> (#3287, #3869), NULL-tolerant on fixed parameters as in
    /// Darling. <paramref name="minDurationMs"/> also orders slowest first. The token reaches the whole read (#5371).
    /// </summary>
    public Task<List<CollectionLogRow>> GetRecentCollectionLogAsync(int serverId, int hoursBack = 4, DateTime? fromDate = null, DateTime? toDate = null, int maxRows = CollectionLogGridCap, DateTime? asOfUtc = null, string? collectorName = null, double? minDurationMs = null, string? status = null, CancellationToken cancellationToken = default) =>
        TimedReadAsync("GetRecentCollectionLogAsync", timer => ReadRecentCollectionLogAsync(timer, serverId, hoursBack, fromDate, toDate, maxRows, asOfUtc, collectorName, minDurationMs, status, cancellationToken));

    private async Task<List<CollectionLogRow>> ReadRecentCollectionLogAsync(ReadPhaseTimer timer, int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate, int maxRows, DateTime? asOfUtc, string? collectorName, double? minDurationMs, string? status, CancellationToken cancellationToken)
    {
        using var connection = await OpenConnectionAsync(timer, cancellationToken);
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* NULLS LAST is belt-and-braces on the ranked arm: a NULL duration_ms cannot satisfy the floor, so no
           unmeasured run reaches it. Written anyway because DESC sorts NULLs first, so decoupling the filter
           from the ordering later would otherwise lead the page with the runs that have no duration at all. */
        var ordering = minDurationMs is null
            ? "ORDER BY collection_time DESC, duration_ms DESC NULLS LAST, log_id DESC"
            : "ORDER BY duration_ms DESC NULLS LAST, collection_time DESC, log_id DESC";

        /* #5731: no collection_cycle exclusion predicate, on purpose. This is the log as ROWS (the grid and
           get_collection_log), where a late cycle's collection_cycle/SKIPPED row belongs; status = SKIPPED finds it.
           get_collection_log counts it apart from the runs (skipped_cycle_rows). */
        command.CommandText = @"
SELECT
    collector_name,
    collection_time,
    duration_ms,
    sql_duration_ms,
    duckdb_duration_ms,
    rows_collected,
    status,
    error_message,
    server_name,
    read_source
FROM v_collection_log
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   ($5 IS NULL OR collector_name = $5)
AND   ($6 IS NULL OR duration_ms >= $6)
AND   ($7 IS NULL OR status = UPPER($7))
" + ordering + @"
LIMIT $4";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = maxRows });
        command.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrWhiteSpace(collectorName) ? DBNull.Value : collectorName.Trim() });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)minDurationMs ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrWhiteSpace(status) ? DBNull.Value : status.Trim() });

        var items = new List<CollectionLogRow>();
        System.Data.Common.DbDataReader reader;
        using (timer.Measure(ReadPhaseTimer.Execute))
        {
            reader = await command.ExecuteReaderAsync(cancellationToken);
        }
        using var readerScope = reader;
        using var rowReadScope = timer.Measure(ReadPhaseTimer.RowRead);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CollectionLogRow
            {
                CollectorName = reader.GetString(0),
                CollectionTime = reader.GetDateTime(1),
                DurationMs = reader.IsDBNull(2) ? null : (int?)Convert.ToInt32(reader.GetValue(2)),
                SqlDurationMs = reader.IsDBNull(3) ? null : (int?)Convert.ToInt32(reader.GetValue(3)),
                DuckDbDurationMs = reader.IsDBNull(4) ? null : (int?)Convert.ToInt32(reader.GetValue(4)),
                RowsCollected = reader.IsDBNull(5) ? null : (int?)Convert.ToInt32(reader.GetValue(5)),
                Status = reader.GetString(6),
                ErrorMessage = reader.IsDBNull(7) ? null : reader.GetString(7),
                ServerName = reader.IsDBNull(8) ? null : reader.GetString(8),
                ReadSource = reader.IsDBNull(9) ? null : reader.GetString(9)
            });
        }

        return items;
    }

    /// <summary>
    /// The Duration Trends chart read (#4989): slowest, average and count of successful runs per collector and bucket. No row
    /// cap, since the grid's <see cref="CollectionLogGridCap"/> page covers only the newest minutes. A partial first bucket is
    /// clamped to the window start.
    /// </summary>
    public async Task<List<CollectorDurationBucket>> GetCollectorDurationTrendAsync(int serverId, int hoursBack = 4, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        /* #5371: the token reaches the lock wait, the open, the statement and the row read, like the Health and Log reads beside it. */
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = $@"
SELECT
    collector_name,
    GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    MAX(duration_ms) AS max_duration_ms,
    AVG(duration_ms) AS average_duration_ms,
    COUNT(*) AS run_count
FROM v_collection_log
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   status = 'SUCCESS'
AND   duration_ms IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = AutoChartBucketMinutes(startTime, endTime) });

        var items = new List<CollectorDurationBucket>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CollectorDurationBucket
            {
                CollectorName = reader.GetString(0),
                BucketStart = reader.GetDateTime(1),
                MaxDurationMs = Convert.ToDouble(reader.GetValue(2)),
                AverageDurationMs = Convert.ToDouble(reader.GetValue(3)),
                RunCount = Convert.ToInt64(reader.GetValue(4))
            });
        }

        return items;
    }

    /// <summary>
    /// Whether any of the given enabled servers has ever recorded a collector run: the fleet-wide twin of
    /// <see cref="HasAnyCollectionLogAsync"/> (#4199).
    /// </summary>
    public async Task<bool> HasAnyCollectionLogFleetAsync(IReadOnlyList<int> serverIds)
    {
        if (serverIds.Count == 0)
        {
            return false;
        }

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* server_id is a deterministic hash of the storage name (ServerResolver / RemoteCollectorService),
           never caller-supplied text, so inlining the list is safe -- DuckDB's ADO driver has no array
           parameter binding to hand these to as one $-placeholder instead. */
        command.CommandText = $@"
SELECT 1
FROM v_collection_log
WHERE server_id IN ({string.Join(",", serverIds)})
AND   collector_name <> '{CollectionCycleSkip.CollectorName}'
LIMIT 1";

        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// The fleet-wide form of <see cref="GetRecentCollectionLogAsync"/> (#4199): the same per-run log across every id in
    /// <paramref name="serverIds"/>, ranked and capped together, with the same filters and ordering coupling.
    /// </summary>
    public async Task<List<CollectionLogRow>> GetRecentCollectionLogFleetAsync(IReadOnlyList<int> serverIds, int hoursBack = 24, DateTime? asOfUtc = null, int maxRows = 200, string? collectorName = null, double? minDurationMs = null, string? status = null)
    {
        if (serverIds.Count == 0)
        {
            return new List<CollectionLogRow>();
        }

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);

        var ordering = minDurationMs is null
            ? "ORDER BY collection_time DESC, duration_ms DESC NULLS LAST, log_id DESC"
            : "ORDER BY duration_ms DESC NULLS LAST, collection_time DESC, log_id DESC";

        /* #5731: no collection_cycle exclusion predicate here either, on purpose: the fleet form of the log as rows. */
        command.CommandText = $@"
SELECT
    collector_name,
    collection_time,
    duration_ms,
    sql_duration_ms,
    duckdb_duration_ms,
    rows_collected,
    status,
    error_message,
    server_name,
    read_source
FROM v_collection_log
WHERE server_id IN ({string.Join(",", serverIds)})
AND   collection_time > $1
AND   collection_time <= $2
AND   ($4 IS NULL OR collector_name = $4)
AND   ($5 IS NULL OR duration_ms >= $5)
AND   ($6 IS NULL OR status = UPPER($6))
" + ordering + @"
LIMIT $3";

        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = maxRows });
        command.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrWhiteSpace(collectorName) ? DBNull.Value : collectorName.Trim() });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)minDurationMs ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrWhiteSpace(status) ? DBNull.Value : status.Trim() });

        var items = new List<CollectionLogRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new CollectionLogRow
            {
                CollectorName = reader.GetString(0),
                CollectionTime = reader.GetDateTime(1),
                DurationMs = reader.IsDBNull(2) ? null : (int?)Convert.ToInt32(reader.GetValue(2)),
                SqlDurationMs = reader.IsDBNull(3) ? null : (int?)Convert.ToInt32(reader.GetValue(3)),
                DuckDbDurationMs = reader.IsDBNull(4) ? null : (int?)Convert.ToInt32(reader.GetValue(4)),
                RowsCollected = reader.IsDBNull(5) ? null : (int?)Convert.ToInt32(reader.GetValue(5)),
                Status = reader.GetString(6),
                ErrorMessage = reader.IsDBNull(7) ? null : reader.GetString(7),
                ServerName = reader.IsDBNull(8) ? null : reader.GetString(8),
                ReadSource = reader.IsDBNull(9) ? null : reader.GetString(9)
            });
        }

        return items;
    }

    /// <summary>When a collector ran in the window, and in which of those runs it looked at the server: the ones
    /// <see cref="CollectorWatchRules.GoodRunPredicateSql"/> calls good (#13614).</summary>
    public async Task<PerformanceMonitor.Ui.StripRuns> GetStripRunsAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc) =>
        (await GetStripRunsAsync(serverId, [collectorName], startUtc, endUtc))[collectorName];

    /// <summary><see cref="GetStripRunsAsync(int, string, DateTime, DateTime)"/> for several collectors in one read of the log. Every name has an entry.</summary>
    public async Task<IReadOnlyDictionary<string, PerformanceMonitor.Ui.StripRuns>> GetStripRunsAsync(
        int serverId, IReadOnlyList<string> collectorNames, DateTime startUtc, DateTime endUtc)
    {
        /* #7256: as in the log read below, the view would open every Parquet file of the table. */
        return await ReadWindowSkippingEmptyArchiveAsync("collection_log", "collection_time", startUtc, ReadAsync, System.Threading.CancellationToken.None);

        async Task<IReadOnlyDictionary<string, PerformanceMonitor.Ui.StripRuns>> ReadAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = $@"
SELECT collection_time, ({CollectorWatchRules.GoodRunPredicateSql}) IS TRUE AS looked, collector_name
FROM {relation}
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   collector_name IN ({string.Join(", ", collectorNames.Select((_, i) => $"${i + 4}"))})";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startUtc });
            command.Parameters.Add(new DuckDBParameter { Value = endUtc });
            foreach (var name in collectorNames)
            {
                command.Parameters.Add(new DuckDBParameter { Value = name });
            }

            var runs = collectorNames.ToDictionary(name => name, _ => (Looked: new List<DateTime>(), All: new List<DateTime>()));
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var (looked, all) = runs[reader.GetString(2)];
                all.Add(reader.GetDateTime(0));
                if (reader.GetBoolean(1)) looked.Add(reader.GetDateTime(0));
            }

            return runs.ToDictionary(r => r.Key, r => new PerformanceMonitor.Ui.StripRuns(r.Value.Looked, r.Value.All));
        }
    }

    /// <summary>
    /// Gets collection log entries for a collector on a server over [<paramref name="startUtc"/>, <paramref name="endUtc"/>]
    /// (UTC, both ends inclusive, the bounds <see cref="GetQueryWindowFloorAsync"/> puts on its read), newest first. The
    /// run-history window (#4966) is worked out once and handed to this read and to the probe that words its "Showing since"
    /// note, so the rows and the note agree. It takes the window, not hours back, so no second clock can disagree.
    /// </summary>
    public async Task<List<CollectionLogRow>> GetCollectionLogByCollectorAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc)
    {
        /* #7256: the view opens every Parquet file of the table however short the window is, and a time strip reads this on each load. */
        return await ReadWindowSkippingEmptyArchiveAsync("collection_log", "collection_time", startUtc, ReadAsync, System.Threading.CancellationToken.None);

        async Task<List<CollectionLogRow>> ReadAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = $@"
SELECT
    collector_name,
    collection_time,
    duration_ms,
    sql_duration_ms,
    duckdb_duration_ms,
    rows_collected,
    status,
    error_message,
    server_name,
    read_source
FROM {relation}
WHERE server_id = $1
AND   collector_name = $2
AND   collection_time > $3
AND   collection_time <= $4
ORDER BY collection_time DESC";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = startUtc });
            command.Parameters.Add(new DuckDBParameter { Value = endUtc });

            var items = new List<CollectionLogRow>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                items.Add(new CollectionLogRow
                {
                    CollectorName = reader.GetString(0),
                    CollectionTime = reader.GetDateTime(1),
                    DurationMs = reader.IsDBNull(2) ? null : (int?)Convert.ToInt32(reader.GetValue(2)),
                    SqlDurationMs = reader.IsDBNull(3) ? null : (int?)Convert.ToInt32(reader.GetValue(3)),
                    DuckDbDurationMs = reader.IsDBNull(4) ? null : (int?)Convert.ToInt32(reader.GetValue(4)),
                    RowsCollected = reader.IsDBNull(5) ? null : (int?)Convert.ToInt32(reader.GetValue(5)),
                    Status = reader.GetString(6),
                    ErrorMessage = reader.IsDBNull(7) ? null : reader.GetString(7),
                    ServerName = reader.IsDBNull(8) ? null : reader.GetString(8),
                    ReadSource = reader.IsDBNull(9) ? null : reader.GetString(9)
                });
            }

            return items;
        }
    }
}

/// <summary>
/// The one place the Collection Health rows word a collector-written UTC instant (#4766): "g" in the zone the display mode
/// names for the row's server (<paramref name="rowClock"/>, else the active tab's), plus the UTC offset in a repeated
/// autumn hour (<see cref="ServerTimeHelper.FormatInstant"/>).
/// </summary>
internal static class CollectionHealthTime
{
    /// <summary>
    /// The zone a row's instants are worded in. One place makes the choice, so a note beside the rows (the run-history
    /// window's "Showing since", #4966) prints its time in the same zone.
    /// </summary>
    internal static TimeZoneInfo Zone(ServerClock? rowClock) =>
        ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, rowClock ?? ServerTimeHelper.ActiveServerClock);

    internal static string Format(DateTime utc, ServerClock? rowClock) =>
        ServerTimeHelper.FormatInstant(utc, Zone(rowClock), "yyyy-MM-dd HH:mm:ss");
}

public class CollectionLogRow
{
    public string CollectorName { get; set; } = "";
    public string? ServerName { get; set; }
    public DateTime CollectionTime { get; set; }
    public int? DurationMs { get; set; }
    public int? SqlDurationMs { get; set; }
    public int? DuckDbDurationMs { get; set; }
    public int? RowsCollected { get; set; }
    public string Status { get; set; } = "";
    public string? ErrorMessage { get; set; }

    /// <summary>#6254: where this run's Query Store rows were read from (for example <c>replica 12, primary 2</c>), or null: every run of a server with the
    /// replica setting off, every collector but Query Store, and every run stored before the column existed.</summary>
    public string? ReadSource { get; set; }

    /// <summary>#6254: the grids' message cell, <see cref="ErrorMessage"/> with the run's read source after it when it has one. Identical to
    /// <see cref="ErrorMessage"/> (blank for none) when it has none. Shared wording with the health views' Note column.</summary>
    public string MessageFormatted => CollectorHealthClassifier.FormatRunMessage(ErrorMessage, ReadSource);

    /// <summary>#7416: the Error cell. The stored message is an error only on a row that did not succeed, so a run's notes stay out of it.</summary>
    public string ErrorFormatted => CollectorHealthClassifier.FormatRunError(Status, ErrorMessage);

    /// <summary>#7416: the Note cell. The notes a successful run left, with the run's read source after them when it has one.</summary>
    public string NoteFormatted => CollectorHealthClassifier.FormatRunNoteCell(Status, ErrorMessage, ReadSource);

    /// <summary>
    /// The clock of the server this run belongs to (#4766), stamped by the tab or window that lists it. Null (a row built
    /// without one, such as the fleet-wide log the MCP tool serializes) falls back to the active tab's.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>
    /// <see cref="CollectionTime"/> (a UTC instant) in the selected display mode (#4766): UTC, this machine's zone, or the
    /// row's server's clock, with a UTC offset in a repeated autumn hour ("11/1/2026 1:30 AM -05:00" in a US locale).
    /// </summary>
    public string CollectionTimeFormatted => CollectionHealthTime.Format(CollectionTime, Clock);

    public string DurationFormatted => DurationMs.HasValue
        ? (DurationMs.Value < 1000 ? $"{DurationMs.Value} ms" : $"{DurationMs.Value / 1000.0:F1} s")
        : "";

    public string SqlDurationFormatted => SqlDurationMs.HasValue ? $"{SqlDurationMs.Value} ms" : "";

    public string DuckDbDurationFormatted => DuckDbDurationMs.HasValue ? $"{DuckDbDurationMs.Value} ms" : "";
}

/// <summary>
/// One point of the Duration Trends chart (#4989): a collector's successful runs inside one time bucket of the asked range
/// (<see cref="LocalDataService.GetCollectorDurationTrendAsync"/>). The chart draws <see cref="MaxDurationMs"/> and the hover
/// adds <see cref="AverageDurationMs"/> and <see cref="RunCount"/>. <see cref="BucketStart"/> is UTC, clamped to the range start.
/// </summary>
public class CollectorDurationBucket
{
    public string CollectorName { get; set; } = "";
    public DateTime BucketStart { get; set; }
    public double MaxDurationMs { get; set; }
    public double AverageDurationMs { get; set; }
    public long RunCount { get; set; }
}

/// <summary>
/// One Collection Health grid row, a collector's 7-day roll-up with its health band. <see cref="HealthStatus"/> delegates to
/// the shared <see cref="CollectorHealthClassifier"/> in PerformanceMonitor.Common (#1573) so Lite, the Darling viewer and the
/// service band identically, using the cadence from <see cref="CollectorScheduleDefaults"/>.
/// </summary>
public class CollectorHealthRow
{
    /// <summary>A shallow copy: every member is a value, a string or the immutable clock, so a copy is independent (#5371's memo hands out copies).</summary>
    internal CollectorHealthRow Copy() => (CollectorHealthRow)MemberwiseClone();

    public string CollectorName { get; set; } = "";
    public long TotalRuns { get; set; }
    public long SuccessCount { get; set; }
    public long ErrorCount { get; set; }
    public double AvgDurationMs { get; set; }

    /// <summary>
    /// The single worst run in the window (#2460). A fact, never a decision input, so one pathological cycle does not make a
    /// collector read as terrible for seven days. It sits beside <see cref="P95DurationMs"/>: a max far above the p95 was a
    /// one-off.
    /// </summary>
    public double MaxDurationMs { get; set; }

    /// <summary>
    /// The 95th-percentile run in the window (#2460): what a heavy run costs, not the average. The sweep's peak-cycle
    /// arithmetic uses it (<see cref="PerformanceMonitor.Common.SweepPressureClassifier.PeakRunMs"/>) because a mean over a
    /// bimodal collector describes neither population.
    /// </summary>
    public double P95DurationMs { get; set; }

    public DateTime? LastSuccessTime { get; set; }
    public DateTime? LastRunTime { get; set; }
    public string? LastError { get; set; }
    public DateTime? LastErrorTime { get; set; }
    public long PermissionDeniedCount { get; set; }

    /// <summary>Runs skipped because a PostgreSQL extension the collector declares is not installed
    /// (#3240) — Darling's <c>EXTENSION_MISSING</c> status. Always 0 on this SKU (SQL Server collectors
    /// never write it); carried because the shared classifier takes the count and the two SKUs' health
    /// reads are ordinal twins.</summary>
    public long ExtensionMissingCount { get; set; }

    /// <summary>
    /// Runs recorded <c>SESSION_MISSING</c> (#3754). Not an input to <see cref="HealthStatus"/> (the self-alert owns that) and
    /// not a permission denial. <see cref="OutputFinding"/> counts it with errors.
    /// </summary>
    public long SessionMissingCount { get; set; }

    /* ── Regressed from productive (#3819) ────────────────────────────────────────────────────────
       A named skip on a collector that had been producing is a different fact from the same status on
       one that never has. These three columns are what tells them apart; the predicate and the
       sentence below are composed from the shared classifier so no surface can answer differently. */

    /// <summary>
    /// The status the collector reports now (<c>current_status</c>, the newest run's). Display text for
    /// <see cref="RegressedFinding"/> only, since <see cref="HealthStatus"/> reads the window's counts. Null on a surface that
    /// does not project it, which makes the finding null.
    /// </summary>
    public string? CurrentStatus { get; set; }

    /// <summary>
    /// The newest run whose status was not one of <c>CollectorRuntimePrecondition.NamedSkipStatuses</c>
    /// (<c>last_non_skip_time</c>): the instant the current skip streak began after. Null when every run in the window was a
    /// skip, the never-produced case the benign band describes.
    /// </summary>
    public DateTime? LastNonSkipTime { get; set; }

    /// <summary>
    /// The newest run that stored anything (<c>last_productive_time</c>), off the same <c>rows_collected > 0</c> test as
    /// <see cref="RunsWithRows"/>. Its order against <see cref="LastNonSkipTime"/> is what makes a regression.
    /// </summary>
    public DateTime? LastProductiveTime { get; set; }

    /// <summary>
    /// Whether this collector was producing rows and now reports a named skip every cycle (#3819). <see cref="HealthStatus"/>
    /// cannot tell on its own, because the benign skip bands need a window with no success. Every surface derives it from the
    /// one shared predicate, as for <see cref="DeniedSinceLastSuccess"/>.
    /// </summary>
    public bool RegressedFromProductive => CollectorHealthClassifier.RegressedFromProductive(
        LastRunTime, LastNonSkipTime, LastProductiveTime);

    /// <summary>
    /// The sentence a regressed collector carries, or null (#3819), composed from the shared formatter as
    /// <see cref="OutputFinding"/> is. <see cref="RowsStored"/> is entirely pre-regression, because a named skip stores nothing.
    /// </summary>
    public string? RegressedFinding => RegressedFromProductive
        ? CollectorHealthClassifier.FormatRegressedFromProductiveFinding(
            RowsStored, LastNonSkipTime, CurrentStatus)
        : null;

    /* ── Produced then stopped (#3885) ────────────────────────────────────────────────────────────
       The Darling twin's members, at parity: a SUCCESS storing nothing, run after run, on a collector
       that had been productive. Unlike #3819's skip streak -- which on this SKU is the narrower
       revoked-permission population -- this class is the same on both SKUs, because both dedup on
       watermarks and a watermark whose source identity regressed starves the filter on either. */

    /// <summary>
    /// How many runs, counting back from the newest, were SUCCESS with zero rows and nothing else
    /// (<c>trailing_zero_row_success_runs</c>) — exact, off the ranked subquery #3819 already added.
    /// </summary>
    public long TrailingZeroRowSuccessRuns { get; set; }

    /// <summary>
    /// #7242: the gaps between the runs of the trailing zero-row streak, set for the rows the activity quiet bar decides
    /// (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>), else null. The observed quiet time is read off it at the
    /// cadence this row is banded against, each gap counted at most three intervals (an hour at least).
    /// </summary>
    internal ObservedQuietGaps? ObservedQuietGaps { get; set; }

    /// <summary>
    /// Whether this collector was producing rows and now records SUCCESS with zero rows every cycle (#3885). The shared
    /// predicate excludes event and on-load collectors, so zeros from a deadlock capture at rest stay healthy.
    /// </summary>
    public bool ProducedThenStopped => CollectorHealthClassifier.ProducedThenStopped(
        CollectorName, TrailingZeroRowSuccessRuns, LastProductiveTime, FrequencyMinutes,
        ObservedQuietGaps?.Minutes(FrequencyMinutes));

    /// <summary>The sentence a produced-then-stopped collector carries, or null when it is not one
    /// (#3885) — composed from the shared formatter, like <see cref="RegressedFinding"/>.</summary>
    public string? ProducedThenStoppedFinding => ProducedThenStopped
        ? CollectorHealthClassifier.FormatProducedThenStoppedFinding(
            RowsStored, LastProductiveTime, TrailingZeroRowSuccessRuns)
        : null;

    /// <summary>
    /// Either regression class: stopped skipping (#3819) or stopped producing (#3885). The band floor and the
    /// <c>regressed_from_productive</c> field both read it. The classes are disjoint: one needs the newest run to be a named
    /// skip, the other needs the newest runs to be successes.
    /// </summary>
    public bool AnyRegression => RegressedFromProductive || ProducedThenStopped;

    /// <summary>Whichever regression sentence applies, or null on a row that is neither (#3885).</summary>
    public string? AnyRegressionFinding => RegressedFinding ?? ProducedThenStoppedFinding;

    /// <summary>
    /// The newest PERMISSIONS instant in the window (#3010), which dates <see cref="LastError"/>. <see cref="LastErrorTime"/>
    /// is a MAX over ERROR and PERMISSIONS together and cannot say whether the last event was a refusal.
    /// </summary>
    public DateTime? LastDeniedTime { get; set; }
    /// <summary>1s lock-timeout yields (#1805) — deliberate, benign, counted apart from errors.</summary>
    public long YieldCount { get; set; }

    /// <summary>Runs the #2673 whole-server wall-clock budget gave up on (#2804). Counted apart from
    /// errors for the same reason <see cref="YieldCount"/> is — a guard firing is not a fault — but unlike
    /// a yield it is data LOSS: the cycle stored nothing and advanced no watermark.</summary>
    public long AbandonedCount { get; set; }

    /// <summary>
    /// The note a non-failing run left behind (#1837), such as an enumeration that yielded 0 items. Null for the ordinary run.
    /// Informational only, see <see cref="NoteFormatted"/>.
    /// </summary>
    public string? LastNote { get; set; }

    /// <summary>How many of <see cref="TotalRuns"/> carried a <see cref="LastNote"/>.</summary>
    public long NoteCount { get; set; }

    /// <summary>
    /// The note the collector's newest run left (#4748), or null. Unlike <see cref="LastNote"/>, the newest note in the
    /// window, a clean run after a partial-failure cycle clears it. The band reads this one
    /// (<see cref="CollectorHealthClassifier.Classify"/>): a cycle that lost half or more of its databases still records
    /// SUCCESS and the note is the only record of the loss.
    /// </summary>
    public string? LatestRunNote { get; set; }

    /// <summary>
    /// #5646: how many of the collector's newest runs in a row succeeded, counted to
    /// <see cref="CollectorHealthClassifier.RecoveryTrailingSuccessRuns"/> and no further. The per-server read sets it from
    /// the newest runs (full timestamp precision, then the unique log id, newest first). A row built from plain aggregates
    /// starts at 0.
    /// </summary>
    public long TrailingSuccessRuns { get; set; }

    /// <summary>#5646: the "recovered" sentence for a collector the recovery rule kept off WARNING, or null. Only
    /// a row whose displayed <see cref="HealthStatus"/> is HEALTHY carries it, so a row another rung bands
    /// (abandon rate, lost databases, stopped, regression) never does. Display text only; it carries the last
    /// failure time.</summary>
    public string? RecoveredNote => CollectorHealthClassifier.FormatRecoveredNote(
        HealthStatus, TotalRuns, ErrorCount, TrailingSuccessRuns, LastErrorTime, FrequencyMinutes);

    /// <summary>
    /// #1852: whether the store saw user databases on this target inside the health window (<c>has_user_databases</c>), which
    /// separates a legitimately empty server from one enumerating nothing despite having databases. False also covers "no
    /// inventory to go on". Informational: <see cref="HealthStatus"/> never sees it.
    /// </summary>
    public bool TargetHasUserDatabases { get; set; }

    /* ── The per-database fan-out rollup (#2472), twinning Darling's CollectorHealth ─────────────────
       Four parts of ONE run — the window's dearest single item and the run that carried it. NULL on
       every collector that does not fan out. The tail statistics above cannot answer this: they
       aggregate over RUNS, and each run is one blended row however many databases it covered. */

    /// <summary>How many items that run fanned out over, or null when it did not fan out.</summary>
    public int? FanoutItems { get; set; }

    /// <summary>The dearest item in the window — a database name, for every fan-out that exists today.</summary>
    public string? SlowestItem { get; set; }

    /// <summary>What that item cost, SQL plus storage.</summary>
    public int? SlowestItemMs { get; set; }

    /// <summary>The whole run that item came from.</summary>
    public int? SlowestRunDurationMs { get; set; }

    /// <summary>The slowest item against the mean item: 1.0 is a perfectly even fan-out. Not a concentration verdict (#3502):
    /// its ceiling is <see cref="FanoutItems"/>, so at width it reads high with nothing behind it. That decision belongs to
    /// <see cref="FanoutSlowestSharePercent"/>. Null when the collector does not fan out or the run's duration is zero.</summary>
    public double? FanoutDominance =>
        FanoutItems is > 0 && SlowestItemMs.HasValue && SlowestRunDurationMs is > 0
            ? (double)SlowestItemMs.Value * FanoutItems.Value / SlowestRunDurationMs.Value
            : null;

    /// <summary>The slowest item's share of its whole pass, as a percentage (#3502). Derived from
    /// <see cref="FanoutDominance"/> (share = dominance / items) so the two figures describe one run and are null together.
    /// The expression matches Darling's.</summary>
    public double? FanoutSlowestSharePercent => FanoutDominance / FanoutItems * 100;

    public double FailureRatePercent => TotalRuns > 0 ? (double)ErrorCount / TotalRuns * 100 : 0;

    /// <summary>
    /// Whether <see cref="LastError"/> describes the collector's current state or a fault from a code path it does not take now
    /// (#3010), from the one shared predicate so both SKUs answer alike. Reported, never banded.
    /// </summary>
    public bool DeniedSinceLastSuccess => CollectorHealthClassifier.DeniedSinceLastSuccess(
        PermissionDeniedCount, ErrorCount, LastSuccessTime, LastDeniedTime);

    /* ── What the spend bought (#3017), twinning Darling's CollectorHealth ───────────────────────────
       Populated by the per-server health read ALONE, so nothing but get_collection_health's own tool
       row may render them - a defaulted zero reaching a surface as "stored nothing" is the #2804
       hazard exactly. */

    /// <summary>
    /// Rows the window's runs stored (<c>rows_stored</c>), the output half of the cost/output pair, over the same window as
    /// <see cref="TotalRuns"/>. Not <c>get_collector_cost</c>'s <c>total_rows</c>, a separate hourly series across every
    /// server: see <see cref="CollectorHealthClassifier.OutputWindowNote"/>.
    /// </summary>
    public long RowsStored { get; set; }

    /// <summary>
    /// How many of <see cref="TotalRuns"/> stored anything (<c>runs_with_rows</c>), on <c>get_pg_blocking</c>'s
    /// <c>captures_with_blocking</c>/<c>captures_total</c> pattern: a rows total alone cannot tell an occasionally productive
    /// collector from a consistently productive one.
    /// </summary>
    public long RunsWithRows { get; set; }

    /// <summary>Share of runs that stored anything. 0 with a large <see cref="TotalRuns"/> is the reading
    /// #3017 exists to surface; 0 runs gives 0 rather than a divide, matching every sibling rate here.</summary>
    public double ProductiveRunPercent => TotalRuns > 0 ? (double)RunsWithRows / TotalRuns * 100 : 0;

    /// <summary>
    /// The sentence for a collector that stored nothing, or null (#3017), from the shared formatter. A current denial or
    /// faulted runs mean it could not read, a note defers to <see cref="LastNote"/> (#3160), and a run that never asked its
    /// source gets its own sentence (#12153). Display text only.
    /// </summary>
    public string? OutputFinding =>
        CollectorHealthClassifier.FormatOutputFindingForCollector(
                CollectorName,
                RowsStored, TotalRuns, DeniedSinceLastSuccess, NoteCount,
                faultedRuns: ErrorCount + SessionMissingCount,
                bandedNoPermissions: string.Equals(HealthStatus, CollectorHealthClassifier.NoPermissions, StringComparison.Ordinal),
                newestRunDidNotLook: CollectorHealthClassifier.IsDidNotLookNote(LatestRunNote))
            is { Length: > 0 } finding
            ? finding
            : null;

    /// <summary>Share of runs the #2673 budget abandoned (#2804) — its own rate, not folded into
    /// <see cref="FailureRatePercent"/>, because the two carry very different thresholds and merging
    /// them would report a 2%-abandoning collector as a 2%-erroring one.</summary>
    public double AbandonRatePercent => TotalRuns > 0 ? (double)AbandonedCount / TotalRuns * 100 : 0;
    public double HoursSinceLastSuccess => LastSuccessTime.HasValue
        ? (DateTime.UtcNow - LastSuccessTime.Value).TotalHours
        : 999;

    /// <summary>Hours since the newest run of any status, the input of <see cref="CollectorHealthClassifier"/>'s STOPPED band.
    /// Unlike <see cref="HoursSinceLastSuccess"/>, a collector that keeps failing has a small value here and one that is not
    /// invoked has a large one. It falls back to <see cref="HoursSinceLastSuccess"/>, not the 999 sentinel, when the column is
    /// unset, so it never reads more dormant than the success clock says.</summary>
    public double HoursSinceLastRun => LastRunTime.HasValue
        ? (DateTime.UtcNow - LastRunTime.Value).TotalHours
        : HoursSinceLastSuccess;

    /// <summary>
    /// The collector's cadence: the server's stamped interval (#4999), else the shipped default through
    /// <c>EffectiveRecurringIntervalMinutes</c> (#4000). Unknown names keep 0, so a dark collector is not healthy for a day.
    /// Internal for the sweep-pressure roll-up (#2296).
    /// </summary>
    internal int FrequencyMinutes =>
        EffectiveFrequencyMinutes
        ?? (CollectorScheduleDefaults.All.TryGetValue(CollectorName, out var schedule)
            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)
            : 0);

    /// <summary>
    /// #4999: the interval in minutes this collector is scheduled at on the row's server, as
    /// <see cref="LocalDataService.ApplyScheduledFrequencies"/> resolves it, or null when nothing resolved one (no schedule
    /// store wired, or a collector name the catalog does not know).
    /// </summary>
    internal int? EffectiveFrequencyMinutes { get; set; }

    /// <summary>
    /// #9101: the success count the ladder reads (<see cref="CollectorHealthClassifier.SuccessCountForLadder"/>): zero when
    /// the window's successes all stored nothing and every run since is EXTENSION_MISSING, so the row bands
    /// EXTENSION_MISSING, else <see cref="SuccessCount"/>.
    /// </summary>
    internal long LadderSuccessCount => CollectorHealthClassifier.SuccessCountForLadder(
        TotalRuns, SuccessCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime, LastProductiveTime,
        CollectorName, HoursSinceLastSuccess, FrequencyMinutes);

    /// <summary>
    /// The shared ladder's band with #3819's regression floor over it. The floor is outside <c>Classify</c> because tests pin
    /// that its signature takes no output or currency facts.
    /// </summary>
    public string HealthStatus => NoRunInWindow && LastRunTime.HasValue ? CollectorDetailNote.NoRecentRunStatus : CollectorHealthClassifier.BandWithRegression(
        CollectorHealthClassifier.Classify(
            TotalRuns, LadderSuccessCount, ErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
            HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote, TrailingSuccessRuns),
        /* #3885: both regression classes reach the floor. A produced-then-stopped collector is the one
           that most needs it — its successes are FRESH, so the staleness ladder has nothing to say and
           would return HEALTHY forever. */
        AnyRegression);

    /// <summary>#13491: an enabled collector with a run time and no run in the health window. The row has no figures.</summary>
    public bool NoRunInWindow { get; set; }

    /// <summary>#13491: the sentence such a row carries, or null on every other row.</summary>
    public string? NoRunInWindowMessage => NoRunInWindow ? CollectorDetailNote.NoRunMessage(LastRunTime.HasValue) : null;

    public string AvgDurationFormatted => NoRunInWindow ? "" : AvgDurationMs < 1000
        ? $"{AvgDurationMs:F0} ms"
        : $"{AvgDurationMs / 1000:F1} s";

    /// <summary>#12805: the grid's p95 cell, worded as <see cref="AvgDurationFormatted"/> is.</summary>
    public string P95DurationFormatted => NoRunInWindow ? "" : P95DurationMs < 1000 ? $"{P95DurationMs:F0} ms" : $"{P95DurationMs / 1000:F1} s";

    /// <summary>
    /// The clock of the server this row belongs to (#4766), stamped by the tab that lists it. Null (a row built without one)
    /// falls back to the active tab's. The three time columns below read on it, so Server mode shows the row's own server's
    /// wall time whichever tab is active.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>
    /// The last success, run and error (UTC instants) in the selected display mode (#4766): UTC, this machine's zone, or the
    /// row's server's clock, with a UTC offset in a repeated autumn hour.
    /// </summary>
    public string LastSuccessFormatted => LastSuccessTime.HasValue
        ? CollectionHealthTime.Format(LastSuccessTime.Value, Clock)
        : "Never";

    public string LastRunFormatted => LastRunTime.HasValue
        ? CollectionHealthTime.Format(LastRunTime.Value, Clock)
        : "Never";

    public string LastErrorFormatted => LastErrorTime.HasValue
        ? CollectionHealthTime.Format(LastErrorTime.Value, Clock)
        : "";

    /// <summary>#12805: the run time as <c>HH:MM</c> on the monitored server's clock, or null when the collector has none.</summary>
    public string? RunAt { get; set; }

    /// <summary>#12805: the next due time (UTC) of a collector with a run time, or null when it has none or is disabled.</summary>
    public DateTime? NextRunUtc { get; set; }

    public string NextRunFormatted => NextRunUtc.HasValue
        ? CollectionHealthTime.Format(NextRunUtc.Value, Clock)
        : "";

    /// <summary>#12805: set only when a day was skipped.</summary>
    public string? SkippedDayNote { get; set; }

    /// <summary>
    /// The informational note plus its "all N runs" or "N of M runs" qualifier (#1837) and, when a persistently empty
    /// enumeration lands on a target the store has seen user databases on, #1852's "target has user databases", or blank.
    /// Shared with the Darling Viewer through <see cref="CollectorHealthClassifier.FormatCollectionNote"/>. Never feeds
    /// <see cref="HealthStatus"/>.
    /// </summary>
    public string NoteFormatted =>
        NoRunInWindowMessage ?? (EngineGated && EngineNotCollectedMessage is not null ? EngineNotCollectedMessage : CollectorHealthClassifier.FormatCollectionNoteForDisplay(LastNote, NoteCount, TotalRuns, CollectorName, TargetHasUserDatabases, RecoveredNote, ReadSource));

    /// <summary>#6254: where the newest Query Store run read its rows from (for example <c>replica 12, primary 2</c>), shown in the Note column.
    /// Null for every collector but Query Store and for every server with the replica setting off. Informational only: it never feeds <see cref="HealthStatus"/>.</summary>
    public string? ReadSource { get; set; }

    /// <summary>#6912: this collector does not run on the server's engine, so whatever it logged before the gate existed reads as not collected.
    /// Stamped by the Collection Health tab's refresh from the same gate <c>get_collection_health</c> lists it with.</summary>
    public bool EngineGated { get; set; }

    /// <summary>#13511: the schedule has this collector switched off on the server. Stamped with the scheduled interval.</summary>
    public bool SwitchedOff { get; set; }

    /// <summary>#6912: the engine's own sentence for a gated collector (<see cref="CollectorEngineCapability.NotCollectedMessage"/>), shown in the Note
    /// column. Null for a collector the engine runs.</summary>
    public string? EngineNotCollectedMessage { get; set; }

    /// <summary>The status word <c>get_collection_health</c> uses for a collector the engine does not run.</summary>
    internal const string EngineNotCollectedStatus = CollectorRuntimePrecondition.NotCollectedStatusWord;

    /// <summary>#6912: the word the Status column shows. A collector the server's engine does not run reads <c>not_collected</c>, as
    /// <c>get_collection_health</c> lists it, whatever band its pre-gate runs left it. Every other row shows its band.</summary>
    public string DisplayStatus => EngineGated ? EngineNotCollectedStatus : HealthStatus;
}

