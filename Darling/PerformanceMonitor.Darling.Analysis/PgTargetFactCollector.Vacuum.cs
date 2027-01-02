/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Tables whose latest <see cref="PgTargetScorer.BacklogPersistenceSamples"/> ($4) hourly samples are past the
    /// autovacuum trigger line, worst first. <c>autovacuum_count</c> is cumulative, so the caller differences it and a
    /// negative difference is a stats reset. <c>tables_in_backlog</c> is computed before the LIMIT. $1 server, $2/$3
    /// window, $5 row limit. An insert-arm sample is past the line only when neither vacuum count changed since the
    /// table's previous sample (#13335), and a table missing from its database's newest capture is left out (#13467). A capture
    /// that read the table's database and holds no row for the table ends a run, a missed capture does not (#14612). The <c>const</c> concatenation lets reflection read the finished SQL.
    /// </summary>
    public const string PgTargetAutovacuumBacklogSql = BacklogRunsCte + BacklogProjection + @"
WHERE l.trailing_samples_past_line >= $4
AND   l.collection_time = l.database_newest
ORDER BY
    l.autovacuum_disabled DESC,
    backlog_ratio DESC NULLS LAST,
    GREATEST(l.dead_tuples, l.inserts_since_vacuum) DESC
LIMIT $5";

    /// <summary>
    /// Per-table DISABLED read (#3691): the runs of <see cref="PgTargetAutovacuumBacklogSql"/> for tables whose <c>autovacuum_enabled</c> reloption is off and that also met the persistence gate,
    /// since a disabled table with no backlog may be vacuumed by hand. <c>tables_in_backlog</c> counts the disabled tables that met the gate. <c>$5</c> is the top-N.
    /// </summary>
    public const string PgTargetAutovacuumDisabledSql = BacklogRunsCte + BacklogProjection + @"
WHERE l.autovacuum_disabled
AND   l.trailing_samples_past_line >= $4
AND   l.collection_time = l.database_newest
ORDER BY
    backlog_ratio DESC NULLS LAST,
    GREATEST(l.dead_tuples, l.inserts_since_vacuum) DESC
LIMIT $5";

    /// <summary>
    /// Stale-statistics read (#12135): modifications past <c>analyze_threshold</c> (<c>-1</c> never counts), or rows with
    /// no analyze stamp and no line to judge by (#12212), for $4 samples. A newer analyze stamp or a missing table ends a
    /// run, because the collector stores only tables with pending work. The newest sample must be the database's newest
    /// pass, and "never analyzed" is claimed only when no stats reset explains it. $1 server, $2/$3 window, $5 limit.
    /// </summary>
    public const string PgTargetStaleStatisticsSql = @"
WITH raw AS (
    SELECT
        database_name, schema_name, table_name, collection_time,
        live_tuples, mods_since_analyze, analyze_threshold,
        autovacuum_disabled, total_bytes, last_analyze, last_autoanalyze,
        GREATEST(last_analyze, last_autoanalyze) AS analyzed_at,
        COALESCE(analyze_threshold >= 0 AND mods_since_analyze > analyze_threshold, FALSE) AS past_line,
        COALESCE(live_tuples > 0 AND last_analyze IS NULL AND last_autoanalyze IS NULL, FALSE) AS unstamped,
        -- #12212: the line says whether autoanalyze should have run only when it is known and autovacuum is on.
        -- The collector always stores a line, so on collected samples only autovacuum off makes it silent.
        COALESCE(analyze_threshold IS NULL OR analyze_threshold < 0 OR autovacuum_disabled, FALSE) AS line_silent,
        MAX(GREATEST(last_analyze, last_autoanalyze)) OVER (
            PARTITION BY database_name, schema_name, table_name, (is_partitioned_parent IS TRUE)
            ORDER BY collection_time
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_stamp,
        is_partitioned_parent,
        -- A capture can hold only a partitioned parent, so parents count as captures and are left out after it.
        MAX(collection_time) OVER (PARTITION BY database_name) AS database_newest
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
resets AS (
    SELECT database_name, MAX(stats_reset) AS last_reset
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY database_name
),
samples AS (
    -- #12135: the stamps and n_live_tup come from the cumulative statistics, which pg_stat_reset(), crash recovery
    -- and a promoted standby empty while pg_statistic stays intact. NEVER ANALYZED therefore needs two things the
    -- store can check: no stamp on any earlier stored sample of the table (a stamp that went to NULL is a reset),
    -- and no stats_reset of the table's database inside the window (the reset can precede the table's first
    -- stored sample, so the table's own history cannot show it). A database that never recorded a reset has a NULL
    -- stats_reset and does not block the arm.
    -- #12212: a never-analyzed table makes a sample stale (never_stale) only when its line is silent: an unknown
    -- line, or autovacuum off. A known line with autovacuum on gives autoanalyze no reason to run until the
    -- modifications pass it, so under the line nothing is behind and past_line is the only arm.
    SELECT
        n.*,
        (n.never_analyzed AND n.line_silent) AS never_stale
    FROM (
        SELECT
            r.*,
            COALESCE(r.unstamped AND r.earlier_stamp IS NULL
                     AND (rs.last_reset IS NULL OR rs.last_reset < $2), FALSE) AS never_analyzed
        FROM raw AS r
        LEFT JOIN resets AS rs
            ON rs.database_name IS NOT DISTINCT FROM r.database_name
        WHERE r.is_partitioned_parent IS NOT TRUE
    ) AS n
),
captures AS (
    SELECT
        database_name, collection_time,
        LAG(collection_time) OVER (PARTITION BY database_name ORDER BY collection_time) AS prev_capture_time
    FROM (SELECT DISTINCT database_name, collection_time FROM raw) AS d
),
stepped AS (
    SELECT
        s.*,
        c.prev_capture_time,
        LAG(s.collection_time) OVER per_table_ordered AS prev_sample_time,
        LAG(s.analyzed_at) OVER per_table_ordered AS prev_analyzed_at
    FROM samples AS s
    JOIN captures AS c
        ON  c.database_name IS NOT DISTINCT FROM s.database_name
        AND c.collection_time = s.collection_time
    WINDOW per_table_ordered AS (
        PARTITION BY s.database_name, s.schema_name, s.table_name ORDER BY s.collection_time)
),
marked AS (
    SELECT
        s.*,
        (s.past_line OR s.never_stale) AS stale,
        -- #12135: the collector stores only tables with pending work, so the clear sample that would end a run is
        -- often never stored. A run also ends where an analyze happened between two stored samples of the table
        -- (the newest stamp advanced), or where the table was absent from a capture of its database in between
        -- (nothing pending then: analyzed or reset). The run starts at the first stale sample after that break.
        -- A never-analyzed table has no stamp to advance and keeps the clear-sample rule.
        COALESCE(
            s.prev_sample_time IS NOT NULL
            AND (s.prev_sample_time < s.prev_capture_time
                 OR (s.analyzed_at IS NOT NULL AND s.analyzed_at > COALESCE(s.prev_analyzed_at, '-infinity'::timestamp))),
            FALSE) AS run_break,
        COUNT(*) OVER per_table AS samples_in_window,
        MAX(CASE WHEN NOT (s.past_line OR s.never_stale) THEN s.collection_time END) OVER per_table AS last_clear_time
    FROM stepped AS s
    WINDOW per_table AS (PARTITION BY s.database_name, s.schema_name, s.table_name)
),
broken AS (
    SELECT
        m.*,
        MAX(CASE WHEN m.run_break THEN m.collection_time END) OVER per_table AS last_break_time
    FROM marked AS m
    WINDOW per_table AS (PARTITION BY m.database_name, m.schema_name, m.table_name)
),
runs AS (
    SELECT
        b.*,
        COUNT(*) FILTER (WHERE b.stale AND (b.last_clear_time IS NULL OR b.collection_time > b.last_clear_time)
                         AND (b.last_break_time IS NULL OR b.collection_time >= b.last_break_time))
            OVER per_table AS trailing_samples_past_line,
        MIN(b.collection_time) FILTER (WHERE b.stale AND (b.last_clear_time IS NULL OR b.collection_time > b.last_clear_time)
                         AND (b.last_break_time IS NULL OR b.collection_time >= b.last_break_time))
            OVER per_table AS run_started_at
    FROM broken AS b
    WINDOW per_table AS (PARTITION BY b.database_name, b.schema_name, b.table_name)
),
latest AS (
    SELECT DISTINCT ON (database_name, schema_name, table_name) *
    FROM runs
    ORDER BY database_name, schema_name, table_name, collection_time DESC
)
SELECT
    l.database_name,
    l.schema_name,
    l.table_name,
    l.collection_time,
    l.live_tuples,
    l.mods_since_analyze,
    l.analyze_threshold,
    l.never_analyzed,
    l.autovacuum_disabled,
    l.total_bytes,
    l.last_analyze,
    l.last_autoanalyze,
    l.samples_in_window,
    l.trailing_samples_past_line,
    l.run_started_at,
    -- #12212: a table whose line is not known (NULL or -1) has no line to be past, so its excess is 0.
    CASE
        WHEN l.analyze_threshold >= 0
            THEN GREATEST(l.mods_since_analyze - l.analyze_threshold, 0)
        ELSE 0
    END AS mods_past_threshold,
    GREATEST(
        CASE
            WHEN l.analyze_threshold >= 0
                THEN l.mods_since_analyze::numeric / GREATEST(l.analyze_threshold, 1)
            ELSE 0
        END,
        CASE WHEN l.never_stale THEN 1 ELSE 0 END
    ) AS stale_ratio,
    COUNT(*) OVER () AS stale_tables
FROM latest AS l
WHERE l.stale
AND   l.collection_time = l.database_newest
AND   l.trailing_samples_past_line >= $4
ORDER BY
    mods_past_threshold DESC,
    l.never_analyzed DESC,
    l.mods_since_analyze DESC
LIMIT $5";

    /// <summary>
    /// Partitioned-parent statistics read (#12135): stale when the parent was never analyzed while partitions hold rows,
    /// or their live rows differ from <c>reltuples</c> by more than the line, in each of the newest $4 samples. A stats
    /// reset empties the stamps and zeroes <c>n_live_tup</c>, so neither test is read across one. The newest sample
    /// must be the database's newest pass (#12220), so a dropped parent stops reading. No row for a parent never stored
    /// (PostgreSQL before 14). $1 server, $2/$3 window, $5 limit.
    /// </summary>
    public const string PgTargetStalePartitionedParentSql = @"
WITH raw AS (
    SELECT
        database_name, schema_name, table_name, collection_time,
        COALESCE(partition_live_tuples, 0) AS partition_live_tuples,
        parent_reltuples, analyze_threshold, last_analyze, last_autoanalyze,
        GREATEST(last_analyze, last_autoanalyze) AS analyzed_at,
        MAX(GREATEST(last_analyze, last_autoanalyze)) OVER (
            PARTITION BY database_name, schema_name, table_name
            ORDER BY collection_time
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_stamp
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   is_partitioned_parent IS TRUE
    AND   collection_time >= $2
    AND   collection_time <= $3
),
resets AS (
    SELECT database_name, MAX(stats_reset) AS last_reset
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY database_name
),
samples AS (
    SELECT
        r.*,
        COALESCE(rs.last_reset >= $2, FALSE) AS reset_in_window,
        COALESCE(r.partition_live_tuples > 0 AND r.analyzed_at IS NULL AND r.earlier_stamp IS NULL
                 AND r.parent_reltuples < 0
                 AND NOT COALESCE(rs.last_reset >= $2, FALSE), FALSE) AS never_analyzed,
        COALESCE(r.partition_live_tuples > 0 AND r.parent_reltuples >= 0 AND r.analyze_threshold >= 0
                 AND NOT COALESCE(rs.last_reset >= $2, FALSE)
                 AND ABS(r.partition_live_tuples - r.parent_reltuples) > r.analyze_threshold, FALSE) AS drifted
    FROM raw AS r
    LEFT JOIN resets AS rs
        ON rs.database_name IS NOT DISTINCT FROM r.database_name
),
db_newest AS (
    -- #12220: the database's newest pass comes from every stored row, not the parent rows alone. A dropped parent stops
    -- reading once any later pass stores a row for its database. A quiet database with no pending plain table keeps the
    -- parent's last sample as its newest pass until it leaves the window (PgAutovacuumStatsCollector stores a plain
    -- table only when it has pending work).
    SELECT database_name, MAX(collection_time) AS newest
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY database_name
),
ranked AS (
    SELECT
        s.*,
        (s.never_analyzed OR s.drifted) AS stale,
        ROW_NUMBER() OVER per_parent_newest AS rn,
        COUNT(*) OVER per_parent AS samples_in_window,
        dn.newest AS database_newest
    FROM samples AS s
    LEFT JOIN db_newest AS dn
        ON dn.database_name IS NOT DISTINCT FROM s.database_name
    WINDOW
        per_parent AS (PARTITION BY s.database_name, s.schema_name, s.table_name),
        per_parent_newest AS (PARTITION BY s.database_name, s.schema_name, s.table_name ORDER BY s.collection_time DESC)
),
runs AS (
    SELECT
        r.*,
        COUNT(*) FILTER (WHERE r.rn <= $4) OVER per_parent AS recent_samples,
        COUNT(*) FILTER (WHERE r.rn <= $4 AND r.stale) OVER per_parent AS recent_stale
    FROM ranked AS r
    WINDOW per_parent AS (PARTITION BY r.database_name, r.schema_name, r.table_name)
)
SELECT
    l.database_name,
    l.schema_name,
    l.table_name,
    l.collection_time,
    l.partition_live_tuples,
    l.parent_reltuples,
    l.analyze_threshold,
    l.never_analyzed,
    l.last_analyze,
    l.last_autoanalyze,
    l.samples_in_window,
    l.recent_stale,
    ABS(l.partition_live_tuples - GREATEST(l.parent_reltuples, 0)) AS rows_moved,
    GREATEST(
        ABS(l.partition_live_tuples - GREATEST(l.parent_reltuples, 0))::numeric / GREATEST(l.analyze_threshold, 1),
        CASE WHEN l.never_analyzed THEN 1 ELSE 0 END
    ) AS stale_ratio,
    COUNT(*) OVER () AS stale_tables
FROM runs AS l
WHERE l.rn = 1
AND   l.stale
AND   l.collection_time = l.database_newest
AND   l.recent_samples >= $4
AND   l.recent_stale >= $4
ORDER BY stale_ratio DESC, l.partition_live_tuples DESC
LIMIT $5";

    /// <summary>The CTE chain both autovacuum reads share: samples → marked → runs → latest → run_start
    /// (documented on <see cref="PgTargetAutovacuumBacklogSql"/>). Private and not <c>*Sql</c>-suffixed on
    /// purpose: it is half a statement, never executed on its own, and must stay out of <c>AllSql</c>.</summary>
    private const string BacklogRunsCte = @"
WITH samples AS (
    SELECT
        database_name, schema_name, table_name, collection_time,
        live_tuples, dead_tuples, vacuum_threshold,
        inserts_since_vacuum, insert_vacuum_threshold,
        autovacuum_disabled, total_bytes, last_autovacuum, autovacuum_count,
        (vacuum_threshold > 0 AND dead_tuples > vacuum_threshold) AS dead_past_line,
        /* A finished vacuum resets the insert count, so a busy table that is over the line again is not behind. */
        (insert_vacuum_threshold > 0 AND inserts_since_vacuum > insert_vacuum_threshold
            AND COALESCE(autovacuum_count = LAG(autovacuum_count) OVER per_table, true)
            AND COALESCE(vacuum_count = LAG(vacuum_count) OVER per_table, true)) AS insert_past_line,
        is_partitioned_parent,
        /* The collector stores no row for a table without pending work, so a table that the newest capture of its database does not hold has no backlog.
           A capture can hold only a partitioned parent, so parents count here and are left out after it. */
        MAX(collection_time) OVER (PARTITION BY database_name) AS database_newest,
        DENSE_RANK() OVER (PARTITION BY database_name ORDER BY collection_time DESC) AS newest_capture
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW per_table AS (PARTITION BY database_name, schema_name, table_name, (is_partitioned_parent IS TRUE) ORDER BY collection_time)
),
marked AS (
    SELECT
        s.*,
        (dead_past_line OR insert_past_line) AS past_line,
        COUNT(*) OVER per_table AS samples_in_window,
        ROW_NUMBER() OVER (PARTITION BY database_name, schema_name, table_name ORDER BY collection_time DESC) AS newest_sample,
        GREATEST(
            MAX(CASE WHEN NOT (dead_past_line OR insert_past_line) THEN collection_time END) OVER per_table,
            " + PgCurrentCapture.AutovacuumLastEmptyRun + @") AS last_clear_time
    FROM samples AS s
    WHERE s.is_partitioned_parent IS NOT TRUE
    WINDOW per_table AS (PARTITION BY database_name, schema_name, table_name)
),
runs AS (
    /* The two numbers are equal only while the table is in every newer capture of its database. */
    SELECT
        m.*,
        COUNT(*) FILTER (WHERE past_line AND newest_sample = newest_capture AND (last_clear_time IS NULL OR collection_time > last_clear_time))
            OVER per_table AS trailing_samples_past_line,
        MIN(collection_time) FILTER (WHERE past_line AND newest_sample = newest_capture AND (last_clear_time IS NULL OR collection_time > last_clear_time))
            OVER per_table AS run_started_at
    FROM marked AS m
    WINDOW per_table AS (PARTITION BY database_name, schema_name, table_name)
),
latest AS (
    SELECT DISTINCT ON (database_name, schema_name, table_name) *
    FROM runs
    ORDER BY database_name, schema_name, table_name, collection_time DESC
),
run_start AS (
    SELECT
        r.database_name, r.schema_name, r.table_name,
        r.dead_tuples          AS run_first_dead_tuples,
        r.inserts_since_vacuum AS run_first_inserts_since_vacuum,
        r.autovacuum_count     AS run_first_autovacuum_count
    FROM runs AS r
    JOIN latest AS l
      ON  l.database_name IS NOT DISTINCT FROM r.database_name
      AND l.schema_name   IS NOT DISTINCT FROM r.schema_name
      AND l.table_name    IS NOT DISTINCT FROM r.table_name
      AND l.run_started_at = r.collection_time
)";

    /// <summary>The projection both autovacuum reads share — the latest sample beside the run's first, the
    /// two-arm ratio, and the post-WHERE table count. Ends at <c>JOIN run_start</c>; each read appends its own
    /// <c>WHERE</c>, <c>ORDER BY</c> and <c>LIMIT</c>.</summary>
    private const string BacklogProjection = @"
SELECT
    l.database_name,
    l.schema_name,
    l.table_name,
    l.collection_time,
    l.live_tuples,
    l.dead_tuples,
    l.vacuum_threshold,
    l.inserts_since_vacuum,
    l.insert_vacuum_threshold,
    l.autovacuum_disabled,
    l.total_bytes,
    l.last_autovacuum,
    l.autovacuum_count,
    l.samples_in_window,
    l.trailing_samples_past_line,
    l.run_started_at,
    rs.run_first_dead_tuples,
    rs.run_first_inserts_since_vacuum,
    rs.run_first_autovacuum_count,
    GREATEST(
        l.dead_tuples::numeric / NULLIF(l.vacuum_threshold, 0),
        CASE
            WHEN l.insert_past_line
                THEN l.inserts_since_vacuum::numeric / l.insert_vacuum_threshold
            ELSE 0
        END
    ) AS backlog_ratio,
    COUNT(*) OVER () AS tables_in_backlog,
    l.insert_past_line,
    MAX(l.dead_tuples) OVER () AS most_dead_tuples,
    FIRST_VALUE(concat_ws('.', l.schema_name, l.table_name)) OVER (ORDER BY l.dead_tuples DESC NULLS LAST) AS most_dead_table,
    FIRST_VALUE(l.database_name) OVER (ORDER BY l.dead_tuples DESC NULLS LAST) AS most_dead_database
FROM latest AS l
JOIN run_start AS rs
  ON  rs.database_name IS NOT DISTINCT FROM l.database_name
  AND rs.schema_name   IS NOT DISTINCT FROM l.schema_name
  AND rs.table_name    IS NOT DISTINCT FROM l.table_name";

    /// <summary>
    /// Wraparound read: the latest reading per database with the window's peak and first. A level, so never averaged
    /// (#2689). <c>database_gone</c> is the replication reads' rule (#4759, #4761). The <c>*_over_line_since</c> columns
    /// (#10136) start the current run over the line, NULL when none. The run is looked for from $5 minutes before $2,
    /// or a short window can never reach the sustained time. Everything else stays window-only. $1 server, $2/$3
    /// window.
    /// </summary>
    public const string PgTargetWraparoundSql = @"
WITH span AS (
    SELECT MIN(collection_time) AS first_at,
           MAX(collection_time) AS last_at,
           COUNT(DISTINCT collection_time) AS collections_in_window
    FROM pg_wraparound_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
marked AS (
    SELECT s.*,
           s.frozen_xid_age   >= s.autovacuum_freeze_max_age * $4           AS xid_over,
           s.min_multixid_age >= s.autovacuum_multixact_freeze_max_age * $4 AS multixact_over
    FROM pg_wraparound_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time >= $2 - make_interval(mins => $5)
    AND   s.collection_time <= $3
),
unders AS (
    SELECT m.*,
           MAX(m.collection_time) FILTER (WHERE NOT m.xid_over)       OVER (PARTITION BY m.database_name) AS last_xid_under_at,
           MAX(m.collection_time) FILTER (WHERE NOT m.multixact_over) OVER (PARTITION BY m.database_name) AS last_multixact_under_at
    FROM marked AS m
),
runs AS (
    SELECT u.*,
           MIN(u.collection_time) FILTER (
               WHERE u.xid_over
               AND   (u.last_xid_under_at IS NULL OR u.collection_time > u.last_xid_under_at)
           ) OVER (PARTITION BY u.database_name) AS xid_run_started_at,
           MIN(u.collection_time) FILTER (
               WHERE u.multixact_over
               AND   (u.last_multixact_under_at IS NULL OR u.collection_time > u.last_multixact_under_at)
           ) OVER (PARTITION BY u.database_name) AS multixact_run_started_at
    FROM unders AS u
),
in_window AS (
    SELECT r.*
    FROM runs AS r
    WHERE r.collection_time >= $2
)
SELECT DISTINCT ON (database_name)
    database_name,
    collection_time,
    frozen_xid_age,
    min_multixid_age,
    autovacuum_freeze_max_age,
    autovacuum_multixact_freeze_max_age,
    xids_remaining,
    multixids_remaining,
    MAX(frozen_xid_age)   OVER per_db AS window_peak_frozen_xid_age,
    MAX(min_multixid_age) OVER per_db AS window_peak_min_multixid_age,
    FIRST_VALUE(frozen_xid_age)   OVER ordered AS first_frozen_xid_age,
    FIRST_VALUE(min_multixid_age) OVER ordered AS first_min_multixid_age,
    FIRST_VALUE(collection_time)  OVER ordered AS first_seen_at,
    COUNT(*) OVER per_db AS samples_in_window,
    CASE WHEN sp.collections_in_window > 1
         THEN $3 - collection_time > GREATEST(2 * ((sp.last_at - sp.first_at) / (sp.collections_in_window - 1)), INTERVAL '2 minutes')
         ELSE FALSE
    END AS database_gone,
    xid_run_started_at       AS xid_over_line_since,
    multixact_run_started_at AS multixact_over_line_since
FROM in_window
CROSS JOIN span AS sp
WINDOW per_db AS (PARTITION BY database_name),
       ordered AS (PARTITION BY database_name ORDER BY collection_time ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY database_name, collection_time DESC";

    /// <summary>
    /// Xmin read: how persistently the horizon was held, and who held it. Persistence counts the winning <c>xmin_age</c>
    /// from any source (#3691), since holders can alternate: the longest run at or above $4
    /// (<see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>), ties to the newest. The collector
    /// writes nothing when unheld, so <c>held_fraction</c> is over holder-bearing captures only. The alert divides by
    /// <c>collection_log</c> successes (#3537, #3642), which this read may not name. $1 server, $2/$3 window.
    /// </summary>
    public const string PgTargetXminHoldSql = @"
WITH captures AS (
    SELECT DISTINCT ON (collection_time)
        collection_time,
        source,
        holder,
        xmin_age,
        (xmin_age >= $4) AS above_bar
    FROM pg_xmin_horizon
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   is_winner
    ORDER BY collection_time, xmin_age DESC, source
),
flagged AS (
    SELECT
        c.collection_time,
        c.source,
        c.holder,
        c.xmin_age,
        c.above_bar,
        ROW_NUMBER() OVER (ORDER BY c.collection_time)
            - ROW_NUMBER() OVER (PARTITION BY c.above_bar ORDER BY c.collection_time) AS run_key
    FROM captures AS c
),
runs AS (
    SELECT
        run_key,
        COUNT(*) AS captures_in_run,
        MIN(xmin_age) AS run_floor_age,
        MAX(xmin_age) AS run_peak_age,
        MAX(collection_time) AS run_end
    FROM flagged
    WHERE above_bar
    GROUP BY run_key
),
longest AS (
    SELECT run_key, captures_in_run, run_floor_age, run_peak_age
    FROM runs
    ORDER BY captures_in_run DESC, run_end DESC
    LIMIT 1
),
held AS (
    SELECT f.source, f.holder, f.collection_time
    FROM flagged AS f
    JOIN longest AS g ON g.run_key = f.run_key
    WHERE f.above_bar
),
shares AS (
    SELECT
        COUNT(*) FILTER (WHERE source = 'session')::double precision / NULLIF(COUNT(*), 0) AS backend_share,
        COUNT(*) FILTER (WHERE source IN ('replication_slot', 'replication_slot_catalog'))::double precision / NULLIF(COUNT(*), 0) AS slot_share,
        COUNT(*) FILTER (WHERE source = 'standby_feedback')::double precision / NULLIF(COUNT(*), 0) AS standby_share,
        COUNT(*) FILTER (WHERE source = 'prepared_transaction')::double precision / NULLIF(COUNT(*), 0) AS prepared_share,
        (SELECT COUNT(*) FROM (SELECT DISTINCT source, holder FROM held) AS d) AS distinct_holders
    FROM held
),
modal_holder AS (
    SELECT source, holder, COUNT(*) AS wins
    FROM held
    GROUP BY source, holder
    ORDER BY COUNT(*) DESC, MAX(collection_time) DESC
    LIMIT 1
),
modal_source AS (
    SELECT source, COUNT(*) AS wins
    FROM held
    GROUP BY source
    ORDER BY COUNT(*) DESC, MAX(collection_time) DESC
    LIMIT 1
),
window_stats AS (
    SELECT
        COUNT(DISTINCT collection_time) AS observations_total,
        MAX(xmin_age) FILTER (WHERE is_winner) AS peak_winning_age
    FROM pg_xmin_horizon
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
latest AS (
    SELECT source, holder, xmin_age, collection_time
    FROM captures
    ORDER BY collection_time DESC
    LIMIT 1
)
SELECT
    l.source,
    l.holder,
    l.xmin_age,
    l.collection_time,
    w.observations_total,
    w.peak_winning_age,
    coalesce(g.captures_in_run, 0) AS held_captures,
    g.run_floor_age,
    g.run_peak_age,
    coalesce(s.distinct_holders, 0) AS distinct_holders,
    s.backend_share,
    s.slot_share,
    s.standby_share,
    s.prepared_share,
    mh.source AS modal_holder_source,
    mh.holder AS modal_holder,
    coalesce(mh.wins, 0) AS modal_holder_captures,
    ms.source AS modal_source,
    coalesce(ms.wins, 0) AS modal_source_captures
FROM latest AS l
CROSS JOIN window_stats AS w
LEFT JOIN longest AS g ON true
LEFT JOIN shares AS s ON true
LEFT JOIN modal_holder AS mh ON true
LEFT JOIN modal_source AS ms ON true";

    /// <summary>
    /// How many backlogged tables the read returns. One fact is emitted, since the engine keys facts by
    /// <see cref="Fact.Key"/> and drops a second row under the same key. The extra rows ride in <see cref="Fact.Ranked"/> (#3691)
    /// so the card can name them. Three because the card is a summary, not the list (<see cref="FactRanked.MaxObjects"/>).
    /// </summary>
    private const int BacklogRowLimit = FactRanked.MaxObjects;

    /// <summary>
    /// How many disabled-and-backlogged tables the disabled read returns: the worst is the fact and every returned row
    /// rides in <see cref="Fact.Ranked"/> (#3691), so the advice names the rest. Three because the card is a summary, not the list (<see cref="FactRanked.MaxObjects"/>).
    /// </summary>
    private const int AutovacuumDisabledRowLimit = FactRanked.MaxObjects;

    /// <summary>
    /// Emits the vacuum facts. Each read degrades alone, so a missing table (a pre-V68 store) costs only its own fact.
    /// No rows in the window means no fact, and a disabled table with no backlog produces nothing. The wraparound
    /// read runs
    /// first because its <c>autovacuum_freeze_max_age</c> tops the xmin fact's severity ramp (#3691).
    /// </summary>
    private async partial Task CollectVacuumFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var freezeMaxAge = await ReadWraparoundTrendAsync(context, facts);
        var bases = await ReadAutovacuumBasesAsync(context);
        await ReadAutovacuumBacklogAsync(context, facts, bases);
        await ReadAutovacuumDisabledAsync(context, facts, bases);
        await ReadStaleStatisticsAsync(context, facts, bases);
        await ReadStalePartitionedStatisticsAsync(context, facts);
        await ReadXminHoldAsync(context, facts, freezeMaxAge);
        await ReadAutovacuumWorkersFactsAsync(context, facts);   /* #12132: PgTargetAutovacuumWorkersRead.cs */
    }

    /// <summary>The three fixed bases of an autovacuum trigger line and the version 18 cap, by the <c>pg_server_config</c> setting that
    /// holds each and the fact metadata key that carries it to the advice (#12154).</summary>
    private static readonly (string Setting, string Key)[] AutovacuumBaseSettings =
    [
        ("autovacuum_vacuum_threshold", PgTargetScorer.AutovacuumVacuumBaseKey),
        ("autovacuum_analyze_threshold", PgTargetScorer.AutovacuumAnalyzeBaseKey),
        ("autovacuum_vacuum_insert_threshold", PgTargetScorer.AutovacuumInsertBaseKey),
        ("autovacuum_vacuum_max_threshold", PgTargetScorer.AutovacuumVacuumMaxKey),
    ];

    /// <summary>The server-wide autovacuum bases in the newest config snapshot, by metadata key. The stored line is base + scale ×
    /// rows with the table's reloptions honoured, so the advice needs the server's own base (#12154). A setting the snapshot does not hold,
    /// or holds as a negative (<c>-1</c> turns insert vacuums off), is left out and the advice falls back to the engine default and says so.
    /// The cap is kept even at <c>-1</c>: its presence says the version 18 rules apply.
    /// A failed read returns no bases and is logged, not recorded as a vacuum failure, because the base only sharpens the advice.</summary>
    private async Task<Dictionary<string, double>> ReadAutovacuumBasesAsync(AnalysisContext context)
    {
        var bases = new Dictionary<string, double>(StringComparer.Ordinal);
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var (settings, _) = await ReadWalSettingsAsync(context, connection, PgTargetAutovacuumBasesSql);
            foreach (var (setting, key) in AutovacuumBaseSettings)
            {
                if (settings.TryGetValue(setting, out var row) && PgSettingValue.ToNumber(row.Setting) is { } value
                    && (value >= 0 || key == PgTargetScorer.AutovacuumVacuumMaxKey))
                    bases[key] = value;
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogWarning(
                ex,
                "[PgTargetFactCollector] ReadAutovacuumBasesAsync could not read the autovacuum thresholds from pg_server_config on server {ServerId} ({ServerName}); the autovacuum advice falls back to the engine defaults this pass and the backlog, disabled and stale statistics facts are still read: {Message}",
                context.ServerId, context.ServerName, ex.Message);
            context.RecordCollectionCaveat(
                "vacuum",
                "autovacuum_bases",
                "The autovacuum thresholds could not be read from pg_server_config this pass, so the autovacuum advice uses the engine defaults.");
            bases.Clear();
        }

        return bases;
    }

    private static void StampAutovacuumBases(Fact fact, Dictionary<string, double> bases)
    {
        foreach (var (key, value) in bases)
            fact.Metadata[key] = value;
    }

    /// <summary>#12154: the three autovacuum trigger-line bases and the version 18 cap, server-wide rows of the newest config snapshot
    /// (<c>$1</c> server, <c>$2</c> window end, <c>$3</c> the lower bound <see cref="ConfigSnapshotLowerBounds"/> hands it).
    /// Same shape as <see cref="PgTargetWalSettingsSql"/>.</summary>
    public const string PgTargetAutovacuumBasesSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.collection_time
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('autovacuum_vacuum_threshold', 'autovacuum_analyze_threshold', 'autovacuum_vacuum_insert_threshold', 'autovacuum_vacuum_max_threshold')";

    /// <summary>
    /// Emits <c>CONFIG_PG_AUTOVACUUM_DISABLED</c> for the worst table with <c>autovacuum_enabled</c> off that passes the
    /// backlog's persistence gate. "Hours past line" is the run's own span, never an assumed cadence. Server-wide
    /// autovacuum-off is read from the <c>CONFIG_PG_AUTOVACUUM_OFF</c> fact emitted earlier in this pass (absent
    /// reads 0).
    /// </summary>
    private async Task ReadAutovacuumDisabledAsync(AnalysisContext context, List<Fact> facts, Dictionary<string, double> bases)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetAutovacuumDisabledSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.BacklogPersistenceSamples);
            cmd.Parameters.AddWithValue(AutovacuumDisabledRowLimit);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var latestAt = reader.GetDateTime(3);
                var runStartedAt = reader.GetDateTime(15);
                var ratio = reader.IsDBNull(19) ? 0.0 : Convert.ToDouble(reader.GetValue(19));
                var runHours = (latestAt - runStartedAt).TotalHours;

                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var table = reader.IsDBNull(2) ? null : reader.GetString(2);
                var rowName = string.IsNullOrEmpty(table) ? null : string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}";

                if (fact is not null)
                {
                    /* Ranks 2 and 3, BY NAME (#3691 lane 43). Same column positions as the first row, and the
                       figures carry the same metadata names the subject's own ratio and hours ride under, so a
                       reader who knows the card's numbers knows these. A row whose name triple is entirely null
                       cannot be named and is therefore not ranked — an unnamed entry would break the list's own
                       promise that an entry names an object. */
                    if (rowName is not null)
                    {
                        fact.Ranked.Add(new RankedObject(
                            rowName,
                            databaseName,
                            ratio,
                            new Dictionary<string, double>(StringComparer.Ordinal)
                            {
                                [PgTargetScorer.BacklogRatioKey] = ratio,
                                [PgTargetScorer.BacklogHoursKey] = runHours,
                            }));
                    }
                    continue;
                }

                var live = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
                var dead = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
                var vacuumThreshold = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
                var inserts = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
                var insertThreshold = reader.IsDBNull(8) ? -1L : ToInt64(reader.GetValue(8));
                var totalBytes = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
                DateTime? lastAutovacuum = reader.IsDBNull(11) ? null : reader.GetDateTime(11);
                var samplesInWindow = ToInt64(reader.GetValue(13));
                var trailing = ToInt64(reader.GetValue(14));
                var disabledTables = ToInt64(reader.GetValue(20));

                /* The arm the ratio came from — the backlog read's re-derivation, so the advice names the right line. */
                var deadRatio = vacuumThreshold > 0 ? (double)dead / vacuumThreshold : 0.0;
                var insertRatio = reader.GetBoolean(21) ? (double)inserts / insertThreshold : 0.0;
                var insertArm = insertRatio > deadRatio;

                var serverOff = facts.Find(f => f.Key == PgTargetFactKeys.ConfigAutovacuumOff) is { Value: > 0 };

                fact = new Fact
                {
                    Source = PgTargetSources.VacuumSource,
                    Key = PgTargetFactKeys.ConfigAutovacuumDisabled,
                    Value = ratio,
                    ServerId = context.ServerId,
                    DatabaseName = databaseName,
                    ObjectName = rowName,
                    Relation = PgRelationName.From(schema, table),
                    Metadata =
                    {
                        [PgTargetScorer.BacklogRatioKey] = ratio,
                        [PgTargetScorer.BacklogArmIsInsertKey] = insertArm ? 1 : 0,
                        [PgTargetScorer.BacklogTrailingSamplesKey] = trailing,
                        [PgTargetScorer.BacklogSamplesInWindowKey] = samplesInWindow,
                        [PgTargetScorer.BacklogDeadTuplesKey] = dead,
                        [PgTargetScorer.BacklogVacuumThresholdKey] = vacuumThreshold,
                        [PgTargetScorer.BacklogLiveTuplesKey] = live,
                        [PgTargetScorer.BacklogInsertsSinceVacuumKey] = inserts,
                        [PgTargetScorer.BacklogInsertThresholdKey] = insertThreshold,
                        [PgTargetScorer.BacklogTotalBytesKey] = totalBytes,
                        [PgTargetScorer.BacklogHoursKey] = runHours,
                        [PgTargetScorer.BacklogTableAutovacuumDisabledKey] = 1,
                        [PgTargetScorer.AutovacuumDisabledTablesKey] = disabledTables,
                        [PgTargetScorer.AutovacuumDisabledServerOffKey] = serverOff ? 1 : 0,
                    },
                };

                /* Ranked[0] IS the subject: same name, same value, same figures under the same keys. The list is
                   populated only when a name exists, for the reason on the rank-2/3 arm above. */
                if (rowName is not null)
                {
                    fact.Ranked.Add(new RankedObject(
                        rowName,
                        databaseName,
                        ratio,
                        new Dictionary<string, double>(StringComparer.Ordinal)
                        {
                            [PgTargetScorer.BacklogRatioKey] = ratio,
                            [PgTargetScorer.BacklogHoursKey] = runHours,
                        }));
                }

                if (lastAutovacuum.HasValue)
                    fact.Metadata[PgTargetScorer.BacklogHoursSinceLastAutovacuumKey] = (AsNaive(context.TimeRangeEnd) - lastAutovacuum.Value).TotalHours;
            }

            if (fact is not null)
            {
                StampAutovacuumBases(fact, bases);
                facts.Add(fact);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Same table as the backlog read, same classification: pg_autovacuum_stats arrived in V68, 42P01 on
               a pre-migration store is quiet; an abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Emits <c>PG_STALE_STATISTICS</c> (#12135) for the table with the most modifications past its own analyze
    /// line, from <see cref="PgTargetStaleStatisticsSql"/>. The count of tables that met the gate is
    /// <see cref="PgTargetScorer.StaleStatsTablesKey"/>. Own degrade (42P01 on a pre-V68 store is quiet).
    /// </summary>
    private async Task ReadStaleStatisticsAsync(AnalysisContext context, List<Fact> facts, Dictionary<string, double> bases)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetStaleStatisticsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.BacklogPersistenceSamples);
            cmd.Parameters.AddWithValue(BacklogRowLimit);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var latestAt = reader.GetDateTime(3);
                var runStartedAt = reader.GetDateTime(14);
                var runHours = (latestAt - runStartedAt).TotalHours;
                var excess = reader.IsDBNull(15) ? 0L : ToInt64(reader.GetValue(15));
                var ratio = reader.IsDBNull(16) ? 0.0 : Convert.ToDouble(reader.GetValue(16));
                var mods = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));

                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var table = reader.IsDBNull(2) ? null : reader.GetString(2);
                var rowName = string.IsNullOrEmpty(table) ? null : string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}";

                /* Ranks 2 and 3, by name. A row with no name triple cannot be named and is not ranked, the backlog's rule. */
                if (fact is not null)
                {
                    if (rowName is not null)
                        fact.Ranked.Add(new RankedObject(rowName, databaseName, ratio, StaleFigures(ratio, excess, mods, runHours)));
                    continue;
                }

                var live = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
                var threshold = reader.IsDBNull(6) ? -1L : ToInt64(reader.GetValue(6));
                var neverAnalyzed = !reader.IsDBNull(7) && reader.GetBoolean(7);
                var disabled = !reader.IsDBNull(8) && reader.GetBoolean(8);
                var totalBytes = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));
                DateTime? lastAnalyze = reader.IsDBNull(10) ? null : reader.GetDateTime(10);
                DateTime? lastAutoanalyze = reader.IsDBNull(11) ? null : reader.GetDateTime(11);

                fact = new Fact
                {
                    Source = PgTargetSources.VacuumSource,
                    Key = PgTargetFactKeys.StaleStatistics,
                    Value = ratio,
                    ServerId = context.ServerId,
                    DatabaseName = databaseName,
                    ObjectName = rowName,
                    Relation = PgRelationName.From(schema, table),
                    Metadata =
                    {
                        [PgTargetScorer.StaleStatsRatioKey] = ratio,
                        [PgTargetScorer.StaleStatsModsKey] = mods,
                        [PgTargetScorer.StaleStatsThresholdKey] = threshold,
                        [PgTargetScorer.StaleStatsExcessKey] = excess,
                        [PgTargetScorer.StaleStatsNeverAnalyzedKey] = neverAnalyzed ? 1 : 0,
                        [PgTargetScorer.StaleStatsTablesKey] = ToInt64(reader.GetValue(17)),
                        [PgTargetScorer.BacklogTrailingSamplesKey] = ToInt64(reader.GetValue(13)),
                        [PgTargetScorer.BacklogSamplesInWindowKey] = ToInt64(reader.GetValue(12)),
                        [PgTargetScorer.BacklogLiveTuplesKey] = live,
                        [PgTargetScorer.BacklogTotalBytesKey] = totalBytes,
                        [PgTargetScorer.BacklogHoursKey] = runHours,
                        [PgTargetScorer.BacklogTableAutovacuumDisabledKey] = disabled ? 1 : 0,
                    },
                };

                /* Ranked[0] IS the subject: same name, same value, same figures. */
                if (rowName is not null)
                    fact.Ranked.Add(new RankedObject(rowName, databaseName, ratio, StaleFigures(ratio, excess, mods, runHours)));

                /* The later of the manual and automatic stamps: either one cleared a run of staleness. */
                var lastAny = lastAnalyze.HasValue && lastAutoanalyze.HasValue
                    ? (lastAnalyze.Value > lastAutoanalyze.Value ? lastAnalyze : lastAutoanalyze)
                    : lastAnalyze ?? lastAutoanalyze;
                if (lastAny.HasValue)
                    fact.Metadata[PgTargetScorer.StaleStatsHoursSinceAnalyzeKey] = (AsNaive(context.TimeRangeEnd) - lastAny.Value).TotalHours;
            }

            if (fact is not null)
            {
                StampAutovacuumBases(fact, bases);
                facts.Add(fact);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Same table and classification as the backlog read; an abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// The partitioned-parent statistics fact (#12135), from <see cref="PgTargetStalePartitionedParentSql"/>, in the
    /// stale-statistics shape. The gate count is <see cref="PgTargetScorer.StaleStatsTablesKey"/>.
    /// </summary>
    private async Task ReadStalePartitionedStatisticsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetStalePartitionedParentSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.BacklogPersistenceSamples);
            cmd.Parameters.AddWithValue(BacklogRowLimit);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var ratio = reader.IsDBNull(13) ? 0.0 : Convert.ToDouble(reader.GetValue(13));
                var moved = reader.IsDBNull(12) ? 0L : ToInt64(reader.GetValue(12));
                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var table = reader.IsDBNull(2) ? null : reader.GetString(2);
                var rowName = string.IsNullOrEmpty(table) ? null : string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}";
                var figures = new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    [PgTargetScorer.StaleStatsRatioKey] = ratio,
                    [PgTargetScorer.StaleStatsExcessKey] = moved,
                };

                if (fact is not null)
                {
                    if (rowName is not null)
                        fact.Ranked.Add(new RankedObject(rowName, databaseName, ratio, figures));
                    continue;
                }

                var neverAnalyzed = !reader.IsDBNull(7) && reader.GetBoolean(7);
                DateTime? lastAnalyze = reader.IsDBNull(8) ? null : reader.GetDateTime(8);
                DateTime? lastAutoanalyze = reader.IsDBNull(9) ? null : reader.GetDateTime(9);

                fact = new Fact
                {
                    Source = PgTargetSources.VacuumSource,
                    Key = PgTargetFactKeys.StalePartitionedStatistics,
                    Value = ratio,
                    ServerId = context.ServerId,
                    DatabaseName = databaseName,
                    ObjectName = rowName,
                    Relation = PgRelationName.From(schema, table),
                    Metadata =
                    {
                        [PgTargetScorer.StaleStatsRatioKey] = ratio,
                        [PgTargetScorer.StaleStatsExcessKey] = moved,
                        [PgTargetScorer.StaleStatsThresholdKey] = reader.IsDBNull(6) ? -1L : ToInt64(reader.GetValue(6)),
                        [PgTargetScorer.StaleStatsNeverAnalyzedKey] = neverAnalyzed ? 1 : 0,
                        [PgTargetScorer.StaleStatsTablesKey] = ToInt64(reader.GetValue(14)),
                        [PgTargetScorer.StalePartitionLiveRowsKey] = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4)),
                        [PgTargetScorer.StaleParentReltuplesKey] = reader.IsDBNull(5) ? -1L : ToInt64(reader.GetValue(5)),
                        [PgTargetScorer.BacklogTrailingSamplesKey] = ToInt64(reader.GetValue(11)),
                        [PgTargetScorer.BacklogSamplesInWindowKey] = ToInt64(reader.GetValue(10)),
                    },
                };

                if (rowName is not null)
                    fact.Ranked.Add(new RankedObject(rowName, databaseName, ratio, figures));

                var lastAny = lastAnalyze.HasValue && lastAutoanalyze.HasValue
                    ? (lastAnalyze.Value > lastAutoanalyze.Value ? lastAnalyze : lastAutoanalyze)
                    : lastAnalyze ?? lastAutoanalyze;
                if (lastAny.HasValue)
                    fact.Metadata[PgTargetScorer.StaleStatsHoursSinceAnalyzeKey] = (AsNaive(context.TimeRangeEnd) - lastAny.Value).TotalHours;
            }

            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Same table and classification as the stale-statistics read; an abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    private static Dictionary<string, double> StaleFigures(double ratio, long excess, long mods, double runHours) =>
        new(StringComparer.Ordinal)
        {
            [PgTargetScorer.StaleStatsRatioKey] = ratio,
            [PgTargetScorer.StaleStatsExcessKey] = excess,
            [PgTargetScorer.StaleStatsModsKey] = mods,
            [PgTargetScorer.BacklogHoursKey] = runHours,
        };

    private async Task ReadAutovacuumBacklogAsync(AnalysisContext context, List<Fact> facts, Dictionary<string, double> bases)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetAutovacuumBacklogSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.BacklogPersistenceSamples);
            cmd.Parameters.AddWithValue(BacklogRowLimit);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            /* The FIRST row is the fact's subject and nothing about it moved when the limit went from one to
               three (#3691 lane 43): same ObjectName, same Value, same metadata keys, read from the same
               columns of the same ORDER BY. Rows two and three are read by the loop at the end of this method
               and ride on Fact.Ranked — they add names to the card, never a second opinion about the worst. */
            var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
            var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
            var table = reader.IsDBNull(2) ? null : reader.GetString(2);
            var latestAt = reader.GetDateTime(3);
            var live = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var dead = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var vacuumThreshold = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
            var inserts = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
            var insertThreshold = reader.IsDBNull(8) ? -1L : ToInt64(reader.GetValue(8));
            var disabled = !reader.IsDBNull(9) && reader.GetBoolean(9);
            var totalBytes = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
            DateTime? lastAutovacuum = reader.IsDBNull(11) ? null : reader.GetDateTime(11);
            var autovacuumCount = reader.IsDBNull(12) ? 0L : ToInt64(reader.GetValue(12));
            var samplesInWindow = ToInt64(reader.GetValue(13));
            var trailing = ToInt64(reader.GetValue(14));
            var runStartedAt = reader.GetDateTime(15);
            var runFirstDead = reader.IsDBNull(16) ? 0L : ToInt64(reader.GetValue(16));
            var runFirstInserts = reader.IsDBNull(17) ? 0L : ToInt64(reader.GetValue(17));
            var runFirstAutovacuumCount = reader.IsDBNull(18) ? 0L : ToInt64(reader.GetValue(18));
            var ratio = reader.IsDBNull(19) ? 0.0 : Convert.ToDouble(reader.GetValue(19));
            var tablesInBacklog = ToInt64(reader.GetValue(20));

            /* Which arm the ratio came from — the same GREATEST the SQL ranked on, re-derived here so the
               metadata names the arm the number belongs to. */
            var deadRatio = vacuumThreshold > 0 ? (double)dead / vacuumThreshold : 0.0;
            var insertRatio = reader.GetBoolean(21) ? (double)inserts / insertThreshold : 0.0;
            var insertArm = insertRatio > deadRatio;

            var fact = new Fact
            {
                Source = PgTargetSources.VacuumSource,
                Key = PgTargetFactKeys.AutovacuumBacklog,
                Value = ratio,
                ServerId = context.ServerId,
                DatabaseName = databaseName,
                ObjectName = string.IsNullOrEmpty(table) ? null : string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}",
                Relation = PgRelationName.From(schema, table),
                Metadata =
                {
                    [PgTargetScorer.BacklogRatioKey] = ratio,
                    [PgTargetScorer.BacklogArmIsInsertKey] = insertArm ? 1 : 0,
                    [PgTargetScorer.BacklogTrailingSamplesKey] = trailing,
                    [PgTargetScorer.BacklogSamplesInWindowKey] = samplesInWindow,
                    [PgTargetScorer.BacklogDeadTuplesKey] = dead,
                    [PgTargetScorer.BacklogVacuumThresholdKey] = vacuumThreshold,
                    [PgTargetScorer.BacklogLiveTuplesKey] = live,
                    [PgTargetScorer.BacklogInsertsSinceVacuumKey] = inserts,
                    [PgTargetScorer.BacklogInsertThresholdKey] = insertThreshold,
                    [PgTargetScorer.BacklogTableAutovacuumDisabledKey] = disabled ? 1 : 0,
                    [PgTargetScorer.BacklogTablesKey] = tablesInBacklog,
                    [PgTargetScorer.BacklogTotalBytesKey] = totalBytes,
                },
            };

            /* Slope: a LEVEL (n_dead_tup / n_ins_since_vacuum are gauges) differenced across the run and divided
               by the run's own span — the series' timestamps, not the nominal window and not an assumed cadence.
               A run whose samples share a timestamp has no span to divide by and says so. */
            var runHours = (latestAt - runStartedAt).TotalHours;
            fact.Metadata[PgTargetScorer.BacklogHoursKey] = runHours;
            if (runHours > 0)
            {
                var delta = insertArm ? inserts - runFirstInserts : dead - runFirstDead;
                fact.Metadata[PgTargetScorer.BacklogSlopePerHourKey] = delta / runHours;
                fact.Metadata[PgTargetScorer.BacklogSlopeComputableKey] = 1;
            }
            else
            {
                fact.Metadata[PgTargetScorer.BacklogSlopeComputableKey] = 0;
            }

            /* autovacuum_count is CUMULATIVE: difference the run's ends, never sum. Backwards = a statistics
               reset (pg_stat_reset, a crash), which is "unknown", not zero runs. */
            var runs = autovacuumCount - runFirstAutovacuumCount;
            if (runs >= 0)
            {
                fact.Metadata[PgTargetScorer.BacklogAutovacuumRunsKey] = runs;
                fact.Metadata[PgTargetScorer.BacklogRunsComputableKey] = 1;
            }
            else
            {
                fact.Metadata[PgTargetScorer.BacklogRunsComputableKey] = 0;
            }

            if (lastAutovacuum.HasValue)
                fact.Metadata[PgTargetScorer.BacklogHoursSinceLastAutovacuumKey] = (AsNaive(context.TimeRangeEnd) - lastAutovacuum.Value).TotalHours;

            /* The D5 stamps onto the knob, off the config fact emitted a moment ago (emission order: Config before
               Vacuum) — the same seam PgTargetFactCollector.Database.cs uses to stamp the spill rate onto work_mem.
               CONFIG_PG_MAINT_WORK_MEM's source is pg_config, so its base comes from ScoreConfigFact, which receives
               one fact and no lookup; the backlog and the major version have to be ON the fact for the knob to score anything
               (PgTargetScorer.Config.cs, ScoreConfigMaintWorkMem). Absent (no backlog fact) the knob stays context. */
            var maintWorkMem = facts.Find(f => f.Key == PgTargetFactKeys.ConfigMaintWorkMem);
            if (maintWorkMem is not null)
            {
                maintWorkMem.Metadata[PgTargetScorer.MaintWorkMemBacklogRatioKey] = ratio;
                /* The table with the most dead tuples, not the subject: a large table has a large line, so its ratio ranks low. */
                var mostDead = reader.IsDBNull(22) ? 0L : ToInt64(reader.GetValue(22));
                maintWorkMem.Metadata[PgTargetScorer.MaintWorkMemBacklogDeadTuplesKey] = mostDead;
                maintWorkMem.Ranked = [new RankedObject(reader.GetString(23), reader.IsDBNull(24) ? null : reader.GetString(24), mostDead)];
                if (facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion) is { } version)
                    maintWorkMem.Metadata[PgTargetScorer.MaintWorkMemServerMajorKey] = version.Value;
            }

            /* Ranked (#3691 lane 43): [0] IS the subject — same name, same ratio, same figures under the same
               keys the metadata above uses — then rows two and three in the read's own rank order. The SQL's
               ORDER BY is the rank and nothing here re-sorts it. A row with no name triple at all cannot be
               named and is therefore not ranked; an unnamed entry would break the list's own promise. */
            StampBacklogRanked(fact, fact.ObjectName, databaseName, ratio, runHours, insertArm, dead, inserts, runFirstDead, runFirstInserts);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var rowSchema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var rowTable = reader.IsDBNull(2) ? null : reader.GetString(2);
                var rowName = string.IsNullOrEmpty(rowTable) ? null : string.IsNullOrEmpty(rowSchema) ? rowTable : $"{rowSchema}.{rowTable}";

                var rowDead = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
                var rowVacuumThreshold = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
                var rowInserts = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
                var rowInsertThreshold = reader.IsDBNull(8) ? -1L : ToInt64(reader.GetValue(8));

                /* Each ranked row's own arm, re-derived the way the subject's is — a table whose insert line is
                   the binding one has an insert slope, and mixing the two arms across rows would put counts from
                   different quantities under one figure name. */
                var rowDeadRatio = rowVacuumThreshold > 0 ? (double)rowDead / rowVacuumThreshold : 0.0;
                var rowInsertRatio = reader.GetBoolean(21) ? (double)rowInserts / rowInsertThreshold : 0.0;

                StampBacklogRanked(
                    fact,
                    rowName,
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(19) ? 0.0 : Convert.ToDouble(reader.GetValue(19)),
                    (reader.GetDateTime(3) - reader.GetDateTime(15)).TotalHours,
                    rowInsertRatio > rowDeadRatio,
                    rowDead,
                    rowInserts,
                    reader.IsDBNull(16) ? 0L : ToInt64(reader.GetValue(16)),
                    reader.IsDBNull(17) ? 0L : ToInt64(reader.GetValue(17)));
            }

            StampAutovacuumBases(fact, bases);
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_autovacuum_stats arrived in V68 and does not run in recovery (AppliesTo => !IsInRecovery) — a
               pre-migration store raises 42P01, classified quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// One <see cref="Fact.Ranked"/> entry for a backlog row: the ratio to the table's own line as the value, and ratio, run hours
    /// and slope per hour as figures under the subject's metadata key names (#3691). The slope figure is omitted when the run has no span to divide by,
    /// because a zero slope means "flat", not "unknown".
    /// A null <paramref name="objectName"/> is not ranked, since <see cref="RankedObject"/> carries a name and the store's name columns are nullable.
    /// </summary>
    private static void StampBacklogRanked(
        Fact fact,
        string? objectName,
        string? databaseName,
        double ratio,
        double runHours,
        bool insertArm,
        long dead,
        long inserts,
        long runFirstDead,
        long runFirstInserts)
    {
        if (string.IsNullOrEmpty(objectName))
            return;

        var figures = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            [PgTargetScorer.BacklogRatioKey] = ratio,
            [PgTargetScorer.BacklogHoursKey] = runHours,
        };
        if (runHours > 0)
            figures[PgTargetScorer.BacklogSlopePerHourKey] = (insertArm ? inserts - runFirstInserts : dead - runFirstDead) / runHours;

        fact.Ranked.Add(new RankedObject(objectName, databaseName, ratio, figures));
    }

    /// <summary>
    /// Emits <c>PG_WRAPAROUND_TREND</c> for the relatively-worst (database, counter) and returns that
    /// database's <c>autovacuum_freeze_max_age</c> (0 when nothing was read) for the xmin fact's ramp.
    /// "Worst" is decided by <see cref="PgTargetScorer.GradeWraparoundCounter"/>, severity first, then the fraction of the counter's own setting,
    /// so a Critical MultiXact is never hidden behind a Warning XID with a bigger raw number.
    /// </summary>
    private async Task<long> ReadWraparoundTrendAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetWraparoundSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            /* The shared Warning line, so the run the SQL finds and the grade below use one definition. */
            cmd.Parameters.AddWithValue(PostgresOutagePredictorThresholds.WraparoundWarningFractionOfFreezeMaxAge);
            /* The lookback before the window start that run detection reads, so a short window still sees a run
               that began before it. */
            cmd.Parameters.AddWithValue(PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes);

            Fact? worst = null;
            var worstSeverity = -1.0;
            var worstFraction = -1.0;
            long worstFreezeMaxAge = 0;
            var databases = 0;
            var graded = 0;

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                databases++;
                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var latestAt = reader.GetDateTime(1);
                var xidAge = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
                var multiAge = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
                var freezeMaxAge = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
                var multiFreezeMaxAge = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
                var xidsRemaining = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
                var multiRemaining = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
                var xidPeak = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
                var multiPeak = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));
                var firstXidAge = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
                var firstMultiAge = reader.IsDBNull(11) ? 0L : ToInt64(reader.GetValue(11));
                var firstSeenAt = reader.GetDateTime(12);
                var samples = ToInt64(reader.GetValue(13));
                /* #4761: a database whose latest row is well before the window's end was dropped. */
                var databaseGone = !reader.IsDBNull(14) && reader.GetBoolean(14);

                /* #2689: "keeping up" = the latest reading is below the window's peak — the counter has come
                   down at least once inside the window. Latest == peak (including a one-sample window) reads
                   as NOT keeping up, the conservative default PostgresAlertInfo takes. */
                var xidKeepingUp = xidAge < xidPeak;
                var multiKeepingUp = multiAge < multiPeak;

                /* #10136: how long each counter has been in its current run at or over its setting, measured from
                   the run's first sample to the latest one. 0 when the counter is not in a run. */
                var xidOverLineMinutes = reader.IsDBNull(15) ? 0.0 : Math.Max(0.0, (latestAt - reader.GetDateTime(15)).TotalMinutes);
                var multiOverLineMinutes = reader.IsDBNull(16) ? 0.0 : Math.Max(0.0, (latestAt - reader.GetDateTime(16)).TotalMinutes);

                var xid = PgTargetScorer.GradeWraparoundCounter(xidAge, freezeMaxAge, xidKeepingUp, xidOverLineMinutes);
                var multi = PgTargetScorer.GradeWraparoundCounter(multiAge, multiFreezeMaxAge, multiKeepingUp, multiOverLineMinutes);
                var xidFraction = freezeMaxAge > 0 ? (double)xidAge / freezeMaxAge : 0.0;
                var multiFraction = multiFreezeMaxAge > 0 ? (double)multiAge / multiFreezeMaxAge : 0.0;

                var multiWins = multi.Severity > xid.Severity
                    || (multi.Severity == xid.Severity && multiFraction > xidFraction);
                var severity = multiWins ? multi.Severity : xid.Severity;
                var fraction = multiWins ? multiFraction : xidFraction;
                if (!databaseGone && severity > 0) graded++;

                /* Databases still reporting rank ahead of a gone one, whatever its last reading was (#4761). */
                var rank = databaseGone ? -0.5 : severity;
                if (rank < worstSeverity || (rank == worstSeverity && fraction <= worstFraction))
                    continue;

                worstSeverity = rank;
                worstFraction = fraction;
                worstFreezeMaxAge = freezeMaxAge;

                var age = multiWins ? multiAge : xidAge;
                var firstAge = multiWins ? firstMultiAge : firstXidAge;
                var remaining = multiWins ? multiRemaining : xidsRemaining;
                var fact = new Fact
                {
                    Source = PgTargetSources.VacuumSource,
                    Key = PgTargetFactKeys.WraparoundTrend,
                    Value = age,
                    ServerId = context.ServerId,
                    DatabaseName = databaseName,
                    Metadata =
                    {
                        [PgTargetScorer.WraparoundXidAgeKey] = xidAge,
                        [PgTargetScorer.WraparoundMultiXactAgeKey] = multiAge,
                        [PgTargetScorer.WraparoundFreezeMaxAgeKey] = freezeMaxAge,
                        [PgTargetScorer.WraparoundMultiXactFreezeMaxAgeKey] = multiFreezeMaxAge,
                        [PgTargetScorer.WraparoundXidPeakKey] = xidPeak,
                        [PgTargetScorer.WraparoundMultiXactPeakKey] = multiPeak,
                        [PgTargetScorer.WraparoundXidKeepingUpKey] = xidKeepingUp ? 1 : 0,
                        [PgTargetScorer.WraparoundMultiXactKeepingUpKey] = multiKeepingUp ? 1 : 0,
                        [PgTargetScorer.WraparoundXidOverLineMinutesKey] = xidOverLineMinutes,
                        [PgTargetScorer.WraparoundMultiXactOverLineMinutesKey] = multiOverLineMinutes,
                        [PgTargetScorer.WraparoundCounterIsMultiXactKey] = multiWins ? 1 : 0,
                        [PgTargetScorer.WraparoundXidsRemainingKey] = xidsRemaining,
                        [PgTargetScorer.WraparoundMultiXidsRemainingKey] = multiRemaining,
                        [PgTargetScorer.WraparoundArmKey] = multiWins ? multi.Arm : xid.Arm,
                        [PgTargetScorer.WraparoundSamplesKey] = samples,
                        [PgTargetScorer.WraparoundDatabaseGoneKey] = databaseGone ? 1 : 0,
                        [PgTargetScorer.WraparoundMinutesSinceLastSeenKey] = (AsNaive(context.TimeRangeEnd) - latestAt).TotalMinutes,
                    },
                };

                /* Slope → time-to-wall: the worst counter's change across the window over the window's own
                   span. Positive slope → hours to the 2^31 wall from xids_remaining; zero or negative (autovacuum
                   clawed it back) → NOT computable, and the fact says so rather than carrying an infinity. */
                var spanHours = (latestAt - firstSeenAt).TotalHours;
                var slope = spanHours > 0 ? (age - firstAge) / spanHours : 0.0;
                fact.Metadata[PgTargetScorer.WraparoundSlopePerHourKey] = slope;
                if (slope > 0 && remaining > 0)
                {
                    fact.Metadata[PgTargetScorer.WraparoundHoursToWallKey] = remaining / slope;
                    fact.Metadata[PgTargetScorer.WraparoundTimeToWallComputableKey] = 1;
                }
                else
                {
                    fact.Metadata[PgTargetScorer.WraparoundTimeToWallComputableKey] = 0;
                }

                worst = fact;
            }

            if (worst is null) return 0;

            worst.Metadata[PgTargetScorer.WraparoundDatabasesKey] = databases;
            worst.Metadata[PgTargetScorer.WraparoundDatabasesGradedKey] = graded;
            facts.Add(worst);
            return worstFreezeMaxAge;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_wraparound_stats arrived in V63 — a pre-migration store raises 42P01, classified quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
            return 0;
        }
    }

    private async Task ReadXminHoldAsync(AnalysisContext context, List<Fact> facts, long freezeMaxAge)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetXminHoldSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PostgresOutagePredictorThresholds.XminAgeWarningThreshold);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            /* Zero rows is the HEALTHY state (an unheld horizon stores nothing) — no fact, never a zero. */
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var latestSource = reader.IsDBNull(0) ? null : reader.GetString(0);
            var latestHolder = reader.IsDBNull(1) ? null : reader.GetString(1);
            var xminAge = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var lastSeenAt = reader.GetDateTime(3);
            var observationsTotal = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var peakWinningAge = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var heldCaptures = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
            var runFloorAge = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
            var runPeakAge = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
            var distinctHolders = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));
            var backendShare = reader.IsDBNull(10) ? 0.0 : Convert.ToDouble(reader.GetValue(10), CultureInfo.InvariantCulture);
            var slotShare = reader.IsDBNull(11) ? 0.0 : Convert.ToDouble(reader.GetValue(11), CultureInfo.InvariantCulture);
            var standbyShare = reader.IsDBNull(12) ? 0.0 : Convert.ToDouble(reader.GetValue(12), CultureInfo.InvariantCulture);
            var preparedShare = reader.IsDBNull(13) ? 0.0 : Convert.ToDouble(reader.GetValue(13), CultureInfo.InvariantCulture);
            var modalHolderSource = reader.IsDBNull(14) ? null : reader.GetString(14);
            var modalHolder = reader.IsDBNull(15) ? null : reader.GetString(15);
            var modalHolderCaptures = reader.IsDBNull(16) ? 0L : ToInt64(reader.GetValue(16));
            var modalSource = reader.IsDBNull(17) ? null : reader.GetString(17);
            var modalSourceCaptures = reader.IsDBNull(18) ? 0L : ToInt64(reader.GetValue(18));

            /* Attribution is a SHARE of the held run, and a share under the dominance line names nobody. Five
               transactions taking turns is not "session:4242 held the horizon" however recently 4242 won: the
               fact says N holders alternated, the ObjectName stays empty, and the holder_source code stays 0 so
               every consumer that keys on a kind (the idle-in-transaction leaf, the slot-xmin amplifier, this
               family's own remedy arms) closes rather than picking one of five at random. */
            var modalHolderShare = heldCaptures > 0 ? (double)modalHolderCaptures / heldCaptures : 0.0;
            var modalSourceShare = heldCaptures > 0 ? (double)modalSourceCaptures / heldCaptures : 0.0;
            var holderAttributed = heldCaptures > 0 && modalHolderShare >= PgTargetScorer.XminHolderDominanceShare;
            var sourceAttributed = heldCaptures > 0 && modalSourceShare >= PgTargetScorer.XminHolderDominanceShare;

            /* No held run to attribute over (a transient hold, or a horizon that never reached the bar): the
               latest capture IS the whole story, so it supplies the subject, exactly as v1 did. */
            var noRun = heldCaptures == 0;
            var subjectSource = noRun ? latestSource : (sourceAttributed ? modalSource : null);
            var subjectHolder = noRun ? latestHolder : (holderAttributed ? modalHolder : null);
            var subjectHolderSource = noRun ? latestSource : modalHolderSource;
            var objectName = subjectHolder is { Length: > 0 }
                ? $"{subjectHolderSource}:{subjectHolder}"
                : subjectSource;

            var fact = new Fact
            {
                Source = PgTargetSources.VacuumSource,
                Key = PgTargetFactKeys.XminHold,
                Value = xminAge,
                ServerId = context.ServerId,
                /* source:holder, the evaluator's subject shape, so the story names the same thing the alert did —
                   but only when ONE holder dominated the held run. Under alternation there is no subject and the
                   advice says "N holders alternated" instead of naming the last one to win. */
                ObjectName = objectName,
                Metadata =
                {
                    [PgTargetScorer.XminAgeKey] = xminAge,
                    [PgTargetScorer.XminHolderSourceKey] = PgTargetAdvice.HolderSourceCode(subjectSource),
                    [PgTargetScorer.XminLatestHolderSourceKey] = PgTargetAdvice.HolderSourceCode(latestSource),
                    [PgTargetScorer.XminObservationsTotalKey] = observationsTotal,
                    [PgTargetScorer.XminHeldCapturesKey] = heldCaptures,
                    [PgTargetScorer.XminHeldFractionKey] = observationsTotal > 0 ? (double)heldCaptures / observationsTotal : 0.0,
                    [PgTargetScorer.XminHorizonFloorAgeKey] = runFloorAge,
                    [PgTargetScorer.XminHorizonRunPeakAgeKey] = runPeakAge,
                    [PgTargetScorer.XminPeakWinningAgeKey] = peakWinningAge,
                    [PgTargetScorer.XminDistinctHoldersKey] = distinctHolders,
                    [PgTargetScorer.XminWinnerBackendShareKey] = backendShare,
                    [PgTargetScorer.XminWinnerSlotShareKey] = slotShare,
                    [PgTargetScorer.XminWinnerStandbyShareKey] = standbyShare,
                    [PgTargetScorer.XminWinnerPreparedShareKey] = preparedShare,
                    [PgTargetScorer.XminModalHolderCapturesKey] = modalHolderCaptures,
                    [PgTargetScorer.XminModalHolderShareKey] = modalHolderShare,
                    [PgTargetScorer.XminDominantSourceShareKey] = modalSourceShare,
                    [PgTargetScorer.XminHolderAttributedKey] = holderAttributed ? 1 : 0,
                    [PgTargetScorer.XminMinutesSinceLastHolderKey] = (AsNaive(context.TimeRangeEnd) - lastSeenAt).TotalMinutes,
                },
            };
            if (freezeMaxAge > 0)
                fact.Metadata[PgTargetScorer.XminFreezeMaxAgeKey] = freezeMaxAge;

            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_xmin_horizon arrived in V66 — a pre-migration store raises 42P01, classified quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
