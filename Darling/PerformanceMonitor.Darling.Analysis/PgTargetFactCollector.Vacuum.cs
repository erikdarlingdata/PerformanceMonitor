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
    /// The per-table backlog read: every table whose LATEST <see cref="PgTargetScorer.BacklogPersistenceSamples"/>
    /// (<c>$4</c>) consecutive hourly samples sit past the engine's own trigger line, ranked worst-first by the
    /// ratio to that line, <c>$5</c> rows. Pattern: <c>DarlingPgAutovacuumReader.PgAutovacuumSql</c> — the same
    /// two-arm line (dead tuples against <c>vacuum_threshold</c>, inserts against <c>insert_vacuum_threshold</c>
    /// where the major has it; the <c>-1</c> sentinel stays out of the arithmetic), the same ratio-not-count
    /// ranking with disabled tables first, the same <c>IS NOT DISTINCT FROM</c> joins on the nullable name
    /// triple — plus what only an analysis read adds:
    /// <list type="bullet">
    /// <item><description><b>Persistence</b>: <c>trailing_samples_past_line</c> counts samples past the line
    /// with no clear sample after them (everything newer than the table's last clear reading), so one clear
    /// hour resets the run. "Consecutive" is by sample, which at the hourly cadence is by hour.</description></item>
    /// <item><description><b>Slope inputs</b>: the run's first sample (<c>run_started_at</c>, its dead and
    /// insert gauges) beside the latest, so the caller divides a LEVEL's change by the run's own span — never
    /// the nominal window, never an assumed cadence.</description></item>
    /// <item><description><b>Run count inputs</b>: <c>autovacuum_count</c> at both ends of the run. It is a
    /// CUMULATIVE counter (the store keeps PostgreSQL counters raw), so it is differenced by the caller and
    /// never summed; a negative difference is a statistics reset and reads as "unknown".</description></item>
    /// <item><description><c>tables_in_backlog</c>: how many tables met the gate, computed before the LIMIT
    /// (window functions run before it), so the one fact can say how many others there are.</description></item>
    /// </list>
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> persistence samples, <c>$5</c> row limit.
    ///
    /// <para><b>Composition (#3691 step 22).</b> The CTE chain and the projection are the private
    /// <see cref="BacklogRunsCte"/> / <see cref="BacklogProjection"/> halves, and this const and
    /// <see cref="PgTargetAutovacuumDisabledSql"/> are each <c>halves + own WHERE / ORDER / LIMIT</c> — a
    /// compile-time constant either way (<c>const</c> concatenation), so <c>AllSql</c>'s reflection closure and
    /// the dialect / FROM-target censuses read the finished text. One run definition, two reads: the disabled
    /// read is "the same runs, only the tables whose reloption is off", and a second copy of ninety lines of
    /// window arithmetic would be the first place the two drifted.</para>
    /// </summary>
    public const string PgTargetAutovacuumBacklogSql = BacklogRunsCte + BacklogProjection + @"
WHERE l.trailing_samples_past_line >= $4
ORDER BY
    l.autovacuum_disabled DESC,
    backlog_ratio DESC NULLS LAST,
    GREATEST(l.dead_tuples, l.inserts_since_vacuum) DESC
LIMIT $5";

    /// <summary>
    /// The per-table DISABLED read (#3691 step 22, design §3.1): the same runs as
    /// <see cref="PgTargetAutovacuumBacklogSql"/>, restricted to tables whose <c>autovacuum_enabled</c> reloption
    /// is off (<c>autovacuum_disabled</c>, stamped per row by the collector from <c>reloptions</c>) that ALSO
    /// met the persistence gate — a disabled table with no backlog is not returned, because someone may be
    /// vacuuming it by hand and the fact would be an opinion about their schedule. Ranked worst-first by the
    /// ratio to the table's own line; <c>tables_in_backlog</c> here counts the DISABLED tables that met the gate
    /// (the window function runs after this WHERE). <c>$5</c> is the top-N the fact carries the shape of.
    /// </summary>
    public const string PgTargetAutovacuumDisabledSql = BacklogRunsCte + BacklogProjection + @"
WHERE l.autovacuum_disabled
AND   l.trailing_samples_past_line >= $4
ORDER BY
    backlog_ratio DESC NULLS LAST,
    GREATEST(l.dead_tuples, l.inserts_since_vacuum) DESC
LIMIT $5";

    /// <summary>
    /// The stale-statistics read (#12135): the analyze arm of the same stored hourly <c>pg_autovacuum_stats</c>
    /// samples. A sample is STALE when <c>mods_since_analyze</c> is past the table's own <c>analyze_threshold</c>
    /// (the collector stores the line with reloptions honoured; <c>-1</c> is the "unknown" sentinel and never
    /// counts), or the table holds rows (<c>live_tuples &gt; 0</c>), has neither a <c>last_analyze</c> nor a
    /// <c>last_autoanalyze</c>, and its line cannot say whether autoanalyze should have run: the line is unknown
    /// (<c>-1</c> or NULL) or autovacuum is off for the table (#12212). A never-analyzed table with a known line and
    /// autovacuum on is stale only through the line, like any other table. The run logic is the backlog's:
    /// <c>trailing_samples_past_line</c> counts stale samples with no clear sample after them,
    /// so one clear hour resets it, and the table must have
    /// <c>$4</c> of them. A run also ends at an analyze (#12135): the collector stores only tables with pending
    /// work, so the clear sample after an analyze is often never stored, and a busy table that crosses the line
    /// every hour while autoanalyze keeps up would count as one long run. The newest of <c>last_analyze</c> and
    /// <c>last_autoanalyze</c> advancing between two stored samples of the table, or the table missing from a
    /// capture of its database in between (it had nothing pending), ends the run, which then starts at the first
    /// stale sample after that. A never-analyzed table has no stamp and keeps the clear-sample rule, and it is only called that when no reset of the
    /// cumulative statistics can explain the empty stamps (#12135): no earlier stored sample of the table carried a stamp,
    /// and its database's stored <c>pg_database_stats.stats_reset</c> is not inside the window. When the store cannot
    /// tell a reset from a new table (a reset before the window, or one that PostgreSQL does not stamp) the table is
    /// still named, and the advice states only what the stamps show. The table's newest sample must be its database's newest pass: a table that was analyzed
    /// and went quiet writes no row at all (the collector stores only tables with pending work), so without that
    /// check its last stale row would read as stale for the rest of the window. Ranked by modifications past the
    /// threshold (<c>mods_past_threshold</c>), never-analyzed tables after the ones with an excess, <c>$5</c> rows.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> persistence samples, <c>$5</c> row limit.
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
            PARTITION BY database_name, schema_name, table_name
            ORDER BY collection_time
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_stamp
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   is_partitioned_parent IS NOT TRUE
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
    ) AS n
),
captures AS (
    SELECT
        database_name, collection_time,
        LAG(collection_time) OVER (PARTITION BY database_name ORDER BY collection_time) AS prev_capture_time
    FROM (SELECT DISTINCT database_name, collection_time FROM samples) AS d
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
        MAX(CASE WHEN NOT (s.past_line OR s.never_stale) THEN s.collection_time END) OVER per_table AS last_clear_time,
        MAX(s.collection_time) OVER per_db AS database_newest
    FROM stepped AS s
    WINDOW
        per_table AS (PARTITION BY s.database_name, s.schema_name, s.table_name),
        per_db AS (PARTITION BY s.database_name)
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
    /// The partitioned-parent statistics read (#12135). The collector stores one <c>is_partitioned_parent</c> row per root
    /// parent each pass (PostgreSQL 14 and later), with the sum of its leaf partitions' live tuples, its <c>reltuples</c>
    /// (-1 = never analyzed) and the analyze line autovacuum would use. A sample is STALE when the parent was never analyzed
    /// while its partitions hold rows (no stamp on this or any earlier sample, and no <c>pg_database_stats.stats_reset</c>
    /// inside the window, because a reset empties the stamps while <c>pg_statistic</c> stays), or the partitions' live rows
    /// differ from the parent's <c>reltuples</c> by more than the analyze line (not read after a reset in the window, which
    /// zeroes <c>n_live_tup</c>). The parent must be stale in each of its newest <c>$4</c> samples, so an ANALYZE (which
    /// clears the stamp test or moves <c>reltuples</c>) ends the run, and its newest sample must be its database's newest
    /// pass over every stored row of the database (#12220), so a dropped parent stops reading once any later pass stores a row for its database. A quiet
    /// database with no pending plain table keeps the parent's last sample as its newest pass until it leaves the window
    /// (<c>PgAutovacuumStatsCollector</c> stores a plain table only when it has pending work). A parent never stored (a PostgreSQL older than 14, or no sample yet) returns
    /// no row. Ranked by the ratio to the line. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c>
    /// persistence samples, <c>$5</c> row limit.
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
        (vacuum_threshold > 0 AND dead_tuples > vacuum_threshold)
            OR (insert_vacuum_threshold > 0 AND inserts_since_vacuum > insert_vacuum_threshold) AS past_line
    FROM pg_autovacuum_stats
    WHERE server_id = $1
    AND   is_partitioned_parent IS NOT TRUE
    AND   collection_time >= $2
    AND   collection_time <= $3
),
marked AS (
    SELECT
        s.*,
        COUNT(*) OVER per_table AS samples_in_window,
        MAX(CASE WHEN NOT past_line THEN collection_time END) OVER per_table AS last_clear_time
    FROM samples AS s
    WINDOW per_table AS (PARTITION BY database_name, schema_name, table_name)
),
runs AS (
    SELECT
        m.*,
        COUNT(*) FILTER (WHERE past_line AND (last_clear_time IS NULL OR collection_time > last_clear_time))
            OVER per_table AS trailing_samples_past_line,
        MIN(collection_time) FILTER (WHERE past_line AND (last_clear_time IS NULL OR collection_time > last_clear_time))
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
            WHEN l.insert_vacuum_threshold > 0
                THEN l.inserts_since_vacuum::numeric / l.insert_vacuum_threshold
            ELSE 0
        END
    ) AS backlog_ratio,
    COUNT(*) OVER () AS tables_in_backlog
FROM latest AS l
JOIN run_start AS rs
  ON  rs.database_name IS NOT DISTINCT FROM l.database_name
  AND rs.schema_name   IS NOT DISTINCT FROM l.schema_name
  AND rs.table_name    IS NOT DISTINCT FROM l.table_name";

    /// <summary>
    /// The wraparound read: the LATEST reading per database with the window's peak and FIRST reading for each
    /// counter. Pattern: <c>DarlingPgWraparoundReader.PgWraparoundSql</c> — a level, not accumulated work, so
    /// the current value is read (never averaged, never summed) and the window peak answers "did autovacuum
    /// claw it back" (#2689's <c>FreezingIsKeepingUp</c>: latest below peak). The first reading is what this
    /// read adds, for the slope → time-to-wall arithmetic; the two counters ride separately because they
    /// are graded against different settings (<c>PostgresAlertInfo</c>'s per-counter argument) and are never
    /// collapsed. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    ///
    /// <para><b>Last seen (#4761).</b> <c>database_gone</c> is the replication reads' rule (#4759) applied to each database:
    /// its latest row is older than twice the table's effective cadence in the window, (last capture - first capture) /
    /// (collections - 1) floored at two minutes, measured back from the WINDOW's end (<c>$3</c>). A dropped database keeps
    /// its last row for the rest of the window; the caller ranks it behind the databases still reporting and the scorer
    /// grades it nothing.</para>
    ///
    /// <para><b>Run over the line (#10136).</b> <c>xid_over_line_since</c> and <c>multixact_over_line_since</c> are, per
    /// counter, the earliest sample after the latest sample under that counter's own setting times <c>$4</c>
    /// (<c>WraparoundWarningFractionOfFreezeMaxAge</c>), or the first sample read when none is under it. NULL means the
    /// counter is not in a run at the window's latest sample. The relative Warning needs the run to have lasted the
    /// shared sustained time, the same rule the alert read applies.</para>
    ///
    /// <para>The run is found over the window PLUS a lookback of <c>$5</c> minutes before <c>$2</c>
    /// (<c>WraparoundWarningSustainedMinutes</c>), so a short window still sees a run that began before it: a run
    /// started inside a window can never be older than the window, and a one-hour window would never reach the sustained
    /// time. Both run starts and the last-under times are computed in the <c>runs</c> CTE over that whole range, and the
    /// outer select then keeps only the window's rows (<c>$2</c> to <c>$3</c>). The graded sample, the peaks, the first
    /// readings, the sample count and <c>database_gone</c> stay window-only, and the run columns ride along unchanged
    /// because they are constant per database.</para>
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
    /// The xmin read: how persistently the HORIZON was held, and who held it, as two separate questions.
    ///
    /// <para><b>Why the shape changed (#3691 step 40).</b> v1 (#3674) measured persistence on the holder's
    /// IDENTITY — "the same (source, holder) won N consecutive captures" — which is the alert evaluator's
    /// identity arm, and which reads 0 on the shape a real stock storm produced: a 4.3 M-xid horizon pinned
    /// for twenty-five minutes while FIVE equally-old transactions alternated as each capture's
    /// <c>is_winner</c>, so no identity was ever seen twice. The horizon is the thing being held; who holds
    /// it is attribution. So persistence is now counted on the winning <c>xmin_age</c> (any source): the
    /// longest run of CONSECUTIVE captures whose winner sat at or above the shared bar (<c>$4</c> =
    /// <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>, bound so the condition
    /// counted here and the one graded cannot drift), with that run's floor and peak age; attribution —
    /// per-source shares, the distinct holder count, the modal holder and the modal source — is computed
    /// over the captures of that same run and carried beside it.</para>
    ///
    /// <para>Gaps-and-islands names the run: inside a stretch of identically-flagged captures the difference
    /// between a global dense ordering and a per-flag dense ordering is constant, so it IS the run's key. The
    /// longest above-bar run wins ties by recency, because the operator is being told about the horizon that
    /// is held now.</para>
    ///
    /// <para>The denominator stays DISTINCT collection times that recorded any holder — several sources are
    /// stored per collection and the collector writes nothing at all when the horizon is unheld, so a capture
    /// with rows is a capture where something held it. The alert's own horizon arm divides by the collector's
    /// SUCCESS captures in <c>collection_log</c> (#3537, #3642 — including the healthy zero-row runs); that is
    /// a table this read may not name, so <c>held_fraction</c> is a fraction of holder-bearing captures and
    /// the prose says so rather than implying coverage it cannot measure.</para>
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> age bar.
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
    /// How many backlogged tables the read returns. ONE fact is still emitted — the engine keys facts by
    /// <see cref="Fact.Key"/> and a second row under the same key would be dropped by <c>ToFactLookup</c> — and
    /// its subject is still the worst by ratio, with its figures under the backlog metadata keys, unchanged.
    /// What the extra two rows buy (#3691 lane 43, M3) is <see cref="Fact.Ranked"/>: the card can NAME the next
    /// two persistently-backlogged tables instead of only counting them, which is what an operator asked the
    /// <c>tables_in_backlog</c> number and then had to call a tool to answer. Three because the card is a
    /// summary, not the list (<see cref="FactRanked.MaxObjects"/>) — <c>get_pg_autovacuum_health</c> is still the list,
    /// and the sentence that points there keeps the full population count, which can exceed these three.
    /// </summary>
    private const int BacklogRowLimit = FactRanked.MaxObjects;

    /// <summary>
    /// How many disabled-and-backlogged tables the disabled read returns: the worst is the fact (its name in
    /// <see cref="Fact.ObjectName"/>, its figures under the backlog metadata keys) and every returned row — the
    /// worst included — rides in <see cref="Fact.Ranked"/> with its ratio and hours, so the advice NAMES the
    /// rest instead of stating their shape anonymously (#3691 lane 43 retired the two rank-key builders that
    /// carried them as nameless doubles). Three because the card is a summary, not the list —
    /// <c>get_pg_autovacuum_health</c> is the list — and it is <see cref="FactRanked.MaxObjects"/>, which is
    /// the number this read chose first and the seam then adopted.
    /// </summary>
    private const int AutovacuumDisabledRowLimit = FactRanked.MaxObjects;

    /// <summary>
    /// <c>PG_AUTOVACUUM_BACKLOG</c> (the worst persistently-backlogged table, ratio to its OWN line and slope
    /// over the run), <c>PG_WRAPAROUND_TREND</c> (the relatively-worst database and counter, XID and MultiXact
    /// graded separately) and <c>PG_XMIN_HOLD</c> (how persistently the HORIZON was held, with the holder
    /// attributed separately — #3691 step 40) —
    /// filled by lane 4 of #3542. Three reads, each behind its own degrade so a missing table (a pre-V68 store, a
    /// flavour on which a collector does not run) costs only its own fact.
    ///
    /// <para>Emission is evidence-gated: no rows in the window → no fact, never a zero. The wraparound and
    /// xmin facts ARE emitted at base 0 when rows exist but nothing graded — a healthy sawtooth and a
    /// transient holder are context the story engine ignores and <c>get_analysis_facts</c> shows; the backlog
    /// fact exists only when a table met the persistence gate, because "no table is past its line" has no
    /// number to carry.</para>
    ///
    /// <para>The wraparound read runs first so its <c>autovacuum_freeze_max_age</c> can be handed to the xmin
    /// fact — the engine-defined top of that fact's severity ramp (a horizon held past the freeze age stops the
    /// forced anti-wraparound vacuum advancing <c>relfrozenxid</c>, §3.3). Absent, the xmin base stays flat at
    /// the alert's Warning.</para>
    ///
    /// <para><c>CONFIG_PG_AUTOVACUUM_DISABLED</c> (#3691 step 22) is the fourth read, after the backlog: a table
    /// whose reloption is off AND which met the same persistence gate. Its own degrade, same table, same
    /// 42P01 classification; a disabled table with no backlog produces nothing (§3.1).</para>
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

    /// <summary>The three fixed bases of an autovacuum trigger line, by the <c>pg_server_config</c> setting that holds each and
    /// the fact metadata key that carries it to the advice (#12154).</summary>
    private static readonly (string Setting, string Key)[] AutovacuumBaseSettings =
    [
        ("autovacuum_vacuum_threshold", PgTargetScorer.AutovacuumVacuumBaseKey),
        ("autovacuum_analyze_threshold", PgTargetScorer.AutovacuumAnalyzeBaseKey),
        ("autovacuum_vacuum_insert_threshold", PgTargetScorer.AutovacuumInsertBaseKey),
    ];

    /// <summary>The server-wide autovacuum bases in the newest config snapshot, by metadata key. The stored line is base + scale ×
    /// rows with the table's reloptions honoured, so the advice needs the server's own base to work the scale factor out of it
    /// (#12154). A setting the snapshot does not hold, or holds as a negative (<c>-1</c> turns insert vacuums off), is left out
    /// and the advice falls back to the engine default and says so. Read once per pass, before the three facts' own reads, on its
    /// own connection. A failed read (a command timeout, a dropped connection) returns no bases and is logged, not recorded as a
    /// vacuum failure: the base only sharpens the advice, and <c>pg_autovacuum_stats</c> may be fine, so the facts still emit.</summary>
    private async Task<Dictionary<string, double>> ReadAutovacuumBasesAsync(AnalysisContext context)
    {
        var bases = new Dictionary<string, double>(StringComparer.Ordinal);
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var (settings, _) = await ReadWalSettingsAsync(context, connection, PgTargetAutovacuumBasesSql);
            foreach (var (setting, key) in AutovacuumBaseSettings)
            {
                if (settings.TryGetValue(setting, out var row) && PgSettingValue.ToNumber(row.Setting) is { } value && value >= 0)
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

    /// <summary>#12154: the three autovacuum trigger-line bases, server-wide rows of the newest config snapshot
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
AND   c.name IN ('autovacuum_vacuum_threshold', 'autovacuum_analyze_threshold', 'autovacuum_vacuum_insert_threshold')";

    /// <summary>
    /// Emits <c>CONFIG_PG_AUTOVACUUM_DISABLED</c> for the worst table (by ratio to its own line) whose
    /// <c>autovacuum_enabled</c> reloption is off and which has sat past that line for
    /// <see cref="PgTargetScorer.BacklogPersistenceSamples"/> consecutive hourly samples — the same gate as the
    /// backlog, bound the same way, so the two facts can never disagree about whether a table is backlogged.
    /// The worst table's figures ride under the backlog metadata keys (one vocabulary, the advice reads both
    /// facts with the same names); every returned row, the worst included, rides in <see cref="Fact.Ranked"/>
    /// with <c>Figures</c> = the same ratio and hours names, so the advice can name ranks 2 and 3 rather than
    /// state their shape; the count of disabled tables that met the gate is
    /// <see cref="PgTargetScorer.AutovacuumDisabledTablesKey"/>. "Hours past line" is the run's own span
    /// (latest sample minus the run's first), never an assumed cadence.
    ///
    /// <para>Whether autovacuum is ALSO off server-wide is read off the <c>CONFIG_PG_AUTOVACUUM_OFF</c> fact the
    /// config read emitted earlier in this pass (emission order: Config before Vacuum), never from a second
    /// <c>pg_server_config</c> read — one pass, one truth about the setting. Absent config fact (no snapshot in
    /// the window) reads as "not known to be off", 0.</para>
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
                var insertRatio = insertThreshold > 0 ? (double)inserts / insertThreshold : 0.0;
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
    /// line, from <see cref="PgTargetStaleStatisticsSql"/>. One fact, like the backlog: the worst table is the
    /// subject, the top <see cref="FactRanked.MaxObjects"/> ride in <see cref="Fact.Ranked"/> by name, and the
    /// count of tables that met the gate is <see cref="PgTargetScorer.StaleStatsTablesKey"/>. No rows, no fact.
    /// Its own degrade, on the same table as the backlog (42P01 on a pre-V68 store is quiet).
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
    /// The partitioned-parent statistics fact (#12135), from <see cref="PgTargetStalePartitionedParentSql"/>. One fact, the
    /// stale-statistics shape: the worst parent is the subject, the top three ride in <see cref="Fact.Ranked"/> and the count
    /// that met the gate is <see cref="PgTargetScorer.StaleStatsTablesKey"/>. No rows, no fact.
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
            var insertRatio = insertThreshold > 0 ? (double)inserts / insertThreshold : 0.0;
            var insertArm = insertRatio > deadRatio;

            var fact = new Fact
            {
                Source = PgTargetSources.VacuumSource,
                Key = PgTargetFactKeys.AutovacuumBacklog,
                Value = ratio,
                ServerId = context.ServerId,
                DatabaseName = databaseName,
                ObjectName = string.IsNullOrEmpty(table) ? null : string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}",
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

            /* The D5 stamp onto the knob, off the config fact emitted a moment ago (emission order: Config before
               Vacuum) — the same seam PgTargetFactCollector.Database.cs uses to stamp the spill rate onto work_mem.
               CONFIG_PG_MAINT_WORK_MEM's source is pg_config, so its base comes from ScoreConfigFact, which receives
               one fact and no lookup; the backlog ratio has to be ON the fact for the knob to score anything
               (PgTargetScorer.Config.cs, ScoreConfigMaintWorkMem). Absent (no backlog fact) the knob stays context. */
            var maintWorkMem = facts.Find(f => f.Key == PgTargetFactKeys.ConfigMaintWorkMem);
            if (maintWorkMem is not null)
                maintWorkMem.Metadata[PgTargetScorer.MaintWorkMemBacklogRatioKey] = ratio;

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
                var rowInsertRatio = rowInsertThreshold > 0 ? (double)rowInserts / rowInsertThreshold : 0.0;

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
    /// One <see cref="Fact.Ranked"/> entry for a backlog row, in the backlog family's own vocabulary: the ratio
    /// to the table's own line as the value, and ratio + the run's hours + the run's slope per hour as figures
    /// under the same metadata key names the subject's figures ride under (#3691 lane 43). The slope figure is
    /// omitted when the run has no span to divide by — the same honesty <see cref="PgTargetScorer.BacklogSlopeComputableKey"/>
    /// gives the subject, expressed here by the figure's absence rather than by a companion flag, because an
    /// entry's figures are read by name and a zero slope means "flat", not "unknown".
    /// <para>A null <paramref name="objectName"/> is not ranked: <see cref="RankedObject"/> exists to carry a
    /// NAME, and the store's name columns are nullable.</para>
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
    /// "Worst" is decided by <see cref="PgTargetScorer.GradeWraparoundCounter"/> — the same walk the alert
    /// evaluator takes — severity first, then the counter's fraction of its OWN setting, so a Critical
    /// MultiXact is never hidden behind a merely-warning XID with a bigger raw number.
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
