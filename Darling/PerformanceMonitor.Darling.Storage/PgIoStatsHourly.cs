/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// SQL for the hourly rollup of <c>collect.pg_io_stats</c> (#5495, V170): the differences <c>get_pg_io_stats</c> sums.
///
/// <para>Not a continuous aggregate (#5329/#5472): it cannot hold the <c>LAG</c> window function.</para>
///
/// <para>For an exact stitch, <c>i_*</c> sums differences inside the hour, <c>b_*</c> is the hour's first row against the
/// previous one (added only when <c>prev_ct</c> is in the read window), and <c>l_*</c> is the last row, the tail edge's
/// previous. A counter reset flattens to 0, and so does a step onto another node, which <c>stats_reset</c> (the last row's) shows.</para>
/// </summary>
public static class PgIoStatsHourly
{
    /// <summary>The store schema version of the rung that creates the tables (V170). A store below it has neither table.</summary>
    public const int RungVersion = 170;

    public const string Table = "collect.pg_io_stats_hourly";
    public const string StateTable = "collect.pg_io_stats_hourly_state";

    /// <summary>Both tables, the unique key and the seed index, as the V170 rung runs them. Idempotent. The tables are empty when created.</summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.pg_io_stats_hourly
(
    server_id integer NOT NULL,
    hour_start timestamp NOT NULL,
    backend_type text, object_type text, context text,
    row_count bigint NOT NULL,
    last_ct timestamp NOT NULL,
    prev_ct timestamp,
    stats_reset timestamp,
    op_bytes bigint,
    writes_tracked boolean NOT NULL,
    byte_counters_tracked boolean NOT NULL,
    i_reads numeric, i_read_time_ms double precision, i_hits numeric, i_extends numeric, i_extend_time_ms double precision,
    i_evictions numeric, i_reuses numeric, i_writes numeric, i_write_time_ms double precision,
    i_read_bytes numeric, i_write_bytes numeric, i_extend_bytes numeric,
    b_reads numeric, b_read_time_ms double precision, b_hits numeric, b_extends numeric, b_extend_time_ms double precision,
    b_evictions numeric, b_reuses numeric, b_writes numeric, b_write_time_ms double precision,
    b_read_bytes numeric, b_write_bytes numeric, b_extend_bytes numeric,
    l_reads bigint, l_read_time_ms double precision, l_hits bigint, l_extends bigint, l_extend_time_ms double precision,
    l_evictions bigint, l_reuses bigint, l_writes bigint, l_write_time_ms double precision,
    l_read_bytes numeric(28,0), l_write_bytes numeric(28,0), l_extend_bytes numeric(28,0)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_pg_io_stats_hourly ON collect.pg_io_stats_hourly (server_id, hour_start, backend_type, object_type, context) NULLS NOT DISTINCT;
CREATE INDEX IF NOT EXISTS ix_pg_io_stats_hourly_combo ON collect.pg_io_stats_hourly (server_id, (ARRAY[backend_type, object_type, context]), hour_start DESC);
CREATE TABLE IF NOT EXISTS collect.pg_io_stats_hourly_state (server_id integer PRIMARY KEY, first_hour timestamp NOT NULL, built_through timestamp NOT NULL);
""";

    /// <summary>
    /// Builds one (server, hour): $1 server_id, $2 hour start (naive UTC). The caller deletes the hour's rows first, in the same
    /// transaction. Seeds from the newest earlier rollup row, so hours must be built in order from <c>first_hour</c>.
    ///
    /// <para>The key columns are nullable. <c>ARRAY[...]</c> equality treats NULLs as equal and is btree-indexable, which
    /// <c>IS NOT DISTINCT FROM</c> is not. The unique index is NULLS NOT DISTINCT.</para>
    /// </summary>
    public const string BuildHourSql = $"""
        WITH hr AS (
            SELECT backend_type, object_type, context, collection_time, false AS is_seed,
                   reads, read_time_ms, hits, extends, extend_time_ms, evictions, reuses, writes, write_time_ms,
                   read_bytes, write_bytes, extend_bytes, stats_reset, op_bytes
            FROM collect.pg_io_stats
            WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $2 + interval '1 hour'
        ),
        seed AS (
            SELECT s.backend_type, s.object_type, s.context, s.last_ct AS collection_time, true AS is_seed,
                   s.l_reads AS reads, s.l_read_time_ms AS read_time_ms, s.l_hits AS hits, s.l_extends AS extends, s.l_extend_time_ms AS extend_time_ms,
                   s.l_evictions AS evictions, s.l_reuses AS reuses, s.l_writes AS writes, s.l_write_time_ms AS write_time_ms,
                   s.l_read_bytes AS read_bytes, s.l_write_bytes AS write_bytes, s.l_extend_bytes AS extend_bytes,
                   s.stats_reset, NULL::bigint AS op_bytes
            FROM (SELECT DISTINCT backend_type, object_type, context FROM hr) AS cmb
            CROSS JOIN LATERAL (
                SELECT * FROM collect.pg_io_stats_hourly AS p
                WHERE p.server_id = $1 AND p.hour_start < $2
                AND   ARRAY[p.backend_type, p.object_type, p.context] = ARRAY[cmb.backend_type, cmb.object_type, cmb.context]
                ORDER BY p.hour_start DESC
                LIMIT 1
            ) AS s
        ),
        u AS (
            SELECT r.*, {PostmasterRestart.OtherNodeByStatsResetSql} AS other_node
            FROM (SELECT * FROM seed UNION ALL SELECT * FROM hr) AS r
            WINDOW series AS (PARTITION BY backend_type, object_type, context ORDER BY collection_time)
        ),
        d AS (
            SELECT u.*,
                   LAG(collection_time) OVER series AS prev_ct,
                   count(*) FILTER (WHERE NOT is_seed) OVER (series ROWS UNBOUNDED PRECEDING) AS rn,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(reads - LAG(reads) OVER series, 0) END AS d_reads,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(read_time_ms - LAG(read_time_ms) OVER series, 0) END AS d_read_time_ms,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(hits - LAG(hits) OVER series, 0) END AS d_hits,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(extends - LAG(extends) OVER series, 0) END AS d_extends,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(extend_time_ms - LAG(extend_time_ms) OVER series, 0) END AS d_extend_time_ms,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(evictions - LAG(evictions) OVER series, 0) END AS d_evictions,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(reuses - LAG(reuses) OVER series, 0) END AS d_reuses,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(writes - LAG(writes) OVER series, 0) END AS d_writes,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(write_time_ms - LAG(write_time_ms) OVER series, 0) END AS d_write_time_ms,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(read_bytes - LAG(read_bytes) OVER series, 0) END AS d_read_bytes,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(write_bytes - LAG(write_bytes) OVER series, 0) END AS d_write_bytes,
                   CASE WHEN other_node THEN 0 ELSE GREATEST(extend_bytes - LAG(extend_bytes) OVER series, 0) END AS d_extend_bytes
            FROM u
            WINDOW series AS (PARTITION BY backend_type, object_type, context ORDER BY collection_time)
        ),
        a AS (
            SELECT backend_type, object_type, context,
                   count(*) AS row_count, max(collection_time) AS last_ct,
                   max(prev_ct) FILTER (WHERE rn = 1) AS prev_ct,
                   max(op_bytes) AS op_bytes,
                   bool_or(writes IS NOT NULL) AS writes_tracked, bool_or(read_bytes IS NOT NULL) AS byte_counters_tracked,
                   sum(d_reads) FILTER (WHERE rn > 1) AS i_reads, sum(d_read_time_ms) FILTER (WHERE rn > 1) AS i_read_time_ms,
                   sum(d_hits) FILTER (WHERE rn > 1) AS i_hits, sum(d_extends) FILTER (WHERE rn > 1) AS i_extends,
                   sum(d_extend_time_ms) FILTER (WHERE rn > 1) AS i_extend_time_ms, sum(d_evictions) FILTER (WHERE rn > 1) AS i_evictions,
                   sum(d_reuses) FILTER (WHERE rn > 1) AS i_reuses, sum(d_writes) FILTER (WHERE rn > 1) AS i_writes,
                   sum(d_write_time_ms) FILTER (WHERE rn > 1) AS i_write_time_ms, sum(d_read_bytes) FILTER (WHERE rn > 1) AS i_read_bytes,
                   sum(d_write_bytes) FILTER (WHERE rn > 1) AS i_write_bytes, sum(d_extend_bytes) FILTER (WHERE rn > 1) AS i_extend_bytes,
                   sum(d_reads) FILTER (WHERE rn = 1) AS b_reads, sum(d_read_time_ms) FILTER (WHERE rn = 1) AS b_read_time_ms,
                   sum(d_hits) FILTER (WHERE rn = 1) AS b_hits, sum(d_extends) FILTER (WHERE rn = 1) AS b_extends,
                   sum(d_extend_time_ms) FILTER (WHERE rn = 1) AS b_extend_time_ms, sum(d_evictions) FILTER (WHERE rn = 1) AS b_evictions,
                   sum(d_reuses) FILTER (WHERE rn = 1) AS b_reuses, sum(d_writes) FILTER (WHERE rn = 1) AS b_writes,
                   sum(d_write_time_ms) FILTER (WHERE rn = 1) AS b_write_time_ms, sum(d_read_bytes) FILTER (WHERE rn = 1) AS b_read_bytes,
                   sum(d_write_bytes) FILTER (WHERE rn = 1) AS b_write_bytes, sum(d_extend_bytes) FILTER (WHERE rn = 1) AS b_extend_bytes
            FROM d WHERE NOT is_seed
            GROUP BY backend_type, object_type, context
        ),
        lst AS (
            SELECT DISTINCT ON (backend_type, object_type, context) backend_type, object_type, context,
                   reads, read_time_ms, hits, extends, extend_time_ms, evictions, reuses, writes, write_time_ms,
                   read_bytes, write_bytes, extend_bytes, stats_reset
            FROM hr ORDER BY backend_type, object_type, context, collection_time DESC
        ),
        ins AS (
            INSERT INTO collect.pg_io_stats_hourly
            SELECT $1, $2, a.backend_type, a.object_type, a.context, a.row_count, a.last_ct, a.prev_ct, l.stats_reset, a.op_bytes,
                   a.writes_tracked, a.byte_counters_tracked,
                   a.i_reads, a.i_read_time_ms, a.i_hits, a.i_extends, a.i_extend_time_ms, a.i_evictions, a.i_reuses, a.i_writes, a.i_write_time_ms,
                   a.i_read_bytes, a.i_write_bytes, a.i_extend_bytes,
                   a.b_reads, a.b_read_time_ms, a.b_hits, a.b_extends, a.b_extend_time_ms, a.b_evictions, a.b_reuses, a.b_writes, a.b_write_time_ms,
                   a.b_read_bytes, a.b_write_bytes, a.b_extend_bytes,
                   l.reads, l.read_time_ms, l.hits, l.extends, l.extend_time_ms, l.evictions, l.reuses, l.writes, l.write_time_ms,
                   l.read_bytes, l.write_bytes, l.extend_bytes
            FROM a JOIN lst l ON l.backend_type IS NOT DISTINCT FROM a.backend_type AND l.object_type IS NOT DISTINCT FROM a.object_type
                             AND l.context IS NOT DISTINCT FROM a.context
            RETURNING 1)
        SELECT count(*) FROM ins;
""";

    /// <summary>
    /// The count guard: $1 server_id, $2/$3 window. Returns the whole-hour span (h1, h2) the rollup may serve, or no row. Every
    /// hour's raw row count must equal the rollup's for [h1, h2) and for the hour before h1: a row arriving there after the
    /// build would be differenced by the raw head edge yet missing from the stale <c>b_*</c>, a double count.
    ///
    /// <para>The raw count is also bounded on $2 (less that hour) and $3, or no hypertable chunk can be excluded.</para>
    /// </summary>
    public const string GuardSql = """
        WITH st AS (
            SELECT first_hour, built_through FROM pg_io_stats_hourly_state WHERE server_id = $1
        ),
        b AS (
            SELECT CASE WHEN date_trunc('hour', $2::timestamp) = $2::timestamp THEN $2::timestamp
                        ELSE date_trunc('hour', $2::timestamp) + interval '1 hour' END AS h1,
                   least(date_trunc('hour', $3::timestamp), st.built_through) AS h2,
                   st.first_hour
            FROM st
        ),
        ok AS (
            SELECT h1, h2 FROM b WHERE h2 - h1 >= interval '6 hours' AND h1 > first_hour
        ),
        l AS (
            SELECT date_trunc('hour', t.collection_time) AS hr, count(*) AS n
            FROM ok, pg_io_stats AS t
            WHERE t.server_id = $1
            AND   t.collection_time >= $2::timestamp - interval '1 hour' AND t.collection_time < $3::timestamp
            AND   t.collection_time >= ok.h1 - interval '1 hour' AND t.collection_time < ok.h2
            GROUP BY 1
        ),
        c AS (
            SELECT r.hour_start AS hr, sum(r.row_count) AS n
            FROM ok, pg_io_stats_hourly AS r
            WHERE r.server_id = $1 AND r.hour_start >= ok.h1 - interval '1 hour' AND r.hour_start < ok.h2
            GROUP BY 1
        )
        SELECT ok.h1, ok.h2
        FROM ok
        WHERE NOT EXISTS (SELECT 1 FROM l FULL JOIN c USING (hr) WHERE l.n IS DISTINCT FROM c.n)
""";

    /// <summary>
    /// The stitched read (same output columns as <see cref="DarlingPgIoReader.PgIoSql"/>): $1 server_id, $2/$3 the window,
    /// $4 row cap, $5/$6 the (h1, h2) the guard returned. Each rollup hour is one pseudo-row at its last row's time and values.
    /// </summary>
    public const string StitchedReadSql = StitchedBodySql + DarlingPgIoReader.ByReadTimeSql;

    /// <summary><see cref="StitchedReadSql"/> with the most reads first, as <see cref="DarlingPgIoReader.PgIoByReadsSql"/>.</summary>
    public const string StitchedByReadsSql = StitchedBodySql + DarlingPgIoReader.ByReadsSql;

    private const string StitchedBodySql = $"""
        WITH seg AS (
            SELECT collection_time, backend_type, object_type, context, false AS rolled,
                   reads, read_time_ms, hits, extends, extend_time_ms, evictions, reuses, writes, write_time_ms,
                   read_bytes, write_bytes, extend_bytes, stats_reset, op_bytes,
                   (writes IS NOT NULL) AS writes_tracked, (read_bytes IS NOT NULL) AS byte_counters_tracked,
                   NULL::timestamp AS prev_ct,
                   NULL::numeric AS i_reads, NULL::double precision AS i_read_time_ms, NULL::numeric AS i_hits, NULL::numeric AS i_extends,
                   NULL::double precision AS i_extend_time_ms, NULL::numeric AS i_evictions, NULL::numeric AS i_reuses, NULL::numeric AS i_writes,
                   NULL::double precision AS i_write_time_ms, NULL::numeric AS i_read_bytes, NULL::numeric AS i_write_bytes, NULL::numeric AS i_extend_bytes,
                   NULL::numeric AS b_reads, NULL::double precision AS b_read_time_ms, NULL::numeric AS b_hits, NULL::numeric AS b_extends,
                   NULL::double precision AS b_extend_time_ms, NULL::numeric AS b_evictions, NULL::numeric AS b_reuses, NULL::numeric AS b_writes,
                   NULL::double precision AS b_write_time_ms, NULL::numeric AS b_read_bytes, NULL::numeric AS b_write_bytes, NULL::numeric AS b_extend_bytes
            FROM pg_io_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $5
            UNION ALL
            /* #11966: the trailing edge is its own arm. Each edge is its own arm, so each seeks its own time range.
               $5 < $6 (the guard returns spans of at least 6 hours), so no raw row falls in both arms. */
            SELECT collection_time, backend_type, object_type, context, false AS rolled,
                   reads, read_time_ms, hits, extends, extend_time_ms, evictions, reuses, writes, write_time_ms,
                   read_bytes, write_bytes, extend_bytes, stats_reset, op_bytes,
                   (writes IS NOT NULL) AS writes_tracked, (read_bytes IS NOT NULL) AS byte_counters_tracked,
                   NULL::timestamp AS prev_ct,
                   NULL::numeric AS i_reads, NULL::double precision AS i_read_time_ms, NULL::numeric AS i_hits, NULL::numeric AS i_extends,
                   NULL::double precision AS i_extend_time_ms, NULL::numeric AS i_evictions, NULL::numeric AS i_reuses, NULL::numeric AS i_writes,
                   NULL::double precision AS i_write_time_ms, NULL::numeric AS i_read_bytes, NULL::numeric AS i_write_bytes, NULL::numeric AS i_extend_bytes,
                   NULL::numeric AS b_reads, NULL::double precision AS b_read_time_ms, NULL::numeric AS b_hits, NULL::numeric AS b_extends,
                   NULL::double precision AS b_extend_time_ms, NULL::numeric AS b_evictions, NULL::numeric AS b_reuses, NULL::numeric AS b_writes,
                   NULL::double precision AS b_write_time_ms, NULL::numeric AS b_read_bytes, NULL::numeric AS b_write_bytes, NULL::numeric AS b_extend_bytes
            FROM pg_io_stats
            WHERE server_id = $1
            AND   collection_time >= $6
            AND   collection_time <= $3
            UNION ALL
            SELECT last_ct, backend_type, object_type, context, true,
                   l_reads, l_read_time_ms, l_hits, l_extends, l_extend_time_ms, l_evictions, l_reuses, l_writes, l_write_time_ms,
                   l_read_bytes, l_write_bytes, l_extend_bytes, stats_reset, op_bytes, writes_tracked, byte_counters_tracked,
                   prev_ct,
                   i_reads, i_read_time_ms, i_hits, i_extends, i_extend_time_ms, i_evictions, i_reuses, i_writes, i_write_time_ms,
                   i_read_bytes, i_write_bytes, i_extend_bytes,
                   b_reads, b_read_time_ms, b_hits, b_extends, b_extend_time_ms, b_evictions, b_reuses, b_writes, b_write_time_ms,
                   b_read_bytes, b_write_bytes, b_extend_bytes
            FROM pg_io_stats_hourly
            WHERE server_id = $1 AND hour_start >= $5 AND hour_start < $6
        ),
        nodes AS (
            SELECT seg.*, {PostmasterRestart.OtherNodeByStatsResetSql} AS other_node
            FROM seg
            WINDOW series AS (PARTITION BY backend_type, object_type, context ORDER BY collection_time)
        ),
        differenced AS (
            SELECT
                backend_type, object_type, context, stats_reset, op_bytes, writes_tracked, byte_counters_tracked,
                /* A rollup hour carries its last row's counters, so a volume the server does not report is NULL there too (#13527). */
                (write_bytes IS NOT NULL) AS write_bytes_tracked,
                (extend_bytes IS NOT NULL) AS extend_bytes_tracked,
                CASE WHEN rolled THEN coalesce(i_reads, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_reads, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(reads - LAG(reads) OVER series, 0) END AS d_reads,
                /* A rollup hour has two sums, its inner steps and the step into it, so a switch within the inner steps counts all their reads. */
                CASE WHEN rolled THEN CASE WHEN i_read_time_ms > 0 THEN coalesce(i_reads, 0) ELSE 0 END
                                    + CASE WHEN prev_ct >= $2 AND b_read_time_ms > 0 THEN coalesce(b_reads, 0) ELSE 0 END
                     WHEN other_node THEN 0
                     WHEN read_time_ms - LAG(read_time_ms) OVER series > 0 THEN GREATEST(reads - LAG(reads) OVER series, 0)
                     ELSE 0 END AS d_timed_reads,
                CASE WHEN rolled THEN coalesce(i_read_time_ms, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_read_time_ms, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(read_time_ms - LAG(read_time_ms) OVER series, 0) END AS d_read_time_ms,
                CASE WHEN rolled THEN coalesce(i_hits, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_hits, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(hits - LAG(hits) OVER series, 0) END AS d_hits,
                CASE WHEN rolled THEN coalesce(i_extends, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_extends, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(extends - LAG(extends) OVER series, 0) END AS d_extends,
                CASE WHEN rolled THEN coalesce(i_extend_time_ms, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_extend_time_ms, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(extend_time_ms - LAG(extend_time_ms) OVER series, 0) END AS d_extend_time_ms,
                CASE WHEN rolled THEN coalesce(i_evictions, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_evictions, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(evictions - LAG(evictions) OVER series, 0) END AS d_evictions,
                CASE WHEN rolled THEN coalesce(i_reuses, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_reuses, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(reuses - LAG(reuses) OVER series, 0) END AS d_reuses,
                CASE WHEN rolled THEN coalesce(i_writes, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_writes, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(writes - LAG(writes) OVER series, 0) END AS d_writes,
                CASE WHEN rolled THEN coalesce(i_write_time_ms, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_write_time_ms, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(write_time_ms - LAG(write_time_ms) OVER series, 0) END AS d_write_time_ms,
                CASE WHEN rolled THEN coalesce(i_read_bytes, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_read_bytes, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(read_bytes - LAG(read_bytes) OVER series, 0) END AS d_read_bytes,
                CASE WHEN rolled THEN coalesce(i_write_bytes, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_write_bytes, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(write_bytes - LAG(write_bytes) OVER series, 0) END AS d_write_bytes,
                CASE WHEN rolled THEN coalesce(i_extend_bytes, 0) + CASE WHEN prev_ct >= $2 THEN coalesce(b_extend_bytes, 0) ELSE 0 END WHEN other_node THEN 0 ELSE GREATEST(extend_bytes - LAG(extend_bytes) OVER series, 0) END AS d_extend_bytes
            FROM nodes
            WINDOW series AS (
                PARTITION BY backend_type, object_type, context
                ORDER BY collection_time
            )
        )
        SELECT
            backend_type,
            object_type,
            context,
            CAST(coalesce(SUM(d_reads), 0) AS bigint)      AS reads,
            coalesce(SUM(d_read_time_ms), 0)               AS read_time_ms,
            CAST(coalesce(SUM(d_hits), 0) AS bigint)       AS hits,
            CAST(coalesce(SUM(d_extends), 0) AS bigint)    AS extends,
            coalesce(SUM(d_extend_time_ms), 0)             AS extend_time_ms,
            CAST(coalesce(SUM(d_evictions), 0) AS bigint)  AS evictions,
            CAST(coalesce(SUM(d_reuses), 0) AS bigint)     AS reuses,
            CAST(coalesce(SUM(d_writes), 0) AS bigint)     AS writes,
            coalesce(SUM(d_write_time_ms), 0)              AS write_time_ms,
            CAST(coalesce(MAX(op_bytes), 0) AS bigint)     AS op_bytes,
            bool_or(writes_tracked)                        AS write_counters_tracked,
            MAX(stats_reset)                               AS stats_reset,
            coalesce(SUM(d_read_bytes), 0)                 AS read_bytes,
            coalesce(SUM(d_write_bytes), 0)                AS write_bytes,
            coalesce(SUM(d_extend_bytes), 0)               AS extend_bytes,
            bool_or(byte_counters_tracked)                 AS byte_counters_tracked,
            CAST(SUM(coalesce(SUM(d_reads), 0)) OVER () AS bigint) AS window_total_reads,
            SUM(coalesce(SUM(d_read_time_ms), 0)) OVER ()          AS window_total_read_time_ms,
            bool_or(write_bytes_tracked)                   AS write_bytes_tracked,
            bool_or(extend_bytes_tracked)                  AS extend_bytes_tracked,
            CAST(coalesce(SUM(d_timed_reads), 0) AS bigint) AS timed_reads
        FROM differenced
        GROUP BY backend_type, object_type, context
        HAVING coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0)
             + coalesce(SUM(d_extends), 0) + coalesce(SUM(d_hits), 0) > 0
""";
}
