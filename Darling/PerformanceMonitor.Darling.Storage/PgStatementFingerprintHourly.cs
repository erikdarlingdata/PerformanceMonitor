/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// SQL for the hourly rollup of <c>collect.pg_statement_stats</c> keyed by the statement fingerprint (#12050, V371): per (server, hour, fingerprint, database),
/// the sums of the stored deltas, so one statement can be totalled across databases and servers whose <c>queryid</c> differs.
/// The reader is <see cref="DarlingPgFingerprintFleetReader"/> and the builder is <see cref="PgStatementFingerprintHourlyBuilder"/>.
///
/// <para>A plain table built by the hourly tick and not a continuous aggregate: the fingerprint comes from <c>collect.pg_statement_text</c>, which the text
/// fetch fills AFTER the stats of the same hour, and a continuous aggregate never revisits a materialized hour. The builder rebuilds the last
/// <see cref="PgStatementFingerprintHourlyBuilder.RebuildHours"/> hours on every tick. The shape follows <see cref="PgIoStatsHourly"/>.</para>
///
/// <para>The sums are of the collector's STORED deltas (the same columns <c>get_pg_top_queries</c> sums), which are never negative, so no differencing is needed.
/// Rows with <c>delta_calls</c> of 0 are not kept.</para>
///
/// <para>A statement withheld by the sensitive filter, or whose text is not stored yet, has a NULL fingerprint. Those rows are kept, one per database and hour,
/// so the read can say how much activity it cannot group. They never take part in a ranking.</para>
///
/// <para>The monitoring service's own statements (<c>own_entries</c> on the text row) are left out, as in <c>get_pg_top_queries</c>.</para>
/// </summary>
public static class PgStatementFingerprintHourly
{
    public const string Table = "collect.pg_statement_fingerprint_hourly";
    public const string StateTable = "collect.pg_statement_fingerprint_hourly_state";
    public const string UniqueIndex = "ux_pg_statement_fingerprint_hourly";
    public const string FingerprintIndex = "ix_pg_statement_fingerprint_hourly_fp";

    /// <summary>Both tables and their indexes, as the V371 rung runs them. Idempotent, and the tables are empty when created.</summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.pg_statement_fingerprint_hourly
(
    server_id integer NOT NULL,
    hour_start timestamp NOT NULL,
    statement_fingerprint uuid,
    database_id bigint,
    database_name text,
    calls bigint NOT NULL,
    total_exec_time_ms bigint NOT NULL,
    rows_returned bigint NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_pg_statement_fingerprint_hourly
    ON collect.pg_statement_fingerprint_hourly (server_id, hour_start, statement_fingerprint, database_id) NULLS NOT DISTINCT;
CREATE INDEX IF NOT EXISTS ix_pg_statement_fingerprint_hourly_fp
    ON collect.pg_statement_fingerprint_hourly (statement_fingerprint, hour_start) WHERE statement_fingerprint IS NOT NULL;
CREATE TABLE IF NOT EXISTS collect.pg_statement_fingerprint_hourly_state
    (server_id integer PRIMARY KEY, first_hour timestamp NOT NULL, built_through timestamp NOT NULL);
""";

    /// <summary>
    /// The service's own statements, as the per-row test <c>get_pg_top_queries</c> applies per group (#7567): the row's (user, database) is in
    /// the <c>own_entries</c> list the text fetch stored for the queryid. <c>t</c> is the text row and <c>s</c> the stats row.
    /// </summary>
    internal const string NotServiceStatementSql =
        "NOT coalesce(jsonb_contains(t.own_entries, jsonb_build_array(jsonb_build_object('u', s.user_id, 'd', s.database_id))), false)";

    /// <summary>The raw rows of one (server, hour) that <see cref="BuildHourSql"/> reads, before it leaves statements out by their text: `x` is the stats row, $1 server_id, $2 the hour start (naive UTC).</summary>
    internal const string HourRawRowsWhereSql =
        "x.server_id = $1::integer AND x.collection_time >= $2::timestamp AND x.collection_time < $2::timestamp + interval '1 hour' AND x.delta_calls > 0";

    /// <summary>
    /// Whether one (server, hour) has any raw row <see cref="BuildHourSql"/> reads (#12181): $1 server_id, $2 the hour start. An hour with such rows that builds to no rollup
    /// row is rightly empty (every statement in it is the service's own), and an hour with none has lost its raw rows.
    /// </summary>
    public const string HourHasRawRowsSql = $"SELECT EXISTS (SELECT 1 FROM collect.pg_statement_stats AS x WHERE {HourRawRowsWhereSql});";

    /// <summary>
    /// Builds one (server, hour): $1 server_id, $2 the hour start (naive UTC). Returns the rows inserted. The caller deletes the hour's rows first,
    /// in the same transaction. Hours are independent, so no seed and no order are needed.
    ///
    /// <para>Stats rows are summed per (queryid, database, user) BEFORE the text join (#12121): joining first probed the text table's primary key once per row.
    /// The inner sum is exact (bigint), and the outer sum returns what the sum over the rows returned, including two queryids that share one fingerprint.</para>
    /// </summary>
    public const string BuildHourSql = $"""
        WITH ins AS (
            INSERT INTO collect.pg_statement_fingerprint_hourly
                (server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned)
            SELECT $1::integer, $2::timestamp, t.statement_fingerprint, s.database_id, max(s.database_name),
                   sum(s.delta_calls), coalesce(sum(s.delta_total_exec_time_ms), 0), coalesce(sum(s.delta_rows), 0)
            FROM (
                SELECT x.queryid, x.database_id, x.user_id, max(x.database_name) AS database_name,
                       sum(x.delta_calls) AS delta_calls, sum(x.delta_total_exec_time_ms) AS delta_total_exec_time_ms, sum(x.delta_rows) AS delta_rows
                FROM collect.pg_statement_stats AS x
                WHERE {HourRawRowsWhereSql}
                GROUP BY x.queryid, x.database_id, x.user_id
            ) AS s
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = $1::integer AND t.queryid = s.queryid
            WHERE {NotServiceStatementSql}
            GROUP BY t.statement_fingerprint, s.database_id
            RETURNING 1)
        SELECT count(*) FROM ins;
""";

    /// <summary>
    /// How many hours before the window's end hour the fleet read takes raw rows for a server whose rollup does not reach them (#12050).
    /// A text constant so the SQL below stays a compile-time constant.
    /// </summary>
    public const string FleetTailHoursText = "4";

    /// <summary><see cref="FleetTailHoursText"/> as a number.</summary>
    public static readonly int FleetTailHours = int.Parse(FleetTailHoursText, System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// The first CTE every fleet read starts with: per server, the instants that say where each source is read ($1 window start rounded down
    /// to the hour, $2 window end). The rollup is read from <c>roll_from</c> up to <c>cut_at</c> (the watermark, clamped into the window). The raw rows are
    /// read from <c>raw_from</c>: the watermark, but no earlier than <see cref="FleetTailHoursText"/> hours before the window's end hour (#12050).
    ///
    /// <para>The fill builds a server newest hour first, so the built hours are [first_hour, built_through). Hours before first_hour, and hours between a
    /// stale watermark and the raw tail, are LEFT OUT, not read from the raw rows (at a week-wide window that read ran past the tool's time bar).
    /// <see cref="UnbuiltServersSql"/> counts the servers that happened to. A server with no state row has only its raw tail read.</para>
    ///
    /// <para>Every raw arm repeats <c>tail_from</c> as a constant lower bound on <c>s.collection_time</c>, because <c>raw_from</c> is a per-server join value
    /// and alone gives the pg_statement_stats scan no constant bound (12 to 15 s). <c>raw_from</c> is never below it, so no row is removed.</para>
    ///
    /// <para>Every rollup arm repeats the window's hour range as constants (<see cref="RollupWindowBoundSql"/>) so the planner ranges the fingerprint index (#12311).</para>
    /// </summary>
    internal const string CutCteSql = $"""
cut AS (
            SELECT c.server_id, c.roll_from, c.cut_at, greatest(c.cut_at, c.tail_from) AS raw_from
            FROM (
                SELECT sv.server_id,
                       CASE WHEN st.server_id IS NULL THEN $1::timestamp ELSE greatest(st.first_hour, $1::timestamp) END AS roll_from,
                       CASE WHEN st.server_id IS NULL THEN $1::timestamp
                            ELSE greatest(least(st.built_through, date_trunc('hour', $2::timestamp)), $1::timestamp) END AS cut_at,
                       greatest($1::timestamp, date_trunc('hour', $2::timestamp) - interval '{FleetTailHoursText} hours') AS tail_from
                FROM collect.servers AS sv
                LEFT JOIN collect.pg_statement_fingerprint_hourly_state AS st ON st.server_id = sv.server_id
            ) AS c
        )
""";

    /// <summary>
    /// The raw arm's read of <c>collect.pg_statement_stats</c>, written as a lateral subquery per <c>cut</c> row so each server's rows are read from its own <c>raw_from</c> (#12409). As a plain join the only constant bound that
    /// reached the index was <c>tail_from</c>, so the planner read the whole 4 hour tail of every server through one bitmap scan and dropped the rows below each server's <c>raw_from</c> afterwards:
    /// the statement read the fleet's tail every call although a built server needs only its open hour.
    ///
    /// <para>The rows are summed per (server, queryid, database, user, hour) inside the lateral, before any text join, as <see cref="BuildHourSql"/> does (#12121). The text arms below then probe
    /// <c>collect.pg_statement_text</c> once per summed row by its key (<see cref="TextProbeStartSql"/>). Joined as a plain join, the planner read every text row of the candidate fingerprints through
    /// the fingerprint index and hash-joined them to the tail, about 5,900 queryids per fingerprint across a fleet: blocks read grew with the text table, not with the window (#12409).
    /// The sum is exact (bigint), <c>delta_calls &gt; 0</c> is applied to the rows before it as it was, and the outer arms keep their own sums, so the rows returned are the same.
    /// An aggregate subquery is not pulled into the join, so no <c>OFFSET 0</c> is needed. The columns are the ones the arms read.</para>
    /// </summary>
    internal const string RawTailJoinSql = $"""
CROSS JOIN LATERAL (
                SELECT x.server_id, x.queryid, x.database_id, x.user_id, max(x.database_name) AS database_name, date_trunc('hour', x.collection_time) AS hr,
                       sum(x.delta_calls) AS delta_calls, coalesce(sum(x.delta_total_exec_time_ms), 0) AS delta_total_exec_time_ms
                FROM collect.pg_statement_stats AS x
                WHERE x.server_id = cut.server_id AND x.collection_time >= cut.raw_from AND x.collection_time <= $2::timestamp
                  AND x.collection_time >= greatest($1::timestamp, date_trunc('hour', $2::timestamp) - interval '{FleetTailHoursText} hours')
                  AND x.delta_calls > 0
                GROUP BY x.server_id, x.queryid, x.database_id, x.user_id, date_trunc('hour', x.collection_time)) AS s
""";

    /// <summary>
    /// The start of the text probe the raw arms use (#12409): one lateral probe of <c>collect.pg_statement_text</c> by its primary key (server_id, queryid) for each summed stats row <c>s</c>,
    /// with the arm's own test on the probed row between <see cref="TextProbeStartSql"/> and <see cref="TextProbeEndSql"/>. The row is the same one the plain join returned, as the key is unique.
    /// <c>LIMIT 1</c> keeps the planner from turning the probe back into a join over the fingerprint index. Columns: the fingerprint and <c>own_entries</c>, the two the arms read.
    /// </summary>
    internal const string TextProbeStartSql =
        "(SELECT u.statement_fingerprint, u.own_entries FROM collect.pg_statement_text AS u WHERE u.server_id = s.server_id AND u.queryid = s.queryid AND ";

    /// <summary>The end of the text probe, see <see cref="TextProbeStartSql"/>.</summary>
    internal const string TextProbeEndSql = " LIMIT 1) AS t";

    /// <summary>The rollup arm's hour range as constants, <c>r</c> the rollup row (#12311): <c>roll_from</c> is at or above $1 and <c>cut_at</c> is at most the end hour (or $1 when that is later), so no row is removed.</summary>
    internal const string RollupWindowBoundSql = "r.hour_start >= $1::timestamp AND r.hour_start < greatest(date_trunc('hour', $2::timestamp), $1::timestamp)";

    /// <summary>
    /// One fingerprint across the fleet: $1 window start (rounded down to the hour by the caller), $2 window end, $3 the fingerprint. Built hours come from the
    /// rollup and the recent tail from the raw rows, so no hour is counted twice. Unbuilt hours older than the tail are left out
    /// (see <see cref="CutCteSql"/>), and <see cref="UnbuiltServersSql"/> says how many servers.
    /// Rows: server_name, display_name, database_id, database_name, calls, total_exec_time_ms, first_hour, last_hour.
    /// </summary>
    public const string FingerprintRowsSql = $"""
        WITH {CutCteSql},
        seg AS (
            SELECT r.server_id, r.database_id, r.database_name, r.hour_start AS hr, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint = $3::uuid AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {RollupWindowBoundSql}
            UNION ALL
            SELECT s.server_id, s.database_id, s.database_name, s.hr, s.delta_calls, s.delta_total_exec_time_ms
            FROM cut
            {RawTailJoinSql}
            CROSS JOIN LATERAL {TextProbeStartSql}u.statement_fingerprint = $3::uuid{TextProbeEndSql}
            WHERE {NotServiceStatementSql}
        )
        SELECT sv.server_name, sv.display_name, seg.database_id, max(seg.database_name) AS database_name,
               sum(seg.calls)::bigint AS calls, sum(seg.total_exec_time_ms)::bigint AS total_exec_time_ms,
               min(seg.hr) AS first_hour, max(seg.hr) AS last_hour
        FROM seg
        JOIN collect.servers AS sv ON sv.server_id = seg.server_id
        GROUP BY sv.server_name, sv.display_name, seg.database_id
        ORDER BY sum(seg.total_exec_time_ms) DESC, sv.server_name, max(seg.database_name)
""";

    /// <summary>
    /// The fleet rows of every fingerprint one server could be the slow side of, in ONE statement (#12050): $1 window start (rounded down to the hour),
    /// $2 window end, $3 the server_id, $4 the calls a database must have in the window to count, $5 the most fingerprints. Candidates are fingerprints
    /// where a database of the server ran the statement $4 times or more, heaviest first, leaving out transaction control and session housekeeping
    /// (<see cref="PgStatementFingerprint.UtilityStatementTest"/>: COMMIT is slower with slow WAL flushes, which is not a statistics or index problem).
    /// Then, for those fingerprints, the entries <see cref="FingerprintRowsSql"/> returns across every server. Rows: statement_fingerprint, is_target_server,
    /// server_name, display_name, database_id, database_name, calls, total_exec_time_ms, first_hour, last_hour.
    /// </summary>
    public static readonly string SlowerDatabaseFleetRowsSql = $"""
        WITH {CutCteSql},
        own AS (
            SELECT r.statement_fingerprint, r.database_id, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE cut.server_id = $3::integer AND r.statement_fingerprint IS NOT NULL AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {RollupWindowBoundSql}
            UNION ALL
            SELECT t.statement_fingerprint, s.database_id, s.delta_calls, s.delta_total_exec_time_ms
            FROM cut
            {RawTailJoinSql}
            CROSS JOIN LATERAL {TextProbeStartSql}u.statement_fingerprint IS NOT NULL{TextProbeEndSql}
            WHERE cut.server_id = $3::integer AND {NotServiceStatementSql}
        ),
        per_database AS (
            SELECT statement_fingerprint, database_id, sum(calls) AS calls, sum(total_exec_time_ms) AS total_exec_time_ms
            FROM own
            GROUP BY statement_fingerprint, database_id
            HAVING sum(calls) >= $4::bigint
        ),
        ranked AS (
            SELECT p.statement_fingerprint, sum(p.total_exec_time_ms) AS total_exec_time_ms
            FROM per_database AS p
            GROUP BY p.statement_fingerprint
        ),
        candidates AS (
            SELECT k.statement_fingerprint
            FROM ranked AS k
            LEFT JOIN LATERAL (SELECT u.query_text FROM collect.pg_statement_text AS u WHERE u.statement_fingerprint = k.statement_fingerprint LIMIT 1) AS x ON TRUE
            WHERE x.query_text IS NULL OR NOT ({PgStatementFingerprint.UtilityStatementTest(PgStatementFingerprint.NormalizedTextExpression("x.query_text"))})
            ORDER BY k.total_exec_time_ms DESC, k.statement_fingerprint
            LIMIT $5::integer
        ),
        candidate_array AS (
            SELECT array_agg(c.statement_fingerprint) AS fingerprints FROM candidates AS c
        ),
        seg AS (
            SELECT r.statement_fingerprint, r.server_id, r.database_id, r.database_name, r.hour_start AS hr, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IN (SELECT statement_fingerprint FROM candidates) AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at
                 AND {RollupWindowBoundSql}
            UNION ALL
            SELECT t.statement_fingerprint, s.server_id, s.database_id, s.database_name, s.hr, s.delta_calls, s.delta_total_exec_time_ms
            FROM cut
            {RawTailJoinSql}
            CROSS JOIN LATERAL {TextProbeStartSql}u.statement_fingerprint = ANY ((SELECT fingerprints FROM candidate_array)::uuid[]){TextProbeEndSql}
            WHERE {NotServiceStatementSql}
        )
        SELECT seg.statement_fingerprint::text, (seg.server_id = $3::integer) AS is_target_server, sv.server_name, sv.display_name, seg.database_id,
               max(seg.database_name) AS database_name, sum(seg.calls)::bigint AS calls, sum(seg.total_exec_time_ms)::bigint AS total_exec_time_ms,
               min(seg.hr) AS first_hour, max(seg.hr) AS last_hour
        FROM seg
        JOIN collect.servers AS sv ON sv.server_id = seg.server_id
        GROUP BY seg.statement_fingerprint, seg.server_id, sv.server_name, sv.display_name, seg.database_id
        ORDER BY seg.statement_fingerprint, sum(seg.total_exec_time_ms) DESC, sv.server_name, max(seg.database_name)
""";

    /// <summary>
    /// What the window holds that has no fingerprint (withheld text, or text not stored yet), same parameters as <see cref="FingerprintRowsSql"/>
    /// without $3. One row: calls, total_exec_time_ms.
    /// </summary>
    public const string WithheldSql = $"""
        WITH {CutCteSql},
        seg AS (
            SELECT r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IS NULL AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {RollupWindowBoundSql}
            UNION ALL
            SELECT s.delta_calls, s.delta_total_exec_time_ms
            FROM cut
            {RawTailJoinSql}
            LEFT JOIN LATERAL {TextProbeStartSql}TRUE{TextProbeEndSql} ON TRUE
            WHERE t.statement_fingerprint IS NULL AND {NotServiceStatementSql}
        )
        SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time_ms), 0)::bigint FROM seg
""";

    /// <summary>The oldest hour any server's rollup starts at (NULL with no state), so the read can say a window reaches below it.</summary>
    public const string FirstHourSql = "SELECT min(first_hour) FROM collect.pg_statement_fingerprint_hourly_state";

    /// <summary>
    /// The enabled servers with raw statement rows whose rollup does not cover the requested window (#12050): $1 window start (rounded down to the hour),
    /// $2 window end. A server counts when it has no state row, or its oldest built hour is newer than the oldest hour the window can hold (window start, oldest
    /// raw row and <see cref="PgStatementFingerprintHourlyBuilder.FillDays"/> back from the window end, whichever is latest), or its watermark is behind the
    /// raw tail of <see cref="FleetTailHoursText"/> hours. The fleet read leaves those hours out, and the answer says so. One row: the count.
    /// </summary>
    public static readonly string UnbuiltServersSql = $"""
SELECT count(*)::bigint
FROM collect.servers AS sv
LEFT JOIN collect.pg_statement_fingerprint_hourly_state AS st ON st.server_id = sv.server_id
CROSS JOIN LATERAL (
    SELECT greatest($1::timestamp,
                    date_trunc('hour', (SELECT min(m.collection_time) FROM collect.pg_statement_stats AS m WHERE m.server_id = sv.server_id)),
                    date_trunc('hour', $2::timestamp - interval '{PgStatementFingerprintHourlyBuilder.FillDays} days')) AS needed_from,
           greatest($1::timestamp, date_trunc('hour', $2::timestamp) - interval '{FleetTailHoursText} hours') AS tail_from
) AS w
WHERE sv.is_enabled
AND   EXISTS (SELECT 1 FROM collect.pg_statement_stats AS s WHERE s.server_id = sv.server_id)
AND   (st.server_id IS NULL OR st.first_hour > w.needed_from OR greatest(st.built_through, w.needed_from) < w.tail_from)
""";
}
