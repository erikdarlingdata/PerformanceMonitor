/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// SQL for the hourly rollup of <c>collect.pg_statement_stats</c> keyed by the statement fingerprint (#12050, V367): per (server, hour,
/// fingerprint, database), the sums of the stored <c>delta_calls</c>, <c>delta_total_exec_time_ms</c> and <c>delta_rows</c>, so the same
/// statement can be totalled across databases and servers whose <c>queryid</c> differs. The reader is <see cref="DarlingPgFingerprintFleetReader"/>
/// and the builder is <see cref="PgStatementFingerprintHourlyBuilder"/>.
///
/// <para><b>Why a plain table built by the hourly tick and not a continuous aggregate.</b> The fingerprint is not on the stats rows: it comes
/// from <c>collect.pg_statement_text</c>, which the text fetch fills hourly AFTER the stats of the same hour. A continuous aggregate never
/// revisits a materialized hour when a dimension row changes, so every hour would keep the NULL fingerprint of the moment it was built. The
/// builder rebuilds the last <see cref="PgStatementFingerprintHourlyBuilder.RebuildHours"/> built hours on every tick, so a text that arrives late
/// reaches the hours it covers. The shape follows <see cref="PgIoStatsHourly"/> (plain table, state table, per-server lock, time-bounded tick).</para>
///
/// <para><b>Resets.</b> The sums are of the collector's STORED deltas, the same columns <c>get_pg_top_queries</c> sums. The collector credits a
/// sample it can date as a reset with its whole accrual and stores 0 for an interval it could not measure, so no negative interval reaches the
/// sum and the rollup needs no differencing of its own. Rows with <c>delta_calls</c> of 0 add nothing and are not kept.</para>
///
/// <para><b>NULL fingerprint.</b> A statement the sensitive filter withholds has no fingerprint (<see cref="PgStatementFingerprint"/>), and neither has
/// one whose text the fetch has not stored yet. Those rows are kept under a NULL fingerprint, one per database and hour, so the read can say how much
/// of the fleet's activity it cannot group. They never take part in a fingerprint's ranking.</para>
///
/// <para>The monitoring service's own statements (the <c>own_entries</c> list on the text row) are left out, the same default
/// <c>get_pg_top_queries</c> has.</para>
/// </summary>
public static class PgStatementFingerprintHourly
{
    public const string Table = "collect.pg_statement_fingerprint_hourly";
    public const string StateTable = "collect.pg_statement_fingerprint_hourly_state";
    public const string UniqueIndex = "ux_pg_statement_fingerprint_hourly";
    public const string FingerprintIndex = "ix_pg_statement_fingerprint_hourly_fp";

    /// <summary>Both tables and their indexes, as the V367 rung runs them. Idempotent, and the tables are empty when created.</summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.pg_statement_fingerprint_hourly
(
    server_id integer NOT NULL,
    hour_start timestamp NOT NULL,
    statement_fingerprint text,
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

    /// <summary>
    /// Builds one (server, hour): $1 server_id, $2 the hour start (naive UTC). Returns the rows inserted. The caller deletes the hour's rows
    /// first, in the same transaction. Hours are independent (the sums are of stored deltas), so no seed and no order are needed.
    /// </summary>
    public const string BuildHourSql = $"""
        WITH ins AS (
            INSERT INTO collect.pg_statement_fingerprint_hourly
                (server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned)
            SELECT $1::integer, $2::timestamp, t.statement_fingerprint, s.database_id, max(s.database_name),
                   sum(s.delta_calls), coalesce(sum(s.delta_total_exec_time_ms), 0), coalesce(sum(s.delta_rows), 0)
            FROM collect.pg_statement_stats AS s
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
            WHERE s.server_id = $1::integer
            AND   s.collection_time >= $2::timestamp AND s.collection_time < $2::timestamp + interval '1 hour'
            AND   s.delta_calls > 0
            AND   {NotServiceStatementSql}
            GROUP BY t.statement_fingerprint, s.database_id
            RETURNING 1)
        SELECT count(*) FROM ins;
""";

    /// <summary>
    /// One fingerprint across the fleet: $1 window start (rounded down to the hour by the caller), $2 window end, $3 the fingerprint. Per
    /// server, whole built hours come from the rollup and the rest (the hours the tick has not built, and the hour that holds the window's end)
    /// from the raw rows, so no hour is counted twice and none is left out. A server with no state row has no built hour and is not read.
    /// Rows: server_name, display_name, database_id, database_name, calls, total_exec_time_ms, first_hour, last_hour.
    /// </summary>
    public const string FingerprintRowsSql = $"""
        WITH cut AS (
            SELECT server_id, greatest(least(built_through, date_trunc('hour', $2::timestamp)), $1::timestamp) AS cut_at
            FROM collect.pg_statement_fingerprint_hourly_state
        ),
        seg AS (
            SELECT r.server_id, r.database_id, r.database_name, r.hour_start AS hr, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint = $3::text AND r.hour_start >= $1::timestamp AND r.hour_start < cut.cut_at
            UNION ALL
            SELECT s.server_id, s.database_id, s.database_name, date_trunc('hour', s.collection_time), s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            JOIN collect.pg_statement_stats AS s ON s.server_id = cut.server_id AND s.collection_time >= cut.cut_at AND s.collection_time <= $2::timestamp
            JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid AND t.statement_fingerprint = $3::text
            WHERE s.delta_calls > 0 AND {NotServiceStatementSql}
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
    /// The fingerprints one server could be the slow side of (#12050): the ones where at least one of its databases ran the statement $4 times
    /// or more in the window, heaviest first, at most $5. Same window and same rollup-plus-raw-tail split as <see cref="FingerprintRowsSql"/>
    /// ($1 window start rounded down to the hour, $2 window end), $3 the server_id. Rows: statement_fingerprint, server_name.
    /// </summary>
    public const string SlowerDatabaseCandidatesSql = $"""
        WITH cut AS (
            SELECT server_id, greatest(least(built_through, date_trunc('hour', $2::timestamp)), $1::timestamp) AS cut_at
            FROM collect.pg_statement_fingerprint_hourly_state
            WHERE server_id = $3::integer
        ),
        seg AS (
            SELECT r.statement_fingerprint, r.database_id, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IS NOT NULL AND r.hour_start >= $1::timestamp AND r.hour_start < cut.cut_at
            UNION ALL
            SELECT t.statement_fingerprint, s.database_id, s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            JOIN collect.pg_statement_stats AS s ON s.server_id = cut.server_id AND s.collection_time >= cut.cut_at AND s.collection_time <= $2::timestamp
            JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid AND t.statement_fingerprint IS NOT NULL
            WHERE s.delta_calls > 0 AND {NotServiceStatementSql}
        ),
        per_database AS (
            SELECT statement_fingerprint, database_id, sum(calls) AS calls, sum(total_exec_time_ms) AS total_exec_time_ms
            FROM seg
            GROUP BY statement_fingerprint, database_id
            HAVING sum(calls) >= $4::bigint
        )
        SELECT p.statement_fingerprint, (SELECT sv.server_name FROM collect.servers AS sv WHERE sv.server_id = $3::integer) AS server_name
        FROM per_database AS p
        GROUP BY p.statement_fingerprint
        ORDER BY sum(p.total_exec_time_ms) DESC, p.statement_fingerprint
        LIMIT $5::integer
""";

    /// <summary>
    /// What the window holds that has no fingerprint (withheld text, or text not stored yet), same parameters as <see cref="FingerprintRowsSql"/>
    /// without $3. One row: calls, total_exec_time_ms.
    /// </summary>
    public const string WithheldSql = $"""
        WITH cut AS (
            SELECT server_id, greatest(least(built_through, date_trunc('hour', $2::timestamp)), $1::timestamp) AS cut_at
            FROM collect.pg_statement_fingerprint_hourly_state
        ),
        seg AS (
            SELECT r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IS NULL AND r.hour_start >= $1::timestamp AND r.hour_start < cut.cut_at
            UNION ALL
            SELECT s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            JOIN collect.pg_statement_stats AS s ON s.server_id = cut.server_id AND s.collection_time >= cut.cut_at AND s.collection_time <= $2::timestamp
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
            WHERE s.delta_calls > 0 AND t.statement_fingerprint IS NULL AND {NotServiceStatementSql}
        )
        SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time_ms), 0)::bigint FROM seg
""";

    /// <summary>The oldest hour any server's rollup starts at (NULL with no state), so the read can say a window reaches below it.</summary>
    public const string FirstHourSql = "SELECT min(first_hour) FROM collect.pg_statement_fingerprint_hourly_state";
}
