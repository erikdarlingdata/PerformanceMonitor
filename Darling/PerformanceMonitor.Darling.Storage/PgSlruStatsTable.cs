/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V383 (#12136): <c>collect.pg_slru_stats</c>, one row per SLRU cache per collection with the cumulative <c>pg_stat_slru</c> counters and the cache's own
/// <c>stats_reset</c>. A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or
/// writes it, so a rollback reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns,
/// which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgSlruStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 383;

    public const string TableName = "pg_slru_stats";

    /// <summary>
    /// The <c>reset_here</c> expression both reads share (#12136): the interval ending at a row is left out when it is not the first row of the cache's series (its base row, #12302, or its first row in the window) and the cache's
    /// <c>stats_reset</c> moved, the instance's <c>postmaster_start_time</c> moved (a restart, or a failover or re-point of the same target to another instance whose counters
    /// differ even with <c>stats_reset</c> NULL or equal on both), or a counter went down. Needs a <c>series</c> window over <c>pg_slru_stats</c>. NULL-safe by IS DISTINCT FROM.
    /// </summary>
    public const string ResetGuardSql = @"(ROW_NUMBER() OVER series > 1
         AND (stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series
              OR postmaster_start_time IS DISTINCT FROM LAG(postmaster_start_time) OVER series
              OR blks_hit < LAG(blks_hit) OVER series
              OR blks_read < LAG(blks_read) OVER series))";

    /// <summary>How far before a window's start a cache's base row is looked for (#12302). A cache that stored a row only when a counter moved has no row at the start
    /// of a quiet window, so its base is its newest stored row in [start - LookbackHours, start]. Text spliced into <see cref="DifferencedCtes"/>.</summary>
    public const string LookbackHours = "24";

    /// <summary>
    /// The per-cache series both SLRU reads difference (#12302), as CTEs to follow <c>WITH</c>: <c>series_union</c> (each cache's base row, its newest row at or before the
    /// window's start inside <see cref="LookbackHours"/>, then its rows in (start, end]), <c>series_rows</c> (the same without a name the server stopped reporting, #12327: a series
    /// that is only a base whose <c>postmaster_start_time</c> differs from the newest row's, both known, because every cache the server reports stores a row when the
    /// start time moves), <c>differenced</c> (LAG per cache with <see cref="ResetGuardSql"/>, which
    /// guards the base to first row interval too) and <c>counted</c> (<c>observed</c>: the row has no interval (a base, or a series' first row) or its interval is within the gap policy, tested first, or a successful <c>pg_slru_stats</c> run
    /// lies in the policy's span before its later row, because rows stored on change are far apart while the collector ran). A cache with a base and no row in the
    /// window moves by 0. Parameters: <c>$1</c> server, <c>$2</c>/<c>$3</c> window, <c>$4</c> the gap policy in seconds.
    /// </summary>
    public const string DifferencedCtes = $"""
series_union AS (
    (SELECT DISTINCT ON (name)
        name, collection_time, blks_zeroed, blks_hit, blks_read, blks_written, flushes, truncates, stats_reset, postmaster_start_time, true AS is_base
    FROM pg_slru_stats
    WHERE server_id = $1
    AND   collection_time >= $2::timestamp - interval '{LookbackHours} hours'
    AND   collection_time <= $2
    ORDER BY name, collection_time DESC)
    UNION ALL
    SELECT
        name, collection_time, blks_zeroed, blks_hit, blks_read, blks_written, flushes, truncates, stats_reset, postmaster_start_time, false AS is_base
    FROM pg_slru_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
),
series_rows AS (
    SELECT
        u.name, u.collection_time, u.blks_zeroed, u.blks_hit, u.blks_read, u.blks_written, u.flushes, u.truncates, u.stats_reset, u.postmaster_start_time, u.is_base
    FROM (
        SELECT
            s.*,
            count(*) OVER (PARTITION BY s.name) AS series_len,
            first_value(s.postmaster_start_time) OVER (ORDER BY s.collection_time DESC, s.name) AS newest_start
        FROM series_union AS s
    ) AS u
    WHERE NOT (u.series_len = 1 AND u.is_base
               AND u.postmaster_start_time IS NOT NULL AND u.newest_start IS NOT NULL
               AND u.postmaster_start_time <> u.newest_start)
),
differenced AS (
    SELECT
        name,
        collection_time AS sampled_at,
        is_base,
        blks_hit     - LAG(blks_hit)     OVER series AS raw_hit,
        blks_read    - LAG(blks_read)    OVER series AS raw_read,
        blks_zeroed  - LAG(blks_zeroed)  OVER series AS raw_zeroed,
        blks_written - LAG(blks_written) OVER series AS raw_written,
        flushes      - LAG(flushes)      OVER series AS raw_flushes,
        truncates    - LAG(truncates)    OVER series AS raw_truncates,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        {ResetGuardSql} AS reset_here
    FROM series_rows
    WINDOW series AS (PARTITION BY name ORDER BY collection_time)
),
counted AS (
    SELECT
        d.*,
        CASE
            WHEN d.interval_sec IS NULL OR d.interval_sec <= $4 THEN true
            ELSE EXISTS (
                SELECT 1
                FROM collection_log AS l
                WHERE l.server_id = $1
                AND   l.collector_name = 'pg_slru_stats'
                AND   l.status = 'SUCCESS'
                AND   l.collection_time >= d.sampled_at - $4 * interval '1 second'
                -- The service logs a run at its end, so the run that stored this row is not its own witness.
                AND   l.collection_time < d.sampled_at)
        END AS observed
    FROM differenced AS d
)
""";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_slru_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    name text,
    blks_zeroed bigint,
    blks_hit bigint,
    blks_read bigint,
    blks_written bigint,
    blks_exists bigint,
    flushes bigint,
    truncates bigint,
    stats_reset timestamp,
    postmaster_start_time timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_slru_stats_time
    ON collect.pg_slru_stats(server_id, collection_time);
""";
}
