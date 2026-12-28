/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One high-impact query_hash aggregate over the window, scored by <see cref="HighImpactScorer"/>.</summary>
public sealed class HighImpactQuery
{
    public string QueryHash { get; set; } = "";
    public string DatabaseName { get; set; } = "";

    /// <summary>How many databases the row's figures are summed across (#7695). <see cref="DatabaseName"/> is the one with the most CPU.</summary>
    public int DatabaseCount { get; set; } = 1;
    public long TotalExecutions { get; set; }
    public decimal TotalCpuMs { get; set; }
    public decimal TotalDurationMs { get; set; }
    public long TotalReads { get; set; }
    public long TotalWrites { get; set; }

    /// <summary>The grant reading of the hash's newest row in the window, or null when no stored row carries it (the hash last ran before the
    /// raw rows begin, #10095). A measured zero stays zero. The scorer ranks a null as zero.</summary>
    public decimal? PeakMemoryMb { get; set; }

    /// <summary>#13749: the totals of every hash of the window, set by a read that returns only the rows the scorer can keep.</summary>
    public HighImpactTotals? WindowTotals { get; private set; }
    public void SetWindowTotals(HighImpactTotals? totals) => WindowTotals = totals;

    /// <summary>True when <see cref="PeakMemoryMb"/> was read from the hash's last hour, outside the grant span. The statements rank such a hash as 0 on memory.</summary>
    internal bool GrantIsProbed { get; set; }

    /// <summary>The hash's last hour with an execution in the window, when the candidate statement measured it (the hourly route, #10095).
    /// The sample lookup reads that hour for a hash with no text or plan in the grant span.</summary>
    public DateTime? LastHourUtc { get; set; }
    /// <summary>Each share is of the window's total over every hash (#13749), null when that total is zero or unread.</summary>
    public decimal? CpuShare { get; set; }
    public decimal? DurationShare { get; set; }
    public decimal? ReadsShare { get; set; }
    public decimal? WritesShare { get; set; }
    public decimal? MemoryShare { get; set; }
    public decimal? ExecutionsShare { get; set; }
    public int ImpactScore { get; set; }
    public string SampleQueryText { get; set; } = "";
    public string FullQueryText { get; set; } = "";

    /// <summary>The stored statement-level plan, text form first, else the decompressed gz form.</summary>
    public string? QueryPlanXml { get; set; }
}

/// <summary>The FinOps high-impact read: SQL, command and mapping.</summary>
public static class DarlingFinOpsHighImpactReader
{
    /// <summary>
    /// High-impact queries across six measures: aggregates per query_hash in SQL, keeps the top $3 of each, scores with
    /// <see cref="HighImpactScorer"/>. Text and plan are looked up for kept rows only (#6803). $1 server, $2 cutoff, $3 keep
    /// count, $4 grant span start. The memory grant is read in the same pass from the newest <see cref="GrantSpanHours"/>
    /// hours (#11262). A hash with no row there ranks 0 and, if kept, probes its own last hour, NULL when none. Ties on time
    /// and CPU delta take the largest grant. A statement with an empty or zero hash (#13865) is in no row and no total.
    /// </summary>
    public const string HighImpactQueriesSql = $@"
WITH per_database AS
(
    -- #8084: the base table, not v_query_stats. This aggregate reads no text or plan column, so the view's payload
    -- joins have nothing to resolve for it. One group per (hash, database): its CPU subtotal picks the hash's
    -- database (#7695).
    -- #7166: max_grant_kb is a per-plan high-water mark since that plan was cached, so MAX across a hash's plans is
    -- the largest grant any plan ever had (the max_dop trap, #3648). The reading is the hash's newest row's, the same
    -- choice max_dop makes: the array sorts the way the pick orders its rows (collection time, plan creation time, CPU delta)
    -- with the grant last. A missing creation time or CPU delta sorts below every real one, which is NULLS LAST: DuckDB and
    -- Postgres default DESC null placement differently. A missing grant is -1, below every real grant, and reads as NULL below.
    -- #11262: that pick is part of this one grouped pass, in place of a probe per hash.
    SELECT query_hash, database_name,
           SUM(delta_execution_count) AS executions,
           SUM(delta_worker_time) AS worker_time,
           SUM(delta_elapsed_time) AS elapsed_time,
           SUM(delta_logical_reads) AS logical_reads,
           SUM(delta_logical_writes) AS logical_writes,
           date_trunc('hour', MAX(collection_time)) AS seen_hour,
           MAX(ARRAY[
               CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint),
               COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -9223372036854775807),
               COALESCE(delta_worker_time, -9223372036854775807),
               COALESCE(max_grant_kb, -1)]) FILTER (WHERE collection_time >= $4) AS newest
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000'
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY query_hash, database_name
),
per_hash AS
(
    SELECT
        query_hash,
        -- #7695: the database that did the most CPU for the hash in the window, not the alphabetically first one. The
        -- name breaks a tie, case-insensitively and then exactly, so a tie picks the same database every read.
        (ARRAY_AGG(database_name ORDER BY worker_time DESC NULLS LAST, LOWER(database_name), database_name)
            FILTER (WHERE database_name IS NOT NULL))[1] AS database_name,
        SUM(executions) AS total_executions,
        SUM(worker_time) AS total_worker_time,
        SUM(elapsed_time) AS total_elapsed_time,
        SUM(logical_reads) AS total_reads,
        SUM(logical_writes) AS total_writes,
        COUNT(DISTINCT database_name) AS database_count,
        MAX(seen_hour) AS last_hour,
        MAX(newest) AS newest
    FROM per_database
    GROUP BY query_hash
    HAVING SUM(executions) > 0
),
ranked AS
(
    -- The scorer keeps the top $3 hashes on each of its six measures and scores that union. Each rank breaks a tie the
    -- way the scorer's stable sort over this statement's final order does: more CPU first, then query_hash. A NULL
    -- measure ranks as 0, and so does a hash with no row in the grant span or a row that carries no grant (the -1 of the array).
    SELECT h.*,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_worker_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS cpu_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_elapsed_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS duration_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_reads, 0) DESC, h.total_worker_time DESC, h.query_hash) AS reads_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_writes, 0) DESC, h.total_worker_time DESC, h.query_hash) AS writes_rank,
           ROW_NUMBER() OVER (ORDER BY GREATEST(COALESCE(h.newest[4], 0), 0) DESC, h.total_worker_time DESC, h.query_hash) AS memory_rank,
           ROW_NUMBER() OVER (ORDER BY h.total_executions DESC, h.total_worker_time DESC, h.query_hash) AS executions_rank
    FROM per_hash AS h
),
totals AS
(
    -- #13749: the totals of every hash of the window, the denominators of the shares.
    SELECT SUM(total_worker_time) AS all_worker_time,
           SUM(total_elapsed_time) AS all_elapsed_time,
           SUM(total_reads) AS all_reads,
           SUM(total_writes) AS all_writes,
           SUM(total_executions) AS all_executions,
           SUM(NULLIF(newest[4], -1)) AS all_grant_kb
    FROM ranked
)
SELECT
    r.query_hash,
    r.database_name,
    r.total_executions,
    r.total_worker_time / 1000.0 AS total_cpu_ms,
    r.total_elapsed_time / 1000.0 AS total_duration_ms,
    r.total_reads,
    r.total_writes,
    -- NULL when no grant was read: the picked row carries none (the -1 of the array), or the hash has no row in the grant span and its
    -- last hour holds none. A grant of zero is a measurement and reads 0.
    CASE WHEN r.newest IS NOT NULL THEN NULLIF(r.newest[4], -1) ELSE o.max_grant_kb END / 1024.0 AS peak_memory_mb,
    r.database_count,
    t.all_worker_time / 1000.0 AS all_cpu_ms,
    t.all_elapsed_time / 1000.0 AS all_duration_ms,
    t.all_reads,
    t.all_writes,
    t.all_executions,
    -- The grants read: every hash with a row in the grant span. The reader adds the probed grant of a kept hash with none.
    t.all_grant_kb / 1024.0 AS all_memory_mb,
    o.max_grant_kb / 1024.0 AS probed_memory_mb
FROM ranked AS r
CROSS JOIN totals AS t
-- #11262: a KEPT hash with no row in the grant span (a window longer than the span) reads its last hour alone (one chunk, the batches of
-- one hour), with the same row rule and order as the pass above. At most one probe per kept hash, and none for any other hash.
LEFT JOIN LATERAL
(
    SELECT qs.max_grant_kb
    FROM collect.query_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.query_hash = r.query_hash
    AND   r.newest IS NULL
    AND   qs.collection_time >= GREATEST(r.last_hour, $2)
    AND   qs.collection_time <  r.last_hour + INTERVAL '1 hour'
    AND   qs.delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_worker_time DESC NULLS LAST
    LIMIT 1
) AS o ON true
WHERE r.cpu_rank <= $3 OR r.duration_rank <= $3 OR r.reads_rank <= $3
OR    r.writes_rank <= $3 OR r.memory_rank <= $3 OR r.executions_rank <= $3
ORDER BY r.total_worker_time DESC, r.query_hash";

    /// <summary>How many of the window's newest hours the hourly route's grant pass reads from raw (<see cref="HighImpactQueriesSqlFor"/>).</summary>
    public const int GrantSpanHours = 24;

    /// <summary>
    /// #11213: the ceiling the grant pass reads <c>collect.query_stats_grant_hourly</c> to, or null to read raw. The smaller
    /// of its watermark and <paramref name="route"/>'s, in whole hours, since the refresh jobs can lag apart. No hole check
    /// (unlike <see cref="FinOpsIoHourlyRoute.HasNoHoleAsync"/>): the refresh re-materializes the last day every hour.
    /// </summary>
    public static async Task<DateTime?> ResolveGrantRollupCeilingAsync(
        NpgsqlDataSource dataSource, FinOpsIoHourlyRoute.Route route, DateTime spanStartUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(route);

        DateTime? watermark = null;
        try
        {
            await using var probe = dataSource.CreateCommand(RollupMaterializationWatermark.WatermarkSql(GrantHourlyRollup.View));
            probe.CommandTimeout = commandTimeoutSeconds;
            watermark = await probe.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
        catch (Exception ex) when (ex is PostgresException or InvalidCastException)
        {
            /* A store whose catalog cannot be read, or an older TimescaleDB whose catalog differs: the statement without the rollup answers. */
            _ = ex;
        }

        if (watermark is not DateTime materialized)
        {
            return null;
        }

        var ceiling = FinOpsIoHourlyRoute.FloorHour(materialized);
        if (route.HourlyEndUtc < ceiling)
        {
            ceiling = route.HourlyEndUtc;
        }

        return ceiling >= FinOpsIoHourlyRoute.FloorHour(spanStartUtc) ? ceiling : null;
    }

    /// <summary>
    /// <see cref="HighImpactQueriesSql"/> over the hourly rollup (#10095), with the hash's last hour as its tenth column. $4 is the
    /// first rollup hour, $5 the rollup ceiling, $6 the grant pass start. Rollup buckets cover [$4, $5) and raw rows the rest,
    /// with no overlap. Differences from raw: a kept bucket adds its no-delta samples too, the window reaches as far back as
    /// the rollup, a hash with no grant row in the span ranks 0 (grant NULL if raw lacks its last hour, not zero), and ties
    /// take the largest grant.
    /// </summary>
    public static string HighImpactQueriesSqlFor(FinOpsIoHourlyRoute.Route route) => BuildHourlySql(route, grantRollup: false);

    /// <summary>
    /// <see cref="HighImpactQueriesSqlFor"/> reading the grant span's whole hours from
    /// <c>collect.query_stats_grant_hourly</c> (#11213), except the hour holding $6, which a refresh would cover only partly.
    /// $7 is the rollup ceiling (at or below $5), raw is read from it, so no hour is read twice. Gated by
    /// <see cref="ResolveGrantRollupCeilingAsync"/>.
    /// </summary>
    public static string HighImpactQueriesSqlForGrantRollup(FinOpsIoHourlyRoute.Route route) => BuildHourlySql(route, grantRollup: true);

    private static string BuildHourlySql(FinOpsIoHourlyRoute.Route route, bool grantRollup)
    {
        ArgumentNullException.ThrowIfNull(route);

        /* #11213: with the rollup, raw is read from the rollup's ceiling ($7, at or below $5) and the span's hours below it come from the rollup.
           Without it, raw is read from the earlier of the sums' start and the span's start, as before. */
        var recentFloor = grantRollup ? "$7" : "LEAST($5, $6)";
        var spanHours = grantRollup
            ? $@"
span_hours AS
(
    -- #11213: the grant span's whole hours below the grant rollup's ceiling ($7), from the hour after the one holding $6: each hour's pick,
    -- read from the hourly rows. Collection time leads the pick, so an hour's pick is at or after $6 exactly when one of the hour's rows is,
    -- and it is then the newest of them. The hour that holds $6 is read from raw in span_head, because a refresh skips a bucket its window
    -- covers only in part, so that bucket can be missing from the rollup while the rollup's ceiling is past it. The rollup holds the hours the
    -- refresh policy re-materializes each hour, and the gate has checked its ceiling.
    SELECT g.query_hash, g.grant_pick AS newest
    FROM collect.{GrantHourlyRollup.View} AS g
    WHERE g.server_id = $1
    AND   g.bucket >= date_trunc('hour', $6) + INTERVAL '1 hour'
    AND   g.bucket <  $7
    AND   g.grant_pick[1] >= CAST(EXTRACT(EPOCH FROM $6) * 1000000 AS bigint)
),
span_head AS
(
    -- #11213: the span's first partial hour, from $6 to the end of the hour that holds it (or $7 when that comes first, so no row is read
    -- twice), from raw rows with the same row rule and the same pick as recent. It feeds the grant only, never the sums. The range is empty
    -- when $7 is the hour that holds $6, and recent then reads the whole span.
    SELECT query_hash,
           MAX(ARRAY[
               CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint),
               COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -9223372036854775807),
               COALESCE(delta_worker_time, -9223372036854775807),
               COALESCE(max_grant_kb, -1)]) AS newest
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $6
    AND   collection_time <  LEAST(date_trunc('hour', $6) + INTERVAL '1 hour', $7)
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000'
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY query_hash
),"
            : "";
        var grants = grantRollup
            ? @"SELECT u.query_hash, MAX(u.newest) AS newest
    FROM
    (
        SELECT query_hash, newest FROM recent WHERE newest IS NOT NULL
        UNION ALL
        SELECT query_hash, newest FROM span_hours
        UNION ALL
        SELECT query_hash, newest FROM span_head
    ) AS u
    GROUP BY u.query_hash"
            : @"SELECT query_hash, MAX(newest) AS newest
    FROM recent
    WHERE newest IS NOT NULL
    GROUP BY query_hash";
        return $@"
WITH recent AS MATERIALIZED
(
    -- One pass over the newest raw rows: the sums of the hours past the rollup's ceiling ($5), and each hash's newest row in the grant
    -- span ($6) as an array that sorts the way the raw statement orders its pick (collection time, plan creation time, CPU delta), with
    -- the grant last. A missing creation time or CPU delta sorts below every real one. A missing grant is -1 in the array, below every
    -- real grant, and the final select reads it as NULL.
    SELECT query_hash, database_name,
           COUNT(*) FILTER (WHERE collection_time >= $5) AS trailing_rows,
           SUM(delta_execution_count) FILTER (WHERE collection_time >= $5) AS executions,
           SUM(delta_worker_time) FILTER (WHERE collection_time >= $5) AS worker_time,
           SUM(delta_elapsed_time) FILTER (WHERE collection_time >= $5) AS elapsed_time,
           SUM(delta_logical_reads) FILTER (WHERE collection_time >= $5) AS logical_reads,
           SUM(delta_logical_writes) FILTER (WHERE collection_time >= $5) AS logical_writes,
           date_trunc('hour', MAX(collection_time)) AS seen_hour,
           MAX(ARRAY[
               CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint),
               COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -9223372036854775807),
               COALESCE(delta_worker_time, -9223372036854775807),
               COALESCE(max_grant_kb, -1)]) FILTER (WHERE collection_time >= $6) AS newest
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= {recentFloor}
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000'
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY query_hash, database_name
),{spanHours}
parts AS
(
    SELECT f.query_hash, f.database_name,
           f.execution_count_sum AS executions, f.worker_time_sum AS worker_time, f.elapsed_time_sum AS elapsed_time,
           f.logical_reads_sum AS logical_reads, f.logical_writes_sum AS logical_writes, f.bucket AS seen_hour
    FROM {route.RelationSql}
    WHERE f.server_id = $1
    AND   f.bucket >= $4{RollupCoverage.HourlyCeilingClause(5)}
    AND   f.query_hash IS NOT NULL AND f.query_hash != '' AND f.query_hash != '0x0000000000000000'
    AND   f.execution_count_max > 0

    UNION ALL

    SELECT query_hash, database_name, delta_execution_count, delta_worker_time, delta_elapsed_time,
           delta_logical_reads, delta_logical_writes, date_trunc('hour', collection_time)
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <  $4
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000'
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}

    UNION ALL

    SELECT query_hash, database_name, executions, worker_time, elapsed_time, logical_reads, logical_writes, seen_hour
    FROM recent
    WHERE trailing_rows > 0
),
per_database AS
(
    -- One group per (hash, database): its CPU subtotal picks the hash's database (#7695).
    SELECT query_hash, database_name,
           SUM(executions) AS executions,
           SUM(worker_time) AS worker_time,
           SUM(elapsed_time) AS elapsed_time,
           SUM(logical_reads) AS logical_reads,
           SUM(logical_writes) AS logical_writes,
           MAX(seen_hour) AS seen_hour
    FROM parts
    GROUP BY query_hash, database_name
),
per_hash AS
(
    SELECT
        query_hash,
        (ARRAY_AGG(database_name ORDER BY worker_time DESC NULLS LAST, LOWER(database_name), database_name)
            FILTER (WHERE database_name IS NOT NULL))[1] AS database_name,
        SUM(executions) AS total_executions,
        SUM(worker_time) AS total_worker_time,
        SUM(elapsed_time) AS total_elapsed_time,
        SUM(logical_reads) AS total_reads,
        SUM(logical_writes) AS total_writes,
        COUNT(DISTINCT database_name) AS database_count,
        MAX(seen_hour) AS last_hour
    FROM per_database
    GROUP BY query_hash
    HAVING SUM(executions) > 0
),
grants AS
(
    {grants}
),
ranked AS MATERIALIZED
(
    -- Every hash of the window with its grant span reading, built once: the totals and the six picks below read it.
    SELECT h.*, g.newest
    FROM per_hash AS h
    LEFT JOIN grants AS g ON g.query_hash = h.query_hash
),
totals AS
(
    -- #13749: the totals of every hash of the window, the denominators of the shares.
    SELECT SUM(total_worker_time) AS all_worker_time,
           SUM(total_elapsed_time) AS all_elapsed_time,
           SUM(total_reads) AS all_reads,
           SUM(total_writes) AS all_writes,
           SUM(total_executions) AS all_executions,
           SUM(NULLIF(newest[4], -1)) AS all_grant_kb
    FROM ranked
),
kept AS MATERIALIZED
(
    -- The scorer keeps the top $3 hashes on each of its six measures and scores that union. Each pick is a top-$3 sort, which holds $3
    -- rows however many hashes the window has, where a row number over the whole set sorts every hash six times. Each order breaks a
    -- tie the way the scorer's stable sort over this statement's final order does: more CPU first, then query_hash, which is unique
    -- here, so each order is total and the pick is the rows a row number of $3 or less names. The memory order reads the grant span's
    -- grant, and a hash with none ranks as 0.
    SELECT r.*
    FROM ranked AS r
    WHERE r.query_hash IN
    (
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_worker_time, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_elapsed_time, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_reads, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_writes, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY GREATEST(COALESCE(newest[4], 0), 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY total_executions DESC, total_worker_time DESC, query_hash LIMIT $3)
    )
)
SELECT
    k.query_hash,
    k.database_name,
    k.total_executions,
    k.total_worker_time / 1000.0 AS total_cpu_ms,
    k.total_elapsed_time / 1000.0 AS total_duration_ms,
    k.total_reads,
    k.total_writes,
    -- NULL when no grant was read: no stored row was read for the hash, or the row that was read carries none (the -1 of the array).
    -- A grant of zero is a measurement and reads 0.
    CASE WHEN k.newest IS NOT NULL THEN NULLIF(k.newest[4], -1) ELSE o.max_grant_kb END / 1024.0 AS peak_memory_mb,
    k.database_count,
    k.last_hour,
    t.all_worker_time / 1000.0 AS all_cpu_ms,
    t.all_elapsed_time / 1000.0 AS all_duration_ms,
    t.all_reads,
    t.all_writes,
    t.all_executions,
    -- The grants read: every hash with a row in the grant span. The reader adds the probed grant of a kept hash with none.
    t.all_grant_kb / 1024.0 AS all_memory_mb,
    o.max_grant_kb / 1024.0 AS probed_memory_mb
FROM kept AS k
CROSS JOIN totals AS t
-- A kept hash with no row in the grant span: its newest row is in its last hour of the window, so the probe reads that hour alone
-- (one chunk, the batches of one hour), with the raw statement's row rule and order. At most one probe per kept hash.
LEFT JOIN LATERAL
(
    SELECT qs.max_grant_kb
    FROM collect.query_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.query_hash = k.query_hash
    AND   k.newest IS NULL
    AND   qs.collection_time >= GREATEST(k.last_hour, $2)
    AND   qs.collection_time <  k.last_hour + INTERVAL '1 hour'
    AND   qs.delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_worker_time DESC NULLS LAST
    LIMIT 1
) AS o ON true
ORDER BY k.total_worker_time DESC, k.query_hash";
    }

    /// <summary>
    /// Sample text and plan for the kept hashes. $1 server, $2 cutoff, $3 hashes, $4 span start, $5 each hash's last hour
    /// (NULL if unmeasured). Post-V54 plans are gzip bytes (#2069). The busiest row in the span with a text or plan wins,
    /// else the newest, so compressed chunks are not all read (#10095). The full tie order (#11213) keeps the plan stable and
    /// matches the <see cref="PickHourlyRollup"/> keys.
    /// </summary>
    public static readonly string HighImpactSampleLookupSql = @"
SELECT
    h.query_hash,
    LEFT(COALESCE(ts.query_text, tf.query_text, td.query_text), 200) AS sample_query_text,
    COALESCE(ts.query_text, tf.query_text, td.query_text) AS full_query_text,
    COALESCE(ps.query_plan_xml, pf.query_plan_xml, pd.query_plan_xml) AS query_plan_xml,
    pd.query_plan_gz
FROM (SELECT u.query_hash, ($5::timestamp[])[u.position] AS last_hour
      FROM unnest($3::text[]) WITH ORDINALITY AS u(query_hash, position)) AS h
-- #8117: each pick runs on the base table, one index range per kept hash on idx_query_stats_server_hash_time, and the
-- payload dimension (#1767) is read once for the row it picks. The resolving view would join every row of the hash to
-- the dimension before the pick. A row written before the dimensions existed carries its payload inline, so each form
-- is the inline column when the row has one, else the dimension row its digest names.
LEFT JOIN LATERAL (
    SELECT qs.query_text, qs.query_text_digest, true AS found FROM collect.query_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.query_hash = h.query_hash
    AND   qs.collection_time >= $4
    AND   ((qs.query_text IS NOT NULL AND qs.query_text != '') OR qs.query_text_digest IS NOT NULL)
    ORDER BY qs.delta_execution_count DESC NULLS LAST, qs.collection_time DESC, qs.creation_time DESC NULLS LAST,
             (qs.query_text IS NOT NULL) DESC, qs.query_text_digest ASC NULLS LAST, qs.query_text
    LIMIT 1) AS ts ON true
-- No text in the span: the newest row that has one, in the hash's last hour of the window, or before the span when that hour is not known.
LEFT JOIN LATERAL (
    SELECT qs.query_text, qs.query_text_digest FROM collect.query_stats AS qs
    WHERE ts.found IS NULL
    AND   qs.server_id = $1
    AND   qs.query_hash = h.query_hash
    AND   qs.collection_time >= GREATEST(COALESCE(h.last_hour, $2), $2)
    AND   qs.collection_time <  COALESCE(h.last_hour + INTERVAL '1 hour', $4)
    AND   ((qs.query_text IS NOT NULL AND qs.query_text != '') OR qs.query_text_digest IS NOT NULL)
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_execution_count DESC NULLS LAST,
             qs.query_text, qs.query_text_digest
    LIMIT 1) AS tf ON true
LEFT JOIN query_text_dim AS td ON td.digest = COALESCE(ts.query_text_digest, tf.query_text_digest)
LEFT JOIN LATERAL (
    SELECT qs.query_plan_xml, qs.query_plan_digest, true AS found FROM collect.query_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.query_hash = h.query_hash
    AND   qs.collection_time >= $4
    AND   ((qs.query_plan_xml IS NOT NULL AND qs.query_plan_xml != '') OR qs.query_plan_digest IS NOT NULL)
    ORDER BY qs.delta_execution_count DESC NULLS LAST, qs.collection_time DESC,
             (qs.query_plan_xml IS NOT NULL) DESC, qs.query_plan_digest DESC NULLS LAST, qs.query_plan_xml
    LIMIT 1) AS ps ON true
LEFT JOIN LATERAL (
    SELECT qs.query_plan_xml, qs.query_plan_digest FROM collect.query_stats AS qs
    WHERE ps.found IS NULL
    AND   qs.server_id = $1
    AND   qs.query_hash = h.query_hash
    AND   qs.collection_time >= GREATEST(COALESCE(h.last_hour, $2), $2)
    AND   qs.collection_time <  COALESCE(h.last_hour + INTERVAL '1 hour', $4)
    AND   ((qs.query_plan_xml IS NOT NULL AND qs.query_plan_xml != '') OR qs.query_plan_digest IS NOT NULL)
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_execution_count DESC NULLS LAST
    LIMIT 1) AS pf ON true
"
        + PayloadDimensions.RoutedPlanContentLateral("pds", "COALESCE(ps.query_plan_digest, pf.query_plan_digest)", "pd");

    /// <summary>
    /// <see cref="HighImpactSampleLookupSql"/> using <c>collect.query_stats_pick_hourly</c> for the span's whole hours below
    /// ceiling $6 (#11213), raw for the edges. The largest sortable key names that statement's row. Digests are lowercase hex
    /// (text keys mirror digits so the largest key is the smallest digest), an inline pick matches every key field, and every
    /// <c>MAX</c> over a key is <c>COLLATE "C"</c>. Gated by <see cref="ResolvePickRollupCeilingAsync"/>.
    /// </summary>
    public static readonly string HighImpactSampleLookupSqlForPickRollup = $@"
WITH h AS
(
    SELECT u.query_hash, ($5::timestamp[])[u.position] AS last_hour, u.position
    FROM unnest($3::text[]) WITH ORDINALITY AS u(query_hash, position)
),
edges AS MATERIALIZED
(
    -- The span's first partial hour and the hours past the pick rollup's ceiling ($6): their rows, as the same keys the rollup holds.
    SELECT query_hash,
           {PickHourlyRollup.TextPickKeySql} AS text_pick,
           {PickHourlyRollup.PlanPickKeySql} AS plan_pick
    FROM collect.query_stats
    WHERE server_id = $1
    AND   query_hash = ANY($3::text[])
    AND   ((collection_time >= $4 AND collection_time < LEAST(date_trunc('hour', $4) + INTERVAL '1 hour', $6)) OR collection_time >= $6)
    GROUP BY query_hash
),
hours AS
(
    -- The span's whole hours below the ceiling: each hour's picks. The rollup has one index per GROUP BY column: (bucket), (query_hash, bucket)
    -- and (server_id, bucket) (#11483). A bare query_hash test lets the planner take the (query_hash, bucket) index, which reads every server's rows
    -- of each kept hash and drops the other servers afterwards. The test on query_hash || '' is a test no index serves, so the planner reads this
    -- server's rows of the bucket range through (server_id, bucket) and tests each row as the scan returns it, with nothing held in memory.
    SELECT p.query_hash, p.text_pick, p.plan_pick
    FROM collect.{PickHourlyRollup.View} AS p
    WHERE p.server_id = $1
    AND   p.query_hash || '' = ANY($3::text[])
    AND   p.bucket >= date_trunc('hour', $4) + INTERVAL '1 hour'
    AND   p.bucket <  $6
),
picks AS
(
    SELECT u.query_hash, MAX(u.text_pick COLLATE ""C"") AS text_pick, MAX(u.plan_pick COLLATE ""C"") AS plan_pick
    FROM (SELECT query_hash, text_pick, plan_pick FROM edges UNION ALL SELECT query_hash, text_pick, plan_pick FROM hours) AS u
    GROUP BY u.query_hash
),
dec AS
(
    -- Text key: 20 digits of execution count, 17 of collection time, 17 of plan creation time, the inline flag (character 55), then the mirrored hex digest.
    -- Plan key: 20 digits of execution count, 17 of collection time, the inline flag (character 38), then the hex digest.
    SELECT h.query_hash, h.last_hour, h.position,
           pk.text_pick IS NOT NULL AS has_text, pk.plan_pick IS NOT NULL AS has_plan,
           substr(pk.text_pick, 55, 1) = '1' AS text_inline,
           CAST(substr(pk.text_pick, 1, 20) AS numeric) AS text_count,
           CAST(substr(pk.text_pick, 38, 17) AS bigint) AS text_created,
           decode(NULLIF(translate(substr(pk.text_pick, 56), 'fedcba9876543210', '0123456789abcdef'), ''), 'hex') AS text_digest,
           TIMESTAMP '1970-01-01' + CAST(substr(pk.text_pick, 21, 17) AS bigint) * INTERVAL '1 microsecond' AS text_time,
           substr(pk.plan_pick, 38, 1) = '1' AS plan_inline,
           CAST(substr(pk.plan_pick, 1, 20) AS numeric) AS plan_count,
           decode(NULLIF(substr(pk.plan_pick, 39), ''), 'hex') AS plan_digest,
           TIMESTAMP '1970-01-01' + CAST(substr(pk.plan_pick, 21, 17) AS bigint) * INTERVAL '1 microsecond' AS plan_time
    FROM h
    LEFT JOIN picks AS pk ON pk.query_hash = h.query_hash
)
SELECT
    d.query_hash,
    LEFT(COALESCE(tx.query_text, tf.query_text, td.query_text), 200) AS sample_query_text,
    COALESCE(tx.query_text, tf.query_text, td.query_text) AS full_query_text,
    COALESCE(px.query_plan_xml, pf.query_plan_xml, pd.query_plan_xml) AS query_plan_xml,
    pd.query_plan_gz
FROM dec AS d
LEFT JOIN LATERAL (
    SELECT qs.query_text FROM collect.query_stats AS qs
    WHERE d.text_inline
    AND   qs.server_id = $1
    AND   qs.query_hash = d.query_hash
    AND   qs.collection_time = d.text_time
    -- The row the key names, not any inline row of the instant (#11213): the key's execution count and plan creation time (each in the key's own
    -- encoding), the raw statement's eligibility test, an inline text and the digest. Rows equal on all of those tie on the text, as the raw statement's last key.
    AND   COALESCE(qs.delta_execution_count, -9223372036854775807)::numeric + 9223372036854775808 = d.text_count
    AND   COALESCE(CAST(EXTRACT(EPOCH FROM qs.creation_time) * 1000000 AS bigint), -1) + 1 = d.text_created
    AND   qs.query_text IS NOT NULL
    AND   ((qs.query_text IS NOT NULL AND qs.query_text != '') OR qs.query_text_digest IS NOT NULL)
    AND   qs.query_text_digest IS NOT DISTINCT FROM d.text_digest
    ORDER BY qs.query_text
    LIMIT 1) AS tx ON true
LEFT JOIN LATERAL (
    SELECT qs.query_text, qs.query_text_digest FROM collect.query_stats AS qs
    WHERE NOT d.has_text
    AND   qs.server_id = $1
    AND   qs.query_hash = d.query_hash
    AND   qs.collection_time >= GREATEST(COALESCE(d.last_hour, $2), $2)
    AND   qs.collection_time <  COALESCE(d.last_hour + INTERVAL '1 hour', $4)
    AND   ((qs.query_text IS NOT NULL AND qs.query_text != '') OR qs.query_text_digest IS NOT NULL)
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_execution_count DESC NULLS LAST,
             qs.query_text, qs.query_text_digest
    LIMIT 1) AS tf ON true
LEFT JOIN query_text_dim AS td ON td.digest = COALESCE(d.text_digest, tf.query_text_digest)
LEFT JOIN LATERAL (
    SELECT qs.query_plan_xml FROM collect.query_stats AS qs
    WHERE d.plan_inline
    AND   qs.server_id = $1
    AND   qs.query_hash = d.query_hash
    AND   qs.collection_time = d.plan_time
    AND   COALESCE(qs.delta_execution_count, -9223372036854775807)::numeric + 9223372036854775808 = d.plan_count
    AND   qs.query_plan_xml IS NOT NULL
    AND   ((qs.query_plan_xml IS NOT NULL AND qs.query_plan_xml != '') OR qs.query_plan_digest IS NOT NULL)
    AND   qs.query_plan_digest IS NOT DISTINCT FROM d.plan_digest
    ORDER BY qs.query_plan_xml
    LIMIT 1) AS px ON true
LEFT JOIN LATERAL (
    SELECT qs.query_plan_xml, qs.query_plan_digest FROM collect.query_stats AS qs
    WHERE NOT d.has_plan
    AND   qs.server_id = $1
    AND   qs.query_hash = d.query_hash
    AND   qs.collection_time >= GREATEST(COALESCE(d.last_hour, $2), $2)
    AND   qs.collection_time <  COALESCE(d.last_hour + INTERVAL '1 hour', $4)
    AND   ((qs.query_plan_xml IS NOT NULL AND qs.query_plan_xml != '') OR qs.query_plan_digest IS NOT NULL)
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_execution_count DESC NULLS LAST
    LIMIT 1) AS pf ON true
LEFT JOIN LATERAL (SELECT COALESCE(d.plan_digest, pf.query_plan_digest) AS digest) AS pdg ON true{PayloadDimensions.RoutedPlanContentLateral("pds", "pdg.digest", "pd")}
ORDER BY d.position";

    /// <summary>
    /// #11213: the ceiling for <see cref="HighImpactSampleLookupSqlForPickRollup"/>, or null to run
    /// <see cref="HighImpactSampleLookupSql"/>. The smaller of the watermarks, and null until past the hour holding
    /// <paramref name="spanStartUtc"/>. A missing hour never drops a pick: hours at or past the ceiling come from raw.
    /// </summary>
    public static async Task<DateTime?> ResolvePickRollupCeilingAsync(
        NpgsqlDataSource dataSource, FinOpsIoHourlyRoute.Route? route, DateTime spanStartUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        DateTime? watermark = null;
        try
        {
            await using var probe = dataSource.CreateCommand(RollupMaterializationWatermark.WatermarkSql(PickHourlyRollup.View));
            probe.CommandTimeout = commandTimeoutSeconds;
            watermark = await probe.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
        catch (Exception ex) when (ex is PostgresException or InvalidCastException)
        {
            /* A store whose catalog cannot be read, or an older TimescaleDB whose catalog differs: the lookup without the rollup answers. */
            _ = ex;
        }

        if (watermark is not DateTime materialized)
        {
            return null;
        }

        var ceiling = FinOpsIoHourlyRoute.FloorHour(materialized);
        if (route is not null && route.HourlyEndUtc < ceiling)
        {
            ceiling = route.HourlyEndUtc;
        }

        return ceiling >= FinOpsIoHourlyRoute.FloorHour(spanStartUtc).AddHours(1) ? ceiling : null;
    }

    /// <summary>The sample lookup that answers when the pick rollup's ceiling is <paramref name="pickCeilingUtc"/>: the rollup statement when it has one, else <see cref="HighImpactSampleLookupSql"/>.</summary>
    public static string SampleLookupSqlFor(DateTime? pickCeilingUtc) =>
        pickCeilingUtc is null ? HighImpactSampleLookupSql : HighImpactSampleLookupSqlForPickRollup;

    /// <summary>Where the sample span and the hourly route's grant span start: <see cref="GrantSpanHours"/> hours before
    /// <paramref name="nowUtc"/>, never earlier than the cutoff.</summary>
    public static DateTime SpanStart(DateTime cutoffUtc, DateTime nowUtc)
    {
        var start = nowUtc.AddHours(-GrantSpanHours);
        return start > cutoffUtc ? start : cutoffUtc;
    }

    /// <summary>Binds <see cref="HighImpactSampleLookupSql"/>'s five parameters for the kept rows, and <see cref="HighImpactSampleLookupSqlForPickRollup"/>'s sixth, the pick rollup's ceiling, when <paramref name="pickCeilingUtc"/> is given.</summary>
    public static void BindSampleLookup(NpgsqlCommand lookup, int serverId, DateTime cutoffUtc, DateTime nowUtc, IReadOnlyList<HighImpactQuery> kept, DateTime? pickCeilingUtc = null)
    {
        ArgumentNullException.ThrowIfNull(lookup);
        ArgumentNullException.ThrowIfNull(kept);
        var hashes = new string[kept.Count];
        var lastHours = new DateTime?[kept.Count];
        for (var i = 0; i < kept.Count; i++)
        {
            hashes[i] = kept[i].QueryHash;
            lastHours[i] = kept[i].LastHourUtc is DateTime hour ? DateTime.SpecifyKind(hour, DateTimeKind.Unspecified) : null;
        }

        lookup.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        lookup.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });
        lookup.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = hashes });
        lookup.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(SpanStart(cutoffUtc, nowUtc), DateTimeKind.Unspecified) });
        lookup.Parameters.Add(new NpgsqlParameter<DateTime?[]> { TypedValue = lastHours, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp });
        if (pickCeilingUtc is DateTime ceiling)
        {
            lookup.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(ceiling, DateTimeKind.Unspecified) });
        }
    }

    /// <summary>Reads the window's scorable query_hash aggregates for one server and returns the scored high-impact set.</summary>
    public static async Task<List<HighImpactQuery>> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, int hoursBack, int commandTimeoutSeconds, CancellationToken cancellationToken, int topN = 10) =>
        (await ReadRoutedAsync(dataSource, serverId, hoursBack, commandTimeoutSeconds, cancellationToken, topN)).Rows;

    /// <summary>
    /// <see cref="ReadAsync"/> with the route that answered (#10095): the hourly rollup for the whole hours it has built when the store
    /// has one with a measured floor and ceiling (<see cref="FinOpsIoHourlyRoute.ResolveAsync"/>), raw otherwise. A null route is the
    /// raw statement. The caller's window notice needs it, because a window the rollup answers reaches further back than raw.
    /// </summary>
    public static async Task<(List<HighImpactQuery> Rows, FinOpsIoHourlyRoute.Route? Route)> ReadRoutedAsync(
        NpgsqlDataSource dataSource, int serverId, int hoursBack, int commandTimeoutSeconds, CancellationToken cancellationToken, int topN = 10)
    {
        var now = DateTime.UtcNow;
        var cutoff = now.AddHours(-hoursBack);
        var route = await FinOpsIoHourlyRoute.ResolveAsync(dataSource, serverId, cutoff, cancellationToken);
        return (await ReadWithRouteAsync(dataSource, serverId, cutoff, now, route, commandTimeoutSeconds, cancellationToken, topN), route);
    }

    /// <summary>The scored high-impact set for the window that starts at <paramref name="cutoffUtc"/>, over <paramref name="route"/> (null reads raw).</summary>
    public static async Task<List<HighImpactQuery>> ReadWithRouteAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, DateTime nowUtc, FinOpsIoHourlyRoute.Route? route, int commandTimeoutSeconds,
        CancellationToken cancellationToken, int topN = 10)
    {
        var cutoff = cutoffUtc;
        var samples = new Dictionary<string, HighImpactQuery>(StringComparer.Ordinal);
        DateTime? pickCeiling = null;
        var ceilingResolved = false;
        var limit = TopFill.FirstCandidates(topN);
        var lookedUp = topN;
        for (var round = 1; ; round++)
        {
            var rows = await ReadRoutedCandidatesAsync(dataSource, serverId, cutoff, limit, commandTimeoutSeconds, route, nowUtc, cancellationToken);
            List<HighImpactQuery> kept;
            int fewest;
            while (true)
            {
                (kept, fewest) = HighImpactPlaces.Cut(rows, s_measures, IsWaitFor, limit, topN);
                var unread = HighImpactPlaces.Cut(rows, s_measures, IsWaitFor, limit, lookedUp).Kept.Where(r => !samples.ContainsKey(r.QueryHash)).ToList();
                if (unread.Count == 0) break;

                /* The text and plan lookups run for rows with a place only (#6803), over the sample span (#10095). #13836: a WAITFOR among them
                   gives its places away. Each pass that finds one looks up twice as many places, so a run of them costs a few lookups, not one each. */
                if (!ceilingResolved)
                {
                    pickCeiling = await ResolvePickRollupCeilingAsync(dataSource, route, SpanStart(cutoff, nowUtc), commandTimeoutSeconds, cancellationToken);
                    ceilingResolved = true;
                }

                await ReadSamplesAsync(dataSource, serverId, cutoff, nowUtc, unread, pickCeiling, commandTimeoutSeconds, cancellationToken);
                foreach (var row in unread) samples[row.QueryHash] = row;
                if (!unread.Exists(IsWaitFor)) break;
                lookedUp = Math.Max(lookedUp * 2, TopFill.FirstCandidates(topN));
            }

            if (TopFill.NextCandidates(topN, round, limit, fewest, rows.Count) is int next)
            {
                limit = next;
                continue;
            }

            foreach (var row in kept)
            {
                var sample = samples[row.QueryHash];
                row.SampleQueryText = sample.SampleQueryText;
                row.FullQueryText = sample.FullQueryText;
                row.QueryPlanXml = sample.QueryPlanXml;
            }

            LeaveOutOfTotals(rows, kept, IsWaitFor);
            /* The cut has picked the hashes. It ranks a grant from before the grant span as none, and a second pick by that grant could drop the
               hash that leads the memory measure. */
            return HighImpactScorer.Score(kept, kept.Count);
        }

        bool IsWaitFor(HighImpactQuery row) => samples.TryGetValue(row.QueryHash, out var sample) && WaitForText.StartsWithWaitFor(sample.FullQueryText);
    }

    /* The orders of the statements' six ranks. The rows arrive with more CPU first, then by hash, which breaks each tie as the ranks do. */
    private static readonly Func<HighImpactQuery, decimal>[] s_measures =
    [
        r => r.TotalCpuMs, r => r.TotalDurationMs, r => r.TotalReads, r => r.TotalWrites, r => r.GrantIsProbed ? 0m : r.PeakMemoryMb ?? 0m, r => r.TotalExecutions
    ];

    /// <summary>#13836: takes the WAITFOR hashes that were found out of the window totals, and the probed grants of the spare rows: the
    /// memory total counts a hash outside the grant span only when it is listed.</summary>
    private static void LeaveOutOfTotals(List<HighImpactQuery> rows, List<HighImpactQuery> kept, Func<HighImpactQuery, bool> isWaitFor)
    {
        if (kept.Count == 0 || kept[0].WindowTotals is not HighImpactTotals all) return;

        var waits = rows.Where(isWaitFor).ToList();
        var keptRows = new HashSet<HighImpactQuery>(kept);
        var unlistedGrants = rows.Where(r => r.GrantIsProbed && !keptRows.Contains(r) && !isWaitFor(r)).Sum(r => r.PeakMemoryMb ?? 0m);
        var totals = new HighImpactTotals(
            HighImpactPlaces.Without(all.Cpu, waits.Sum(r => r.TotalCpuMs)),
            HighImpactPlaces.Without(all.Duration, waits.Sum(r => r.TotalDurationMs)),
            HighImpactPlaces.Without(all.Reads, waits.Sum(r => (decimal)r.TotalReads)),
            HighImpactPlaces.Without(all.Writes, waits.Sum(r => (decimal)r.TotalWrites)),
            HighImpactPlaces.Without(all.Memory, waits.Sum(r => r.PeakMemoryMb ?? 0m) + unlistedGrants),
            HighImpactPlaces.Without(all.Executions, waits.Sum(r => (decimal)r.TotalExecutions)));
        kept.ForEach(r => r.SetWindowTotals(totals));
    }

    private static async Task ReadSamplesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, DateTime nowUtc, List<HighImpactQuery> rows, DateTime? pickCeilingUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var lookup = dataSource.CreateCommand(SampleLookupSqlFor(pickCeilingUtc));
        lookup.CommandTimeout = commandTimeoutSeconds;
        BindSampleLookup(lookup, serverId, cutoffUtc, nowUtc, rows, pickCeilingUtc);

        var byHash = new Dictionary<string, HighImpactQuery>(rows.Count, StringComparer.Ordinal);
        foreach (var q in rows) byHash[q.QueryHash] = q;
        await using var found = await lookup.ExecuteReaderAsync(cancellationToken);
        while (await found.ReadAsync(cancellationToken))
        {
            if (!byHash.TryGetValue(found.GetString(0), out var row)) continue;
            row.SampleQueryText = found.IsDBNull(1) ? "" : found.GetString(1);
            row.FullQueryText = found.IsDBNull(2) ? "" : found.GetString(2);
            /* #2069: the picked row's plan is text (inline, or a pre-V54 dimension row) or gzip bytes (a post-V54
               dimension row); text-first keeps the free form. */
            row.QueryPlanXml = PayloadDimensions.ResolveContent(
                found.IsDBNull(3) ? null : found.GetString(3),
                found.IsDBNull(4) ? null : found.GetFieldValue<byte[]>(4));
        }
    }

    /// <summary>
    /// The hash aggregates the scorer can keep (#8084): the top <paramref name="topN"/> on each of six measures, unscored.
    /// Scoring these equals scoring every hash. <paramref name="route"/> picks the hourly statement, null the raw one.
    /// <paramref name="nowUtc"/> places the grant span (#11262), and there is no clockless overload (#11322).
    /// </summary>
    public static async Task<List<HighImpactQuery>> ReadRoutedCandidatesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int topN, int commandTimeoutSeconds, FinOpsIoHourlyRoute.Route? route, DateTime nowUtc,
        CancellationToken cancellationToken)
    {
        var spanStart = SpanStart(cutoffUtc, nowUtc);
        var grantCeiling = route is null ? null : await ResolveGrantRollupCeilingAsync(dataSource, route, spanStart, commandTimeoutSeconds, cancellationToken);
        await using var command = dataSource.CreateCommand(
            route is null ? HighImpactQueriesSql : grantCeiling is null ? HighImpactQueriesSqlFor(route) : HighImpactQueriesSqlForGrantRollup(route));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });
        if (route is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyStartUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(route.HourlyEndUtc, DateTimeKind.Unspecified) });
        }

        /* The grant span start: $6 of the hourly statement, $4 of the raw one (#11262). */
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(spanStart, DateTimeKind.Unspecified) });
        if (grantCeiling is DateTime rollupCeiling)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(rollupCeiling, DateTimeKind.Unspecified) });
        }

        var rows = new List<HighImpactQuery>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        HighImpactTotals? totals = null;
        var probedMb = 0m;
        while (await reader.ReadAsync(cancellationToken))
        {
            totals ??= new HighImpactTotals(
                Total("all_cpu_ms"), Total("all_duration_ms"), Total("all_reads"), Total("all_writes"), Total("all_memory_mb"), Total("all_executions"));
            var probedGrant = Total("probed_memory_mb");
            probedMb += probedGrant ?? 0m;
            rows.Add(new HighImpactQuery
            {
                QueryHash = reader.IsDBNull(0) ? "" : reader.GetString(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TotalExecutions = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                TotalCpuMs = reader.IsDBNull(3) ? 0m : Convert.ToDecimal(reader.GetValue(3)),
                TotalDurationMs = reader.IsDBNull(4) ? 0m : Convert.ToDecimal(reader.GetValue(4)),
                TotalReads = reader.IsDBNull(5) ? 0 : Convert.ToInt64(reader.GetValue(5)),
                TotalWrites = reader.IsDBNull(6) ? 0 : Convert.ToInt64(reader.GetValue(6)),
                /* NULL when no grant was read: the picked row carries none (either statement), or the hourly statement found no stored row for the hash. */
                PeakMemoryMb = reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)),
                GrantIsProbed = probedGrant is not null,
                DatabaseCount = reader.IsDBNull(8) ? 1 : Convert.ToInt32(reader.GetValue(8)),
                LastHourUtc = route is not null && !reader.IsDBNull(9) ? reader.GetDateTime(9) : null
            });
        }

        if (totals is not null)
        {
            var withProbed = totals with { Memory = (totals.Memory ?? 0m) + probedMb };
            rows.ForEach(r => r.SetWindowTotals(withProbed));
        }

        return rows;

        decimal? Total(string column)
        {
            var ordinal = reader.GetOrdinal(column);
            return reader.IsDBNull(ordinal) ? null : Convert.ToDecimal(reader.GetValue(ordinal));
        }
    }
}
