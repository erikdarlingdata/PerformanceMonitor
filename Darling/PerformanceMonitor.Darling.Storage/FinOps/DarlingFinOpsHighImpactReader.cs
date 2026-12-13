/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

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

    /// <summary>The hash's last hour with an execution in the window, when the candidate statement measured it (the hourly route, #10095).
    /// The sample lookup reads that hour for a hash with no text or plan in the grant span.</summary>
    public DateTime? LastHourUtc { get; set; }
    public decimal CpuShare { get; set; }
    public decimal DurationShare { get; set; }
    public decimal ReadsShare { get; set; }
    public decimal WritesShare { get; set; }
    public decimal MemoryShare { get; set; }
    public decimal ExecutionsShare { get; set; }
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
    /// High-impact queries: 80/20 analysis across CPU/duration/reads/writes/memory/executions. Aggregates to
    /// query_hash level in SQL, keeps the hashes the scorer can keep (the top $3 on each of its six measures), then
    /// scores in C# via <see cref="HighImpactScorer"/>. The aggregate carries NO text or plan: those are looked up for
    /// the kept rows only (<see cref="HighImpactSampleLookupSql"/>), because a correlated lookup per hash ran for every
    /// hash in the window before the scorer kept the top few dozen (#6803). $1 server_id, $2 cutoff, $3 the scorer's
    /// per-measure keep count, $4 where the grant pass starts (the later of the cutoff and <see cref="GrantSpanHours"/> hours before now).
    ///
    /// <para><b>The grant (#11262).</b> The memory rank reads each hash's newest row in the same pass that sums the window, from the raw rows
    /// of the window's newest <see cref="GrantSpanHours"/> hours, the pass the hourly route runs (<see cref="HighImpactQueriesSqlFor"/>). A
    /// probe of the hash's own rows for every hash of the window ran one ordered chunk walk per hash, and the planner counts a few dozen
    /// hashes where a busy server holds tens of thousands. For a window of <see cref="GrantSpanHours"/> hours or less the span is the whole window, so every
    /// hash has its newest row there and the rank is the one the per-hash probe gave. For a longer window a hash with no row in the span
    /// ranks on memory as 0, as it does on the hourly route, and only a KEPT hash with no row in the span probes its own last hour for the
    /// grant it shows. A kept hash whose last hour holds no grant row ends with a NULL grant. Among rows equal on collection time, plan creation
    /// time and CPU delta the grant is the largest one, where the per-hash probe took whichever the sort returned first.</para>
    ///
    /// <para>The statement returns nine columns and not the hourly statement's tenth, the hash's last hour: the sample lookup keeps reading a hash
    /// with no text or plan in the grant span from the whole window, as it did before.</para>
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
    AND   query_hash IS NOT NULL AND query_hash != ''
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
    r.database_count
FROM ranked AS r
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
    /// The hourly route of the high-impact read (#10095): <see cref="RelationSql"/> is the FROM item of the hourly rollup that keeps logical
    /// reads and writes (<see cref="RollupCoverage.StitchedRelationSql"/> over <see cref="TimescaleSupport.QueryStatsIoHourlyView"/>), read for
    /// the whole hours in <c>[HourlyStartUtc, HourlyEndUtc)</c>. Raw rows answer the part of the window before the start and everything from
    /// the end on. The end is the rollup's measured ceiling, so a bucket the rollup has not finished is never read.
    /// </summary>
    public sealed record HighImpactRoute(string RelationSql, DateTime HourlyStartUtc, DateTime HourlyEndUtc);

    /// <summary>
    /// The hourly route for a window that starts at <paramref name="cutoffUtc"/>, or null when the raw statement
    /// (<see cref="HighImpactQueriesSql"/>) must answer: the store has no <see cref="TimescaleSupport.QueryStatsIoHourlyView"/>, the rollup has no
    /// measured floor or ceiling, or it holds no whole hour of the window. The rollup is read from the later of the window's first whole hour and
    /// its own oldest bucket, so a rollup younger than the window still answers the hours it holds and raw answers the rest.
    /// </summary>
    public static HighImpactRoute? ResolveRoute(RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        const string view = TimescaleSupport.QueryStatsIoHourlyView;
        if (!rollups.Has(view)
            || coverage.FloorOf(view) is not DateTime floor
            || coverage.HourlyEndCeiling(view, cutoffUtc) is not DateTime ceiling)
        {
            return null;
        }

        var firstWholeHour = CeilingHour(cutoffUtc);
        var start = CeilingHour(floor) > firstWholeHour ? CeilingHour(floor) : firstWholeHour;
        var end = FloorHour(ceiling);

        /* #10226: the relation is built for the hours the route reads, from start, which is at or after the rollup's floor. A window that starts
           before the floor would stitch the frozen interval hourly below it, and that relation carries no logical reads or writes. */
        return end > start
            ? new HighImpactRoute(coverage.StitchedRelationSql(view, "f", start, RollupCoverage.StitchTier.Hourly), start, end)
            : null;
    }

    /// <summary>
    /// <see cref="ResolveRoute"/> over the store's cached rollup probe, then the hole check: null (the raw statement answers) when the rollup
    /// lacks an hour of <c>[HourlyStartUtc, HourlyEndUtc)</c> that the raw rows of <paramref name="serverId"/> still hold
    /// (<see cref="RouteHasNoHoleAsync"/>).
    /// </summary>
    public static async Task<HighImpactRoute?> ResolveRouteAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dataSource, cancellationToken);
        var route = ResolveRoute(rollups, coverage, cutoffUtc);
        return route is not null && await RouteHasNoHoleAsync(dataSource, serverId, route, cancellationToken) ? route : null;
    }

    /// <summary>
    /// True when every whole hour of <paramref name="route"/>'s rollup range that the raw rows of server <paramref name="serverId"/> hold has a
    /// bucket of that server in the rollup: the repair pass's hole scan bound to the one server the read ranks, one range probe per hour
    /// (<see cref="TimescaleSupport.RollupServerHoleFreeAsync"/>). A measured ceiling says the
    /// rollup was refreshed up to an hour, not that every hour below it was built, so a refresh outage inside raw retention leaves hours the
    /// rollup lacks and the raw rows still answer exactly. Only the hours at or after the oldest raw row are probed: older hours have no raw
    /// rows to fall back to, so the rollup answers them as it holds them.
    ///
    /// <para>#11213: the store-wide scan (<see cref="TimescaleSupport.RollupHoleFreeAsync"/>) read every server's index pages of each hour
    /// of a 168 hour window to rank one server, so a cold first call on a busy store took several times the 5 second bar. This read ranks
    /// one server, so the scan is bound to it, the way #10563 bound top procedures. Another server's missing bucket no longer sends this
    /// server to raw, and a bucket the rollup lost for this server alone still does.</para>
    /// </summary>
    public static Task<bool> RouteHasNoHoleAsync(NpgsqlDataSource dataSource, int serverId, HighImpactRoute route, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(route);
        return TimescaleSupport.RollupServerHoleFreeAsync(
            dataSource, TimescaleSupport.QueryStatsIoHourlyView, serverId, route.HourlyStartUtc, route.HourlyEndUtc, fromRawFloor: true, cancellationToken);
    }

    /// <summary>
    /// #11213: the ceiling the hourly statement's grant pass reads <c>collect.query_stats_grant_hourly</c> up to, or null when the pass must read
    /// raw for the whole span (<see cref="HighImpactQueriesSqlFor"/> answers). The ceiling is the smaller of the rollup's own materialized ceiling and
    /// <paramref name="route"/>'s (the io hourly's), in whole hours: the rollup has its own refresh job, which can lag the io hourly's, and the raw pass
    /// reads from this ceiling on. It is null until that ceiling reaches the hour that holds <paramref name="spanStartUtc"/>, which covers a store
    /// that has not built the rollup yet (a new store, the first day after the upgrade) and a store without it (no TimescaleDB, or a
    /// <c>query_stats</c> that is not a hypertable). A rollup is read for its watermark only where the view is a registered continuous aggregate,
    /// so a store without it never reads the view.
    ///
    /// <para>The rollup needs no hole check like <see cref="RouteHasNoHoleAsync"/>. Its refresh policy re-materializes the whole last day every hour,
    /// and the span is at most <see cref="GrantSpanHours"/> hours, so the hours the pass reads from it were each refreshed after they closed. An hour
    /// the policy has not reached is above the ceiling, and the ceiling is where the raw pass starts.</para>
    /// </summary>
    public static async Task<DateTime?> ResolveGrantRollupCeilingAsync(
        NpgsqlDataSource dataSource, HighImpactRoute route, DateTime spanStartUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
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

        var ceiling = FloorHour(materialized);
        if (route.HourlyEndUtc < ceiling)
        {
            ceiling = route.HourlyEndUtc;
        }

        return ceiling >= FloorHour(spanStartUtc) ? ceiling : null;
    }

    private static DateTime FloorHour(DateTime instant) =>
        new(instant.Year, instant.Month, instant.Day, instant.Hour, 0, 0, instant.Kind);

    private static DateTime CeilingHour(DateTime instant)
    {
        var floor = FloorHour(instant);
        return floor == instant ? instant : floor.AddHours(1);
    }

    /// <summary>
    /// <see cref="HighImpactQueriesSql"/> over the hourly rollup (#10095): the same nine columns, the same ranks and the same order, plus a tenth
    /// column, the hash's last hour with an execution in the window (<see cref="HighImpactQuery.LastHourUtc"/>). $1 server_id,
    /// $2 cutoff, $3 the scorer's per-measure keep count, $4 the first hour read from the rollup, $5 the rollup's ceiling, $6 where the grant
    /// pass starts (the later of the cutoff and <see cref="GrantSpanHours"/> hours before now).
    ///
    /// <para><b>Sums.</b> Three parts that never overlap: rollup buckets in <c>[$4, $5)</c>, raw rows in <c>[$2, $4)</c> (the partial first
    /// hour, or the hours before a rollup that is younger than the window), and raw rows from <c>$5</c> on (the hours the rollup has not built).
    /// The raw parts keep the raw statement's row rule. A rollup bucket is kept when it holds a sample that ran (<c>execution_count_max</c>
    /// above zero), which is the bucket of every row the raw statement keeps.</para>
    ///
    /// <para><b>What differs from the raw statement.</b> (1) A kept bucket sums every sample in it that has an interval, so a sample with no
    /// execution delta that shares its hour, database, hash and sql_handle with a sample that ran adds its own CPU, duration, reads and writes
    /// (and a negative execution delta, if one is stored). The raw statement leaves that sample out. (2) The window reaches as far back as the
    /// rollup does, where the raw statement stops at the oldest raw row. (3) The memory rank reads each hash's newest row from the raw rows of
    /// the window's newest <see cref="GrantSpanHours"/> hours, in one grouped pass. A hash with no row there ranks on memory as 0. For a window of
    /// <see cref="GrantSpanHours"/> hours or less that is every hash, so the rank is the raw statement's. (4) A kept hash with no row in that
    /// span reads its grant from the raw rows of its last hour in the window, the same newest row the raw statement picks. When raw no longer
    /// holds that hour the grant is NULL: nothing read it, and a zero is a measurement. (5) Among rows equal on collection time, plan creation time and CPU delta, the grant is the largest one,
    /// where the raw statement takes whichever the sort returns first.</para>
    ///
    /// <para><b>What is the same.</b> A picked row that carries no grant reads NULL on both statements and ranks on memory as 0. The kept
    /// set is the union of the top $3 hashes on each of the six measures, taken here as six top-$3 sorts over one materialized set.</para>
    /// </summary>
    public static string HighImpactQueriesSqlFor(HighImpactRoute route) => BuildHourlySql(route, grantRollup: false);

    /// <summary>
    /// <see cref="HighImpactQueriesSqlFor"/> with the grant span's whole hours below the grant rollup's ceiling read from
    /// <c>collect.query_stats_grant_hourly</c> (#11213, <see cref="GrantHourlyRollup"/>) instead of from raw rows, except the hour that holds $6.
    /// That first partial hour is read from raw rows, because a refresh skips a bucket its window covers only in part. One more parameter, $7, the
    /// ceiling the grant pass reads the rollup up to: whole hours, at or below $5, at or after the hour that holds $6. The raw pass reads from $7
    /// on, so each hour of the span is read once, the first hour and the hours from $7 on from raw and the hours between from the rollup. Rows are
    /// the same as <see cref="HighImpactQueriesSqlFor"/>'s: an hour's rollup pick is the newest of its rows under the raw pick's own order, and
    /// collection time leads it, so the pick reaches $6 exactly when one of the hour's rows does. The caller gates the statement on
    /// <see cref="ResolveGrantRollupCeilingAsync"/>.
    /// </summary>
    public static string HighImpactQueriesSqlForGrantRollup(HighImpactRoute route) => BuildHourlySql(route, grantRollup: true);

    private static string BuildHourlySql(HighImpactRoute route, bool grantRollup)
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
    AND   query_hash IS NOT NULL AND query_hash != ''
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
    AND   query_hash IS NOT NULL AND query_hash != ''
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
    AND   f.query_hash IS NOT NULL AND f.query_hash != ''
    AND   f.execution_count_max > 0

    UNION ALL

    SELECT query_hash, database_name, delta_execution_count, delta_worker_time, delta_elapsed_time,
           delta_logical_reads, delta_logical_writes, date_trunc('hour', collection_time)
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <  $4
    AND   query_hash IS NOT NULL AND query_hash != ''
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
    -- Every hash of the window with its grant span reading, built once: the six picks below each read it.
    SELECT h.*, g.newest
    FROM per_hash AS h
    LEFT JOIN grants AS g ON g.query_hash = h.query_hash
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
    k.last_hour
FROM kept AS k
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
    /// The sample text and stored plan for the kept query hashes. $1 server_id, $2 cutoff, $3 the kept query hashes (text[]), $4 where the
    /// sample span starts (the later of the cutoff and <see cref="GrantSpanHours"/> hours before now), $5 each kept hash's last hour with an
    /// execution in the window (timestamp[], in $3's order, NULL as a whole or per hash when the candidate statement did not measure it).
    /// One row per hash; a hash with no text or plan returns NULL in that column. The plan comes back as text or as gzip bytes, whichever
    /// its row's dimension holds (#2069: post-V54 plans are gzip bytes with the text NULL).
    ///
    /// <para><b>The rule (#10095).</b> The text is the one of the hash's busiest row in the sample span that has a text, and the plan the
    /// one of its busiest row there that has a plan. The span is the window's newest <see cref="GrantSpanHours"/> hours, so for a window of
    /// that length or less it is the busiest row of the whole window. A hash with no such row in the span takes its newest row that has
    /// one: in its last hour of the window when $5 names it (one hour of one chunk), else anywhere in the window before the span. A pick
    /// over the whole window reads every raw row of every kept hash, which on compressed chunks is every segment of the window.</para>
    ///
    /// <para><b>Ties (#11213).</b> The text pick is ordered by execution count, collection time, plan creation time, then inline text before a dimension digest, the
    /// smallest digest, and the text itself. The plan pick is ordered by execution count, collection time, inline plan before a dimension digest, the largest
    /// digest, and the plan itself. Before #11213 the text pick ended at the digest in the text's own order and the plan pick at the execution count alone, so two
    /// plan rows equal on execution count answered whichever the sort returned first, and a repeat read could return a different plan. The pick rollup's keys
    /// (<see cref="PickHourlyRollup"/>) are these orders, so <see cref="HighImpactSampleLookupSqlForPickRollup"/> answers the row this statement answers.</para>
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
    /// <see cref="HighImpactSampleLookupSql"/> with the span's whole hours below the pick rollup's ceiling read from <c>collect.query_stats_pick_hourly</c>
    /// (#11213, <see cref="PickHourlyRollup"/>) instead of from every raw row of every kept hash. One more parameter, $6, the ceiling: whole hours, after the hour
    /// that holds $4. Raw rows are read only for the span's first partial hour (from $4 to the end of its hour) and for the hours at or past $6, as the same sortable
    /// keys the rollup holds. The pick of each hash is the largest key over the edges and the rollup's buckets, a key leading with execution count, collection time and
    /// the tie keys of <see cref="HighImpactSampleLookupSql"/>, so the row it names is that statement's row. The key is decoded to find the picked raw row, or the
    /// dimension row its digest names. A hash with no pick falls back to its last hour exactly as <see cref="HighImpactSampleLookupSql"/> does. The caller gates the
    /// statement on <see cref="ResolvePickRollupCeilingAsync"/>.
    ///
    /// <para>The digests are <c>bytea</c> (SHA-256, 32 bytes), written into the key as <c>encode(.., 'hex')</c>, which is lowercase and 64 characters wide, so the key
    /// needs no padding. The text key mirrors each hex digit so that the largest key is the smallest digest.</para>
    ///
    /// <para><b>The decode names one row (#11213).</b> An inline pick is found by every field the key holds: the collection time, the execution count, the text's plan
    /// creation time, the raw statement's eligibility test (text that is not empty, or a digest) and the digest. A row at the same instant with another count is not the
    /// pick, and neither is an empty inline row without a digest. Every <c>MAX</c> over a key is <c>COLLATE "C"</c>, because the key is a byte-ordered string
    /// (see <see cref="PickHourlyRollup.TextPickKeySql"/>).</para>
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
    /// #11213: the ceiling <see cref="HighImpactSampleLookupSqlForPickRollup"/> reads <c>collect.query_stats_pick_hourly</c> up to, or null when the lookup must
    /// run <see cref="HighImpactSampleLookupSql"/>. The ceiling is the smaller of the rollup's own materialized ceiling (its watermark, in whole hours) and
    /// <paramref name="route"/>'s when a route exists, and it is null until it reaches the hour after the one that holds <paramref name="spanStartUtc"/>: below
    /// that the rollup would hold none of the span's whole hours. A store without the rollup (no TimescaleDB, a <c>query_stats</c> that is not a hypertable, or a
    /// rung not yet applied) has no watermark and gets null. A missing hour never drops a pick: every hour at or past the ceiling is read from raw.
    /// </summary>
    public static async Task<DateTime?> ResolvePickRollupCeilingAsync(
        NpgsqlDataSource dataSource, HighImpactRoute? route, DateTime spanStartUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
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

        var ceiling = FloorHour(materialized);
        if (route is not null && route.HourlyEndUtc < ceiling)
        {
            ceiling = route.HourlyEndUtc;
        }

        return ceiling >= FloorHour(spanStartUtc).AddHours(1) ? ceiling : null;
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
    /// <see cref="ReadAsync"/> with the route that answered (#10095): the hourly rollup for the whole hours it has built when the store has one
    /// with a measured floor and ceiling (<see cref="ResolveRouteAsync"/>), raw otherwise. A null route is the raw statement. The caller's
    /// window notice needs it: a window the rollup answers reaches further back than raw does.
    /// </summary>
    public static async Task<(List<HighImpactQuery> Rows, HighImpactRoute? Route)> ReadRoutedAsync(
        NpgsqlDataSource dataSource, int serverId, int hoursBack, int commandTimeoutSeconds, CancellationToken cancellationToken, int topN = 10)
    {
        var now = DateTime.UtcNow;
        var cutoff = now.AddHours(-hoursBack);
        var route = await ResolveRouteAsync(dataSource, serverId, cutoff, cancellationToken);
        return (await ReadWithRouteAsync(dataSource, serverId, cutoff, now, route, commandTimeoutSeconds, cancellationToken, topN), route);
    }

    /// <summary>The scored high-impact set for the window that starts at <paramref name="cutoffUtc"/>, over <paramref name="route"/> (null reads raw).</summary>
    public static async Task<List<HighImpactQuery>> ReadWithRouteAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, DateTime nowUtc, HighImpactRoute? route, int commandTimeoutSeconds,
        CancellationToken cancellationToken, int topN = 10)
    {
        var cutoff = cutoffUtc;
        var rows = await ReadRoutedCandidatesAsync(dataSource, serverId, cutoff, topN, commandTimeoutSeconds, route, nowUtc, cancellationToken);

        var kept = HighImpactScorer.Score(rows, topN);
        if (kept.Count == 0)
            return kept;

        /* The text and plan lookups run for the kept rows only (#6803), over the sample span (#10095). */
        var pickCeiling = await ResolvePickRollupCeilingAsync(dataSource, route, SpanStart(cutoff, nowUtc), commandTimeoutSeconds, cancellationToken);
        await using var lookup = dataSource.CreateCommand(SampleLookupSqlFor(pickCeiling));
        lookup.CommandTimeout = commandTimeoutSeconds;
        BindSampleLookup(lookup, serverId, cutoff, nowUtc, kept, pickCeiling);

        var byHash = new Dictionary<string, HighImpactQuery>(kept.Count, StringComparer.Ordinal);
        foreach (var q in kept) byHash[q.QueryHash] = q;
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

        return kept;
    }

    /// <summary>
    /// The window's query_hash aggregates the scorer can keep (#8084): the top <paramref name="topN"/> hashes on each
    /// of its six measures, unscored, in CPU order. At most six times <paramref name="topN"/> rows, however many
    /// hashes the window holds. <see cref="HighImpactScorer.Score"/> over these rows is the same result as over every
    /// hash in the window: a hash outside every measure's top <paramref name="topN"/> is never kept, and the shares and
    /// percent ranks are computed over the kept set alone.
    ///
    /// <para>Read over <paramref name="route"/>: the hourly statement (<see cref="HighImpactQueriesSqlFor"/>) when it is given, the raw
    /// statement when it is null. <paramref name="nowUtc"/> places the grant span of either statement (#11262): its newest
    /// <see cref="GrantSpanHours"/> hours, never earlier than the cutoff. There is no overload that takes the real clock for the caller: a test that seeds at a fixed
    /// instant passes its own (#11322).</para>
    /// </summary>
    public static async Task<List<HighImpactQuery>> ReadRoutedCandidatesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int topN, int commandTimeoutSeconds, HighImpactRoute? route, DateTime nowUtc,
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
        while (await reader.ReadAsync(cancellationToken))
        {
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
                DatabaseCount = reader.IsDBNull(8) ? 1 : Convert.ToInt32(reader.GetValue(8)),
                LastHourUtc = reader.FieldCount > 9 && !reader.IsDBNull(9) ? reader.GetDateTime(9) : null
            });
        }

        return rows;
    }
}
