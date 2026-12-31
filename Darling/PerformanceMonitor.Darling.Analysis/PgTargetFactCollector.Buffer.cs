/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The buffer-cache composite, each arm differenced over the window in its own CTE and joined into one row: <c>pg_database_stats</c>
    /// hits and reads, <c>pg_io_stats</c> evictions (PG 16+), bgwriter counters (PG 14+). $1 server_id, $2/$3 window,
    /// $4 <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>: a difference over a longer interval spans an outage and is
    /// left out (#8156).
    /// <para>Differencing matches <c>DarlingPgDatabaseReader.PgDatabaseSql</c>. Do not add a <c>LAG(stamp) IS NOT NULL</c> guard: it
    /// misses the first NULL-to-timestamp reset. The database arm keeps the NULL <c>database_name</c> (shared relations) series.</para>
    /// <para>Only <c>relation</c>/<c>normal</c> evictions count: vacuum and bulk contexts recycle ring buffers by design.</para>
    /// <para><c>evictions_tracked</c> and <c>bgwriter_tracked</c> are true only on a non-NULL value. An empty CTE still yields a row,
    /// so the <c>CROSS JOIN</c> keeps the other arms.</para>
    /// </summary>
    public const string PgTargetBufferCompositeSql = @"
WITH db_differenced AS (
    SELECT
        database_name,
        collection_time,
        blks_read - LAG(blks_read) OVER series AS raw_blks_read,
        blks_hit  - LAG(blks_hit)  OVER series AS raw_blks_hit,
        CASE WHEN NOT " + PostmasterRestart.OtherNodeByStatsResetSql + @"
             THEN extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) END AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (
        PARTITION BY database_name
        ORDER BY collection_time
    )
),
db_sampled AS (
    /* #8156: in each arm, a difference across an interval longer than the gap policy ($4) spans a collector outage
       and is left out, as the coverage witness leaves its seconds out of the observed time. */
    SELECT
        reset_here,
        CASE WHEN interval_sec <= $4 THEN raw_blks_read END AS raw_blks_read,
        CASE WHEN interval_sec <= $4 THEN raw_blks_hit  END AS raw_blks_hit
    FROM db_differenced
),
db AS (
    SELECT
        CAST(coalesce(SUM(GREATEST(raw_blks_read, 0)), 0) AS bigint) AS blks_read,
        CAST(coalesce(SUM(GREATEST(raw_blks_hit, 0)), 0) AS bigint)  AS blks_hit,
        CAST(count(*) FILTER (WHERE reset_here) AS integer)          AS db_reset_count,
        CAST(count(*) AS integer)                                    AS db_sample_count
    FROM db_sampled
),
io_differenced AS (
    SELECT
        collection_time,
        evictions - LAG(evictions) OVER series AS raw_evictions,
        CASE WHEN NOT " + PostmasterRestart.OtherNodeByStatsResetSql + @"
             THEN extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) END AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here,
        (evictions IS NOT NULL) AS evictions_tracked
    FROM pg_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   object_type = 'relation'
    AND   context = 'normal'
    WINDOW series AS (
        PARTITION BY backend_type, object_type, context
        ORDER BY collection_time
    )
),
io_sampled AS (
    SELECT
        reset_here,
        evictions_tracked,
        CASE WHEN interval_sec <= $4 THEN raw_evictions END AS raw_evictions
    FROM io_differenced
),
io AS (
    SELECT
        CAST(coalesce(SUM(GREATEST(raw_evictions, 0)), 0) AS bigint) AS evictions,
        coalesce(bool_or(evictions_tracked), false)                  AS evictions_tracked,
        CAST(count(*) FILTER (WHERE reset_here) AS integer)          AS io_reset_count,
        CAST(count(*) AS integer)                                    AS io_sample_count
    FROM io_sampled
),
bg_differenced AS (
    SELECT
        collection_time,
        buffers_clean    - LAG(buffers_clean)    OVER series AS raw_buffers_clean,
        maxwritten_clean - LAG(maxwritten_clean) OVER series AS raw_maxwritten_clean,
        buffers_alloc    - LAG(buffers_alloc)    OVER series AS raw_buffers_alloc,
        CASE WHEN NOT " + PostmasterRestart.OtherNodeBgwriterSql + @"
             THEN extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) END AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND bgwriter_stats_reset IS DISTINCT FROM LAG(bgwriter_stats_reset) OVER series) AS reset_here,
        (maxwritten_clean IS NOT NULL) AS bgwriter_tracked
    FROM pg_write_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (ORDER BY collection_time)
),
bg_sampled AS (
    SELECT
        reset_here,
        bgwriter_tracked,
        CASE WHEN interval_sec <= $4 THEN raw_buffers_clean    END AS raw_buffers_clean,
        CASE WHEN interval_sec <= $4 THEN raw_maxwritten_clean END AS raw_maxwritten_clean,
        CASE WHEN interval_sec <= $4 THEN raw_buffers_alloc    END AS raw_buffers_alloc
    FROM bg_differenced
),
bg AS (
    SELECT
        CAST(coalesce(SUM(GREATEST(raw_buffers_clean, 0)), 0) AS bigint)    AS buffers_clean,
        CAST(coalesce(SUM(GREATEST(raw_maxwritten_clean, 0)), 0) AS bigint) AS maxwritten_clean,
        CAST(coalesce(SUM(GREATEST(raw_buffers_alloc, 0)), 0) AS bigint)    AS buffers_alloc,
        coalesce(bool_or(bgwriter_tracked), false)                          AS bgwriter_tracked,
        CAST(count(*) FILTER (WHERE reset_here) AS integer)                 AS bg_reset_count,
        CAST(count(*) AS integer)                                           AS bg_sample_count
    FROM bg_sampled
)
SELECT
    db.blks_read, db.blks_hit, db.db_reset_count, db.db_sample_count,
    io.evictions, io.evictions_tracked, io.io_reset_count, io.io_sample_count,
    bg.buffers_clean, bg.maxwritten_clean, bg.buffers_alloc, bg.bgwriter_tracked, bg.bg_reset_count, bg.bg_sample_count
FROM db
CROSS JOIN io
CROSS JOIN bg";

    /// <summary>
    /// <c>PG_BUFFER_CACHE_PRESSURE</c> (#3542): one fact over three correlated components, so one problem is not counted three times.
    /// <see cref="Fact.Value"/> is the miss share, Δblks_read / (Δblks_hit + Δblks_read), which every flavour and major reports.
    /// <para>Flags the scorer reads: <c>hit_ratio_suppressed = 1</c> on Aurora (<c>blks_read</c> may be storage or local NVMe, so it is
    /// stated, never graded), <c>evictions_tracked = 0</c> below PG 16, <c>bgwriter_tracked = 0</c> below PG 14.
    /// With every arm unavailable it scores 0.</para>
    /// <para>Rates are over observed time (#3538). <c>cache_turnovers_per_hour</c> needs <c>shared_buffers</c> from the config
    /// collector first. <c>bgwriter_halt_share</c> is the share of wake-ups that hit <c>bgwriter_lru_maxpages</c>.</para>
    /// <para>No fact with no observed time or no traffic, which says nothing about the cache.</para>
    /// </summary>
    private async partial Task CollectBufferFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetBufferCompositeSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var blksRead = ToInt64(reader.GetValue(0));
            var blksHit = ToInt64(reader.GetValue(1));
            var dbResets = Convert.ToInt32(reader.GetValue(2));
            var dbSamples = Convert.ToInt32(reader.GetValue(3));
            var evictions = ToInt64(reader.GetValue(4));
            var evictionsTracked = !reader.IsDBNull(5) && reader.GetBoolean(5);
            var ioResets = Convert.ToInt32(reader.GetValue(6));
            var ioSamples = Convert.ToInt32(reader.GetValue(7));
            var buffersClean = ToInt64(reader.GetValue(8));
            var maxwrittenClean = ToInt64(reader.GetValue(9));
            var buffersAlloc = ToInt64(reader.GetValue(10));
            var bgwriterTracked = !reader.IsDBNull(11) && reader.GetBoolean(11);
            var bgResets = Convert.ToInt32(reader.GetValue(12));
            var bgSamples = Convert.ToInt32(reader.GetValue(13));

            var blocksTotal = blksRead + blksHit;
            if (blocksTotal <= 0 && evictions <= 0 && buffersAlloc <= 0) return;

            var observedSeconds = context.ObservedDurationMs / 1000.0;
            var observedHours = observedSeconds / 3600.0;

            var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
            var isAurora = registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0;

            var fact = new Fact
            {
                Source = PgTargetSources.BufferSource,
                Key = PgTargetFactKeys.BufferCachePressure,
                Value = blocksTotal > 0 ? blksRead / (double)blocksTotal : 0.0,
                ServerId = context.ServerId,
                Metadata =
                {
                    /* hit-ratio arm */
                    ["blks_hit"] = blksHit,
                    ["blks_read"] = blksRead,
                    ["blocks_total"] = blocksTotal,
                    ["block_requests_per_sec"] = blocksTotal / observedSeconds,
                    ["miss_share"] = blocksTotal > 0 ? blksRead / (double)blocksTotal : 0.0,
                    ["hit_ratio"] = blocksTotal > 0 ? blksHit / (double)blocksTotal : 0.0,
                    ["hit_ratio_suppressed"] = isAurora ? 1 : 0,
                    ["db_reset_count"] = dbResets,
                    ["db_sample_count"] = dbSamples,
                    /* eviction arm */
                    ["evictions"] = evictions,
                    ["evictions_tracked"] = evictionsTracked ? 1 : 0,
                    ["evictions_per_sec"] = evictions / observedSeconds,
                    ["io_reset_count"] = ioResets,
                    ["io_sample_count"] = ioSamples,
                    /* bgwriter arm */
                    ["buffers_clean"] = buffersClean,
                    ["maxwritten_clean"] = maxwrittenClean,
                    ["buffers_alloc"] = buffersAlloc,
                    ["buffers_alloc_per_sec"] = buffersAlloc / observedSeconds,
                    ["bgwriter_tracked"] = bgwriterTracked ? 1 : 0,
                    ["bg_reset_count"] = bgResets,
                    ["bg_sample_count"] = bgSamples,
                    ["observed_ms"] = context.ObservedDurationMs,
                },
            };

            /* The knob and the bgwriter rhythm, off the shared_buffers fact emitted a moment ago (emission
               order: Config before Buffer). Absent when the config snapshot has not been collected — the
               dimensionless ratios are then not stamped and their arms are not graded. */
            var sharedBuffers = facts.Find(f => f.Key == PgTargetFactKeys.ConfigSharedBuffers);
            if (sharedBuffers is not null)
            {
                if (sharedBuffers.Metadata.TryGetValue("bytes", out var sharedBuffersBytes) && sharedBuffersBytes > 0)
                {
                    fact.Metadata["shared_buffers_bytes"] = sharedBuffersBytes;
                    if (evictionsTracked)
                        fact.Metadata["cache_turnovers_per_hour"] = evictions * (double)PgSettingValue.DefaultBlockBytes / sharedBuffersBytes / observedHours;
                }

                if (sharedBuffers.Metadata.TryGetValue("bgwriter_delay_ms", out var bgwriterDelayMs) && bgwriterDelayMs > 0)
                {
                    fact.Metadata["bgwriter_delay_ms"] = bgwriterDelayMs;
                    var rounds = observedSeconds * 1000.0 / bgwriterDelayMs;
                    fact.Metadata["bgwriter_rounds"] = rounds;
                    if (bgwriterTracked && rounds > 0)
                        fact.Metadata["bgwriter_halt_share"] = Math.Min(1.0, maxwrittenClean / rounds);
                }

                if (sharedBuffers.Metadata.TryGetValue("bgwriter_lru_maxpages", out var lruMaxPages))
                    fact.Metadata["bgwriter_lru_maxpages"] = lruMaxPages;
            }

            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Three tables from three rungs (V83, V88, and the pg_io_stats rung): a store behind any one of
               them raises 42P01 here, which the reporter classifies quiet. An abandonment is NOT swallowed
               (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
