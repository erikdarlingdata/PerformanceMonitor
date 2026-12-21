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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Standby read: ONE row, the standby furthest behind by peak <c>replay_bytes_behind</c>, with its latest stage gaps and the two half-window
    /// means the drift arm grades. Pattern: <c>DarlingPgReplicationStatsReader.PgReplicationStatsSql</c>. Identity is <c>(application_name, client_addr)</c>
    /// because replicas commonly share the default <c>application_name</c>, joined <c>IS NOT DISTINCT FROM</c> because <c>client_addr</c> is NULL on a Unix socket.
    /// Ranked by bytes, never <c>replay_lag_ms</c>: time lag understates a stall and is NULL on every row of the measured managed flavour.
    /// <list type="bullet">
    /// <item><description><b>Halves</b>: the midpoint is the series' own <c>MIN</c>/<c>MAX</c> <c>collection_time</c> halved, and each mean is a <c>FILTER</c>ed
    /// aggregate, so a one-collection window or a standby in one half only yields NULL and the drift is reported as not computable.</description></item>
    /// <item><description><b>Stages</b>: the latest sent/write/flush/replay bytes ride out so the caller can name which stage is furthest behind.</description></item>
    /// <item><description><b>Own coverage</b>: <c>collections_in_window</c> and the standby's <c>samples</c>, because the collector runs every five minutes
    /// and the fact states its own sample count rather than borrowing the one-minute coverage fraction.</description></item>
    /// <item><description><b>Last seen (#4759)</b>: <c>standby_gone</c> says the standby's last row is older than twice the table's effective cadence in the window,
    /// (last capture - first capture) / (collections - 1) floored at two minutes, measured back from the window end (<c>$3</c>), never from the table's last
    /// capture or a clock. A one-collection window has no cadence, so nobody is gone. Live standbys rank ahead of gone ones.</description></item>
    /// </list>
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// </summary>
    public const string PgTargetReplicationLagSql = @"
WITH bounded AS (
    SELECT application_name, client_addr, collection_time, state, sync_state,
           sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, replay_lag_ms
    FROM pg_replication_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
span AS (
    SELECT MIN(collection_time) AS first_at,
           MAX(collection_time) AS last_at,
           MIN(collection_time) + (MAX(collection_time) - MIN(collection_time)) / 2 AS midpoint,
           COUNT(DISTINCT collection_time) AS collections_in_window
    FROM bounded
),
per_standby AS (
    SELECT b.application_name, b.client_addr,
           MAX(b.replay_bytes_behind) AS peak_replay_bytes,
           AVG(b.replay_bytes_behind) FILTER (WHERE b.collection_time <  s.midpoint) AS first_half_mean,
           AVG(b.replay_bytes_behind) FILTER (WHERE b.collection_time >= s.midpoint) AS second_half_mean,
           MAX(b.replay_lag_ms) AS peak_replay_lag_ms,
           COUNT(*) FILTER (WHERE b.replay_lag_ms IS NOT NULL) AS lag_ms_samples,
           COUNT(*) AS samples,
           MIN(b.collection_time) AS first_seen,
           MAX(b.collection_time) AS last_seen
    FROM bounded AS b
    CROSS JOIN span AS s
    GROUP BY b.application_name, b.client_addr
),
latest AS (
    SELECT DISTINCT ON (application_name, client_addr)
           application_name, client_addr, state, sync_state,
           sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, replay_lag_ms
    FROM bounded
    ORDER BY application_name, client_addr, collection_time DESC
)
SELECT
    l.application_name,
    l.state,
    l.sync_state,
    l.sent_bytes_behind,
    l.write_bytes_behind,
    l.flush_bytes_behind,
    l.replay_bytes_behind,
    l.replay_lag_ms,
    p.peak_replay_bytes,
    p.first_half_mean,
    p.second_half_mean,
    p.peak_replay_lag_ms,
    p.lag_ms_samples,
    p.samples,
    s.collections_in_window,
    s.first_at,
    s.last_at,
    (SELECT COUNT(*) FROM per_standby) AS standbys_in_window,
    p.first_seen,
    p.last_seen,
    CASE WHEN s.collections_in_window > 1
         THEN $3 - p.last_seen > GREATEST(2 * ((s.last_at - s.first_at) / (s.collections_in_window - 1)), INTERVAL '2 minutes')
         ELSE FALSE
    END AS standby_gone
FROM latest AS l
JOIN per_standby AS p
  ON  p.application_name IS NOT DISTINCT FROM l.application_name
  AND p.client_addr      IS NOT DISTINCT FROM l.client_addr
CROSS JOIN span AS s
ORDER BY standby_gone, p.peak_replay_bytes DESC NULLS LAST, l.application_name
LIMIT 1";

    /// <summary>
    /// Slot read: EVERY slot in the window (slots are few, and the two facts pick different worsts from the same rows), each as its latest state beside its
    /// earliest retained bytes and its own sample counts. Pattern: <c>DarlingPgSlotReader.PgSlotsSql</c>. The earliest reading is joined back because "45 GB all
    /// window" and "2 GB an hour ago, 45 GB now" are different emergencies. <c>observations_above_xmin_bar</c> counts samples whose older horizon sat at or above
    /// the shared bar (<c>$4</c> = <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>, bound so the count and the grade agree).
    /// <c>slot_gone</c> (#4761) is the standby rule (#4759) per slot: a dropped slot keeps its last row, and this stops the caller grading it.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> age bar.
    /// </summary>
    public const string PgTargetReplicationSlotsSql = @"
WITH bounded AS (
    SELECT slot_name, collection_time, slot_type, plugin, database_name, is_active, wal_status,
           retained_wal_bytes, safe_wal_size_bytes, xmin_age, catalog_xmin_age,
           inactive_since, invalidation_reason, conflicting
    FROM pg_replication_slot_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
latest AS (
    SELECT DISTINCT ON (slot_name)
           slot_name, collection_time, slot_type, plugin, database_name, is_active, wal_status,
           retained_wal_bytes, safe_wal_size_bytes, xmin_age, catalog_xmin_age,
           inactive_since, invalidation_reason, conflicting
    FROM bounded
    ORDER BY slot_name, collection_time DESC
),
earliest AS (
    SELECT DISTINCT ON (slot_name)
           slot_name,
           retained_wal_bytes AS first_retained_wal_bytes,
           collection_time    AS first_seen_at
    FROM bounded
    ORDER BY slot_name, collection_time ASC
),
window_stats AS (
    SELECT slot_name,
           COUNT(*) AS samples,
           COUNT(*) FILTER (WHERE GREATEST(COALESCE(xmin_age, 0), COALESCE(catalog_xmin_age, 0)) >= $4) AS observations_above_xmin_bar
    FROM bounded
    GROUP BY slot_name
),
span AS (
    SELECT MIN(collection_time) AS first_at,
           MAX(collection_time) AS last_at,
           COUNT(DISTINCT collection_time) AS collections_in_window
    FROM bounded
)
SELECT
    l.slot_name,
    l.collection_time,
    l.slot_type,
    l.plugin,
    l.database_name,
    l.is_active,
    l.wal_status,
    l.retained_wal_bytes,
    l.safe_wal_size_bytes,
    l.xmin_age,
    l.catalog_xmin_age,
    l.inactive_since,
    l.conflicting,
    e.first_retained_wal_bytes,
    e.first_seen_at,
    w.samples,
    w.observations_above_xmin_bar,
    COUNT(*) OVER () AS slots_in_window,
    CASE WHEN sp.collections_in_window > 1
         THEN $3 - l.collection_time > GREATEST(2 * ((sp.last_at - sp.first_at) / (sp.collections_in_window - 1)), INTERVAL '2 minutes')
         ELSE FALSE
    END AS slot_gone
FROM latest AS l
JOIN earliest AS e
  ON  e.slot_name IS NOT DISTINCT FROM l.slot_name
JOIN window_stats AS w
  ON  w.slot_name IS NOT DISTINCT FROM l.slot_name
CROSS JOIN span AS sp
ORDER BY l.retained_wal_bytes DESC NULLS LAST, l.slot_name";

    /// <summary>
    /// <c>PG_REPLICATION_LAG</c> (the standby furthest behind), <c>PG_SLOT_RETENTION</c> (the slot retaining the most WAL) and <c>PG_SLOT_XMIN</c> (the slot with the
    /// oldest horizon). Two reads, each behind its own degrade so a missing table (pre-V67 or pre-V92 store, or a flavour without the collector) costs only its facts.
    /// The pattern is <c>PgTargetFactCollector.Vacuum.cs</c>. Nothing divides by observed time: the facts are levels, halves and slopes with their own sample counts.
    /// Evidence-gated: a primary with no standby and no slot has no rows and emits nothing, since "no replication" is a configuration and not a missing measurement.
    /// Standby rows without slot rows (no slot, or the slot collector not running) emit the lag fact stamped <c>slots_observed_in_window = 0</c> and no slot facts.
    /// Facts are emitted at base 0 when rows exist but nothing graded.
    /// NULL <c>replay_lag_ms</c> is the norm on the managed flavour, so bytes are graded and the ms columns are metadata when reported. A NULL
    /// <c>replay_bytes_behind</c> (a standby in <c>startup</c>) counts as a sample and adds nothing to the peak.
    /// The slot read runs after the lag read so it can stamp the lag fact, and both run after the vacuum family so the slot-xmin fact can read the wraparound
    /// fact's <c>autovacuum_freeze_max_age</c> for its ramp.
    /// </summary>
    private async partial Task CollectReplicationFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var lag = await ReadReplicationLagAsync(context);
        if (lag is not null) facts.Add(lag);
        await ReadReplicationSlotsAsync(context, facts, lag);
    }

    private async Task<Fact?> ReadReplicationLagAsync(AnalysisContext context)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetReplicationLagSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            /* Zero rows: no standby connected in the window — a configuration, not a missing measurement. */
            if (!await reader.ReadAsync(context.CancellationToken)) return null;

            var applicationName = reader.IsDBNull(0) ? null : reader.GetString(0);
            var state = reader.IsDBNull(1) ? null : reader.GetString(1);
            var syncState = reader.IsDBNull(2) ? null : reader.GetString(2);
            var sent = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var write = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var flush = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var replayLatest = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
            double? replayMsLatest = reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7));
            var peak = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
            double? firstHalfMean = reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9));
            double? secondHalfMean = reader.IsDBNull(10) ? null : Convert.ToDouble(reader.GetValue(10));
            double? replayMsPeak = reader.IsDBNull(11) ? null : Convert.ToDouble(reader.GetValue(11));
            var lagMsSamples = reader.IsDBNull(12) ? 0L : ToInt64(reader.GetValue(12));
            var samples = ToInt64(reader.GetValue(13));
            var collections = ToInt64(reader.GetValue(14));
            var standbys = ToInt64(reader.GetValue(17));
            /* The picked standby's OWN first and last row (#4759): the span the fact reports is its, not the table's, and
               "gone" is the read's verdict (the last row against the window's end and the table's cadence). */
            var standbyFirstSeen = reader.GetDateTime(18);
            var standbyLastSeen = reader.GetDateTime(19);
            var standbyGone = !reader.IsDBNull(20) && reader.GetBoolean(20);

            /* Which stage is furthest behind at the latest sample. The four gaps are cumulative along the pipeline
               (replay ≥ flush ≥ write ≥ sent on a healthy standby), so "the stage behind" is the FIRST stage whose
               gap accounts for the distance: the largest INCREMENT over the stage before it. */
            var stage = PgTargetScorer.LagStageSent;
            var stageBytes = sent;
            var increments = new[] { (PgTargetScorer.LagStageWrite, write - sent), (PgTargetScorer.LagStageFlush, flush - write), (PgTargetScorer.LagStageReplay, replayLatest - flush) };
            foreach (var (code, increment) in increments)
            {
                if (increment > stageBytes)
                {
                    stage = code;
                    stageBytes = increment;
                }
            }

            var fact = new Fact
            {
                Source = PgTargetSources.ReplicationSource,
                Key = PgTargetFactKeys.ReplicationLag,
                Value = peak,
                ServerId = context.ServerId,
                /* The standby's application_name — the operator's own label for it — and never client_addr. */
                ObjectName = string.IsNullOrWhiteSpace(applicationName) ? null : applicationName,
                Metadata =
                {
                    [PgTargetScorer.LagPeakBytesKey] = peak,
                    [PgTargetScorer.LagLatestBytesKey] = replayLatest,
                    [PgTargetScorer.LagStageKey] = stage,
                    [PgTargetScorer.LagStageBytesKey] = stageBytes,
                    [PgTargetScorer.LagSyncStateKey] = PgTargetScorer.SyncStateCode(syncState),
                    [PgTargetScorer.LagStandbyStreamingKey] = string.Equals(state, "streaming", StringComparison.OrdinalIgnoreCase) ? 1 : 0,
                    [PgTargetScorer.LagMsReportedKey] = lagMsSamples > 0 ? 1 : 0,
                    [PgTargetScorer.LagSamplesKey] = samples,
                    [PgTargetScorer.LagCollectionsKey] = collections,
                    [PgTargetScorer.LagStandbysKey] = standbys,
                    [PgTargetScorer.LagSpanHoursKey] = (standbyLastSeen - standbyFirstSeen).TotalHours,
                    [PgTargetScorer.LagStandbyGoneKey] = standbyGone ? 1 : 0,
                    [PgTargetScorer.LagMinutesSinceLastSeenKey] = (AsNaive(context.TimeRangeEnd) - standbyLastSeen).TotalMinutes,
                },
            };

            /* Drift: both half-means or neither. A one-collection window has an empty first half; a standby that
               connected mid-window has an empty first half too. Both read as "not computable", never as a drift
               from zero. */
            if (firstHalfMean.HasValue && secondHalfMean.HasValue)
            {
                fact.Metadata[PgTargetScorer.LagFirstHalfMeanBytesKey] = firstHalfMean.Value;
                fact.Metadata[PgTargetScorer.LagSecondHalfMeanBytesKey] = secondHalfMean.Value;
                fact.Metadata[PgTargetScorer.LagDriftComputableKey] = 1;
            }
            else
            {
                fact.Metadata[PgTargetScorer.LagDriftComputableKey] = 0;
            }

            if (replayMsLatest.HasValue) fact.Metadata[PgTargetScorer.LagReplayMsLatestKey] = replayMsLatest.Value;
            if (replayMsPeak.HasValue) fact.Metadata[PgTargetScorer.LagReplayMsPeakKey] = replayMsPeak.Value;

            return fact;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_replication_stats arrived in V92 — a pre-migration store raises 42P01, classified quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
            return null;
        }
    }

    /// <summary>
    /// Emits <c>PG_SLOT_RETENTION</c> for the slot the shared grade ranks worst (severity first, then retained bytes, so a <c>lost</c> 200 MB slot outranks a healthy
    /// 20 GB one) and <c>PG_SLOT_XMIN</c> for the oldest horizon, and stamps the lag fact with the slot count. Two facts because disk-fill and vacuum-horizon are
    /// independent harms that may come from different slots.
    /// </summary>
    private async Task ReadReplicationSlotsAsync(AnalysisContext context, List<Fact> facts, Fact? lag)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetReplicationSlotsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PostgresOutagePredictorThresholds.XminAgeWarningThreshold);

            var windowEnd = AsNaive(context.TimeRangeEnd);
            /* The engine-defined top of the slot-xmin ramp, handed over from the vacuum family's wraparound fact
               (emitted earlier in the pass); 0 when that read produced nothing, and the ramp stays flat. */
            var freezeMaxAge = facts.Find(f => f.Key == PgTargetFactKeys.WraparoundTrend)
                ?.Metadata.GetValueOrDefault(PgTargetScorer.WraparoundFreezeMaxAgeKey) ?? 0.0;

            Fact? worstRetention = null;
            var worstRetentionSeverity = -1.0;
            var worstRetentionBytes = -1L;
            Fact? worstXmin = null;
            var worstXminAge = -1L;
            long slotsInWindow = 0;
            var slotsGraded = 0;
            var worstXminGone = false;

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var slotName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var latestAt = reader.GetDateTime(1);
                var slotType = reader.IsDBNull(2) ? null : reader.GetString(2);
                var databaseName = reader.IsDBNull(4) ? null : reader.GetString(4);
                var isActive = !reader.IsDBNull(5) && reader.GetBoolean(5);
                var walStatus = PgTargetScorer.WalStatusCode(reader.IsDBNull(6) ? null : reader.GetString(6));
                var retained = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
                var safeWal = reader.IsDBNull(8) ? -1L : ToInt64(reader.GetValue(8));
                var xminAge = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));
                var catalogXminAge = reader.IsDBNull(10) ? 0L : ToInt64(reader.GetValue(10));
                DateTime? inactiveSince = reader.IsDBNull(11) ? null : reader.GetDateTime(11);
                var conflicting = !reader.IsDBNull(12) && reader.GetBoolean(12);
                var firstRetained = reader.IsDBNull(13) ? retained : ToInt64(reader.GetValue(13));
                var firstSeenAt = reader.GetDateTime(14);
                var samples = ToInt64(reader.GetValue(15));
                var above = ToInt64(reader.GetValue(16));
                slotsInWindow = ToInt64(reader.GetValue(17));
                /* #4761: a slot whose latest row is well before the window's end was dropped (or is no longer reported). */
                var slotGone = !reader.IsDBNull(18) && reader.GetBoolean(18);
                var minutesSinceLastSeen = (windowEnd - latestAt).TotalMinutes;

                var growth = retained - firstRetained;
                var (severity, _) = PgTargetScorer.GradeSlotRetention(retained, walStatus, isActive, growth);
                if (!slotGone && severity > 0) slotsGraded++;

                /* ── retention: slots still reporting first (a gone slot's last row grades nothing), then the worst by the
                   shared grade, then by bytes. */
                var rank = slotGone ? 0.0 : 1.0 + severity;
                if (rank > worstRetentionSeverity || (rank == worstRetentionSeverity && retained > worstRetentionBytes))
                {
                    worstRetentionSeverity = rank;
                    worstRetentionBytes = retained;
                    var fact = new Fact
                    {
                        Source = PgTargetSources.ReplicationSource,
                        Key = PgTargetFactKeys.SlotRetention,
                        Value = retained,
                        ServerId = context.ServerId,
                        DatabaseName = databaseName,
                        ObjectName = slotName,
                        Metadata =
                        {
                            [PgTargetScorer.SlotRetainedBytesKey] = retained,
                            [PgTargetScorer.SlotFirstRetainedBytesKey] = firstRetained,
                            [PgTargetScorer.SlotGrowthBytesKey] = growth,
                            [PgTargetScorer.SlotActiveKey] = isActive ? 1 : 0,
                            [PgTargetScorer.SlotWalStatusKey] = walStatus,
                            [PgTargetScorer.SlotKeepSizeSetKey] = safeWal >= 0 ? 1 : 0,
                            [PgTargetScorer.SlotLogicalKey] = string.Equals(slotType, "logical", StringComparison.OrdinalIgnoreCase) ? 1 : 0,
                            [PgTargetScorer.SlotConflictingKey] = conflicting ? 1 : 0,
                            [PgTargetScorer.SlotSamplesKey] = samples,
                            [PgTargetScorer.SlotGoneKey] = slotGone ? 1 : 0,
                            [PgTargetScorer.SlotMinutesSinceLastSeenKey] = minutesSinceLastSeen,
                        },
                    };
                    /* Growth per hour over the slot's OWN span — the series' timestamps, never the nominal window. */
                    var spanHours = (latestAt - firstSeenAt).TotalHours;
                    fact.Metadata[PgTargetScorer.SlotSpanHoursKey] = spanHours;
                    if (spanHours > 0)
                        fact.Metadata[PgTargetScorer.SlotGrowthBytesPerHourKey] = growth / spanHours;
                    /* safe_wal_size is NULL (stored −1) whenever max_slot_wal_keep_size = −1, the shipped default — the
                       "unbounded" case the V67 migration note records; present only when a ceiling exists. */
                    if (safeWal >= 0)
                        fact.Metadata[PgTargetScorer.SlotSafeWalBytesKey] = safeWal;
                    /* A gone slot's inactive hours run to its last row, not to the window's end. */
                    StampInactiveSince(fact, inactiveSince, slotGone ? latestAt : windowEnd);
                    worstRetention = fact;
                }

                /* ── xmin: worst by the older of the two horizons. */
                var age = Math.Max(xminAge, catalogXminAge);
                if (worstXmin is null || (worstXminGone && !slotGone) || (worstXminGone == slotGone && age > worstXminAge))
                {
                    worstXminAge = age;
                    worstXminGone = slotGone;
                    var fact = new Fact
                    {
                        Source = PgTargetSources.ReplicationSource,
                        Key = PgTargetFactKeys.SlotXmin,
                        Value = age,
                        ServerId = context.ServerId,
                        DatabaseName = databaseName,
                        ObjectName = slotName,
                        Metadata =
                        {
                            [PgTargetScorer.SlotXminAgeKey] = age,
                            [PgTargetScorer.SlotXminPhysicalAgeKey] = xminAge,
                            [PgTargetScorer.SlotXminCatalogAgeKey] = catalogXminAge,
                            [PgTargetScorer.SlotXminArmIsCatalogKey] = catalogXminAge > xminAge ? 1 : 0,
                            [PgTargetScorer.SlotXminSamplesKey] = samples,
                            [PgTargetScorer.SlotXminObservationsAboveKey] = above,
                            [PgTargetScorer.SlotActiveKey] = isActive ? 1 : 0,
                            [PgTargetScorer.SlotLogicalKey] = string.Equals(slotType, "logical", StringComparison.OrdinalIgnoreCase) ? 1 : 0,
                            [PgTargetScorer.SlotGoneKey] = slotGone ? 1 : 0,
                            [PgTargetScorer.SlotMinutesSinceLastSeenKey] = minutesSinceLastSeen,
                        },
                    };
                    if (freezeMaxAge > 0)
                        fact.Metadata[PgTargetScorer.XminFreezeMaxAgeKey] = freezeMaxAge;
                    StampInactiveSince(fact, inactiveSince, slotGone ? latestAt : windowEnd);
                    worstXmin = fact;
                }
            }

            /* The lag fact learns whether slot state was observed at all — 0 here is "not collected / no slot",
               which its advice states as such; the fact is never emitted as unavailable, because a standby can
               legitimately run without a slot. */
            if (lag is not null)
                lag.Metadata[PgTargetScorer.LagSlotsObservedKey] = slotsInWindow;

            if (worstRetention is null || worstXmin is null) return;

            worstRetention.Metadata[PgTargetScorer.SlotsInWindowKey] = slotsInWindow;
            worstRetention.Metadata[PgTargetScorer.SlotsGradedKey] = slotsGraded;
            worstXmin.Metadata[PgTargetScorer.SlotsInWindowKey] = slotsInWindow;
            facts.Add(worstRetention);
            facts.Add(worstXmin);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_replication_slot_stats arrived in V67 — a pre-migration store raises 42P01, classified quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// <c>inactive_since</c> is PostgreSQL 17+ (NULL on older majors, and on an active slot), so "how long
    /// inactive" is stated only when the engine said: the flag carries which case it was.
    /// </summary>
    private static void StampInactiveSince(Fact fact, DateTime? inactiveSince, DateTime windowEnd)
    {
        if (inactiveSince.HasValue)
        {
            fact.Metadata[PgTargetScorer.SlotInactiveSinceKnownKey] = 1;
            fact.Metadata[PgTargetScorer.SlotInactiveHoursKey] = Math.Max(0.0, (windowEnd - inactiveSince.Value).TotalHours);
        }
        else
        {
            fact.Metadata[PgTargetScorer.SlotInactiveSinceKnownKey] = 0;
        }
    }
}
