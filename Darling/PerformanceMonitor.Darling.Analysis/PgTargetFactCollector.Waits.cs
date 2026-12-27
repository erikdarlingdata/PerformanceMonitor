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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The Aurora wait profile: <c>pg_wait_stats</c> deltas summed per (type, event) over the window. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window. Type rollups are grouped in C#, because the key is the case-insensitive name.
    /// <para><b>Interval.</b> A restart collection is not a sample (<c>NULLIF(…, 0)</c>). A pre-V128 NULL falls back to
    /// <c>LAG(collection_time)</c>, never <c>ELSE 0</c>, as <c>PgAnomalyDetector.WaitRateWindowSql</c>.</para>
    /// <para><b>Denominator.</b> The wait source's own <c>observed_sec</c>, not
    /// <see cref="AnalysisContext.ObservedDurationMs"/>: a fraction is honest only against the numerator's time.</para>
    /// <para><b>Sums.</b> <c>GREATEST(delta, 0)</c> so a rewound counter adds nothing. <c>CPU</c> rides through for the C#
    /// share denominator to exclude by name.</para>
    /// <para><b>Always at least one row.</b> The header has no <c>GROUP BY</c> and events <c>LEFT JOIN</c> onto it, so "no
    /// rows" differs from "no countable interval". A <c>CROSS JOIN</c> would blind the routing.</para>
    /// <para><b>Other source (#3691).</b> When <c>pg_wait_sampling</c> also wrote, the exact source wins and exact facts
    /// carry <c>sampled_suppressed_by_exact = 1</c>.</para>
    /// </summary>
    public const string PgWaitStatsSql = @"
WITH per_collection AS (
    SELECT
        collection_time,
        MAX(sample_interval_seconds) AS stored_interval,
        /* #8106: the collection's cadence is the SHORTEST positive interval any of its rows measured. Each row's
           interval is the seconds since that event's own previous sighting, so an event that returns after missing
           some passes carries several cadences beside its siblings' one, and MAX would count those seconds as
           observed time the siblings never covered. NULL when every row is 0 (a restart: not a sample). */
        CASE WHEN MAX(sample_interval_seconds) IS NULL
             THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
             ELSE MIN(NULLIF(sample_interval_seconds, 0))
        END AS interval_sec
    FROM pg_wait_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    GROUP BY collection_time
),
observed AS (
    SELECT
        coalesce(SUM(interval_sec) FILTER (WHERE interval_sec > 0), 0) AS observed_sec,
        CAST(count(*) FILTER (WHERE interval_sec > 0) AS integer)      AS sample_count,
        CAST(count(*) AS integer)                                       AS collection_count,
        CAST(count(*) FILTER (WHERE stored_interval = 0) AS integer)   AS restart_collections,
        (SELECT CAST(count(DISTINCT s.collection_time) AS integer)
         FROM pg_wait_sampling AS s
         WHERE s.server_id = $1
         AND   s.collection_time >= $2
         AND   s.collection_time <= $3)                                AS sampled_collections
    FROM per_collection
),
by_event AS (
    SELECT
        lower(w.wait_type)  AS type_key,
        lower(w.wait_event) AS event_key,
        CAST(coalesce(SUM(GREATEST(w.delta_wait_time_us, 0)), 0) AS bigint) AS wait_time_us,
        CAST(coalesce(SUM(GREATEST(w.delta_waits, 0)), 0) AS bigint)        AS waits
    FROM pg_wait_stats AS w
    JOIN per_collection AS c
      ON  c.collection_time = w.collection_time
      AND c.interval_sec > 0
    WHERE w.server_id = $1
    AND   w.collection_time >= $2
    AND   w.collection_time <= $3
    AND   w.wait_type IS NOT NULL
    GROUP BY lower(w.wait_type), lower(w.wait_event)
)
SELECT
    b.type_key,
    b.event_key,
    b.wait_time_us,
    b.waits,
    o.observed_sec,
    o.sample_count,
    o.collection_count,
    o.restart_collections,
    o.sampled_collections
FROM observed AS o
LEFT JOIN by_event AS b
  ON TRUE
ORDER BY b.wait_time_us DESC NULLS LAST";

    /// <summary>
    /// The stock wait profile: <c>pg_wait_sampling</c> sightings, not measured time. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window. Same output shape as <see cref="PgWaitStatsSql"/> plus provenance columns.
    /// <para><b>Deltas</b> are per series and per consecutive collection, using the reader's reset and base rules
    /// (<c>PrevCountSql</c>, <c>PgWaitSamplingLookback</c>, #12233, #12055), so <c>analyze_server</c> and
    /// <c>get_pg_wait_sampling</c> agree.</para>
    /// <para><b>Estimate.</b> <c>Σ Δsamples × profile_period_ms</c> per row. Shorter waits are invisible, and it sums time
    /// over backends, never a share of the server's clock. Facts carry <c>is_sampled = 1</c>.</para>
    /// <para><b>Denominator (#3691, V133).</b> The #3604 service sampler watches only part of each cycle, so observed time
    /// is <c>coalesce(sampled_ms, LAG interval)</c>. A pre-V133 NULL is read as the whole interval, never guessed, and
    /// <c>unknown_sampled_collections</c> counts it. Same header shape as <see cref="PgWaitStatsSql"/>.</para>
    /// </summary>
    public const string PgWaitSamplingSql = $@"
WITH {DarlingPgWaitSamplingReader.FirstSnapshotCte},
{PgWaitSamplingLookback.Cte},
series AS (
    SELECT
        w.collection_time,
        w.event_type,
        w.event,
        w.query_id,
        w.sample_count,
        w.profile_period_ms,
        w.backend_count,
        w.sampled_ms,
        {DarlingPgWaitSamplingReader.PrevCountSql} AS prev_count
    FROM pg_wait_sampling AS w
    CROSS JOIN first_snapshot AS f
    CROSS JOIN lookback AS l
    WHERE w.server_id = $1
    AND   {PgWaitSamplingLookback.ScanFrom}
    AND   w.collection_time <= $3
),
collections AS (
    SELECT collection_time,
           MAX(sampled_ms) AS sampled_ms
    FROM series
    WHERE collection_time >= $2
    GROUP BY collection_time
),
per_collection AS (
    SELECT
        collection_time,
        sampled_ms,
        extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS interval_sec
    FROM collections
),
observed AS (
    SELECT
        coalesce(SUM(coalesce(sampled_ms / 1000.0, interval_sec)) FILTER (WHERE interval_sec > 0), 0) AS observed_sec,
        coalesce(SUM(interval_sec) FILTER (WHERE interval_sec > 0), 0)                             AS interval_sec_total,
        CAST(count(*) FILTER (WHERE interval_sec > 0) AS integer)                                  AS sample_count,
        CAST(count(*) AS integer)                                                                   AS collection_count,
        CAST(count(*) FILTER (WHERE interval_sec > 0 AND sampled_ms IS NULL) AS integer)           AS unknown_sampled_collections
    FROM per_collection
),
deltas AS (
    SELECT
        s.event_type,
        s.event,
        s.profile_period_ms,
        s.backend_count,
        s.sampled_ms,
        CASE WHEN s.prev_count IS NULL THEN NULL
             WHEN s.sample_count < s.prev_count THEN s.sample_count
             ELSE s.sample_count - s.prev_count
        END AS delta_samples,
        (s.prev_count IS NOT NULL AND s.sample_count < s.prev_count) AS reset_here
    FROM series AS s
    WHERE s.collection_time >= $2
),
by_event AS (
    SELECT
        lower(event_type) AS type_key,
        lower(event)      AS event_key,
        CAST(coalesce(SUM(delta_samples), 0) AS bigint)                     AS delta_samples,
        CAST(coalesce(SUM(delta_samples * profile_period_ms), 0) AS bigint) AS estimated_wait_ms,
        MAX(profile_period_ms)                                              AS profile_period_ms,
        /* #7428: only the service sampler's backend_count is a count of one collection's backends (sampled_ms is set
           on its rows). The extension's is the distinct pids in the module's cumulative profile, which only rises until a
           reset, so a peak of it would put 'seen waiting in one collection' on a figure that is not that. NULL there.
           #12269: only a row with a previous reading adds samples, so only those rows are in the peak. */
        MAX(backend_count) FILTER (WHERE sampled_ms IS NOT NULL AND delta_samples IS NOT NULL) AS peak_backends,
        CAST(count(*) FILTER (WHERE reset_here) AS integer)                 AS reset_count
    FROM deltas
    WHERE event_type IS NOT NULL
    GROUP BY lower(event_type), lower(event)
)
SELECT
    b.type_key,
    b.event_key,
    b.delta_samples,
    b.estimated_wait_ms,
    b.profile_period_ms,
    b.peak_backends,
    b.reset_count,
    o.observed_sec,
    o.sample_count,
    o.collection_count,
    o.interval_sec_total,
    o.unknown_sampled_collections
FROM observed AS o
LEFT JOIN by_event AS b
  ON TRUE
ORDER BY b.estimated_wait_ms DESC NULLS LAST";

    /// <summary>
    /// The wait vocabulary: type rollups and named standouts as (type, event, display). The display name is constant
    /// because Aurora renames events between majors (<c>AutoVacuumMain</c> / <c>AutovacuumMain</c>). PostgreSQL 19
    /// renames <c>BufferPin</c> to <c>Buffer</c> and moves buffer content waits out of <c>LWLock</c>;
    /// <see cref="FoldBufferContentWaits"/> puts them back (#9131).
    /// </summary>
    private static readonly (string Type, string? Event, string Display)[] s_waitVocabulary =
    [
        ("Lock", null, "Lock"),
        ("LWLock", null, "LWLock"),
        ("IO", null, "IO"),
        ("IPC", null, "IPC"),
        ("Lock", "relation", "Lock:relation"),
        ("LWLock", "WALWrite", "LWLock:WALWrite"),
        ("IO", "DataFileRead", "IO:DataFileRead"),
        ("IO", "WALSync", "IO:WALSync"),
    ];

    /// <summary>
    /// PostgreSQL 19 removed <c>LWLock:BufferContent</c>. Its waits are now <c>Buffer:BufferShared</c>, <c>Buffer:BufferShareExclusive</c>
    /// and <c>Buffer:BufferExclusive</c> (#9131). Folds those rows into one <c>LWLock:BufferContent</c> row (adding to an existing one,
    /// since a window spanning a pg_upgrade holds both spellings). <c>Buffer:BufferCleanup</c> is left alone, as <c>BufferPin:BufferPin</c> is.
    /// Rows are the lower-cased keys both reads produce. Returns the input list when nothing needs folding.
    /// </summary>
    internal static List<WaitProfileRow> FoldBufferContentWaits(List<WaitProfileRow> rows)
    {
        static bool IsBufferContent(WaitProfileRow r) =>
            r.TypeKey.Equals("buffer", StringComparison.Ordinal)
            && r.EventKey is "buffershared" or "buffershareexclusive" or "bufferexclusive";

        if (!rows.Exists(IsBufferContent)) return rows;

        var folded = new List<WaitProfileRow>(rows.Count);
        WaitProfileRow? content = null;
        foreach (var row in rows)
        {
            var isContent = IsBufferContent(row)
                || (row.TypeKey.Equals("lwlock", StringComparison.Ordinal)
                    && string.Equals(row.EventKey, "buffercontent", StringComparison.Ordinal));
            if (!isContent)
            {
                folded.Add(row);
                continue;
            }
            content = content is { } c
                ? new WaitProfileRow("lwlock", "buffercontent", c.WaitMs + row.WaitMs, c.Count + row.Count, Math.Max(c.PeakBackends, row.PeakBackends))
                : new WaitProfileRow("lwlock", "buffercontent", row.WaitMs, row.Count, row.PeakBackends);
        }
        if (content is { } merged) folded.Add(merged);
        return folded;
    }

    /// <summary>One (type, event) row of either read, already summed over the window. <c>PeakBackends</c> is the
    /// sampled read's most-backends-in-one-collection for the series; 0 on the Aurora read, which has no such column.</summary>
    internal readonly record struct WaitProfileRow(string TypeKey, string? EventKey, double WaitMs, long Count, int PeakBackends = 0);

    /// <summary>
    /// The wait-profile facts: type rollups and named standouts, keyed by <see cref="PgTargetFactKeys.WaitKey"/>.
    /// <see cref="Fact.Value"/> is wait time over observed time, so it exceeds 1.0 with concurrent waiters.
    /// <para><b>Routing is read-then-fallback, never by registry kind</b>: <c>servers.engine_kind</c> is NULL until a
    /// connect stamps it. Aurora rows with no countable interval emit nothing and do not fall back.</para>
    /// <para><b>Grades</b> are told apart by metadata (<c>is_sampled</c>, <c>sampled_ms_known</c>) and scored on the same
    /// bars. When both sources wrote, the exact one wins (#3691), as in <c>PgTargetAnomalyDetector.WaitsSampled.cs</c>.</para>
    /// <para><b>Not emitted</b> for the <c>CPU</c> type or zero waits. Anomalies live in <c>PgTargetAnomalyDetector</c>.</para>
    /// </summary>
    private async partial Task CollectWaitFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var rows = new List<WaitProfileRow>();
            double observedSec = 0;
            int sampleCount = 0, collectionCount = 0, restartCollections = 0, sampledCollections = 0;

            using (var cmd = new NpgsqlCommand(PgWaitStatsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    /* The header rides on every row (the LEFT JOIN's one row when the window is empty). */
                    observedSec = Convert.ToDouble(reader.GetValue(4));
                    sampleCount = Convert.ToInt32(reader.GetValue(5));
                    collectionCount = Convert.ToInt32(reader.GetValue(6));
                    restartCollections = Convert.ToInt32(reader.GetValue(7));
                    sampledCollections = Convert.ToInt32(reader.GetValue(8));
                    if (reader.IsDBNull(0)) continue;
                    rows.Add(new WaitProfileRow(
                        reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        ToInt64(reader.GetValue(2)) / 1000.0,
                        ToInt64(reader.GetValue(3))));
                }
            }

            if (collectionCount > 0)
            {
                /* This flavour writes pg_wait_stats. Rows with no countable interval emit nothing, and do not
                   fall back — see the method remarks. When pg_wait_sampling ALSO wrote this window the exact source
                   wins and the fact says the sampled profile was suppressed (method remarks). */
                EmitWaitFacts(context, facts, rows, observedSec, sampleCount, collectionCount, sampled: null,
                    extra:
                    [
                        (PgTargetScorer.WaitRestartCollectionsKey, restartCollections),
                        (PgTargetScorer.WaitSampledSuppressedByExactKey, sampledCollections > 0 ? 1 : 0),
                    ]);
                return;
            }

            /* The fallback: no pg_wait_stats rows in the window means this flavour does not write that table. */
            int profilePeriodMs = 0, resetCount = 0, unknownSampledCollections = 0;
            double intervalSecTotal = 0;
            using (var cmd = new NpgsqlCommand(PgWaitSamplingSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    observedSec = Convert.ToDouble(reader.GetValue(7));
                    sampleCount = Convert.ToInt32(reader.GetValue(8));
                    collectionCount = Convert.ToInt32(reader.GetValue(9));
                    intervalSecTotal = Convert.ToDouble(reader.GetValue(10));
                    unknownSampledCollections = Convert.ToInt32(reader.GetValue(11));
                    if (reader.IsDBNull(0)) continue;
                    rows.Add(new WaitProfileRow(
                        reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        Convert.ToDouble(reader.GetValue(3)),
                        ToInt64(reader.GetValue(2)),
                        reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5))));
                    /* The window's period is the largest any row saw — the coarsest resolution the estimate
                       was made at; a finer period mid-window only makes the stated resolution conservative. */
                    profilePeriodMs = Math.Max(profilePeriodMs, reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)));
                    resetCount += Convert.ToInt32(reader.GetValue(6));
                }
            }

            if (rows.Count == 0) return;

            /* sampled_ms is KNOWN for the window only when every countable collection carried it; one pre-V133
               (NULL) collection read as its whole interval makes the window's denominator partly the old
               arithmetic, and the fact says so rather than let 30 s be guessed (PgWaitSamplingSql remarks). */
            EmitWaitFacts(context, facts, rows, observedSec, sampleCount, collectionCount,
                sampled: (profilePeriodMs, resetCount, intervalSecTotal, SampledMsKnown: unknownSampledCollections == 0), extra: null);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_wait_stats arrived in V63 and pg_wait_sampling in V96; sample_interval_seconds in V128. A
               pre-migration store raises 42P01 / 42703 here, which the reporter classifies quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Groups (type, event) rows into the vocabulary, one fact per key, shared by both reads.
    /// <paramref name="observedSec"/> is the source's own observed time (the sampler's watched time on a sampled call).
    /// Internal so <c>PgTargetWaitTests</c> can run it without a store.
    /// </summary>
    internal static void EmitWaitFacts(
        AnalysisContext context,
        List<Fact> facts,
        List<WaitProfileRow> rows,
        double observedSec,
        int sampleCount,
        int collectionCount,
        (int PeriodMs, int Resets, double IntervalSec, bool SampledMsKnown)? sampled,
        IReadOnlyList<(string Key, double Value)>? extra)
    {
        if (observedSec <= 0) return;
        var waitObservedMs = observedSec * 1000.0;
        rows = FoldBufferContentWaits(rows);

        /* The share denominator: every wait the profile holds except on-CPU time and the wait background workers sleep in (PgIdleWaits). */
        double totalWaitMs = 0;
        var byType = new Dictionary<string, (double WaitMs, long Count, int Events, int PeakBackends)>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            if (row.TypeKey.Equals("cpu", StringComparison.Ordinal) || PgIdleWaits.IsIdleExtensionWait(row.TypeKey, row.EventKey)) continue;
            totalWaitMs += row.WaitMs;
            byType.TryGetValue(row.TypeKey, out var acc);
            byType[row.TypeKey] = (acc.WaitMs + row.WaitMs, acc.Count + row.Count, acc.Events + 1, Math.Max(acc.PeakBackends, row.PeakBackends));
        }

        foreach (var (type, waitEvent, display) in s_waitVocabulary)
        {
            var typeKey = type.ToLowerInvariant();
            double waitMs;
            long count;
            int events, peakBackends;
            if (waitEvent is null)
            {
                if (!byType.TryGetValue(typeKey, out var rollup)) continue;
                (waitMs, count, events, peakBackends) = rollup;
            }
            else
            {
                var eventKey = waitEvent.ToLowerInvariant();
                var match = rows.Find(r => r.TypeKey.Equals(typeKey, StringComparison.Ordinal)
                                        && string.Equals(r.EventKey, eventKey, StringComparison.Ordinal));
                if (match.TypeKey is null) continue;
                (waitMs, count, events, peakBackends) = (match.WaitMs, match.Count, 1, match.PeakBackends);
            }

            if (waitMs <= 0) continue;

            var fact = new Fact
            {
                Source = PgTargetSources.WaitsSource,
                Key = PgTargetFactKeys.WaitKey(type, waitEvent),
                Value = waitMs / waitObservedMs,
                ServerId = context.ServerId,
                ObjectName = display,
                Metadata =
                {
                    [PgTargetScorer.WaitFractionKey] = waitMs / waitObservedMs,
                    [PgTargetScorer.WaitMsKey] = waitMs,
                    [PgTargetScorer.WaitCountKey] = count,
                    [PgTargetScorer.WaitSourceObservedMsKey] = waitObservedMs,
                    [PgTargetScorer.WaitSampleCountKey] = sampleCount,
                    [PgTargetScorer.WaitCollectionCountKey] = collectionCount,
                    [PgTargetScorer.WaitObservedMsKey] = context.ObservedDurationMs,
                    [PgTargetScorer.WaitWitnessFractionKey] = waitMs / context.ObservedDurationMs,
                    ["coverage_fraction"] = context.Coverage?.Fraction ?? 0,
                    [PgTargetScorer.WaitShareOfWaitTimeKey] = totalWaitMs > 0 ? waitMs / totalWaitMs : 0,
                    [PgTargetScorer.WaitIsStandoutKey] = waitEvent is null ? 0 : 1,
                },
            };

            if (waitEvent is null)
            {
                fact.Metadata[PgTargetScorer.WaitEventsInTypeKey] = events;
                /* The largest fraction any NAMED standout of this type reached — the scorer grades the rollup
                   only when no standout of its type is itself a finding, so one wait is never graded twice
                   (see PgTargetScorer.Waits.cs). 0 when the type has no named standout in the vocabulary. */
                double maxStandout = 0;
                foreach (var (standoutType, standoutEvent, _) in s_waitVocabulary)
                {
                    if (standoutEvent is null || !standoutType.Equals(type, StringComparison.Ordinal)) continue;
                    var standoutKey = standoutEvent.ToLowerInvariant();
                    var standout = rows.Find(r => r.TypeKey.Equals(typeKey, StringComparison.Ordinal)
                                                && string.Equals(r.EventKey, standoutKey, StringComparison.Ordinal));
                    if (standout.TypeKey is not null)
                        maxStandout = Math.Max(maxStandout, standout.WaitMs / waitObservedMs);
                }
                fact.Metadata[PgTargetScorer.WaitMaxStandoutFractionKey] = maxStandout;

                if (type.Equals("LWLock", StringComparison.Ordinal))
                {
                    foreach (var cache in rows.Where(r => r.TypeKey.Equals(typeKey, StringComparison.Ordinal)).GroupBy(r => PgTargetScorer.SlruWaitCache(r.EventKey)))
                    {
                        if (cache.Key is null) continue;
                        fact.Metadata[PgTargetScorer.SlruWaitFractionKey(cache.Key)] = cache.Sum(r => r.WaitMs) / waitObservedMs;
                        fact.Metadata[PgTargetScorer.SlruWaitCountKey(cache.Key)] = cache.Sum(r => r.Count);
                    }
                }
            }
            else if (byType.TryGetValue(typeKey, out var parent) && parent.WaitMs > 0)
            {
                fact.Metadata[PgTargetScorer.WaitShareOfTypeKey] = waitMs / parent.WaitMs;
            }

            if (sampled is { } s)
            {
                fact.Metadata[PgTargetScorer.WaitIsSampledKey] = 1;
                fact.Metadata[PgTargetScorer.WaitEstimateResolutionMsKey] = s.PeriodMs;
                fact.Metadata[PgTargetScorer.WaitDeltaSamplesKey] = count;
                fact.Metadata[PgTargetScorer.WaitPeakBackendsKey] = peakBackends;
                fact.Metadata[PgTargetScorer.WaitCounterResetsKey] = s.Resets;
                /* The duty cycle, stated: the wall time between the countable collections beside the time the
                   sampler watched (the denominator), and whether every collection disclosed the latter (V133) or
                   some were read as their whole interval (pre-V133 NULL — lane 5's arithmetic, never a guessed 30 s). */
                fact.Metadata[PgTargetScorer.WaitSourceIntervalMsKey] = s.IntervalSec > 0 ? s.IntervalSec * 1000.0 : waitObservedMs;
                fact.Metadata[PgTargetScorer.WaitSampledMsKnownKey] = s.SampledMsKnown ? 1 : 0;
            }

            if (extra is not null)
            {
                foreach (var (extraKey, extraValue) in extra)
                    fact.Metadata[extraKey] = extraValue;
            }

            facts.Add(fact);
        }
    }
}
