/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>Anomaly-detector tuning constants shared by Lite <c>AnomalyDetector</c> and Darling <c>PgAnomalyDetector</c> so the two cannot drift.
/// Detector bodies stay per-store.</summary>
public static class AnomalyThresholds
{
    /// <summary>
    /// Default number of standard deviations above baseline mean to flag as anomalous.
    /// </summary>
    public const double DefaultDeviationThreshold = 2.0;

    /// <summary>#1743: modified-z cutoff for the robust (median/MAD) path, calibrated on production data rather than copied from the 3.5 convention.
    /// Never pair the robust statistic with the classical 2.0, which quadruples firing volume.</summary>
    public const double ModifiedZThreshold = 3.5;

    /// <summary>#1743: modified-z cutoff for the heavy-tailed families (waits, query duration), whose small medians put ordinary bursts many robust-sigmas out.
    /// 5.0 keeps the ratio detector's catches a subset of the modified-z catches at a sane volume. The existing floors stay AND-ed.</summary>
    public const double HeavyTailModifiedZThreshold = 5.0;

    /// <summary>#1743: the modified-z cutoff for a metric, 5.0 for the heavy-tailed families (waits in both grains, query duration), 3.5 otherwise.
    /// Shared so Lite and Darling cannot calibrate apart.</summary>
    public static double ModifiedZThresholdFor(string metricName) => metricName switch
    {
        MetricNames.WaitStats => HeavyTailModifiedZThreshold,
        MetricNames.WaitMsPerSec => HeavyTailModifiedZThreshold,
        MetricNames.QueryDuration => HeavyTailModifiedZThreshold,
        _ => ModifiedZThreshold,
    };

    /// <summary>#1743: the modified-z cutoff scaled by the operator's per-metric classical threshold, so the SetDeviationThreshold
    /// knob keeps its meaning on the robust path (factor 1 at the shipped default).</summary>
    public static double ModifiedZThresholdFor(string metricName, double configuredDeviationThreshold) =>
        ModifiedZThresholdFor(metricName) * configuredDeviationThreshold / DefaultDeviationThreshold;

    /// <summary>Default ratio threshold for the wait-profile detector (peak window all-types ms/sec over baseline mean). Matches the FactScorer
    /// WaitProfileRatioFloor and sits just past the measured p99 of the ratio (#3871). Facts that gate on it stamp <c>threshold_lineage = 1</c>
    /// so a reader can tell a measured bar from an inherited one.</summary>
    public const double DefaultRatioThreshold = 4.0;

    /// <summary>
    /// Default ratio threshold for event-based anomaly detection (blocking/deadlocks).
    /// </summary>
    public const double DefaultEventRatioThreshold = 3.0;

    /// <summary>#7885: the fewest blocking events (blocked process reports, or DMV snapshot rows on the snapshot arm) a window must hold before
    /// <c>ANOMALY_BLOCKING_SPIKE</c> can fire, whatever the baseline says.</summary>
    public const long BlockingSpikeMinEvents = 5;

    /// <summary>#7885: the deadlock twin of <see cref="BlockingSpikeMinEvents"/>, for <c>ANOMALY_DEADLOCK_SPIKE</c>.</summary>
    public const long DeadlockSpikeMinEvents = 3;

    /// <summary>#7885: floor for the spike ratio's divisor, in events per hour. It only keeps a zero from reaching the division and never alters a
    /// measured ratio. A floor of one an hour would turn "3x baseline" into "3 an hour" on servers whose mean sits under one.</summary>
    public const double EventBaselineRateEpsilon = 1e-6;

    // #1486 absolute-magnitude floors (the z-path sanity ceiling) so a z-score against a thin
    // baseline can't surface a trivial value; sigma display cap so a variance-collapsed baseline
    // can't render millions-of-sigma.
    public const double CpuFloorPct = 50.0;                // %
    public const double ReadLatencyFloorMs = 10.0;         // ms
    public const double BatchRequestFloor = 500.0;         // requests/sec
    public const double SessionCountFloor = 50.0;          // connections
    public const double QueryDurationFloorUs = 1_000_000;  // total elapsed us = 1 second
    public const double MemoryPressureFloorPct = 90.0;     // total/target %
    public const double WriteLatencyFloorMs = 20.0;        // ms, was 5
    public const double SigmaDisplayCap = 25.0;

    // Absolute-fallback bars for a baseline too thin to trust (BaselineBucket.IsTrustworthy false). Each is deliberately HIGHER than the matching
    // #1486 magnitude floor above, so a young store fires only on the higher bar and never on both AND-ed into blindness.
    public const double CpuFallbackPct = 90.0;                 // %
    /* #1996: 101, not 95, because memory pressure's HEALTHY steady state is ~100 — a warmed-up
       SQL Server holds total ≈ target by design, and the production fleet's median is exactly
       100.0 on every server. A bar at or below 100 therefore fires on NORMAL behavior whenever a
       baseline bucket is untrustworthy: measured on the 52-replica monitor, 403 of 406 firing
       (server, hour, dow) buckets sat at exactly 2 distinct days (under the Full-tier day floor of
       3, with ~82 samples each), and every one of 1,279 findings across two eras read "spiked to
       100% — 0σ above its 100% baseline". Above 100 means total EXCEEDS target — genuine
       over-target pressure, the only absolute condition worth waking someone for on this metric.
       Still strictly above the 90 magnitude floor, per the interaction-trap rule below. */
    public const double MemoryPressureFallbackPct = 101.0;     // total/target %
    public const double BatchRequestFallback = 5000.0;        // requests/sec
    public const double SessionCountFallback = 500.0;         // connections
    public const double QueryDurationFallbackUs = 5_000_000;  // total elapsed us = 5 seconds
    public const double IoLatencyFallbackMs = 50.0;           // ms (read and write)

    // Wait-profile detector (one ANOMALY_WAIT_PROFILE): the window's all-types wait ms/sec (PEAK across collections, like the z-detectors)
    // against the WaitMsPerSec baseline. DefaultRatioThreshold and the FactScorer wait slope use the per-second scale.
    public const double WaitProfileFallbackMsPerSec = 250.0;  // untrustworthy-baseline absolute bar
    /// <summary>Wait types the young-baseline absolute bar leaves out on an Azure SQL Database (engine edition 5). REMOTE_BLOCK_IO is a steady
    /// platform timer on Hyperscale that alone would clear <see cref="WaitProfileFallbackMsPerSec"/> on every window while the baseline is untrusted.
    /// It stays collected and counted everywhere else, including the trusted arms.</summary>
    public static readonly ImmutableArray<string> YoungBaselineBarExcludedWaitsAzureSqlDatabase = ImmutableArray.Create("REMOTE_BLOCK_IO");

    /// <summary>Metadata key prefix a wait-profile fact carries (value 1) for each contributor the young-baseline bar left out,
    /// e.g. <c>bar_excluded_REMOTE_BLOCK_IO</c>.</summary>
    public const string BarExcludedMetadataPrefix = "bar_excluded_";

    /// <summary>True only when the metadata carries <c>bar_excluded_&lt;waitType&gt;</c> with the value 1.</summary>
    public static bool IsBarExcluded(IReadOnlyDictionary<string, double>? metadata, string waitType)
    {
        return metadata is not null
            && metadata.TryGetValue(BarExcludedMetadataPrefix + waitType, out var mark)
            && mark == 1;
    }

    /// <summary>The excluded set as a quoted SQL list body, e.g. <c>'REMOTE_BLOCK_IO'</c>, for a <c>NOT IN (...)</c>.</summary>
    public static readonly string YoungBaselineBarExcludedWaitsSqlList =
        string.Join(", ", YoungBaselineBarExcludedWaitsAzureSqlDatabase.Select(w => "'" + w.Replace("'", "''") + "'"));

    public const double NoBaselineRatio = 100.0;             // scoring sentinel for a first-occurrence (is_new)

    // Day-over-day object/index detection is delta-based because the daily index_object_stats counters are cumulative.
    public const decimal ObjectGrowthMbThreshold = 100m;   // ignore tables that grew less than 100 MB
    public const double ObjectGrowthPctThreshold = 20.0;   // ...and less than 20% day-over-day
    public const long ObjectLockWaitMsDeltaThreshold = 60000; // 1 minute of new lock waits

    /* ── #3542 lane 9: the PostgreSQL-TARGET detectors' floors and bars (PgTargetAnomalyDetector). ──

       These inherit the SQL Server detectors' METHOD — the #1486 magnitude floor as the z-path's sanity ceiling,
       the strictly-higher absolute-fallback bar for an untrustworthy baseline, the two never AND-ed into
       blindness — and NONE of their numbers (#3538 A5 via #3605: "no PostgreSQL bar may be a SQL Server constant
       reused by value"). 500 requests/sec and 50 connections are SQL Server magnitudes: a PostgreSQL default
       install caps connections at max_connections = 100, so SessionCountFallback (500) would sit above most
       ceilings and never fire, and the connection-saturation family would have said everything first.

       Lineage, after the #3691 fleet calibration of 2026-09-19 (14 days of 1-minute counters pre-bucketed to 5-minute
       rates, 7 days of session captures and wait stats, over 50 Aurora PostgreSQL clusters of the dogfood fleet —
       the whole PostgreSQL side): the TPS floor and fallback, the CPU floor and fallback, the deadlock-rate floor
       and the wait-profile bar are MEASURED and each constant names the percentile it sits at and the population
       (Aurora; where the quantity is engine-neutral the stock-PostgreSQL population is not yet measured). The
       session-count floors are UNMEASURED in count terms (the read was sessions over each server's ceiling). The
       second calibration read (2026-09-20, the same 50 clusters, 28 days: hour-of-week centres from the first 21,
       ratios over the last 7) placed the ratio families' firing multiple, and the THIRD (2026-09-21, the same
       clusters, statement-stats windows fenced at 2026-09-19 16:40Z) placed it on the two per-statement series the
       v3 lanes built and measured the server-wide per-call mean to be blind to a per-statement step — see
       PgRatioAnomalyThreshold for the per-family verdicts, which differ. The detector stamps threshold_lineage = 1 on the TPS and CPU anomalies,
       whose every bar is measured (they are z-detectors and never grade on the multiple), and 0 on the session,
       deadlock-rate and wait-profile anomalies, each of which is still gated on at least one chosen number: the
       session COUNT floors; for the ratio families the heavy-tail cutoff (the SQL Server fleet's, by reference) and
       the scorer's own ramp spans (PgTargetScorer.RatioAnomalySaturation, FirstOccurrenceExceedanceSpan), which
       no read has placed (see PgTargetAnomalyDetector and PgTargetScorer.Anomaly.cs). The deadlock-rate fallback is
       an alias of a MEASURED bar and says so. */

    /// <summary>Magnitude floor for the TPS z-detector: below fifty transactions a second a deviation is a quiet server's noise however many sigmas it reads.
    /// Measured on the Aurora PostgreSQL population, 2026-09-19. Engine-neutral quantity, the stock-PostgreSQL population is not yet measured.</summary>
    public const double PgTpsFloor = 50.0;                    // transactions/sec

    /// <summary>Absolute-fallback bar for TPS on an untrustworthy baseline: ten times the floor, above every measured cluster's p99 and below its routine
    /// 5-minute bursts. Measured on the Aurora PostgreSQL population, 2026-09-19. Engine-neutral quantity, the stock-PostgreSQL population is not yet measured.</summary>
    public const double PgTpsFallback = 500.0;                // transactions/sec

    /// <summary>Magnitude floor for the session-count z-detector, a COUNT because a fraction of max_connections is meaningless as a constant
    /// (the detector cannot see the config fact, PG_CONNECTION_SATURATION is the ceiling-aware arm). Twenty is a fifth of the shipped default ceiling.
    /// Unmeasured: chosen, not measured. Calibrate against the per-capture total_sessions distribution in pg_session_states before the next release.</summary>
    public const double PgSessionCountFloor = 20.0;           // sessions

    /// <summary>Absolute-fallback bar for session count on an untrustworthy baseline: twice the shipped default max_connections. On a default ceiling
    /// the saturation fact is the never-blind arm and this one stays quiet by design. Unmeasured: chosen, not measured, like the floor above.</summary>
    public const double PgSessionCountFallback = 200.0;       // sessions

    /// <summary>Magnitude floor for the Aurora CPU z-detector, on <c>acu_utilization_percent</c>, percent of the CONFIGURED capacity ceiling (#3281),
    /// never percent-of-allocated. Under forty percent of the ceiling the instance has more headroom than it uses, whatever its history says.
    /// Measured on the Aurora Serverless v2 population, 2026-09-19.</summary>
    public const double PgCpuFloorPct = 40.0;                 // % of configured capacity

    /// <summary>Absolute-fallback bar for Aurora CPU on an untrustworthy baseline: the fleet card's Critical line on the same quantity
    /// (ServerHealthThresholds.CpuCriticalPercent, repeated because this assembly references nothing), so a young store's anomaly and its card cannot
    /// disagree. Measured on the Aurora Serverless v2 population, 2026-09-19.</summary>
    public const double PgCpuFallbackPct = 95.0;              // % of configured capacity

    /// <summary>The Aurora wait-profile detector's magnitude floor AND absolute-fallback bar (one number on both paths): all-types wait ms per second,
    /// CPU excluded. 500 is half of one backend continuously waiting. Measured on the Aurora PostgreSQL population, 2026-09-19. Stock PostgreSQL's
    /// sampled estimate has its own bar, <see cref="PgSampledWaitProfileFallbackMsPerSec"/>.</summary>
    public const double PgWaitProfileFallbackMsPerSec = 500.0;   // ms of waiting per second of observed time

    // lane 24 (#3691): the stock SAMPLED wait-profile detector's magnitude floor and fallback bar (PgTargetAnomalyDetector.WaitsSampled.cs).

    /// <summary>The stock sampled wait-profile detector's magnitude floor AND absolute-fallback bar, one number on both paths: sampled wait ms per second
    /// the sampler was WATCHING (<c>Δsamples × profile_period_ms</c> over <c>sampled_ms</c>, V133), CPU/Running excluded. Deliberately NOT an alias of
    /// <see cref="PgWaitProfileFallbackMsPerSec"/>: the two instruments must calibrate apart. Unmeasured: chosen, not measured, and no stock target runs
    /// <c>pg_wait_sampling</c> yet, so calibrate against its sampled rate when one does. Its facts carry <c>threshold_lineage = 0</c>.</summary>
    public const double PgSampledWaitProfileFallbackMsPerSec = 500.0;   // sampled ms of waiting per second the sampler watched

    /// <summary>The deadlock-rate ratio detector's magnitude floor, a RATE per observed hour (#3538 A7: never a count over the window, which scales with hours_back).
    /// Under one deadlock an hour the ratio is the arithmetic of a near-empty numerator. Measured on the Aurora PostgreSQL population, 2026-09-19.</summary>
    public const double PgDeadlockRateFloorPerHour = 1.0;     // deadlocks per observed hour

    /// <summary>The deadlock-rate detector's absolute-fallback bar on an untrustworthy baseline: the Warning tier the PG_DEADLOCK_RATE fact grades at, by reference
    /// (PgTargetScorer.DeadlockWarnPerHour, #3368), so a young store's anomaly fires exactly when the regular fact does and folds into it.</summary>
    public const double PgDeadlockRateFallbackPerHour = PgTargetScorer.DeadlockWarnPerHour;

    /// <summary>The PostgreSQL ratio families' firing multiple (deadlock rate, the wait profile's classical trigger): the window's rate over the same
    /// hour-of-week's baseline mean. Deliberately NOT an alias of the SQL Server event-ratio multiple: the two instruments must calibrate apart.
    /// Measured on the Aurora PostgreSQL population (2026-09-20 and 2026-09-21), and the verdict differs by family:
    /// <list type="bullet">
    /// <item><description><b>TPS and per-statement share</b>: 3.0 sits near p99.3 or above, well placed. Both anomalies are z-detectors and never grade
    /// on this multiple, so the placement flips no flag.</description></item>
    /// <item><description><b>Wait profile</b>: 3.0 is routine (about p93) because a quiet bucket's mean is tiny, so the multiple alone is inadequate.
    /// The magnitude floor and, since #3780, the peak-AND-mean gate keep the anomaly quiet. The fact stays at threshold_lineage = 0.</description></item>
    /// <item><description><b>Deadlocks per hour</b>: a measured empty interval on a near-empty population, so the first-occurrence (is_new) arm does the work
    /// and the fact keeps threshold_lineage = 0.</description></item>
    /// <item><description><b>Per-statement per-call mean</b> (<c>ANOMALY_PG_PLAN_REGRESSION</c>): 3.0 sits near p99.3 on the keyed series. The server-wide mean
    /// never reached 3.0, so it is only the cold fallback for a statement with no history.</description></item>
    /// </list>
    /// Engine-neutral ratios of a server to itself. The stock-PostgreSQL population is not yet measured.</summary>
    public const double PgRatioAnomalyThreshold = 3.0;

    /* ── lane 11 (#3691): the I/O read-latency z-detector (PgTargetAnomalyDetector.Io.cs). ──
       Unlike the lane-9 block above these two are MEASURED — the #3691 calibration pass (measurements-3691.md §B1)
       read hourly ms per data-file read over 14 days × 50 Aurora PostgreSQL clusters of the dogfood fleet,
       2026-09-19 — and the detector stamps threshold_lineage = 1 on the facts it fires, with the population named
       in PgTargetScorer.Io.cs: these are Aurora-storage shapes, and stock local-disk PostgreSQL is a different
       population. */

    /// <summary>Magnitude floor for the read-latency z-detector, milliseconds per read: under two milliseconds a
    /// deviation is fast storage's jitter however many sigmas it reads. measured: the fleet's per-server p50 of
    /// hourly ms per read is 1.0–10 ms with a median of 1.29 ms over 14 days × 50 Aurora PostgreSQL clusters of the
    /// dogfood fleet, 2026-09-19 — two milliseconds sits above the median server's routine and below every
    /// server's p99 (§B1).</summary>
    public const double PgIoLatencyFloorMs = 2.0;              // ms per data-file read

    /// <summary>Absolute-fallback bar for read latency on an untrustworthy baseline: twenty milliseconds, the
    /// midpoint between the regular fact's measured WARNING (10 ms ≈ fleet p90 of per-server p99) and CRITICAL
    /// (30 ms ≈ fleet max) bars in <c>PgTargetScorer.Io.cs</c> — so a young store's latency anomaly fires only on
    /// a window the regular fact already grades as a finding, and folds into it, without being that finding
    /// twice at the warning line. measured: derived from the two §B1 bars named, 14 days × 50 Aurora PostgreSQL
    /// clusters of the dogfood fleet, 2026-09-19; <c>PgTargetIoTests</c> pins it strictly between them.</summary>
    public const double PgIoLatencyFallbackMs = 20.0;          // ms per data-file read

    // lane 15 (#3691 step 15): the WAL-volume z-detector's floor and fallback (PgTargetAnomalyDetector.Wal.cs).

    /// <summary>Magnitude floor for the WAL-volume z-detector, in WAL bytes per second per collection: below one
    /// mebibyte a second a deviation is a quiet server's write ripple however many sigmas it reads — a 30 KB/s
    /// server tripling to 90 KB/s is not a workload event. unmeasured: chosen, not measured — and NOT calibratable
    /// on the current fleet: every PostgreSQL target the product monitors today is Aurora, and Aurora does not
    /// populate <c>pg_stat_wal</c> (fifty clusters, fourteen days, <c>wal_bytes</c> = 0 throughout — #3691
    /// calibration §A7), so the detector never reaches this bar there. Calibrate against the per-collection
    /// <c>pg_write_stats</c> WAL rate of a stock population before the next release that monitors one; the
    /// detector stamps <c>threshold_lineage = 0</c> until then.</summary>
    public const double PgWalBytesFloorPerSec = 1024.0 * 1024.0;          // 1 MiB of WAL per second

    /// <summary>Absolute-fallback bar for WAL volume on an untrustworthy baseline: sixteen times the floor, so a
    /// young store fires only on a rate that is large on any PostgreSQL — 16 MiB/s fills the shipped 1 GB
    /// <c>max_wal_size</c> in about a minute, a fifth of the default <c>checkpoint_timeout</c>, so it is the rate
    /// at which a default-configured server is already checkpointing on volume. unmeasured: chosen, not
    /// measured — the same un-calibratable population as the floor (§A7); calibrate against a stock
    /// population's upper tail before the next release that monitors one.</summary>
    public const double PgWalBytesFallbackPerSec = 16.0 * 1024.0 * 1024.0;  // 16 MiB of WAL per second

    // lane 17 (#3691, wave 3): the blocked-sessions z-detector's floor and fallback (PgTargetAnomalyDetector.Blocking.cs).

    /// <summary>Magnitude floor for the blocked-sessions z-detector, a COUNT of distinct blocked sessions in one
    /// <c>pg_blocking</c> capture. The baseline is zero-heavy by construction (every capture the collection log says
    /// ran and found no edge is a zero sample), so its dispersion collapses toward the bucket's absolute floor and
    /// ONE blocked session on a server that never blocks would read as many sigmas; under three sessions queued at
    /// once a deviation is one lock handoff caught mid-flight, whatever the arithmetic says. unmeasured: chosen, not
    /// measured — the 2026-09-19 calibration took no distribution over pg_blocking_edges (its approximate row count
    /// read 0, the unanalysed-table trap); calibrate against COUNT(DISTINCT blocked_pid) per capture in
    /// pg_blocking_edges before the next release. The detector stamps <c>threshold_lineage = 0</c>.</summary>
    public const double PgBlockedSessionsFloor = 3.0;                     // distinct blocked sessions in one capture

    /// <summary>Absolute-fallback bar for blocked sessions on an untrustworthy baseline — a server whose 30 days
    /// hold no blocking at all has a zero-activity bucket (mean 0, stddev 0) and takes THIS path, so the bar decides
    /// what a young or never-blocking server's first blocking storm must look like to fire: ten sessions queued at
    /// once is a storm on any PostgreSQL, and a smaller chain is PG_BLOCKING_CHAIN's to grade on its duration.
    /// unmeasured: chosen, not measured — same unread table as the floor; calibrate against pg_blocking_edges before
    /// the next release.</summary>
    public const double PgBlockedSessionsFallback = 10.0;                 // distinct blocked sessions in one capture

    // #12132: the autovacuum worker busy-share z-detector's floor and fallback (PgTargetAnomalyDetector.Maintenance.cs).

    /// <summary>Magnitude floor for the autovacuum worker busy-share z-detector: the share of <c>autovacuum_max_workers</c> slots busy in
    /// one readable sample. A server whose workers are idle or one-in-three busy on both sides of the comparison has a baseline of
    /// near zeros and a small stddev, so a second worker starting would read as many sigmas. Under half the slots busy a deviation is
    /// ordinary vacuum traffic whatever the arithmetic says, so both the peak and the window mean must clear this. unmeasured: chosen,
    /// not measured; calibrate against the per-sample share in pg_autovacuum_workers before the next release.
    /// The detector stamps <c>threshold_lineage = 0</c>.</summary>
    public const double PgAutovacuumShareFloor = 0.5;                     // share of worker slots busy in one sample

    /// <summary>Absolute-fallback bar for the busy share on an untrustworthy baseline (a young store, or 30 days of an idle autovacuum):
    /// every slot busy, the same line <c>PG_AUTOVACUUM_WORKERS_SATURATED</c> counts. unmeasured: chosen, not measured, as the floor.</summary>
    public const double PgAutovacuumShareFallback = 1.0;                  // share of worker slots busy in one sample

    // lane 27 (#3691, v3): the per-call statement-mean z-detector's floor and fallback (PgTargetAnomalyDetector.Plans.cs).
    // Lane 39 pointed that detector at the KEYED per-queryid series and kept the server-wide one as its cold fallback;
    // these two bars are shared by both arms (the floor on each, the fallback only on the server-wide arm, whose
    // trusted-path sibling passes double.PositiveInfinity because the keyed arm refuses to grade without a bucket).

    /// <summary>Magnitude floor for the <c>pg_statement_mean_ms</c> z-detector, mean execution ms per statement call per collection
    /// (asked of ONE statement on the keyed arm and of every statement on the server-wide fallback). Under ten milliseconds per call a statement
    /// is fast whatever the sigma says. Unmeasured: chosen, not measured. Calibrate against the keyed level distribution. Not the SQL Server
    /// <see cref="QueryDurationFloorUs"/> reused by value, that floor is a per-query Query Store total in microseconds. Both arms stamp <c>threshold_lineage = 0</c>.</summary>
    public const double PgStatementMeanMsFloor = 10.0;                    // mean ms per statement call

    /// <summary>Absolute-fallback bar for the SERVER-WIDE per-call mean on an untrustworthy baseline: a quarter of a second per call, averaged over
    /// every statement the server ran in a collection, is slow on any PostgreSQL. Fallback arm only: the keyed arm checks trust BEFORE the gate and
    /// passes an unreachable bar, because grading a statement with no history of its own on an absolute bar is the silent substitution the
    /// 2026-09-20 ruling forbade. Unmeasured: chosen, not measured, and likely above the measured distribution.</summary>
    public const double PgStatementMeanMsFallback = 250.0;                // server-wide mean ms per statement call

    // lane 28 (#3691, v3): the CPU-burn z-detector's floor and fallback (PgTargetAnomalyDetector.Kernel.cs).

    /// <summary>Magnitude floor for the CPU-burn z-detector, in CORES BUSY per collection (user + system + plan CPU ms across every statement
    /// pg_stat_kcache tracks, over the collection's own gap): below half a core a deviation is an idle server's ripple however many sigmas it reads.
    /// Unmeasured and not calibratable on an Aurora-only fleet (Aurora does not ship <c>pg_stat_kcache</c>), so the detector stamps
    /// <c>threshold_lineage = 0</c>. No core count is collected, so the unit is cores, never a percent.</summary>
    public const double PgCpuBurnCoresFloor = 0.5;                        // cores busy in one collection

    /// <summary>Absolute-fallback bar for CPU burn on an untrustworthy baseline: four cores busy, eight times the floor, a whole small host's
    /// worth of CPU on any PostgreSQL. Unmeasured: chosen, not measured, the same un-calibratable population as the floor.</summary>
    public const double PgCpuBurnCoresFallback = 4.0;                     // cores busy in one collection

    // lane 38 (#3691): the database-growth z-detector's floor and fallback (PgTargetAnomalyDetector.Growth.cs).

    /// <summary>Magnitude floor for the <c>pg_database_growth_bytes_per_day</c> z-detector: the instance total's growth between consecutive hourly
    /// <c>pg_database_size_stats</c> samples, rated per DAY. Under a quarter of a gibibyte a day a deviation is a quiet instance's ripple however many
    /// sigmas it reads, and the floor carries most of the grade until the bucket has history. Unmeasured: chosen, not measured, because the table (V136)
    /// postdates the 2026-09-19 calibration. The detector stamps <c>threshold_lineage = 0</c>.</summary>
    public const double PgDatabaseGrowthFloorBytesPerDay = 256.0 * 1024.0 * 1024.0;     // 256 MiB of growth per day

    /// <summary>Absolute-fallback bar for database growth on an untrustworthy baseline (a young store, or an instance whose hourly totals never moved,
    /// a zero-activity bucket by <c>EffectiveStdDev</c>'s contract): eight times the floor, a rate at which the trend fact's own 1 GiB / 10 % line
    /// is crossed within a day on a small instance. Unmeasured: chosen, not measured, like the floor.</summary>
    public const double PgDatabaseGrowthFallbackBytesPerDay = 2.0 * 1024.0 * 1024.0 * 1024.0;  // 2 GiB of growth per day

    /// <summary>The minimum per-tile sample count for <c>AnomalyGate.EvaluateTiles</c> to score a tile, the same figure as the flat-tier minimum in
    /// <c>BaselineMath.SelectBucket</c> (3). A sample floor, not a coverage rule: a tile must also clear <see cref="MinTileCoverage"/>.
    /// It gates the WINDOW tile's sample count, not the historical bucket's own sample minimums.</summary>
    public const int MinTileSamples = 3;

    /// <summary>#8293: the least of its hour a tile's collection must cover for <c>AnomalyGate.EvaluateTiles</c> to score it. Coverage is the tile's
    /// distinct collection instants, each worth one cadence, with the cadence measured from the window's own tiles (<c>WindowTiles.CollectionCadence</c>),
    /// so one-minute and fifteen-minute collectors get the same rule. A tile under it is a partial hour, and the next pass scores it once it fills in.</summary>
    public static readonly TimeSpan MinTileCoverage = TimeSpan.FromMinutes(30);

    // #3653 A8 slice 1: the N-aware (Šidák) peak cutoff — see AnomalyGate class remarks for the pair gate this feeds.

    /// <summary>The reference window length the per-window peak cutoffs are anchored to: the 4-hour scheduled pass, which stays byte-identical
    /// (see <see cref="NAwarePeakCutoff"/>). Longer windows raise the peak cutoff, no window shorter than it lowers it.</summary>
    public static readonly TimeSpan NAwareReferenceWindow = TimeSpan.FromHours(4);

    /// <summary>
    /// #3653 A8 slice 1: the Šidák-corrected peak cutoff for a window of length <paramref name="window"/>, given the cutoff
    /// <paramref name="k"/> the family uses at the 4-hour reference window (classical 2.0, robust 3.5, heavy-tail 5.0). It holds the window-level
    /// exceedance rate fixed across window lengths: k_W = Φ⁻¹(1 − (1 − Φ(k)) · r), r = min(1, W_ref ⁄ W).
    /// </summary>
    /// <remarks>
    /// At <paramref name="window"/> ≤ <see cref="NAwareReferenceWindow"/> this returns <paramref name="k"/> ITSELF (no Φ⁻¹(Φ(k)) round trip), so the
    /// 4-hour pass is byte-identical to the pre-#3653 verdict. Applies to the PEAK clause only (<c>AnomalyGate.Decide</c>).
    /// </remarks>
    /// <param name="k">The family's cutoff at the 4-hour reference window.</param>
    /// <param name="window">The analysis window's length.</param>
    internal static double NAwarePeakCutoff(double k, TimeSpan window)
    {
        if (window <= NAwareReferenceWindow)
            return k;

        var r = NAwareReferenceWindow.Ticks / (double)window.Ticks;
        var tailAtReference = NormalUpperTail(k);
        return InverseNormalCdf(1.0 - tailAtReference * r);
    }

    /// <summary>1 − Φ(x) — the standard normal's upper-tail probability, via <c>0.5 · erfc(x / √2)</c> so the
    /// small-tail case (large x, the only case this cutoff ever asks for) stays accurate instead of subtracting two
    /// numbers close to 1.</summary>
    private static double NormalUpperTail(double x) => 0.5 * Erfc(x / Math.Sqrt(2.0));

    /// <summary>The complementary error function, Cody's rational-Chebyshev approximation (Math. Comp. 23, 1969, constants from netlib.org/specfun/erf),
    /// accurate to about 18 significant digits. Only the JINT=1 (erfc) branch.</summary>
    private static double Erfc(double x)
    {
        var y = Math.Abs(x);

        if (y <= 0.46875)
        {
            // Fortran A(1..5)/B(1..4): XNUM = A(5)*YSQ; DO I=1,3 XNUM=(XNUM+A(I))*YSQ; RESULT = X*(XNUM+A(4))/(XDEN+B(4));
            // ERF(X) for |X| <= 0.46875, then ERFC = 1 - ERF.
            var ysq = y > 1.11e-16 ? y * y : 0.0;
            var xnum = ErfA[4] * ysq;
            var xden = ysq;
            for (var i = 0; i < 3; i++)
            {
                xnum = (xnum + ErfA[i]) * ysq;
                xden = (xden + ErfB[i]) * ysq;
            }
            var result = x * (xnum + ErfA[3]) / (xden + ErfB[3]);
            return 1.0 - result;
        }

        if (y <= 4.0)
        {
            // Fortran C(1..9)/D(1..8): XNUM = C(9)*Y; DO I=1,7 ...; RESULT = (XNUM+C(8))/(XDEN+D(8)).
            var xnum = ErfcC[8] * y;
            var xden = y;
            for (var i = 0; i < 7; i++)
            {
                xnum = (xnum + ErfcC[i]) * y;
                xden = (xden + ErfcD[i]) * y;
            }
            var result = (xnum + ErfcC[7]) / (xden + ErfcD[7]);
            var ysqTrunc = Math.Truncate(y * 16.0) / 16.0;
            var del = (y - ysqTrunc) * (y + ysqTrunc);
            result = Math.Exp(-ysqTrunc * ysqTrunc) * Math.Exp(-del) * result;
            return x < 0 ? 2.0 - result : result;
        }

        {
            // XBIG: erfc underflows to 0 (double precision) for y at or beyond this.
            if (y >= 26.543)
                return x < 0 ? 2.0 : 0.0;

            // Fortran P(1..6)/Q(1..5): XNUM = P(6)*YSQ; DO I=1,4 ...; RESULT = YSQ*(XNUM+P(5))/(XDEN+Q(5)); RESULT=(SQRPI-RESULT)/Y.
            var ysqInv = 1.0 / (y * y);
            var xnum = ErfcP[5] * ysqInv;
            var xden = ysqInv;
            for (var i = 0; i < 4; i++)
            {
                xnum = (xnum + ErfcP[i]) * ysqInv;
                xden = (xden + ErfcQ[i]) * ysqInv;
            }
            var partial = ysqInv * (xnum + ErfcP[4]) / (xden + ErfcQ[4]);
            var result = (SqrtPiInv - partial) / y;
            var ysqTrunc = Math.Truncate(y * 16.0) / 16.0;
            var del = (y - ysqTrunc) * (y + ysqTrunc);
            result = Math.Exp(-ysqTrunc * ysqTrunc) * Math.Exp(-del) * result;
            return x < 0 ? 2.0 - result : result;
        }
    }

    private const double SqrtPiInv = 5.6418958354775628695e-1;

    // Fortran DATA A/1..5/, B/1..4/ (erf, |x| <= 0.46875).
    private static readonly double[] ErfA = { 3.16112374387056560e0, 1.13864154151050156e2, 3.77485237685302021e2, 3.20937758913846947e3, 1.85777706184603153e-1 };
    private static readonly double[] ErfB = { 2.36012909523441209e1, 2.44024637934444173e2, 1.28261652607737228e3, 2.84423683343917062e3 };

    // Fortran DATA C/1..9/, D/1..8/ (erfc, 0.46875 < |x| <= 4.0).
    private static readonly double[] ErfcC = { 5.64188496988670089e-1, 8.88314979438837594e0, 6.61191906371416295e1, 2.98635138197400131e2, 8.81952221241769090e2, 1.71204761263407058e3, 2.05107837782607147e3, 1.23033935479799725e3, 2.15311535474403846e-8 };
    private static readonly double[] ErfcD = { 1.57449261107098347e1, 1.17693950891312499e2, 5.37181101862009858e2, 1.62138957456669019e3, 3.29079923573345963e3, 4.36261909014324716e3, 3.43936767414372164e3, 1.23033935480374942e3 };

    // Fortran DATA P/1..6/, Q/1..5/ (erfc, |x| > 4.0).
    private static readonly double[] ErfcP = { 3.05326634961232344e-1, 3.60344899949804439e-1, 1.25781726111229246e-1, 1.60837851487422766e-2, 6.58749161529837803e-4, 1.63153871373020978e-2 };
    private static readonly double[] ErfcQ = { 2.56852019228982242e0, 1.87295284992346047e0, 5.27905102951428412e-1, 6.05183413124413191e-2, 2.33520497626869185e-3 };

    /// <summary>
    /// #3653 A8 slice 1: the standard-normal inverse CDF (probit), Wichura's Algorithm AS 241, PPND16 (Appl. Statist. 37(3), 1988, 477-484), accurate to
    /// about 1 part in 10^16 over (0, 1). Internal so the unit tests can pin its accuracy directly.
    /// </summary>
    internal static double InverseNormalCdf(double p)
    {
        var q = p - 0.5;
        if (Math.Abs(q) <= 0.425)
        {
            var r = 0.180625 - q * q;
            var num = (((((((PpndA[7] * r + PpndA[6]) * r + PpndA[5]) * r + PpndA[4]) * r + PpndA[3]) * r + PpndA[2]) * r + PpndA[1]) * r + PpndA[0]);
            var den = (((((((PpndB[7] * r + PpndB[6]) * r + PpndB[5]) * r + PpndB[4]) * r + PpndB[3]) * r + PpndB[2]) * r + PpndB[1]) * r + 1.0);
            return q * num / den;
        }

        var rr = q < 0 ? p : 1.0 - p;
        if (rr <= 0.0)
            return q < 0 ? double.NegativeInfinity : double.PositiveInfinity;

        rr = Math.Sqrt(-Math.Log(rr));
        double ret;
        if (rr <= 5.0)
        {
            rr -= 1.6;
            var num = (((((((PpndC[7] * rr + PpndC[6]) * rr + PpndC[5]) * rr + PpndC[4]) * rr + PpndC[3]) * rr + PpndC[2]) * rr + PpndC[1]) * rr + PpndC[0]);
            var den = (((((((PpndD[7] * rr + PpndD[6]) * rr + PpndD[5]) * rr + PpndD[4]) * rr + PpndD[3]) * rr + PpndD[2]) * rr + PpndD[1]) * rr + 1.0);
            ret = num / den;
        }
        else
        {
            rr -= 5.0;
            var num = (((((((PpndE[7] * rr + PpndE[6]) * rr + PpndE[5]) * rr + PpndE[4]) * rr + PpndE[3]) * rr + PpndE[2]) * rr + PpndE[1]) * rr + PpndE[0]);
            var den = (((((((PpndF[7] * rr + PpndF[6]) * rr + PpndF[5]) * rr + PpndF[4]) * rr + PpndF[3]) * rr + PpndF[2]) * rr + PpndF[1]) * rr + 1.0);
            ret = num / den;
        }

        return q < 0 ? -ret : ret;
    }

    private static readonly double[] PpndA = { 3.3871328727963666080e0, 1.3314166789178437745e2, 1.9715909503065514427e3, 1.3731693765509461125e4, 4.5921953931549871457e4, 6.7265770927008700853e4, 3.3430575583588128105e4, 2.5090809287301226727e3 };
    private static readonly double[] PpndB = { 0.0, 4.2313330701600911252e1, 6.8718700749205790830e2, 5.3941960214247511077e3, 2.1213794301586595867e4, 3.9307895800092710610e4, 2.8729085735721942674e4, 5.2264952788528545610e3 };
    private static readonly double[] PpndC = { 1.42343711074968357734e0, 4.63033784615654529590e0, 5.76949722146069140550e0, 3.64784832476320460504e0, 1.27045825245236838258e0, 2.41780725177450611770e-1, 2.27238449892691845833e-2, 7.74545014278341407640e-4 };
    private static readonly double[] PpndD = { 0.0, 2.05319162663775882187e0, 1.67638483018380384940e0, 6.89767334985100004550e-1, 1.48103976427480074590e-1, 1.51986665636164571966e-2, 5.47593808499534494600e-4, 1.05075007164441684324e-9 };
    private static readonly double[] PpndE = { 6.65790464350110377720e0, 5.46378491116411436990e0, 1.78482653991729133580e0, 2.96560571828504891230e-1, 2.65321895265761230930e-2, 1.24266094738807843860e-3, 2.71155556874348757815e-5, 2.01033439929228813265e-7 };
    private static readonly double[] PpndF = { 0.0, 5.99832206555887937690e-1, 1.36929880922735805310e-1, 1.48753612908506148525e-2, 7.86869131145613259100e-4, 1.84631831751005468180e-5, 1.42151175831644588870e-7, 2.04426310338993978564e-15 };
}
