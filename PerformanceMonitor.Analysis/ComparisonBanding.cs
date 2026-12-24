/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The arithmetic behind <c>compare_analysis</c>'s verdicts (#3538), shared by Lite and Darling so both band a pair of windows
/// alike. It does not band on severity deltas: a saturating ladder can read a doubling as no change.
/// <list type="bullet">
///   <item><see cref="BandSourceBaseline"/>: a key with a trustworthy same-unit baseline, in robust sigmas.</item>
///   <item><see cref="BandSourceAbsolute"/>: every other key on both sides (<see cref="MinimumRelativeMove"/>, <see cref="MinimumLadderPosition"/>).</item>
///   <item><see cref="BandSourcePresence"/>: a one-sided key, except plan-cache identities (<see cref="IsPlanCacheIdentityKey"/>).</item>
/// </list>
/// <para>Each row has a physical-cause family (<see cref="FamilyFor"/>). The whole <c>RelationshipGraph</c> is not the family
/// relation, because its THREADPOOL bridge merges everything. This is not a statistical test.</para>
/// </summary>
public static class ComparisonBanding
{
    /// <summary>
    /// The baseline band: a delta within ±1 robust sigma of the hour's bucket is <c>stable</c>, meaning the server routinely moves
    /// that much. The anomaly cutoffs (<see cref="AnomalyThresholds.ModifiedZThresholdFor(string)"/>) are reported beside it as
    /// <c>beyond_anomaly_cutoff</c>. The per-sample sigma is conservative for a window average.
    /// </summary>
    public const double StableWithinRobustSigmas = 1.0;

    /// <summary>
    /// The absolute band's relative arm: the least move, as a share of the larger side. A materiality judgment (#3538),
    /// not a fleet measurement.
    /// </summary>
    public const double MinimumRelativeMove = 0.25;

    /// <summary>
    /// The absolute band's ladder arm: the larger side's base severity must reach this, so a move between negligible values
    /// (such as a doubling of a trace-level wait with a low bar) is no verdict.
    /// </summary>
    public const double MinimumLadderPosition = 0.25;

    public const string StatusWorse = "worse";
    public const string StatusBetter = "better";
    public const string StatusStable = "stable";
    /// <summary>#7458: a row from a comparison where one side was never collected. It keeps its values and says
    /// nothing about direction, because no verdict can rest on a window nobody observed.</summary>
    public const string StatusNotCompared = "not_compared";

    public const string BandSourceBaseline = "baseline";
    public const string BandSourceAbsolute = "absolute";
    public const string BandSourcePresence = "presence";
    public const string BandSourceNotCompared = "not_compared";

    public const string PresenceBoth = "both";
    public const string PresenceComparisonOnly = "comparison_only";
    public const string PresenceBaselineOnly = "baseline_only";

    /// <summary>The <c>BAD_ACTOR_&lt;query_hash&gt;</c> family: per-query identity, reported as churn.
    /// <para>Not <c>PG_BAD_ACTOR_</c> (#3542): the PostgreSQL queryid is stable within a major version, while a recompile can re-key
    /// SQL Server's <c>query_hash</c> inside one window, so the PostgreSQL keys take the presence path.</para></summary>
    public const string PlanCacheIdentityPrefix = "BAD_ACTOR_";

    /// <summary>
    /// The one sentence per band that the payload carries so a reader never has to infer the rule from
    /// the numbers. Written once, here, so both SKUs say it in the same words.
    /// </summary>
    public static object BandRulesPayload => new
    {
        baseline = $"delta_sigma is the reading's delta in robust-sigma units (MAD-based) of this server's own hour-of-day x day-of-week baseline for the comparison window's hour; stable within ±{StableWithinRobustSigmas:0.#}σ, worse/better beyond. Used only when that baseline is trustworthy (baseline_confidence > 0); beyond_anomaly_cutoff says whether the move also clears the anomaly detector's own cutoff for the metric. A fact the scorer grades and rates negligible (severity 0) in BOTH windows gets no verdict (status stable), the same negligible-move rule the absolute band applies: delta_sigma and beyond_anomaly_cutoff stay on the row so the move is still visible, and the row is not counted in worse / better or in families_worse / families_better. A context fact the scorer never grades (SESSION_STATS, PG_TPS, PG_WAL_VOLUME_SHIFT) is banded on its baseline alone. A row banded on a reading other than the baseline_value / comparison_value it shows (PG_CONNECTION_SATURATION: peak sessions; PG_WAL_VOLUME_SHIFT: peak bytes per second) carries that reading for both windows in baseline_banded_value / comparison_banded_value, with banded_metric and banded_unit, and its verdict follows those readings, not the shown values.",
        absolute = $"no per-key dispersion is stored, so a status changes only when BOTH the value moved at least {PercentText.Of(MinimumRelativeMove)} of the larger side (relative_move) AND the larger side sits at least {MinimumLadderPosition:0.##} up the key's own base-severity ladder (ladder_position): a move between two values the scorer grades as negligible is not a verdict.",
        presence = $"a key present in one window only is a new or resolved issue only when its base severity reaches {MinimumLadderPosition:0.##}; a noise-level appearance or disappearance is stable. BAD_ACTOR_* keys never take this path: their appearance is plan-cache identity churn, reported under plan_cache_churn and excluded from new_issues / resolved_issues."
    };

    /// <summary>
    /// The stored baseline metric a fact key's <see cref="Fact.Value"/> is measured in, or null when none shares the unit. An
    /// unmapped key is banded <c>absolute</c> even when its detector speaks in sigmas (#6696, #3691).
    /// <para><c>PG_TPS</c> needs its mapping because its base severity is 0, so the ladder arm can never move it.
    /// <c>PG_DEADLOCK_RATE</c>'s sigma is 0 on a healthy server, so it takes the absolute rule. <c>PG_CONNECTION_SATURATION</c>
    /// and <c>PG_WAL_VOLUME_SHIFT</c> are banded on peak metadata (<see cref="BaselinedValueFor"/>).</para>
    /// </summary>
    public static string? BaselinedMetricFor(string key) =>
        BaselinedKeyTable.MetricByKey.GetValueOrDefault(key);

    /// <summary>#10454: one fact key that has a baseline, the baseline metric it is banded against, and the engine whose key it is.</summary>
    public sealed record BaselinedKey(string Key, string Metric, bool PostgresTarget);

    /// <summary>
    /// #10454: every fact key that has a baseline, the one table <see cref="BaselinedMetricFor"/> and
    /// <see cref="BaselinedMetricsFor"/> both read, so a mapped key's metric is also looked up by an on-demand comparison.
    /// </summary>
    public static IReadOnlyList<BaselinedKey> BaselinedKeys => BaselinedKeyTable.Rows;

    /// <summary>The table behind <see cref=BaselinedKeys/>, in its own type so it is built on first use whatever the order of this class's other static fields.</summary>
    private static class BaselinedKeyTable
    {
        internal static readonly BaselinedKey[] Rows =
        [
            new("CPU_SQL_PERCENT", MetricNames.Cpu, PostgresTarget: false),
            new("CPU_SPIKE", MetricNames.Cpu, PostgresTarget: false),
            new("IO_READ_LATENCY_MS", MetricNames.IoLatency, PostgresTarget: false),
            new("IO_WRITE_LATENCY_MS", MetricNames.IoWriteLatency, PostgresTarget: false),
            new("SESSION_STATS", MetricNames.SessionCount, PostgresTarget: false),
            new(PgTargetFactKeys.Tps, MetricNames.PgTps, PostgresTarget: true),
            new(PgTargetFactKeys.ConnectionSaturation, MetricNames.PgSessionCount, PostgresTarget: true),
            new(PgTargetFactKeys.DeadlockRate, MetricNames.PgDeadlockRate, PostgresTarget: true),
            new(PgTargetFactKeys.CpuPercent, MetricNames.PgCpu, PostgresTarget: true),
            new(PgTargetFactKeys.IoReadLatencyMs, MetricNames.PgIoReadLatency, PostgresTarget: true),
            new(PgTargetFactKeys.ReplicationLag, MetricNames.PgReplayLagBytes, PostgresTarget: true),
            new(PgTargetFactKeys.WalVolumeShift, MetricNames.PgWalBytesPerSec, PostgresTarget: true)
        ];

        internal static readonly Dictionary<string, string> MetricByKey =
            Rows.ToDictionary(r => r.Key, r => r.Metric, StringComparer.Ordinal);
    }

    /// <summary>
    /// The metadata key the PostgreSQL sessions collector writes the peak <c>numbackends</c> sum under, the reading
    /// <c>pg_session_count</c> buckets. The capture peak is another instrument and is never banded.
    /// </summary>
    private const string PgSessionPeakCountKey = PgTargetScorer.PeakNumbackendsKey;

    /// <summary>
    /// The metadata key for the PostgreSQL write collector's peak WAL rate, a literal like <see cref="PgSessionPeakCountKey"/>.
    /// Absent on the fact's <c>unavailable</c> shape, which keeps that shape off the sigma path.
    /// </summary>
    private const string PgWalPeakBytesPerSecKey = "peak_wal_bytes_per_sec";

    /// <summary>
    /// The reading of <paramref name="fact"/> in its baseline metric's unit, or null when it cannot be sigma-banded.
    /// <c>PG_CPU_PERCENT</c> needs <c>capacity_measured = 1</c>: raw <c>cpu_percent</c> is percent of the currently allocated
    /// capacity (#3281) while the bucket is percent of the configured ceiling.
    /// </summary>
    public static double? BaselinedValueFor(Fact fact) => fact.Key switch
    {
        PgTargetFactKeys.ConnectionSaturation =>
            fact.Metadata.TryGetValue(PgSessionPeakCountKey, out var peak) ? peak : null,
        PgTargetFactKeys.CpuPercent =>
            fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuCapacityMeasuredKey) >= 1 ? fact.Value : null,
        PgTargetFactKeys.IoReadLatencyMs =>
            fact.Metadata.GetValueOrDefault(PgTargetScorer.IoLatencyMeasuredKey) >= 1
                && fact.Metadata.GetValueOrDefault(PgTargetScorer.IoInsufficientOpsKey) < 1
                ? fact.Value : null,
        PgTargetFactKeys.WalVolumeShift =>
            fact.Metadata.TryGetValue(PgWalPeakBytesPerSecKey, out var walPeak) ? walPeak : null,
        _ => fact.Value
    };

    /// <summary>#8574: the name and unit of the reading a row is banded on when that reading is not the fact's shown value.</summary>
    public sealed record BandedReading(string Metric, string Unit);

    /// <summary>
    /// #8574: names the reading <see cref="BaselinedValueFor"/> substitutes for <see cref="Fact.Value"/>, or null. A verdict
    /// resting on a number the reply does not carry reads as a contradiction.
    /// </summary>
    public static BandedReading? BandedReadingFor(string key) => key switch
    {
        PgTargetFactKeys.ConnectionSaturation => new BandedReading(PgSessionPeakCountKey, "sessions"),
        PgTargetFactKeys.WalVolumeShift => new BandedReading(PgWalPeakBytesPerSecKey, "bytes_per_second"),
        _ => null
    };

    /// <summary>
    /// The distinct baseline metrics the caller must look up for this pair of fact lists, only those some present key is
    /// measured in, so a comparison with no CPU fact costs no CPU baseline read.
    /// </summary>
    public static IReadOnlyList<string> DispersionMetricsFor(IEnumerable<Fact> baselineFacts, IEnumerable<Fact> comparisonFacts) =>
        baselineFacts.Concat(comparisonFacts)
            .Select(f => BaselinedMetricFor(f.Key))
            .Where(m => m is not null)
            .Select(m => m!)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(m => m, StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// #10454: every baseline metric <see cref="BaselinedKeys"/> names for one engine. An on-demand comparison starts these
    /// lookups before its facts exist, and <see cref="DispersionMetricsFor"/> later picks the ones needed.
    /// </summary>
    public static IReadOnlyList<string> BaselinedMetricsFor(bool postgresTarget) =>
        BaselinedKeyTable.Rows
            .Where(r => r.PostgresTarget == postgresTarget)
            .Select(r => r.Metric)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(m => m, StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// #10454: <see cref="BandRulesPayload"/> itself (byte-identical) when every needed baseline was read in time, else with
    /// <c>baselines_left_out</c> appended. Those keys are banded by the absolute rule.
    /// </summary>
    public static object BandRulesPayloadFor(IReadOnlyList<string> baselinesLeftOut, TimeSpan? budget, JsonSerializerOptions options)
    {
        if (baselinesLeftOut is null || baselinesLeftOut.Count == 0)
            return BandRulesPayload;

        var rules = JsonSerializer.SerializeToNode(BandRulesPayload, options)!.AsObject();
        var seconds = Math.Round((budget ?? FamilyTimeBudget.OnDemand).TotalSeconds, 1);
        rules["baselines_left_out"] = new JsonArray(baselinesLeftOut.Select(metric => (JsonNode)new JsonObject
        {
            ["metric"] = metric,
            ["reason"] = FamilyTimeBudget.Reason,
            ["budget_seconds"] = seconds,
            ["note"] = $"this metric's baseline read had not finished {seconds.ToString("0.#", CultureInfo.InvariantCulture)} s after the call started, so every key measured in it is banded by the absolute rule (band_source absolute). The read goes on after this answer, and a call made once it has finished bands those keys by sigma."
        }).ToArray());
        return rules;
    }

    /// <summary>
    /// The key is a plan-cache identity: present in one window only means the cache held a different plan, not that a problem
    /// began or ended. Reported as <c>plan_cache_churn</c>.
    /// </summary>
    public static bool IsPlanCacheIdentityKey(string key) =>
        key.StartsWith(PlanCacheIdentityPrefix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// <c>DISK_SPACE</c> is the free fraction, so lower is worse. The base-severity delta carries the inversion, so this set
    /// matters only when both sides sit on the same saturated rung.
    /// </summary>
    private static readonly HashSet<string> HigherIsBetterKeys = new(StringComparer.Ordinal) { "DISK_SPACE" };

    /// <summary>
    /// The physical-cause family of a fact key, named after the <c>RelationshipGraph</c> edge category where one exists.
    /// A key with no family is its own, so every row has one.
    /// </summary>
    public static string FamilyFor(string key)
    {
        if (IsPlanCacheIdentityKey(key))
            return "bad_actor";

        var grouped = FactCollectorHelpers.WaitFamilyKey(key);
        return grouped switch
        {
            // AnomalyIncidentReconciler: ANOMALY_CPU_SPIKE → CPU_SQL_PERCENT | CPU_SPIKE. Graph cpu_pressure:
            // CPU_SQL_PERCENT ↔ SOS_SCHEDULER_YIELD; RUNNABLE_TASKS is the scheduler-queue reading of the same.
            "CPU_SQL_PERCENT" or "CPU_SPIKE" or "SOS_SCHEDULER_YIELD" or "RUNNABLE_TASKS" => "cpu_pressure",
            // Graph parallelism / query_performance: QUERY_HIGH_DOP → CXPACKET.
            "CXPACKET" or "QUERY_HIGH_DOP" => "parallelism",
            // Reconciler: ANOMALY_READ_LATENCY → IO_READ_LATENCY_MS. Graph io_pressure / memory_pressure:
            // IO_READ_LATENCY_MS ↔ PAGEIOLATCH_SH, PAGEIOLATCH_EX → IO_READ_LATENCY_MS. One stall, one row.
            "IO_READ_LATENCY_MS" or "PAGEIOLATCH_SH" or "PAGEIOLATCH_EX" => "io_pressure",
            // Reconciler: ANOMALY_WRITE_LATENCY → IO_WRITE_LATENCY_MS. Graph log_io: WRITELOG ↔
            // IO_WRITE_LATENCY_MS, HADR_SYNC_COMMIT ↔ WRITELOG.
            "IO_WRITE_LATENCY_MS" or "WRITELOG" or "HADR_SYNC_COMMIT" => "log_io",
            // Reconciler: ANOMALY_MEMORY_PRESSURE → RESOURCE_SEMAPHORE. Graph memory_grants:
            // RESOURCE_SEMAPHORE ↔ MEMORY_GRANT_PENDING → QUERY_SPILLS; RS_QUERY_COMPILE is the compile gateway.
            "RESOURCE_SEMAPHORE" or "RESOURCE_SEMAPHORE_QUERY_COMPILE" or "MEMORY_GRANT_PENDING" or "QUERY_SPILLS" => "memory_grants",
            // Reconciler: ANOMALY_BLOCKING_SPIKE → BLOCKING_EVENTS. Graph lock_contention / blocking:
            // LCK ↔ BLOCKING_EVENTS ↔ BLOCKING_CHAIN; the ungrouped lock modes (S/IS, range, schema) are the
            // same physical queue with a different reason. DEADLOCKS stays its own family, as the
            // reconciler keeps ANOMALY_DEADLOCK_SPIKE apart from the blocking family.
            "LCK" or "LCK_M_S" or "LCK_M_IS" or "SCH_M" or "BLOCKING_EVENTS" or "BLOCKING_CHAIN" => "lock_contention",
            _ when grouped.StartsWith("LCK_M_RS_", StringComparison.Ordinal)
                || grouped.StartsWith("LCK_M_RIn_", StringComparison.Ordinal)
                || grouped.StartsWith("LCK_M_RX_", StringComparison.Ordinal) => "lock_contention",
            "DEADLOCKS" => "deadlocking",
            // Graph latch_contention: LATCH_EX → TEMPDB_USAGE / CXPACKET; PAGELATCH_UP is the tempdb
            // allocation latch. TEMPDB_USAGE itself is a space reading and stays its own family.
            "LATCH_EX" or "LATCH_SH" or "PAGELATCH_UP" => "latch_contention",
            _ => grouped
        };
    }

    /// <summary>
    /// Bands every key of the two scored fact lists. A metric absent from <paramref name="dispersionByMetric"/>, or with an
    /// untrustworthy bucket, sends its keys to the absolute rule. <paramref name="coverageCaveat"/> (a window not fully observed,
    /// #3538) flags every verdict row.
    /// </summary>
    public static ComparisonResult Compare(
        IReadOnlyList<Fact> baselineFacts,
        IReadOnlyList<Fact> comparisonFacts,
        IReadOnlyDictionary<string, BaselineBucket> dispersionByMetric,
        bool coverageCaveat,
        bool notCompared = false)
    {
        var baselineByKey = baselineFacts.ToFactLookup();
        var comparisonByKey = comparisonFacts.ToFactLookup();
        var allKeys = baselineByKey.Keys.Union(comparisonByKey.Keys, StringComparer.Ordinal)
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToList();

        var rows = new List<ComparisonRow>(allKeys.Count);
        var appeared = new List<ChurnEntry>();
        var disappeared = new List<ChurnEntry>();
        var churnSuppressed = 0;

        foreach (var key in allKeys)
        {
            var baseline = baselineByKey.GetValueOrDefault(key);
            var comparison = comparisonByKey.GetValueOrDefault(key);

            if (baseline is null || comparison is null)
            {
                var present = (baseline ?? comparison)!;
                if (IsPlanCacheIdentityKey(key))
                {
                    var entry = new ChurnEntry(key, present.DatabaseName, Math.Round(present.Value, 6), Math.Round(present.Severity, 4));
                    (comparison is not null ? appeared : disappeared).Add(entry);
                    continue;
                }

                rows.Add(BandOneSided(key, baseline, comparison, coverageCaveat));
                continue;
            }

            var metric = BaselinedMetricFor(key);
            var bucket = metric is not null ? dispersionByMetric.GetValueOrDefault(metric) : null;
            /* Both sides must offer a reading in the bucket's unit (BaselinedValueFor) — a PostgreSQL
               saturation fact without its peak count, a CPU fact holding the raw percent, an unavailable
               I/O or WAL fact, is not one. */
            rows.Add(bucket is { IsTrustworthy: true } && bucket.EffectiveRobustSigma > 0
                     && BaselinedValueFor(baseline) is { } baselineReading
                     && BaselinedValueFor(comparison) is { } comparisonReading
                ? BandBySigma(key, baseline, comparison, baselineReading, comparisonReading, metric!, bucket, coverageCaveat)
                : BandByLadder(key, baseline, comparison, coverageCaveat));
        }

        /* Worse rows first, then better, then stable; the larger relative move first within each
           group, then the key — a scale-free order in which a regression always outranks an
           improvement. Direction before magnitude matters for the family rollup below: a family whose
           BLOCKING_EVENTS fell 60% while its LCK_M_S rose 30% has a real regression in it, and ordering by
           magnitude alone would have made the improvement its worst member and dropped the family from
           families_worse. The old payload ordered by |severity_delta|, which put a saturated ladder's
           doubling last and a trace's formula slope first. */
        /* #7458: a side the collector never observed has nothing to compare against, so every key present on only
           one side is "new" or "resolved" purely because the other window is empty, and a key present on both
           (a setting carried with no samples) is banded against a baseline that holds no measurement. No row
           keeps a direction. The values stay, because a setting's current value is still true. Plan-cache churn
           is the same artifact, so it reports nothing. */
        if (notCompared)
        {
            rows = rows.Select(r => r.AsNotCompared()).ToList();
            /* The churn is not reported, but it WAS collected: the reply must not become "no facts in either
               window" because the only facts were plan-cache identities (ComparisonResult.IsEmpty). */
            churnSuppressed = appeared.Count + disappeared.Count;
            appeared.Clear();
            disappeared.Clear();
        }

        rows = rows
            .OrderBy(r => StatusRank(r.Status))
            .ThenByDescending(r => r.RelativeMove ?? 0)
            .ThenBy(r => r.Key, StringComparer.Ordinal)
            .ToList();

        var families = rows
            .GroupBy(r => r.Family, StringComparer.Ordinal)
            .Select(g =>
            {
                var members = g.ToList(); // in verdict order (worse > better > stable, then move), so First() is the worst member
                var worst = members[0];
                return new ComparisonFamily(
                    g.Key,
                    worst.Status,
                    worst.Key,
                    members.Select(m => m.Key).ToList(),
                    members.Count(m => m.Status == StatusWorse),
                    members.Count(m => m.Status == StatusBetter),
                    members.Count(m => m.Status == StatusStable),
                    coverageCaveat,
                    members.Count(m => m.Status == StatusNotCompared),
                    worst.Status == StatusStable && members.All(IsZeroSeverity));
            })
            .OrderBy(f => StatusRank(f.Status))
            .ThenByDescending(f => rows.First(r => r.Key == f.WorstKey).RelativeMove ?? 0)
            .ThenBy(f => f.Family, StringComparer.Ordinal)
            .ToList();

        /* #11221: a key seen on one side only with severity 0 on that side is a presence fact with nothing to say. Presence rows
           carry RelativeMove 1.0, so they led the stable group and filled the answer's budget ahead of real stable rows. They
           move to the end (OrderBy is stable, so every other row keeps its place). Done after the family rollup, so a family's
           worst_key and the family order are what they were. A not-compared reply stays in key order. */
        if (!notCompared)
            rows = rows.OrderBy(r => IsNegligiblePresenceRow(r) ? 1 : 0).ToList();

        var presentInBoth = allKeys.Count(k => IsPlanCacheIdentityKey(k) && baselineByKey.ContainsKey(k) && comparisonByKey.ContainsKey(k));

        return new ComparisonResult(
            rows,
            families,
            new PlanCacheChurn(appeared, disappeared, presentInBoth, IsPostgresTargetFactSet(baselineFacts, comparisonFacts)),
            coverageCaveat,
            notCompared,
            churnSuppressed);
    }

    /// <summary>#11475: the key's graded severity, the larger of its two sides (a side that is absent counts as 0).</summary>
    internal static double GradedSeverityOf(ComparisonRow r) => Math.Max(r.BaselineSeverity ?? 0, r.ComparisonSeverity ?? 0);

    /// <summary>#11221: neither side's severity registers (a side that is absent counts as 0).</summary>
    internal static bool IsZeroSeverity(ComparisonRow r) =>
        r.Status == StatusStable && (r.BaselineSeverity ?? 0) == 0 && (r.ComparisonSeverity ?? 0) == 0;

    /// <summary>#11221: a stable key present in one window only, with severity 0. These rank after every other fact row.</summary>
    internal static bool IsNegligiblePresenceRow(ComparisonRow r) => r.Presence != PresenceBoth && IsZeroSeverity(r);

    /// <summary>
    /// Whether the facts came from a PostgreSQL target, read off any <see cref="PgTargetSources.Prefix"/> source. The coverage
    /// witness is filtered out before the comparison, so a SQL Server window never has a <c>pg_</c> fact.
    /// </summary>
    private static bool IsPostgresTargetFactSet(IEnumerable<Fact> baselineFacts, IEnumerable<Fact> comparisonFacts) =>
        baselineFacts.Concat(comparisonFacts).Any(f => f.Source.StartsWith(PgTargetSources.Prefix, StringComparison.Ordinal));

    /// <summary>
    /// #6305: a move within this fraction of the bucket's mean is no move. The 1%-of-median floor of
    /// <see cref="BaselineBucket.EffectiveRobustSigma"/> still lets a near-flat bucket turn a small move into many sigmas.
    /// </summary>
    public const double NoiseFloorFractionOfMean = 0.05;

    /// <summary>
    /// #6305: the smallest move, in sessions, a session-count reading may call a move. The sigma is never narrower than this,
    /// because one session either way is the count's own granularity, not a change in load.
    /// </summary>
    public const double CountMeasureNoiseFloorUnits = 2.0;

    /// <summary>The sigma the band divides by, with the noise floors applied (#6305).</summary>
    internal static double NoiseFlooredSigma(string metric, BaselineBucket bucket)
    {
        var sigma = Math.Max(bucket.EffectiveRobustSigma, Math.Abs(bucket.Mean) * NoiseFloorFractionOfMean);
        return metric is MetricNames.SessionCount or MetricNames.PgSessionCount
            ? Math.Max(sigma, CountMeasureNoiseFloorUnits)
            : sigma;
    }

    private static ComparisonRow BandBySigma(string key, Fact baseline, Fact comparison, double baselineReading, double comparisonReading, string metric, BaselineBucket bucket, bool coverageCaveat)
    {
        /* value_delta stays in the fact's own unit (for PG_CONNECTION_SATURATION, the fraction; for
           PG_WAL_VOLUME_SHIFT, the mean rate); the band is decided on the readings in the bucket's unit, which
           are the values themselves for every other key. */
        var valueDelta = comparison.Value - baseline.Value;
        var readingDelta = comparisonReading - baselineReading;
        var sigma = NoiseFlooredSigma(metric, bucket);
        var rawDeltaSigma = readingDelta / sigma;
        /* Display-capped like the detectors' deviation_sigma (#1486): the band is decided on the raw
           value, the payload never renders a collapsed-variance thousand-sigma. */
        var deltaSigma = Math.Clamp(rawDeltaSigma, -AnomalyThresholds.SigmaDisplayCap, AnomalyThresholds.SigmaDisplayCap);
        var moved = Math.Abs(rawDeltaSigma) > StableWithinRobustSigmas;
        /* Every baselined key is higher-is-worse (CPU %, read latency, connections, deadlocks per hour). PG_TPS
           is read the way its anomaly detector reads it — the high side is the flagged one: more transactions
           than this server carries at this hour is more load, and the row says so as `worse` so a 6× surge
           counts as a regression in the family rollup rather than vanishing into `stable`. A throughput FALL
           therefore reads `better`, which is the same one-sided limit the detector has (it does not fire on a
           collapse either); a reader is given the values and the sigma to see it, and the two-sided reading is
           a v3 item on #3691, not something to fake here by inverting a key whose fall can be either an outage
           or a quiet hour. */
        /* #8574: a move between two values the scorer GRADES and rates severity 0 on both sides is not a verdict, the
           absolute band's negligible-move rule: a connection-saturation fraction under its bar in both windows is
           not a "worse" family. The row keeps delta_sigma and beyond_anomaly_cutoff so the move stays visible. A fact
           the scorer never grades (SESSION_STATS, PG_TPS, PG_WAL_VOLUME_SHIFT) is at severity 0 because it is
           context, not because it was judged negligible, so the baseline stays its only band (#3691). */
        var negligible = baseline.Severity <= 0 && comparison.Severity <= 0
            && FactScorer.IsGraded(baseline) && FactScorer.IsGraded(comparison);
        var status = !moved || negligible ? StatusStable : readingDelta > 0 ? StatusWorse : StatusBetter;
        var banded = BandedReadingFor(key);

        return new ComparisonRow
        {
            Key = key,
            Source = baseline.Source,
            Family = FamilyFor(key),
            Presence = PresenceBoth,
            BaselineValue = Math.Round(baseline.Value, 6),
            ComparisonValue = Math.Round(comparison.Value, 6),
            BaselineSeverity = Math.Round(baseline.Severity, 4),
            ComparisonSeverity = Math.Round(comparison.Severity, 4),
            SeverityDelta = Math.Round(comparison.Severity - baseline.Severity, 4),
            ValueDelta = Math.Round(valueDelta, 6),
            RelativeMove = Math.Round(RelativeMove(baseline.Value, comparison.Value), 4),
            LadderPosition = Math.Round(Math.Max(baseline.BaseSeverity, comparison.BaseSeverity), 4),
            Status = status,
            BandSource = BandSourceBaseline,
            DeltaSigma = Math.Round(deltaSigma, 2),
            BaselineSigma = Math.Round(sigma, 4),
            BaselineMedian = Math.Round(bucket.Median, 4),
            BaselineConfidence = Math.Round(bucket.Confidence, 2),
            BaselineTier = bucket.Tier.ToString(),
            BaselineMetric = metric,
            BaselineBandedValue = banded is null ? null : Math.Round(baselineReading, 6),
            ComparisonBandedValue = banded is null ? null : Math.Round(comparisonReading, 6),
            BandedMetric = banded?.Metric,
            BandedUnit = banded?.Unit,
            BeyondAnomalyCutoff = Math.Abs(rawDeltaSigma) >= AnomalyThresholds.ModifiedZThresholdFor(metric),
            CoverageCaveat = coverageCaveat
        };
    }

    private static ComparisonRow BandByLadder(string key, Fact baseline, Fact comparison, bool coverageCaveat)
    {
        var valueDelta = comparison.Value - baseline.Value;
        var relativeMove = RelativeMove(baseline.Value, comparison.Value);
        var ladderPosition = Math.Max(baseline.BaseSeverity, comparison.BaseSeverity);
        var moved = relativeMove >= MinimumRelativeMove && ladderPosition >= MinimumLadderPosition;

        return new ComparisonRow
        {
            Key = key,
            Source = baseline.Source,
            Family = FamilyFor(key),
            Presence = PresenceBoth,
            BaselineValue = Math.Round(baseline.Value, 6),
            ComparisonValue = Math.Round(comparison.Value, 6),
            BaselineSeverity = Math.Round(baseline.Severity, 4),
            ComparisonSeverity = Math.Round(comparison.Severity, 4),
            SeverityDelta = Math.Round(comparison.Severity - baseline.Severity, 4),
            ValueDelta = Math.Round(valueDelta, 6),
            RelativeMove = Math.Round(relativeMove, 4),
            LadderPosition = Math.Round(ladderPosition, 4),
            Status = !moved ? StatusStable : Direction(key, baseline, comparison),
            BandSource = BandSourceAbsolute,
            BaselineMetric = BaselinedMetricFor(key),
            CoverageCaveat = coverageCaveat
        };
    }

    private static ComparisonRow BandOneSided(string key, Fact? baseline, Fact? comparison, bool coverageCaveat)
    {
        var present = (baseline ?? comparison)!;
        var isNew = comparison is not null;
        var registers = present.BaseSeverity >= MinimumLadderPosition;

        return new ComparisonRow
        {
            Key = key,
            Source = present.Source,
            Family = FamilyFor(key),
            Presence = isNew ? PresenceComparisonOnly : PresenceBaselineOnly,
            BaselineValue = baseline is null ? null : Math.Round(baseline.Value, 6),
            ComparisonValue = comparison is null ? null : Math.Round(comparison.Value, 6),
            BaselineSeverity = baseline is null ? null : Math.Round(baseline.Severity, 4),
            ComparisonSeverity = comparison is null ? null : Math.Round(comparison.Severity, 4),
            SeverityDelta = Math.Round((comparison?.Severity ?? 0) - (baseline?.Severity ?? 0), 4),
            ValueDelta = null,
            /* A side with nothing to compare against is a whole move for ordering purposes. */
            RelativeMove = 1.0,
            LadderPosition = Math.Round(present.BaseSeverity, 4),
            Status = !registers ? StatusStable : isNew ? StatusWorse : StatusBetter,
            BandSource = BandSourcePresence,
            BaselineMetric = BaselinedMetricFor(key),
            CoverageCaveat = coverageCaveat
        };
    }

    /// <summary>The verdict order: a regression outranks an improvement outranks no change.</summary>
    private static int StatusRank(string status) => status switch
    {
        StatusWorse => 0,
        StatusBetter => 1,
        _ => 2
    };

    /// <summary>|b − a| over the larger magnitude; 0 when both are 0.</summary>
    private static double RelativeMove(double a, double b)
    {
        var larger = Math.Max(Math.Abs(a), Math.Abs(b));
        return larger > 0 ? Math.Abs(b - a) / larger : 0.0;
    }

    /// <summary>
    /// Direction of a two-sided absolute-banded move: a non-zero base-severity delta decides, since the scorer knows each ladder's
    /// direction. On the same saturated rung the value decides, inverted for the free-space key.
    /// </summary>
    private static string Direction(string key, Fact baseline, Fact comparison)
    {
        var baseDelta = comparison.BaseSeverity - baseline.BaseSeverity;
        if (baseDelta != 0)
            return baseDelta > 0 ? StatusWorse : StatusBetter;

        var valueDelta = comparison.Value - baseline.Value;
        var higherIsWorse = !HigherIsBetterKeys.Contains(key);
        return (valueDelta > 0) == higherIsWorse ? StatusWorse : StatusBetter;
    }
}

/// <summary>One compared key. Serialized by <see cref="ToPayload"/> so both SKUs emit the same shape.</summary>
public sealed class ComparisonRow
{
    public required string Key { get; init; }
    public required string Source { get; init; }
    public required string Family { get; init; }
    public required string Presence { get; init; }
    public double? BaselineValue { get; init; }
    public double? ComparisonValue { get; init; }
    public double? BaselineSeverity { get; init; }
    public double? ComparisonSeverity { get; init; }
    /// <summary>Kept from the pre-#3538 payload for continuity; it no longer decides the band.</summary>
    public double SeverityDelta { get; init; }
    public double? ValueDelta { get; init; }
    public double? RelativeMove { get; init; }
    public double LadderPosition { get; init; }
    public required string Status { get; init; }
    public required string BandSource { get; init; }
    public double? DeltaSigma { get; init; }
    public double? BaselineSigma { get; init; }
    public double? BaselineMedian { get; init; }
    public double? BaselineConfidence { get; init; }
    public string? BaselineTier { get; init; }
    public string? BaselineMetric { get; init; }
    /// <summary>#8574: the readings the row was banded on, set only when that is not the value the row shows
    /// (<see cref="ComparisonBanding.BandedReadingFor"/>). Null on every other row, which then serializes with no
    /// banded_* field.</summary>
    public double? BaselineBandedValue { get; init; }
    public double? ComparisonBandedValue { get; init; }
    public string? BandedMetric { get; init; }
    public string? BandedUnit { get; init; }
    public bool? BeyondAnomalyCutoff { get; init; }
    public bool CoverageCaveat { get; init; }

    /// <summary>
    /// #7458: this row with no verdict. Values, severities and presence stay. Everything a band decided (status, move size,
    /// sigma, the baseline's reading) goes, because the band compared against a window nobody collected.
    /// </summary>
    public ComparisonRow AsNotCompared() => new()
    {
        Key = Key,
        Source = Source,
        Family = Family,
        Presence = Presence,
        BaselineValue = BaselineValue,
        ComparisonValue = ComparisonValue,
        BaselineSeverity = BaselineSeverity,
        ComparisonSeverity = ComparisonSeverity,
        SeverityDelta = SeverityDelta,
        ValueDelta = ValueDelta,
        LadderPosition = LadderPosition,
        Status = ComparisonBanding.StatusNotCompared,
        BandSource = ComparisonBanding.BandSourceNotCompared,
        CoverageCaveat = CoverageCaveat
    };

    public object ToPayload() => BandedMetric is null ? BaseShapePayload() : new
    {
        key = Key,
        source = Source,
        family = Family,
        presence = Presence,
        baseline_value = BaselineValue,
        comparison_value = ComparisonValue,
        baseline_severity = BaselineSeverity,
        comparison_severity = ComparisonSeverity,
        severity_delta = SeverityDelta,
        value_delta = ValueDelta,
        relative_move = RelativeMove,
        ladder_position = LadderPosition,
        status = Status,
        band_source = BandSource,
        delta_sigma = DeltaSigma,
        baseline_sigma = BaselineSigma,
        baseline_median = BaselineMedian,
        baseline_confidence = BaselineConfidence,
        baseline_tier = BaselineTier,
        baseline_metric = BaselineMetric,
        baseline_banded_value = BaselineBandedValue,
        comparison_banded_value = ComparisonBandedValue,
        banded_metric = BandedMetric,
        banded_unit = BandedUnit,
        beyond_anomaly_cutoff = BeyondAnomalyCutoff,
        coverage_caveat = CoverageCaveat
    };

    /// <summary>The row's shape when it is banded on the value it shows: unchanged since before #8574.</summary>
    private object BaseShapePayload() => new
    {
        key = Key,
        source = Source,
        family = Family,
        presence = Presence,
        baseline_value = BaselineValue,
        comparison_value = ComparisonValue,
        baseline_severity = BaselineSeverity,
        comparison_severity = ComparisonSeverity,
        severity_delta = SeverityDelta,
        value_delta = ValueDelta,
        relative_move = RelativeMove,
        ladder_position = LadderPosition,
        status = Status,
        band_source = BandSource,
        delta_sigma = DeltaSigma,
        baseline_sigma = BaselineSigma,
        baseline_median = BaselineMedian,
        baseline_confidence = BaselineConfidence,
        baseline_tier = BaselineTier,
        baseline_metric = BaselineMetric,
        beyond_anomaly_cutoff = BeyondAnomalyCutoff,
        coverage_caveat = CoverageCaveat
    };
}

/// <summary>One physical cause: its worst member and every member key, so one I/O stall is one row.</summary>
public sealed record ComparisonFamily(
    string Family,
    string Status,
    string WorstKey,
    IReadOnlyList<string> Members,
    int Worse,
    int Better,
    int Stable,
    bool CoverageCaveat,
    int NotCompared = 0,
    bool ZeroSeverity = false)
{
    public object ToPayload() => new
    {
        family = Family,
        status = Status,
        worst_key = WorstKey,
        members = Members,
        worse = Worse,
        better = Better,
        stable = Stable,
        not_compared = NotCompared,
        coverage_caveat = CoverageCaveat
    };
}

/// <summary>A <c>BAD_ACTOR_*</c> key seen on one side only, with the side's reading.</summary>
public sealed record ChurnEntry(string Key, string? DatabaseName, double Value, double Severity)
{
    public object ToPayload() => new { key = Key, database = DatabaseName, value = Value, severity = Severity };
}

/// <summary>Plan-cache identity churn: what the top-5 cut held on one side and not the other.
/// <para><paramref name="PostgresTarget"/> (#3691) picks the note: the PostgreSQL counters are 0 by construction, and the
/// SQL Server sentence would describe keys that payload does not have.</para></summary>
public sealed record PlanCacheChurn(IReadOnlyList<ChurnEntry> Appeared, IReadOnlyList<ChurnEntry> Disappeared, int PresentInBoth, bool PostgresTarget = false)
{
    public const string SqlServerNote = "BAD_ACTOR_<hash> keys are plan-cache identities: a hash present in one window only means the cache held a different plan for the top-5 cut, not that a problem began or ended. Not counted in new_issues / resolved_issues.";

    public const string PostgresNote = "PG_BAD_ACTOR_<queryid> keys are statement identities from pg_stat_statements (queryid is stable for the life of a PostgreSQL major), not plan-cache identities: no churn arithmetic runs for a PostgreSQL target and these lists are empty by construction. A statement present in one window only is compared like every other key and, when it clears the presence bar, IS counted in new_issues / resolved_issues.";

    public object ToPayload() => new
    {
        appeared = Appeared.Select(e => e.ToPayload()).ToList(),
        disappeared = Disappeared.Select(e => e.ToPayload()).ToList(),
        present_in_both = PresentInBoth,
        note = PostgresTarget ? PostgresNote : SqlServerNote
    };
}

/// <summary>The whole verdict set for one pair of windows.</summary>
public sealed record ComparisonResult(
    IReadOnlyList<ComparisonRow> Rows,
    IReadOnlyList<ComparisonFamily> Families,
    PlanCacheChurn Churn,
    bool CoverageCaveat,
    bool NotCompared = false,
    int ChurnSuppressed = 0)
{
    public int Worse => Rows.Count(r => r.Status == ComparisonBanding.StatusWorse);
    public int Better => Rows.Count(r => r.Status == ComparisonBanding.StatusBetter);
    public int Stable => Rows.Count(r => r.Status == ComparisonBanding.StatusStable);
    public int NewIssues => Rows.Count(r => r.Presence == ComparisonBanding.PresenceComparisonOnly && r.Status == ComparisonBanding.StatusWorse);
    public int ResolvedIssues => Rows.Count(r => r.Presence == ComparisonBanding.PresenceBaselineOnly && r.Status == ComparisonBanding.StatusBetter);
    public int NotComparedRows => Rows.Count(r => r.Status == ComparisonBanding.StatusNotCompared);
    public int FamiliesWorse => Families.Count(f => f.Status == ComparisonBanding.StatusWorse);
    public int FamiliesBetter => Families.Count(f => f.Status == ComparisonBanding.StatusBetter);
    public int FamiliesStable => Families.Count(f => f.Status == ComparisonBanding.StatusStable);

    /// <summary>The name of the one entry that holds the folded families (#11221).</summary>
    public const string StableNegligibleFamily = "stable_negligible";

    /// <summary>
    /// The families list the tools return (#11221). Stable families whose every key has severity 0 fold into one
    /// <c>stable_negligible</c> entry that lists the key names, to keep the answer small. Its <c>count</c> is families, not fact rows.
    /// <see cref="Families"/> and the summary counts keep every family.
    /// </summary>
    public IReadOnlyList<object> FamiliesPayload()
    {
        var folded = Families.Where(f => f.ZeroSeverity).ToList();
        var listed = Families.Where(f => !f.ZeroSeverity).Select(f => f.ToPayload()).ToList();
        if (folded.Count == 0)
            return listed;

        listed.Add(new
        {
            family = StableNegligibleFamily,
            status = ComparisonBanding.StatusStable,
            count = folded.Count,
            keys = folded.SelectMany(f => f.Members).ToList(),
            note = $"{folded.Count} families folded ({FoldedFactRows} fact rows): count is families, facts_folded is fact rows, and a family can hold several keys. Stable families whose every key has severity 0 in every window it appears in (a key absent from one window counts as 0). summary.families_stable counts them. Their fact rows are not in facts (they carry nothing to act on): read one window's rows for a key with get_analysis_facts.",
            coverage_caveat = CoverageCaveat
        });
        return listed;
    }

    /// <summary>
    /// The rows the tools page into <c>facts</c> (#11475), without the folded <c>stable_negligible</c> keys. <see cref="Rows"/> stays
    /// whole because the summary counts every row. A reply that compared nothing (<see cref="NotCompared"/>) stays in key order.
    /// </summary>
    public IReadOnlyList<ComparisonRow> FactPageRows
    {
        get
        {
            if (NotCompared)
                return Rows;

            var folded = Families.Where(f => f.ZeroSeverity).SelectMany(f => f.Members).ToHashSet(StringComparer.Ordinal);
            var worstKeys = Families.Where(f => !f.ZeroSeverity && f.Status == ComparisonBanding.StatusStable)
                .Select(f => f.WorstKey).ToHashSet(StringComparer.Ordinal);
            var kept = Rows.Where(r => !folded.Contains(r.Key)).ToList();
            var head = kept.Where(r => r.Status != ComparisonBanding.StatusStable);
            var tail = kept.Where(r => r.Status == ComparisonBanding.StatusStable)
                .OrderByDescending(ComparisonBanding.GradedSeverityOf)
                .ThenBy(r => ComparisonBanding.GradedSeverityOf(r) > 0 ? 0 : worstKeys.Contains(r.Key) ? 0 : ComparisonBanding.IsNegligiblePresenceRow(r) ? 2 : 1)
                .ThenByDescending(r => r.RelativeMove ?? 0)
                .ThenBy(r => r.Key, StringComparer.Ordinal);
            return head.Concat(tail).ToList();
        }
    }

    /// <summary>How many rows <see cref="FactPageRows"/> leaves out because their key is in the folded <c>stable_negligible</c> entry.</summary>
    public int FoldedFactRows => Rows.Count - FactPageRows.Count;

    /// <summary>
    /// <see cref="LeftOffNote"/> for an answer that kept <paramref name="returned"/> rows of <see cref="FactPageRows"/> (#11221, #11475).
    /// It counts the left-off rows by severity, so a reader knows whether anything of weight is missing.
    /// </summary>
    public string FactPageLeftOffNote(int returned)
    {
        if (NotCompared)
            return LeftOffNote;

        var leftOff = FactPageRows.Skip(returned).ToList();
        if (leftOff.Count == 0)
            return LeftOffNote;

        var graded = leftOff.Count(r => ComparisonBanding.GradedSeverityOf(r) > 0);
        return $"{LeftOffNote}. Of the {leftOff.Count} rows left off, {graded} have a severity above 0 on at least one side and {leftOff.Count - graded} have severity 0";
    }

    /// <summary>True when the union of both windows' keys (churn included) was empty — nothing to compare.
    /// Churn that a not-compared reply withheld (#7458) still counts: those facts were collected.</summary>
    public bool IsEmpty => Rows.Count == 0 && Churn.Appeared.Count == 0 && Churn.Disappeared.Count == 0 && ChurnSuppressed == 0;

    /// <summary>The parenthesis of the tools' <c>size_note</c> naming what a cut-short fact list left off. Rows are
    /// ranked worse, better, stable, so the stable tail goes first; a not-compared reply ranks every row 2 with
    /// no move, so rows are in key order and the tail is alphabetical (#7458).</summary>
    public string LeftOffNote => NotCompared
        ? "no row has a direction in this reply, so rows are in key order and the last keys come off first"
        : "the lowest-ranked: stable rows come last";

    /// <summary>
    /// The summary block. <paramref name="cuts"/> is what the time budget left out (#11923), which makes <c>coverage_caveat</c> true.
    /// On PostgreSQL some families run outside the budget and are in neither budgeted count.
    /// </summary>
    public object SummaryPayload(ComparisonFamilyCuts? cuts = null)
    {
        var cut = cuts is { Any: true };

        var summary = new Dictionary<string, object?>
        {
            ["worse"] = Worse,
            ["better"] = Better,
            ["stable"] = Stable,
            ["not_compared"] = NotComparedRows,
            ["new_issues"] = NewIssues,
            ["resolved_issues"] = ResolvedIssues,
            ["families_worse"] = FamiliesWorse,
            ["families_better"] = FamiliesBetter,
            ["families_stable"] = FamiliesStable,
            ["plan_cache_churn_appeared"] = Churn.Appeared.Count,
            ["plan_cache_churn_disappeared"] = Churn.Disappeared.Count,
            /* True on every verdict row too; surfaced here so a reader of the summary alone sees it. A family left out for time
               makes the whole comparison partial (#11923). */
            ["coverage_caveat"] = CoverageCaveat || cut,
        };

        if (cut)
        {
            summary["budgeted_families_compared"] = cuts!.FamiliesUnderBudget > 0 ? Math.Max(0, cuts.FamiliesUnderBudget - cuts.Families.Count) : null;
            summary["budgeted_families_left_out"] = cuts.Families.Count;
        }

        return summary;
    }
}
