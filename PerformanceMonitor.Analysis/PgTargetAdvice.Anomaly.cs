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
using System.Text;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the <c>ANOMALY_PG_*</c> facts: the observed value against this hour-of-week baseline, hedged as a
/// deviation from the server's own normal, not a proven problem.
/// </summary>
/// <remarks>
/// A <c>baseline_low_quality</c> z-fact and an <c>is_new</c> ratio-fact print no sigma or multiple (#3691).
/// A <c>baseline_zero_history</c> z-fact (a month of measured zeros) prints no sigma because the stored one is the
/// display cap. The ratio facts read that stamp BEFORE <c>is_new</c> (#4731).
/// CPU is percent of the configured ceiling (#3281). The wait-profile anomaly says "the engine measured", never
/// "estimated from sampling" and never "spent".
/// An empty fact set is the read-time fallback and gives the family's conclusion without a figure.
/// </remarks>
public static partial class PgTargetAdvice
{
    private static readonly string s_anomalyHedge =
        " This is a deviation from this server's own normal for this time of day and week, not necessarily a " +
        "sustained problem: check whether it lines up with a workload change, a deploy, or a one-off job before " +
        "treating it as chronic.";

    private const string AnomalyLaterWindow =
        "If it was a one-time event (a report run, a backfill, a deploy), no action beyond awareness. If it " +
        "recurs or sustains, it will cross the standard thresholds and get its own recommendation with its " +
        "own detail on a later window; treat it then with the matching PostgreSQL advice.";

    private static readonly string s_anomalyRemediation =
        AnomalyLaterWindow + " The hour-of-week " +
        "baseline is this server's own 30 days of one-minute history, so a server whose workload changed for " +
        "good will re-baseline itself over the following weeks.";

    private static readonly AdviceBlock s_tpsStatic = new(
        Headline: "Transactions per second ran well above this server's normal for this time of week",
        Investigation:
            "The window's peak transaction rate (xact_commit + xact_rollback from pg_database_stats, differenced " +
            "per database with the engine's own stats_reset honoured, summed across databases) was judged against " +
            "this server's hour-of-week baseline of the same rate over the last 30 days. Throughput is context, not " +
            "a symptom: the finding says the server was asked to do far more than it usually is at this hour." + s_anomalyHedge,
        Remediation: s_anomalyRemediation);

    private static readonly AdviceBlock s_sessionStatic = new(
        Headline: "Far more sessions were connected than this server's normal for this time of week",
        Investigation:
            "The window's peak instance-wide session count (numbackends from pg_database_stats, summed over databases " +
            "at one collection, idle sessions included) was judged against this " +
            "server's hour-of-week baseline. A session surge is often a connection-pool leak, a retry storm, or a " +
            "deploy that opened a second pool; if the connection-saturation finding fired in the same window this " +
            "anomaly is part of that story." + s_anomalyHedge,
        Remediation: s_anomalyRemediation);

    private static readonly AdviceBlock s_stormStatic = new(
        Headline: "New connections arrived far faster than this server's normal for this time of week",
        Investigation:
            "The window's peak new sessions per minute (the change in pg_stat_database.sessions between connection captures) " +
            "was judged against this server's hour-of-week baseline. A connection storm is usually a pool that is missing or " +
            "keeps reopening, a retry loop, or a deploy that restarted many clients at once." + s_anomalyHedge,
        Remediation:
            "Reuse connections: put a pooler in front of the server, or keep the client's own pool open between requests. " +
            "Check the clients and applications named above for a retry loop that reconnects on every failure.");

    private static readonly AdviceBlock s_cpuStatic = new(
        Headline: "Instance CPU ran well above this instance's normal for this time of week (Aurora)",
        Investigation:
            "The window's peak percent of the CONFIGURED capacity ceiling (acu_utilization_percent from " +
            "pg_cpu_utilization, Performance Insights, Aurora only) was judged against this instance's " +
            "hour-of-week baseline. The raw cpu_percent is percent of the capacity currently allocated and is not " +
            "the deviation: on a serverless instance a single busy core reads 100 while the instance sits well " +
            "under its ceiling." + s_anomalyHedge,
        Remediation: s_anomalyRemediation);

    private const string DeadlockLaterWindow =
        "If the rate recurs it will cross the deadlock-rate threshold and get its own recommendation as a deadlock-rate finding.";

    private const string WaitProfileLaterWindow =
        "If the elevated profile persists across windows the threshold-based finding for the leading wait will fire and " +
        "the standard advice applies.";

    private static readonly AdviceBlock s_deadlockStatic = new(
        Headline: "The deadlock rate ran well above this server's normal for this time of week",
        Investigation:
            "Deadlocks per observed hour: the engine's own pg_stat_database.deadlocks counter, differenced with " +
            "stats_reset honoured, judged against this server's hour-of-week baseline of the same rate. The " +
            "counter counts every deadlock the engine resolved; the log capture (pg_deadlocks) holds the exemplars " +
            "and can hold fewer. If the deadlock-rate finding fired in the same window this anomaly is part of that " +
            "story." + s_anomalyHedge,
        Remediation:
            "If the log held a report, get_pg_deadlocks shows the captured graphs for the window, the statements, the " +
            "relations and the lock modes on each side. A deadlock is a transaction-ordering fault in the " +
            "application; the durable fix is a consistent lock order or shorter transactions, and " +
            "deadlock_timeout only changes how long the engine waits before checking. " + DeadlockLaterWindow);

    private static readonly AdviceBlock s_waitProfileStatic = new(
        Headline: "The server's wait profile shifted well above its normal for this time of week (Aurora)",
        Investigation:
            "The window's peak all-types wait rate: milliseconds of waiting per second of observed time, the " +
            "engine measured it (aurora_stat_system_waits deltas in pg_wait_stats), CPU excluded, judged against " +
            "this cluster's hour-of-week baseline. A profile shift says the cluster waited far more than it usually " +
            "does at this hour; the named wait types say on what." + s_anomalyHedge,
        Remediation:
            "get_pg_wait_stats over this window shows which wait types drove the shift; chase the dominant one " +
            "with its own playbook (Lock, lock_timeout, transaction scoping, idle_in_transaction_session_timeout; " +
            "IO, the buffer-cache and checkpoint findings; LWLock:WALWrite, commit rate and synchronous_commit " +
            "posture). " + WaitProfileLaterWindow);

    /// <summary>The composed block for an <c>ANOMALY_PG_*</c> root, or the static block when the fact set lacks the key.
    /// Null for an uncomposed key. The shared <c>ANOMALY_PG_</c> prefix routing sends every v2 anomaly here, so each
    /// adds one delegating arm to its family's composer.</summary>
    private static partial AdviceBlock? ComposeAnomaly(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        var block = ComposeAnomalyBlock(key, factsByKey);

        /* #14422. The plan regression fact can name another statement than the anomaly does. */
        return block is null || key == PgTargetFactKeys.AnomalyPlanRegression || !FactAdvice.StandardFactFired(factsByKey, key)
            ? block
            : block with
            {
                Remediation = new[] { AnomalyLaterWindow, DeadlockLaterWindow, WaitProfileLaterWindow, SampledWaitProfileLaterWindow }
                    .Aggregate(block.Remediation, (text, later) => text.Replace(later, FactAdvice.SameRunFindingText, StringComparison.Ordinal))
            };
    }

    private static AdviceBlock? ComposeAnomalyBlock(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        switch (key)
        {
            case PgTargetFactKeys.AnomalyTps:
                return factsByKey.TryGetValue(key, out var tps)
                    ? ComposeDeviation(tps, s_tpsStatic, "Transactions per second", "peak_tps", v => v.ToString("N0", CultureInfo.InvariantCulture) + "/sec")
                    : s_tpsStatic;

            case PgTargetFactKeys.AnomalySessionSpike:
                return factsByKey.TryGetValue(key, out var sessions)
                    ? ComposeDeviation(sessions, s_sessionStatic, "Session count", "peak_sessions", v => v.ToString("N0", CultureInfo.InvariantCulture) + " sessions")
                    : s_sessionStatic;

            case PgTargetFactKeys.AnomalyConnectionStorm:
                return factsByKey.TryGetValue(key, out var storm)
                    ? ComposeStorm(storm)
                    : s_stormStatic;

            case PgTargetFactKeys.AnomalyCpuSpike:
                return factsByKey.TryGetValue(key, out var cpu)
                    ? ComposeCpuDeviation(cpu)
                    : s_cpuStatic;

            case PgTargetFactKeys.AnomalyDeadlockRate:
                return factsByKey.TryGetValue(key, out var deadlocks)
                    ? ComposeDeadlockRatio(deadlocks)
                    : s_deadlockStatic;

            case PgTargetFactKeys.AnomalyWaitProfile:
                return factsByKey.TryGetValue(key, out var profile)
                    ? ComposeWaitProfileRatio(profile)
                    : s_waitProfileStatic;

            /* v2 (#3691) lane 11: the I/O family's anomaly composes in its family file. */
            case PgTargetFactKeys.AnomalyIoLatency:
                return ComposeIoLatencyAnomaly(factsByKey);

            /* v2 (#3691) lane 12: the replication family's anomaly composes in its family file, the same way. */
            case PgTargetFactKeys.AnomalyReplicationLag:
                return ComposeReplicationLagAnomaly(factsByKey);
            /* v2 (#3691) lane 15: the WAL-volume anomaly's composer lives with its family (PgTargetAdvice.Write.cs). */
            case PgTargetFactKeys.AnomalyWalVolume:
                return ComposeWalVolumeAnomaly(factsByKey);
            /* wave 3 (#3691, between waves): the blocking anomaly's arm, declared with the stubs so lane 17 composes in
               its family file (PgTargetAdvice.Blocking.cs) and never edits this switch. Null until then — which is what
               the delegation-equality census expects of a stub, and never the SQL Server "Anomalous spike" composer. */
            case PgTargetFactKeys.AnomalyBlocking:
                return ComposeBlockingAnomaly(factsByKey);
            /* lane 24 (#3691): the stock SAMPLED wait profile composes beside the wait family (PgTargetAdvice.Wait.cs) —
               the sampled grade's vocabulary ("estimated from sampling", the duty cycle) lives there, never here. */
            case PgTargetFactKeys.AnomalySampledWaitProfile:
                return ComposeSampledWaitAnomaly(factsByKey);
            /* v3 (#3691 plumbing): the plan-regression and CPU-burn anomalies' arms, declared with the stubs so lanes 27
               and 28 compose in their family files (PgTargetAdvice.Plans.cs / .Kernel.cs) and never edit this switch.
               Null until then — the delegation-equality census's expectation of a stub — and never the SQL Server
               "Anomalous spike" composer. */
            case PgTargetFactKeys.AnomalyPlanRegression:
                return ComposePlanRegressionAnomaly(factsByKey);
            case PgTargetFactKeys.AnomalyCpuBurn:
                return ComposeCpuBurnAnomaly(factsByKey);
            /* lane 34 (#3691, ruled 2026-09-20): the bad actor's own-normal deviation composes beside its family
               (PgTargetAdvice.Queries.cs), where the card's numbers and the queryid caveat already live. */
            case PgTargetFactKeys.AnomalyBadActorShare:
                return ComposeBadActorShareAnomaly(factsByKey);
            /* lane 38 (#3691): the database-growth anomaly composes in its family file (PgTargetAdvice.Growth.cs) — never
               the SQL Server "Anomalous spike" composer. */
            case PgTargetFactKeys.AnomalyDatabaseGrowth:
                return ComposeGrowthAnomaly(factsByKey);
            /* #12132: the worker busy-share anomaly composes beside the saturation card (PgTargetAdvice.Vacuum.cs). */
            case PgTargetFactKeys.MaintenanceShapeShift:
                return ComposeMaintenanceShapeAnomaly(factsByKey);

            default:
                return null;
        }
    }

    /// <summary>
    /// The z-family composer: observed value, sigmas above the hour-of-week baseline, baseline and sample count.
    /// <c>baseline_low_quality</c> renders as a first occurrence with no sigma. <c>baseline_zero_history</c> (#3691)
    /// names the samples and days behind the zero baseline and prints no sigma, because the stored one is the display
    /// cap (zero dispersion makes the true deviation unbounded).
    /// </summary>
    private static AdviceBlock ComposeDeviation(Fact fact, AdviceBlock fallback, string noun, string observedKey, Func<double, string> fmt)
    {
        if (!fact.Metadata.TryGetValue(observedKey, out var observed))
            return fallback;

        var samples = fact.Metadata.GetValueOrDefault("baseline_samples");
        var samplesClause = samples > 0 ? $" (over {samples.ToString("N0", CultureInfo.InvariantCulture)} baseline samples)" : string.Empty;

        if (fact.Metadata.GetValueOrDefault("baseline_zero_history") >= 1.0)
        {
            var restsOn = ZeroHistoryRestsOn(fact);
            return fallback with
            {
                Headline = $"{noun} reached {fmt(observed)}, against a month in which this hour saw none",
                Investigation =
                    $"{noun} reached {fmt(observed)} this window. This server's baseline for this hour-of-week is not thin, it " +
                    $"is a measured ZERO: {restsOn}, not one of them above zero. So this is not a deviation to be counted in " +
                    "its usual variation, it is an extremity: the quantity went from never-happens to this, and there is no dispersion to " +
                    "divide by precisely because there was nothing to divide. " + SourceSentence(fallback) +
                    " That is far outside its normal range, so no figure is printed for the deviation: none would be honest against a history of " +
                    "zeros." + s_anomalyHedge,
            };
        }

        if (fact.Metadata.GetValueOrDefault("baseline_low_quality") >= 1.0)
        {
            return fallback with
            {
                Headline = $"{noun} reached {fmt(observed)}: first occurrence, no baseline yet for this time of week",
                Investigation =
                    $"{noun} reached {fmt(observed)} this window. This server's hour-of-week baseline is too thin to " +
                    $"trust a deviation against yet{samplesClause}, so this fired on its absolute level, not on a " +
                    "measured deviation: treat it as a first look at what this hour does, not a proven regression." + s_anomalyHedge,
            };
        }

        var sigma = fact.Metadata.GetValueOrDefault("deviation_sigma");
        var mean = fact.Metadata.GetValueOrDefault("baseline_mean");
        var median = fact.Metadata.GetValueOrDefault("baseline_median");
        var centre = median > 0 ? median : mean;
        var inv = new StringBuilder(
            $"{noun} reached {fmt(observed)} this window, {Sigma(sigma)} times its usual variation above its {fmt(centre)} normal level for this hour-of-week{samplesClause}.");
        inv.Append(' ').Append(SourceSentence(fallback));
        inv.Append(s_anomalyHedge);

        return fallback with
        {
            Headline = $"{noun} spiked to {fmt(observed)}: {Sigma(sigma)} times its usual variation above its normal level for this time of week",
            Investigation = inv.ToString(),
        };
    }

    /// <summary>The storm: the shared deviation rendering, then who opened the new connections in the peak capture (#12769).</summary>
    private static AdviceBlock ComposeStorm(Fact fact)
    {
        var block = ComposeDeviation(fact, s_stormStatic, "New sessions per minute", "peak_new_sessions_per_minute",
            v => v.ToString("N0", CultureInfo.InvariantCulture) + " new sessions/min");
        var names = new StringBuilder();
        var unnamed = fact.Metadata.GetValueOrDefault(PgTargetConnectionNames.NewUnnamed);
        foreach (var (prefix, label) in new[] { (PgTargetConnectionNames.NewByApplication, "applications"), (PgTargetConnectionNames.NewByClient, "clients") })
        {
            var opened = fact.Metadata.Where(m => m.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderByDescending(m => m.Value).ThenBy(m => m.Key, StringComparer.Ordinal).ToList();
            var top = opened.ConvertAll(m => $"`{m.Key[prefix.Length..]}` ({m.Value.ToString("N0", CultureInfo.InvariantCulture)})");
            if (top.Count == 0) continue;
            if (unnamed <= 0)
                names.Append(CultureInfo.InvariantCulture, $" Most new connections in the peak capture, by {label}: {string.Join(", ", top)}.");
            else if (PgTargetConnectionNames.LargestIsCertain(opened.ConvertAll(m => m.Value), unnamed))
                names.Append(CultureInfo.InvariantCulture, $" Most new connections in the peak capture, of the {label}: {top[0]}.")
                    .Append(top.Count > 1 ? $" Also named: {string.Join(", ", top.Skip(1))}." : string.Empty);
            else
                names.Append(CultureInfo.InvariantCulture, $" New connections in the peak capture, for some of the {label}: {string.Join(", ", top)}. One with more can be missing from this list.");
        }
        if (unnamed > 0)
            names.Append(CultureInfo.InvariantCulture, $" {unnamed:N0} new connections have no name in the capture, which names only the largest groups.");

        return names.Length == 0 ? block : block with { Investigation = block.Investigation + names };
    }

    /// <summary>The CPU anomaly: the capacity percent is the deviation; the raw reading is stated beside it and
    /// named for what it is.</summary>
    private static AdviceBlock ComposeCpuDeviation(Fact fact)
    {
        var block = ComposeDeviation(fact, s_cpuStatic, "Instance CPU", "peak_capacity_pct", v => v.ToString("0.#", CultureInfo.InvariantCulture) + "% of the configured capacity ceiling");
        if (ReferenceEquals(block, s_cpuStatic)) return block;

        var raw = fact.Metadata.TryGetValue("peak_cpu_percent", out var rawPct)
            ? $" The raw cpu_percent peaked at {rawPct.ToString("0.#", CultureInfo.InvariantCulture)}% of the capacity currently allocated (a core was pinned), which is reported, not graded: on a serverless instance that figure reads 100 whenever one core is busy for a minute."
            : string.Empty;
        return block with { Investigation = block.Investigation + raw };
    }

    /// <summary>The baseline's span in words: the PostgreSQL-target baseline reads <see cref="BaselineMath.BaselineWindowDays"/>
    /// days of history (<c>PgTargetBaselineProvider</c> binds <c>analysisTime.AddDays(-BaselineWindowDays)</c>), so
    /// the measured-zero prose says that number rather than "a month".</summary>
    private static readonly string s_baselineSpan = BaselineMath.BaselineWindowDays.ToString(CultureInfo.InvariantCulture) + "-day";

    /// <summary>#4731: the sample count and distinct days a <c>baseline_zero_history</c> claim rests on,
    /// via <see cref="FactAdvice.ZeroHistoryRestsOn"/> in the invariant culture.</summary>
    private static string ZeroHistoryRestsOn(Fact fact) =>
        FactAdvice.ZeroHistoryRestsOn(
            fact.Metadata.GetValueOrDefault("baseline_samples"),
            fact.Metadata.GetValueOrDefault("baseline_distinct_days"),
            CultureInfo.InvariantCulture);

    /// <summary>The deadlock-rate ratio: count and rate this window and the multiple of the hour-of-week baseline,
    /// or the first-occurrence rendering when <c>is_new</c>.
    /// A <c>baseline_zero_history</c> fact is read BEFORE <c>is_new</c> (#4731): the detector stamps both on a
    /// measured-zero bucket, and a rate against a zero rate has no multiple.</summary>
    private static AdviceBlock ComposeDeadlockRatio(Fact fact)
    {
        if (!fact.Metadata.TryGetValue("current_count", out var count) || !fact.Metadata.TryGetValue("current_rate_per_hour", out var rate))
            return s_deadlockStatic;

        var countText = count.ToString("N0", CultureInfo.InvariantCulture);
        var plural = Math.Abs(count - 1) < 0.5 ? string.Empty : "s";
        var rateText = PerformanceMonitor.Common.DailyHealthBandCalculator.RatePerHourText(rate, "0.#");
        var hours = fact.Metadata.GetValueOrDefault("observed_hours");
        var over = hours > 0 ? $" over {hours.ToString("0.#", CultureInfo.InvariantCulture)} observed hours" : string.Empty;
        var topDb = string.IsNullOrEmpty(fact.DatabaseName) ? string.Empty : $" {fact.DatabaseName} had the most.";

        if (fact.Metadata.GetValueOrDefault("baseline_zero_history") >= 1.0)
        {
            return s_deadlockStatic with
            {
                Headline = $"{countText} deadlock{plural} this window ({rateText}/hour), against a {s_baselineSpan} baseline in which this hour saw none",
                Investigation =
                    $"The engine counted {countText} deadlock{plural}{over} ({rateText} per observed hour, from " +
                    $"pg_stat_database.deadlocks differenced with stats_reset honoured).{topDb} This server's {s_baselineSpan} baseline for " +
                    $"this hour-of-week is not thin, it is a measured ZERO: {ZeroHistoryRestsOn(fact)}, not one of them above zero. That " +
                    "makes this an extremity rather than a multiple of a normal rate: the deadlock rate went from never-happens to this, " +
                    "and a rate that is zero has no multiple to print. It fired because the rate reached the deadlock-rate warning tier, " +
                    "so the change itself is the lead: find what changed." + s_anomalyHedge,
            };
        }

        if (fact.Metadata.GetValueOrDefault("is_new") >= 1.0)
        {
            return s_deadlockStatic with
            {
                Headline = $"{countText} deadlock{plural} this window ({rateText}/hour): first occurrence, no baseline yet",
                Investigation =
                    $"The engine counted {countText} deadlock{plural}{over} ({rateText} per observed hour, from " +
                    $"pg_stat_database.deadlocks differenced with stats_reset honoured).{topDb} This server's hour-of-week deadlock " +
                    "baseline is too thin to trust a ratio against yet, so this fired because the rate reached the deadlock-rate " +
                    "warning tier, not because it deviated from a measured normal: treat it as a new event, not a proven regression." + s_anomalyHedge,
            };
        }

        var ratio = fact.Metadata.GetValueOrDefault("ratio");
        var baselineRate = fact.Metadata.GetValueOrDefault("baseline_rate");
        return s_deadlockStatic with
        {
            Headline = $"The deadlock rate reached {rateText}/hour, about {FactAdvice.RatioText(ratio)}× its baseline for this time of week",
            Investigation =
                $"The engine counted {countText} deadlock{plural}{over}: {rateText} per observed hour, about " +
                $"{FactAdvice.RatioText(ratio)}× the {PerformanceMonitor.Common.DailyHealthBandCalculator.RatePerHourText(baselineRate, "0.#")}/hour this server normally " +
                $"sees at this hour-of-week (pg_stat_database.deadlocks differenced with stats_reset honoured).{topDb}" + s_anomalyHedge,
        };
    }

    /// <summary>The Aurora wait-profile ratio: peak ms/sec, the multiple or modified z, and the leading (type, event)
    /// contributors, or the first-occurrence rendering when <c>is_new</c>.
    /// The detector fires the trusted arms only when the window MEAN clears the bar as well as the peak (#3780), so
    /// the sentence names the mean beside the peak (#3691), like the sampled composer in <c>PgTargetAdvice.Wait.cs</c>.
    /// On <c>is_new</c> only the peak is gated (#3741), so the mean is plain context.</summary>
    private static AdviceBlock ComposeWaitProfileRatio(Fact fact)
    {
        if (!fact.Metadata.TryGetValue("current_ms_per_sec", out var current))
            return s_waitProfileStatic;

        /* Nullable on purpose: absent on a fact from before #3780's pair gate, and then no sentence at all. */
        double? windowMean = fact.Metadata.TryGetValue("mean_ms_per_sec", out var meanRate) ? meanRate : null;

        var contributors = fact.Metadata
            .Where(kvp => kvp.Key.StartsWith("contrib_", StringComparison.Ordinal))
            .OrderByDescending(kvp => kvp.Value)
            .Select(kvp => kvp.Key.Substring("contrib_".Length))
            .Take(3)
            .ToList();
        var led = contributors.Count == 0 ? "the collected wait types" : string.Join(", ", contributors);
        var currentText = current.ToString("0.#", CultureInfo.InvariantCulture);
        var plainMean = windowMean is { } firstMean ? $"; the window's mean was about {firstMean.ToString("0.#", CultureInfo.InvariantCulture)} ms/sec" : string.Empty;

        /* #4731: read BEFORE is_new, as the deadlock ratio does. A baseline that cleared its floors and held nothing but
           zeros is never trustworthy, so the detector stamps is_new = 1 on it too, and the first-occurrence words below say
           "too thin to trust" about a baseline the engine measured as empty. */
        if (fact.Metadata.GetValueOrDefault("baseline_zero_history") >= 1.0)
        {
            return s_waitProfileStatic with
            {
                Headline = $"The cluster's wait profile reached {currentText} ms/sec, against a {s_baselineSpan} baseline in which this hour saw no waiting",
                Investigation =
                    $"The all-types wait rate the engine measured peaked at about {currentText} ms of waiting per second of observed " +
                    $"time this window (CPU excluded{plainMean}), led by {led}. This cluster's {s_baselineSpan} wait baseline for this " +
                    $"hour-of-week is not thin, it is a measured ZERO: {ZeroHistoryRestsOn(fact)}, not one of them above zero. That makes " +
                    "this an extremity rather than a deviation to count against its usual variation or a multiple of a normal rate: the wait rate went from " +
                    "never-happens to this, and a rate that is zero has no multiple to print. It fired because the peak reached the " +
                    "wait-profile bar on its absolute level, so the change itself is the lead: the named contributors are where to look." + s_anomalyHedge,
            };
        }

        if (fact.Metadata.GetValueOrDefault("is_new") >= 1.0)
        {
            return s_waitProfileStatic with
            {
                Headline = "The cluster's wait profile is heavy, with no baseline yet for this time of week",
                Investigation =
                    $"The all-types wait rate the engine measured peaked at about {currentText} ms of waiting per second of observed " +
                    $"time this window (CPU excluded{plainMean}), led by {led}. This cluster's hour-of-week wait baseline is too thin to trust " +
                    "a deviation against yet, so this fired on its absolute level: a first look at where the cluster waits, not a " +
                    "proven shift." + s_anomalyHedge,
            };
        }

        var modifiedZ = fact.Metadata.GetValueOrDefault("modified_z");
        var ratio = fact.Metadata.GetValueOrDefault("ratio");
        var mean = fact.Metadata.GetValueOrDefault("baseline_mean");
        var meanModifiedZ = fact.Metadata.GetValueOrDefault("mean_modified_z");
        var meanRatio = fact.Metadata.GetValueOrDefault("mean_ratio");
        /* The mean against the same baseline the peak was judged on: its robust sigmas on the gate arm (mean_modified_z
           > 0), else its multiple on the ratio arm; the stamped mean_ratio first, the quotient as the belt for a fact
           stamped without it. */
        /* A mean that prints the same as the peak is one delta, so there is no window-versus-sample contrast to state. */
        var wholeWindow = windowMean is { } wm && wm.ToString("0.#", CultureInfo.InvariantCulture) == currentText
            ? "."
            : ", so the whole window sat high, not one delta.";
        var meanSentence = windowMean is not { } meanValue
            ? string.Empty
            : meanModifiedZ > 0
                ? $" The window's mean rate was {meanValue.ToString("0.#", CultureInfo.InvariantCulture)} ms/sec against a routine of {mean.ToString("0.#", CultureInfo.InvariantCulture)} ({Sigma(meanModifiedZ)} times its usual variation above it){wholeWindow}"
                : meanRatio > 0 || mean > 0
                    ? $" The window's mean rate was {meanValue.ToString("0.#", CultureInfo.InvariantCulture)} ms/sec against a routine of {mean.ToString("0.#", CultureInfo.InvariantCulture)}, about {FactAdvice.RatioText(meanRatio > 0 ? meanRatio : meanValue / mean)}× it{wholeWindow}"
                    : string.Empty;
        var deviation = modifiedZ > 0
            ? $"{Sigma(modifiedZ)} times its usual variation above its {mean.ToString("0.#", CultureInfo.InvariantCulture)} ms/sec baseline"
            : $"about {FactAdvice.RatioText(ratio)}× its {mean.ToString("0.#", CultureInfo.InvariantCulture)} ms/sec baseline";
        return s_waitProfileStatic with
        {
            Headline = modifiedZ > 0
                ? $"The cluster's wait profile shifted to {currentText} ms/sec: {Sigma(modifiedZ)} times its usual variation above its normal level for this time of week"
                : $"The cluster's wait profile shifted to about {FactAdvice.RatioText(ratio)}× its baseline for this time of week",
            Investigation =
                $"The all-types wait rate the engine measured peaked at about {currentText} ms of waiting per second of observed " +
                $"time this window (CPU excluded): {deviation} for this hour-of-week, led by {led}.{meanSentence} This is a shift in the overall " +
                "wait profile, and the named contributors are where to look." + s_anomalyHedge,
        };
    }

    /// <summary>A deviation in "times its usual variation". <c>AnomalyGate</c> clamps the stored value at
    /// <see cref="AnomalyThresholds.SigmaDisplayCap"/>, so a value at the cap is a floor and is worded as one, the way
    /// <c>FactAdvice.SigmaText</c> does (#7567).</summary>
    private static string Sigma(double sigma) =>
        sigma >= AnomalyThresholds.SigmaDisplayCap - 1e-9
            ? "at least " + AnomalyThresholds.SigmaDisplayCap.ToString("0.#", CultureInfo.InvariantCulture)
            : sigma.ToString("0.#", CultureInfo.InvariantCulture);

    /// <summary>The static block's source sentence — the clause before the hedge — so the composed block still
    /// names the table and the difference the number came from.</summary>
    private static string SourceSentence(AdviceBlock fallback)
    {
        var investigation = fallback.Investigation;
        var hedgeAt = investigation.IndexOf(s_anomalyHedge, StringComparison.Ordinal);
        return hedgeAt > 0 ? investigation[..hedgeAt] : investigation;
    }
}
