using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Assigns severity to facts: Layer 1 thresholds (base 0.0-1.0), Layer 2 amplifiers (up to 2.0 max), and Layer 3,
/// which caps tuning-class keys at the WARNING ceiling unless an impact peer co-fired or an anomaly is extreme.
/// Formula: severity = min(base * (1.0 + sum(amplifiers)), 2.0)
/// </summary>
public class FactScorer
{
    /// <summary>
    /// Every <see cref="Fact.Source"/> value a collector on either SKU emits, in the spelling the facts carry (#3541 A13).
    /// The MCP tools publish this list as the accepted filter set and refuse anything outside it. Tests pin it against
    /// every <c>Source = "..."</c> literal in the collector assemblies and the switch arms below.
    ///
    /// <para>Kept sorted because the list is published verbatim. <c>coverage</c> and <c>sessions</c> are emitted but
    /// not scored (base severity 0) and are still members. <c>perfmon</c> is named in the amplifier context set but no
    /// collector emits it, so it is not a member.</para>
    ///
    /// <para>The <c>pg_</c> members are the PostgreSQL-target vocabulary (D2), declared in <see cref="PgTargetSources"/>
    /// so a PostgreSQL fact can never wear a SQL Server source.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> KnownSources = new[]
    {
        "anomaly", "bad_actor", "blocking", "config", "coverage", "cpu", "database_config", "disk", "io",
        "jobs", "memory",
        PgTargetSources.BloatSource, PgTargetSources.BlockingSource, PgTargetSources.BufferSource, PgTargetSources.ConfigSource,
        PgTargetSources.CpuSource, PgTargetSources.DatabaseSource, PgTargetSources.GrowthSource, PgTargetSources.IoSource,
        PgTargetSources.KernelSource, PgTargetSources.MemorySource, PgTargetSources.PlansSource,
        PgTargetSources.PostureSource, PgTargetSources.QueriesSource, PgTargetSources.ReplicationSource,
        PgTargetSources.SessionsSource, PgTargetSources.TempSource, PgTargetSources.VacuumSource,
        PgTargetSources.WaitsSource, PgTargetSources.WriteSource,
        "queries", "sessions", "tempdb", "waits",
    };

    /// <summary>The sources emitted for context and never scored (see <see cref="KnownSources"/>): base severity is 0 by design.</summary>
    private static readonly HashSet<string> ContextOnlySources = new(StringComparer.Ordinal) { "coverage", "sessions" };

    /// <summary>
    /// #8574: whether the scorer ever grades this fact. A graded fact at severity 0 was judged negligible. A context-only
    /// fact (<c>SESSION_STATS</c>, <c>PG_TPS</c>, <c>PG_WAL_VOLUME_SHIFT</c>) is at 0 because it is never graded.
    /// <c>compare_analysis</c> reads the difference.
    /// </summary>
    public static bool IsGraded(Fact fact)
    {
        ArgumentNullException.ThrowIfNull(fact);
        return PgTargetSources.IsPgSource(fact.Source)
            ? PgTargetScorer.IsGraded(fact)
            : !ContextOnlySources.Contains(fact.Source);
    }

    /// <summary>
    /// Scores all facts: Layer 1 (base severity), then Layer 2 (amplifiers).
    /// </summary>
    public void ScoreAll(List<Fact> facts)
    {
        // Layer 1: base severity from thresholds
        foreach (var fact in facts)
        {
            fact.BaseSeverity = fact.Source switch
            {
                "waits" => ScoreWaitFact(fact),
                "blocking" => ScoreBlockingFact(fact),
                "cpu" => ScoreCpuFact(fact),
                "io" => ScoreIoFact(fact),
                "tempdb" => ScoreTempDbFact(fact),
                "memory" => ScoreMemoryFact(fact),
                "queries" => ScoreQueryFact(fact),
                "config" => ScoreConfigFact(fact),
                "database_config" => ScoreDatabaseConfigFact(fact),
                "jobs" => ScoreJobFact(fact),
                "disk" => ScoreDiskFact(fact),
                "bad_actor" => ScoreBadActorFact(fact),
                "anomaly" => ScoreAnomalyFact(fact),
                /* #3542 D2: the PostgreSQL-target vocabulary is pg_-prefixed precisely so it lands in ONE
                   arm and never in any of the SQL Server ones above; PgTargetScorer routes it per source. */
                _ when PgTargetSources.IsPgSource(fact.Source) => PgTargetScorer.ScoreBase(fact),
                _ => 0.0
            };
        }

        // Build lookup for amplifier evaluation (include context facts that amplifiers reference)
        var contextSources = new HashSet<string>
            { "config", "cpu", "io", "tempdb", "memory", "queries", "perfmon",
              "database_config", "jobs", "sessions", "disk", "bad_actor", "anomaly" };
        /* The pg_ sources join the context set for the same reason "cpu" and "sessions" are in it: a
           PG_CPU_PERCENT at 30% or a CONFIG_PG_MAX_CONNECTIONS context fact has base 0, and an amplifier
           that reads it (the load-family confirmer, the saturation ceiling) must still be able to see it. */
        contextSources.UnionWith(PgTargetSources.All);
        var factsByKey = facts
            .Where(f => f.BaseSeverity > 0 || contextSources.Contains(f.Source))
            .ToFactLookup();

        // Layer 2: amplifiers boost base severity using corroborating facts
        foreach (var fact in facts)
        {
            if (fact.BaseSeverity <= 0)
            {
                fact.Severity = 0;
                continue;
            }

            var amplifiers = GetAmplifiers(fact);
            var totalBoost = 0.0;

            foreach (var amp in amplifiers)
            {
                var matched = amp.Predicate(factsByKey);
                fact.AmplifierResults.Add(new AmplifierResult
                {
                    Description = amp.Description,
                    Matched = matched,
                    Boost = matched ? amp.Boost : 0.0
                });

                if (matched) totalBoost += amp.Boost;
            }

            fact.Severity = Math.Min(fact.BaseSeverity * (1.0 + totalBoost), 2.0);
        }

        // Layer 3: parallelism (CXPACKET) saturates its base at 1.0 and amplifiers push it into CRITICAL on stacking alone,
        // but parallelism is a tuning opportunity, not an outage. Cap the final severity of tuning-class keys at WARNING.
        // The cap is released when an impact-bearing peer co-fired: THREADPOOL, SOS_SCHEDULER_YIELD or RESOURCE_SEMAPHORE.
        // THREADPOOL self-gates (ScoreWaitFact has minimums), so presence is enough. SOS and RS have no minimum guard and
        // SOS co-occurs with high CXPACKET, so presence would release the cap on exactly the busy servers it targets.
        // Gate them on HasSignificantWait: SOS 0.25 (the CXPACKET SOS amplifier bar), RS 0.10 (its CRITICAL bar, #3538 A5).
        // Only numeric Severity is capped. SeverityBand derives from it, so Lite parity holds.
        var impactPeerCoFired =
            (factsByKey.TryGetValue("THREADPOOL", out var tpPeer) && tpPeer.BaseSeverity > 0)
            || HasSignificantWait(factsByKey, "SOS_SCHEDULER_YIELD", 0.25)
            || HasSignificantWait(factsByKey, "RESOURCE_SEMAPHORE", 0.10);

        // #3526: second escape, per fact and for ANOMALY_* only. Every anomaly base saturates at 1.0, the cap holds the final
        // at 1.49 and the notify floor is 1.5, so without this no anomaly could page unless an impact peer also fired.
        // An anomaly extreme against its own fire cutoff (IsExtremeAnomaly, 3x the threshold) skips the cap. CRITICAL still
        // needs the AnomalyAmplifiers co-fire. CXPACKET / CXCONSUMER / QUERY_HIGH_DOP have no extremity arm and stay capped.
        if (!impactPeerCoFired)
        {
            foreach (var fact in facts)
            {
                if (IsTuningClassKey(fact.Key) && !IsExtremeAnomaly(fact))
                    fact.Severity = Math.Min(fact.Severity, TuningClassSeverityCeiling);
            }
        }
    }

    /// <summary>
    /// Scores a wait fact using the fraction-of-period formula. THREADPOOL and PAGELATCH_UP carry a minimum-wait gate
    /// per observed hour so the same server reads the same at every <c>hours_back</c> (#3538 A7).
    /// </summary>
    private static double ScoreWaitFact(Fact fact)
    {
        var fraction = fact.Value;
        if (fraction <= 0) return 0.0;

        // THREADPOOL needs both meaningful total wait (per observed hour, ThreadpoolMinWaitMsPerObservedHour) and a
        // meaningful average. Tiny amounts are normal thread pool grow/shrink housekeeping, not exhaustion.
        if (fact.Key == "THREADPOOL")
        {
            var waitTimeMs = fact.Metadata.GetValueOrDefault("wait_time_ms");
            var avgMs = fact.Metadata.GetValueOrDefault("avg_ms_per_wait");
            if (waitTimeMs / ObservedHours(fact) < ThreadpoolMinWaitMsPerObservedHour
                || avgMs < ThreadpoolMinAvgMsPerWait) return 0.0;
        }

        // PAGELATCH_UP (tempdb allocation contention) scores wait_time_ms per observed hour, matching the one-hour bar of the
        // Dashboard's report.tempdb_contention_analysis source (install/47: pagelatch_up_ms > 10000 is MEDIUM). Flat 0.5
        // because the source has one tier. Its CRITICAL comes from a tempdb-scoped flag this fact does not carry (#3538).
        if (fact.Key == "PAGELATCH_UP")
            return fact.Metadata.GetValueOrDefault("wait_time_ms") / ObservedHours(fact) > PagelatchUpMinWaitMsPerObservedHour
                ? 0.5 : 0.0;

        var thresholds = GetWaitThresholds(fact.Key);
        if (thresholds == null) return 0.0;

        return ApplyThresholdFormula(fraction, thresholds.Value.concerning, thresholds.Value.critical);
    }

    /// <summary>
    /// The hours the collector observed inside the window a fact was summed over. It divides the per-hour wait gates
    /// (#3538 A7) and the QUERY_SPILLS pages-per-hour grade (#7884), and <c>FactAdvice</c> uses it to state that rate.
    /// Read from the fact's own metadata because the scorer never sees <see cref="AnalysisContext"/>: the product of
    /// <c>period_duration_ms</c> and <c>coverage_fraction</c> (see <see cref="FactCollectorHelpers.AddCoverageFraction"/>).
    ///
    /// <para>A fact with no <c>period_duration_ms</c> is read as a one-hour window, so the per-hour bars read as plain
    /// totals. Only a hand-built fact lacks it.</para>
    ///
    /// <para>A <c>coverage_fraction</c> of 0 (<c>WindowCoverage.Unobserved</c>) falls back to the nominal window, not a
    /// near-zero divisor that would turn any trace into an enormous hourly rate. No shipped collector produces that
    /// fact, and a test pins the choice.</para>
    /// </summary>
    internal static double ObservedHours(Fact fact)
    {
        var periodMs = fact.Metadata.GetValueOrDefault("period_duration_ms");
        if (periodMs <= 0) return 1.0;
        var coverage = fact.Metadata.GetValueOrDefault("coverage_fraction", 1.0);
        var observedMs = coverage > 0 ? periodMs * coverage : periodMs;
        return observedMs / 3_600_000.0;
    }

    /// <summary>
    /// Scores blocking/deadlock facts using events-per-hour thresholds.
    /// </summary>
    private static double ScoreBlockingFact(Fact fact)
    {
        var value = fact.Value; // events per hour over the busiest sub-window: 4 hours for blocking (#3871), 1 hour for deadlocks (#7893)
        if (value <= 0) return 0.0;

        return fact.Key switch
        {
            // Blocking: concerning >10/hr, critical >50/hr, graded on the busiest 4-hour bucket of the pass (#3871)
            // in waits per covered hour (#7895, #5644), with the whole-window average kept as events_per_hour context.
            // The pair was measured at that grain (#3653), where the storm mode sits above 50. The #3539 A3 alerting
            // band at 5/20 is a different instrument.
            "BLOCKING_EVENTS" => ApplyThresholdFormula(value, 10, 50),
            // Deadlocks: 5/hr concerning, 20/hr critical, graded on the busiest one-hour bucket (#7893) with the
            // whole-window average kept as deadlocks_per_hour context. The pair matches
            // ServerHealthThresholds.DeadlockWarnPerHourDefault / DeadlockCriticalPerHourDefault (#3368). Repeated as
            // literals because this assembly does not reference PerformanceMonitor.Common. FactScorerTests pins them equal.
            "DEADLOCKS" => ApplyThresholdFormula(value, 5, 20),
            // Blocking chain: scored by structural magnitude. Value = worst-chain depth >= 1
            // for any emitted chain, so the value<=0 guard above never trips this arm.
            "BLOCKING_CHAIN" => ScoreBlockingChain(fact),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores a BLOCKING_CHAIN fact: the worst of its structural magnitude (depth, transitive victim count) and its
    /// duration (longest wait). Max, not average, so one severe dimension is not diluted. Duration matters because a
    /// head holding locks for thirteen minutes blocks two sessions, not twenty-five.
    /// </summary>
    private static double ScoreBlockingChain(Fact fact) =>
        ScoreBlockingChainShape(
            fact.Metadata.GetValueOrDefault("worst_chain_depth"),
            fact.Metadata.GetValueOrDefault("worst_chain_victim_count"),
            fact.Metadata.GetValueOrDefault("worst_chain_max_wait_ms"));

    /// <summary>The BLOCKING_CHAIN grade for one chain's depth, victim count and longest wait (milliseconds).
    /// The wait bars are <see cref="PgTargetScorer.BlockingWaitWarningMs"/> and
    /// <see cref="PgTargetScorer.BlockingWaitCriticalMs"/>. <see cref="ReconstructedChain.Grade"/> is this per chain,
    /// so the fact and its drill-down name the same chain.</summary>
    internal static double ScoreBlockingChainShape(double depth, double victims, double maxWaitMs) =>
        Math.Max(
            Math.Max(
                ApplyThresholdFormula(depth, 3, 8),
                ApplyThresholdFormula(victims, 5, 25)),
            ApplyThresholdFormula(maxWaitMs, PgTargetScorer.BlockingWaitWarningMs, PgTargetScorer.BlockingWaitCriticalMs));

    /// <summary>
    /// Scores CPU utilization. Value is average SQL CPU %.
    /// </summary>
    private static double ScoreCpuFact(Fact fact)
    {
        return fact.Key switch
        {
            // CPU %: concerning at 75%, critical at 95%
            "CPU_SQL_PERCENT" => ApplyThresholdFormula(fact.Value, 75, 95),
            // CPU spike: value is max CPU %. Concerning at 80%, critical at 95%.
            // Only emitted when max is significantly above average (bursty).
            "CPU_SPIKE" => ApplyThresholdFormula(fact.Value, 80, 95),
            // Runnable-task queue depth — a STANDALONE scheduler-pressure signal that roots the collected
            // cpu_scheduler_stats snapshot directly. Distinct from (and additive to) the #1494 THREADPOOL
            // runnable-queue amplifier, which still fires independently off the same RUNNABLE_TASKS fact.
            "RUNNABLE_TASKS" => ScoreRunnableTasks(fact),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores RUNNABLE_TASKS (Value = total_runnable_tasks_count, latest cpu_scheduler_stats snapshot). Tiers mirror the
    /// Dashboard's report.cpu_scheduler_pressure CASE (install/47): &gt; 50 CRITICAL, &gt; 20 HIGH, &gt; 10 MEDIUM, else the
    /// collector's runnable_tasks_warning flag as a small-box HIGH fallback. Base maxes at 1.0 and CRITICAL needs
    /// corroboration through the runnable-queue to THREADPOOL amplifier (#1494).
    /// </summary>
    private static double ScoreRunnableTasks(Fact fact)
    {
        var total = fact.Value; // total_runnable_tasks_count (latest snapshot)
        if (total > 50) return 1.0;   // CRITICAL - High runnable task queue (install/47:1839)
        if (total > 20) return 0.75;  // HIGH - Moderate runnable task queue (install/47:1840)
        if (total > 10) return 0.5;   // MEDIUM - Some runnable tasks queued (install/47:1841)
        // Small-box per-scheduler pressure below the absolute bar (install/47:1844: runnable_tasks_warning).
        if (fact.Metadata.GetValueOrDefault("runnable_tasks_warning") >= 1.0) return 0.75;
        return 0.0;
    }

    /// <summary>
    /// Scores I/O latency facts. Value is average latency in ms.
    /// </summary>
    private static double ScoreIoFact(Fact fact)
    {
        return fact.Key switch
        {
            // Read latency: concerning at 20ms, critical at 50ms
            "IO_READ_LATENCY_MS" => ApplyThresholdFormula(fact.Value, 20, 50),
            // Write latency: concerning at 10ms, critical at 30ms
            "IO_WRITE_LATENCY_MS" => ApplyThresholdFormula(fact.Value, 10, 30),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores TempDB usage. Value is usage fraction — reserved ÷ tempdb's growth CEILING where it has one,
    /// and ÷ the current allocation where it does not (#2515).
    /// </summary>
    private static double ScoreTempDbFact(Fact fact)
    {
        return fact.Key switch
        {
            // TempDB usage scores the WORSE of two INDEPENDENT pressures: space-fraction fill (concerning
            // 75%, critical 90%) and absolute version-store size (ScoreTempDbVersionStore) — a multi-GB
            // version store is a problem even when total tempdb space is nowhere near full, and the
            // fraction arm is blind to it.
            "TEMPDB_USAGE" => Math.Max(
                ApplyThresholdFormula(fact.Value, 0.75, 0.90),
                ScoreTempDbVersionStore(fact)),
            // #10352: tempdb transaction log usage (gated by #9247 at collection time so small active-VLF
            // logs with log_reuse_wait_desc = 'NOTHING' and no holder do not emit).
            "TEMPDB_LOG_USAGE" => ApplyThresholdFormula(fact.Value, 0.75, 0.90),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores tempdb version-store pressure by absolute reserved size (max_version_store_mb in the TEMPDB_USAGE
    /// metadata), independent of the space fraction, because long RCSI/snapshot transactions can grow it to gigabytes
    /// while total tempdb is barely used. Tiers mirror the Dashboard's report.tempdb_pressure CASE (install/47):
    /// &gt; 5000 MB CRITICAL, &gt; 2000 HIGH, &gt; 1000 MEDIUM. Base maxes at 1.0, CRITICAL needs corroboration. Absent
    /// metadata scores 0.
    ///
    /// <para>The bars are absolute MB (#2515), so they are unreachable on an Azure SQL Database tempdb still at its
    /// initial size (#2516). The fraction arm covers RCSI there until tempdb grows past a gigabyte.</para>
    /// </summary>
    private static double ScoreTempDbVersionStore(Fact fact)
    {
        var versionStoreMb = fact.Metadata.GetValueOrDefault("max_version_store_mb");
        if (versionStoreMb > 5000) return 1.0;   // CRITICAL - Version store > 5GB (install/47:1431)
        if (versionStoreMb > 2000) return 0.75;  // HIGH - Version store > 2GB     (install/47:1432)
        if (versionStoreMb > 1000) return 0.5;   // MEDIUM - Version store > 1GB   (install/47:1433)
        return 0.0;
    }

    /// <summary>
    /// Scores memory facts: grant waiters (MEMORY_GRANT_PENDING), security-cache growth (MEMORY_CLERKS),
    /// plan-cache single-use bloat (PLAN_CACHE_BLOAT), and ring-buffer physical-memory-pressure
    /// notifications (MEMORY_PRESSURE_EVENTS).
    /// </summary>
    private static double ScoreMemoryFact(Fact fact)
    {
        return fact.Key switch
        {
            // Grant waiters: concerning at 1, critical at 5
            "MEMORY_GRANT_PENDING" => ApplyThresholdFormula(fact.Value, 1, 5),
            // Security cache (TokenAndPermUserStore) growth — WARNING at >= 1 GB. See ScoreSecurityCache.
            "MEMORY_CLERKS" => ScoreSecurityCache(fact),
            // Plan-cache single-use bloat — % single-use plans, size-guarded. See ScorePlanCacheBloat.
            "PLAN_CACHE_BLOAT" => ScorePlanCacheBloat(fact),
            // Ring-buffer physical-memory-pressure notifications — max indicator band. See
            // ScoreMemoryPressureEvents.
            "MEMORY_PRESSURE_EVENTS" => ScoreMemoryPressureEvents(fact),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores plan-cache single-use bloat (Value = single_use_percent over the latest plan_cache_stats snapshot,
    /// compiled plans only, #7445). Bands and floor are <see cref="PlanCacheBloatRule"/>'s, shared with the live badges
    /// (mirroring the Dashboard's report.plan_cache_bloat CASE): &gt; 50 CRITICAL, &gt; 30 HIGH, &gt; 20 MEDIUM. Base
    /// maxes at 1.0 and CRITICAL needs corroboration.
    ///
    /// <para>Below <see cref="PlanCacheBloatRule.SingleUseFloorMb"/> of single-use footprint the fact is context-only
    /// (score 0), since a tiny or idle cache can show a high percentage that is not worth a card. The percentage still
    /// rides in Value.</para>
    /// </summary>
    private static double ScorePlanCacheBloat(Fact fact)
    {
        // Real memory bloat only — a high % on a trivially small single-use footprint is noise.
        if (fact.Metadata.GetValueOrDefault("single_use_size_mb") < PlanCacheBloatRule.SingleUseFloorMb) return 0.0;

        return PlanCacheBloatRule.LevelFor(fact.Value) switch
        {
            "CRITICAL" => 1.0,   // single-use plans > 50% (install/47:1485)
            "HIGH" => 0.75,      // single-use plans > 30% (install/47:1486)
            "MEDIUM" => 0.5,     // single-use plans > 20% (install/47:1487)
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores ring-buffer memory-pressure notifications (MEMORY_PRESSURE_EVENTS, Value = max of
    /// memory_indicators_process / memory_indicators_system over the window). Bands mirror the Dashboard's
    /// report.memory_pressure_events CASE (install/47): &gt;= 3 HIGH, &gt;= 2 MEDIUM, else LOW. HIGH earns the WARNING
    /// band (0.9), MEDIUM 0.5, which roots via the InferenceEngine incident threshold. LOW scores 0 as a backstop.
    /// </summary>
    private static double ScoreMemoryPressureEvents(Fact fact)
    {
        var maxIndicator = fact.Value; // max(process, system) memory-pressure indicator in the window
        if (maxIndicator >= 3) return 0.9;  // HIGH   - indicator >= 3 (install/47:230-231)
        if (maxIndicator >= 2) return 0.5;  // MEDIUM - indicator >= 2 (install/47:232-233)
        return 0.0;                         // LOW    - not a scored concern (install/47:234)
    }

    /// <summary>
    /// Scores TokenAndPermUserStore (security cache) growth off the context-only MEMORY_CLERKS fact, where the cache is
    /// the USERSTORE_TOKENPERM clerk_type entry. The Dashboard fires one WARNING at &gt;= 1 GB with no escalation
    /// (install/50), so this is a flat WARNING-band base (0.9). Other clerks score 0.
    /// </summary>
    private static double ScoreSecurityCache(Fact fact)
    {
        var securityCacheMb = fact.Metadata.GetValueOrDefault("USERSTORE_TOKENPERM");
        return securityCacheMb >= 1024.0 ? 0.9 : 0.0; // >= 1 GB -> flat WARNING (install/50:562,583)
    }

    /// <summary>
    /// Scores query-level aggregate facts.
    /// </summary>
    private static double ScoreQueryFact(Fact fact)
    {
        return fact.Key switch
        {
            // Spilled pages (8 KB each, sys.dm_exec_query_stats total_spills deltas) per OBSERVED hour (#7884), so the
            // same spill rate scores the same at every hours_back; the pair sits at the fleet tail, see the constants.
            "QUERY_SPILLS" => ApplyThresholdFormula(fact.Value / ObservedHours(fact), QuerySpillsWarningPagesPerObservedHour, QuerySpillsCriticalPagesPerObservedHour),
            // High DOP queries: concerning at 5, critical at 20 in the period
            "QUERY_HIGH_DOP" => ApplyThresholdFormula(fact.Value, 5, 20),
            // Parameter sensitivity: worst max/min worker-time ratio. Magnitude-driven —
            // concerning at 10x, critical at 100x — so a lone catastrophic plan still scores high.
            "PARAMETER_SENSITIVITY" => ApplyThresholdFormula(fact.Value, 10, 100),
            // Plan regression: the LEAD offender's per-exec cost factor vs its best plan. Concerning 2x, critical 10x.
            // #7417: the lead is the regression that lost the most CPU, not the largest factor, so a modest factor on a
            // costly statement scores modestly (2.1x scores 0.51, still past the 0.5 display bar: every kept row is 2x or more).
            "PLAN_REGRESSION" => ApplyThresholdFormula(fact.Value, 2, 10),
            // WS4: plan-XML advisories (advise-only) parsed from the top collected query plans. Each scores only when
            // Value (count) is at least 1 and roots a card via InferenceEngine.ConfigAdvisoryRootKeys. Index and warning
            // detail ride in the finding drill-down because Fact metadata is numeric only. MISSING_INDEX sits on the
            // Information rung (#3805, MissingIndexCorroborationSeverity) so a request never outranks a standing
            // misconfiguration.
            "MISSING_INDEX" => fact.Value > 0 ? MissingIndexCorroborationSeverity : 0.0,
            "PLAN_WARNING" => fact.Value > 0 ? 0.4 : 0.0,
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores config-source advisory facts. FILE_AUTOGROWTH_PERCENT (WS3) is a base-0.3 advisory. The server-level
    /// config keys (WS3) and server-health keys (WS5: CONFIG_IFI_DISABLED, CONFIG_LPIM_DISABLED, SERVER_MEMORY_DUMPS)
    /// score 0.4 only when the value is bad, so audit_config still sees every CONFIG_* fact but only a bad one roots a
    /// card (InferenceEngine.ConfigAdvisoryRootKeys). The WS5 keys are advise-only. Edition is not needed to decide
    /// "bad", only later for the recommended MAXDOP. Every other "config"-source fact is a leaf or amplifier with no
    /// base severity and scores 0 here.
    /// </summary>
    private static double ScoreConfigFact(Fact fact)
    {
        switch (fact.Key)
        {
            case "FILE_AUTOGROWTH_PERCENT":
                // Base 0.3 when at least one large percent-growth file was found; 0 otherwise.
                return fact.Metadata.GetValueOrDefault("file_count") > 0 ? 0.3 : 0.0;

            // #8883: the value is how many tempdb file-setup checks the server fails, and the collectors emit
            // the fact only when that is above zero. Advisory like FILE_AUTOGROWTH_PERCENT: no alert reads it.
            case "TEMPDB_FILE_SETUP":
                return fact.Value > 0 ? 0.3 : 0.0;

            // MAXDOP at 0 = unlimited parallelism — bad. Any other value is operator-chosen.
            case "CONFIG_MAXDOP":
                return fact.Value == 0 ? 0.4 : 0.0;

            // CTFP <= 5 (the default 5 and below) is too low for almost any workload.
            case "CONFIG_CTFP":
                return fact.Value <= 5 ? 0.4 : 0.0;

            // max server memory left at the 2 PB default = SQL can take all RAM, starving the OS.
            case "CONFIG_MAX_MEMORY_MB":
                return fact.Value == 2147483647 ? 0.4 : 0.0;

            // min server memory pinned near max — emitted by the collector ONLY when bad, so any
            // presence of this fact is a flag.
            case "CONFIG_MIN_MAX_MEMORY_NARROW":
                return 0.4;

            // Priority boost enabled (value_in_use == 1) is a Dashboard WARNING (install/50): it starves OS-critical
            // threads. Rare and clearly wrong, unlike a routine tuning choice such as MAXDOP/CTFP, so it scores the
            // WARNING band (0.9) rather than the 0.4 config-advisory base.
            case "CONFIG_PRIORITY_BOOST":
                return fact.Value == 1 ? 0.9 : 0.0;

            // Lightweight pooling / fiber mode enabled (value_in_use == 1) — a Dashboard WARNING
            // (install/50:401: "Lightweight pooling (fiber mode) is enabled ... issues with OLEDB and other
            // components"). Same rationale: rare, clearly-wrong, WARNING band (0.9).
            case "CONFIG_LIGHTWEIGHT_POOLING":
                return fact.Value == 1 ? 0.9 : 0.0;

            // WS5 server-health advisories (advise-only — no Apply). Each carries the bad/good
            // signal in Value so it scores its 0.4 advisory base only when bad and 0 otherwise;
            // the noise-control gating (Express / small-RAM for LPIM, dumps>0, IFI-known) lives in
            // the collectors so a fact that would score 0 is simply never emitted.

            // IFI off (Value == 0) is universally good advice — always advisory when known.
            case "CONFIG_IFI_DISABLED":
                return fact.Value == 0 ? 0.4 : 0.0;

            // LPIM off (Value == 0). The collector only emits this when it plausibly matters
            // (not Express, meaningful RAM), so reaching the scorer with Value 0 is already a flag.
            case "CONFIG_LPIM_DISABLED":
                return fact.Value == 0 ? 0.4 : 0.0;

            // A memory dump always warrants a look — advisory when the count is > 0.
            case "SERVER_MEMORY_DUMPS":
                return fact.Value > 0 ? 0.4 : 0.0;

            default:
                return 0.0;
        }
    }

    /// <summary>
    /// Scores database configuration facts. Auto-shrink and auto-close are always bad. RCSI-off gets a low base that
    /// only becomes visible through amplifiers when reader/writer lock contention (LCK_M_S, LCK_M_IS) is present.
    /// </summary>
    private static double ScoreDatabaseConfigFact(Fact fact)
    {
        /* #7675: a Query Store stopped on an internal error. One that is meant to record (desired READ_WRITE) is a Warning: the monitored
           database has no new Query Store rows at all. One that was turned OFF and then errored is an advisory, below the display bar of an
           incident but rooted as a standing config advisory. */
        if (fact.Key == "QUERY_STORE_ERROR")
            return fact.Metadata.GetValueOrDefault("read_write_count") > 0 ? 0.9 : 0.4;

        if (fact.Key != "DB_CONFIG") return 0.0;

        var autoShrink = fact.Metadata.GetValueOrDefault("auto_shrink_on_count");
        var autoClose = fact.Metadata.GetValueOrDefault("auto_close_on_count");
        var pageVerifyBad = fact.Metadata.GetValueOrDefault("page_verify_not_checksum_count");
        var rcsiOff = fact.Metadata.GetValueOrDefault("rcsi_off_count");

        var score = 0.0;

        // Auto-shrink, auto-close, bad page verify are always concerning
        if (autoShrink > 0 || autoClose > 0 || pageVerifyBad > 0)
            score = Math.Max(score, Math.Min((autoShrink + autoClose + pageVerifyBad) * 0.3, 1.0));

        // RCSI-off: low base (0.3) — below display threshold alone.
        // Amplifiers for LCK_M_S/LCK_M_IS push it above 0.5 when reader/writer
        // contention confirms RCSI would help.
        if (rcsiOff > 0)
            score = Math.Max(score, 0.3);

        // Query Store disabled on a user database is an INFO advisory (install/50). Read from the counts every collector
        // emits: query_store_on_count below database_count (both exclude system DBs) means a user DB has it off.
        // 0.3 keeps it in the INFO band (below 0.75) like the Dashboard. Both counts must be present.
        if (fact.Metadata.TryGetValue("database_count", out var dbCount) && dbCount > 0
            && fact.Metadata.TryGetValue("query_store_on_count", out var queryStoreOn)
            && queryStoreOn < dbCount)
            score = Math.Max(score, 0.3);

        return score;
    }

    /// <summary>
    /// Scores running job facts. Long-running jobs are a signal.
    /// </summary>
    private static double ScoreJobFact(Fact fact)
    {
        return fact.Key switch
        {
            // Long-running jobs: concerning at 1, critical at 3
            "RUNNING_JOBS" => ApplyThresholdFormula(fact.Value, 1, 3),
            _ => 0.0
        };
    }

    /// <summary>
    /// Scores disk space facts (Value = the tightest volume's free fraction, <c>min_free_mb</c> = its free MB). Free
    /// space is a measurement, so it reaches Critical without corroboration (#7583): under the low disk alert's critical
    /// cut (<see cref="DiskCriticalCut"/>, percent or GB) the score is 1.5, so the alert and the finding agree. Above
    /// the cut the base stays under Critical: a flat 1.0 under 5% free, easing to 0 at 20% free.
    /// The cut is the alert's shipped default (3 percent, 2 GB) because the scorer is settings-free and the fact
    /// carries no alert settings.
    /// </summary>
    private static double ScoreDiskFact(Fact fact)
    {
        if (fact.Key != "DISK_SPACE") return 0.0;

        var freePct = fact.Value;
        /* min_free_mb is the scoring volume's own free MB (#7179); a fact without it skips the GB side. */
        var freeGb = fact.Metadata.TryGetValue("min_free_mb", out var freeMb) ? freeMb / 1024.0 : double.PositiveInfinity;
        if (DiskCriticalCut.IsCriticallyLow(freePct * 100.0, freeGb, DiskCriticalCut.FreePercent, DiskCriticalCut.FreeGb)) return 1.5;
        // Invert: lower free space is worse. Under 5% is a flat Warning, concerning < 10%
        if (freePct < 0.05) return 1.0;
        if (freePct < 0.10) return 0.5 + 0.5 * (0.10 - freePct) / 0.05;
        if (freePct < 0.20) return 0.5 * (0.20 - freePct) / 0.10;
        return 0.0;
    }

    /// <summary>
    /// Scores bad actor queries by execution count tier x per-execution impact: the tier gets a query in the door and
    /// per-execution impact (100K runs at 1ms CPU vs 5s CPU) decides how bad it is.
    /// </summary>
    private static double ScoreBadActorFact(Fact fact)
    {
        var execCount = fact.Metadata.GetValueOrDefault("execution_count");
        var avgCpuMs = fact.Metadata.GetValueOrDefault("avg_cpu_ms");
        var avgReads = fact.Metadata.GetValueOrDefault("avg_reads");

        // Execution count tier base — higher tiers for more frequent queries
        var tierBase = execCount switch
        {
            < 1_000 => 0.5,
            < 10_000 => 0.7,
            < 100_000 => 0.85,
            _ => 1.0
        };

        // Per-execution impact: use the worse of CPU or reads
        // CPU: concerning at 50ms, critical at 2000ms
        var cpuImpact = ApplyThresholdFormula(avgCpuMs, 50, 2000);
        // Reads: concerning at 5K, critical at 250K
        var readsImpact = ApplyThresholdFormula(avgReads, 5_000, 250_000);

        var impact = Math.Max(cpuImpact, readsImpact);

        // Final: tier * impact. Both must be meaningful.
        // A high-frequency query with trivial per-execution cost won't score.
        // A heavy query that only runs once won't score high either.
        return tierBase * impact;
    }

    /// <summary>
    /// The MISSING_INDEX root's severity (#3805): the Information rung, the same 0.25 as
    /// <see cref="ConfigChangeAttribution.InformationSeverity"/>. Inside the INFO band (below 0.75), below every
    /// standing misconfiguration advisory (0.4 CONFIG_*, 0.3 FILE_AUTOGROWTH_PERCENT), and above 0 so the story still
    /// roots (InferenceEngine.ConfigAdvisoryRootKeys), persists, recurs and mutes under its story_path_hash.
    /// A request is weak evidence (plan-cache-bounded counters, a statement-scoped estimate) that corroborates a
    /// measured-slow plan and never drives a finding. It still roots because the graph has no edge from a measured
    /// root to MISSING_INDEX, so unrooted it would vanish with the drill-down's CREATE statements. Adding those edges
    /// changes every co-firing story's path hash (every standing mute).
    /// </summary>
    public const double MissingIndexCorroborationSeverity = 0.25;

    // Wait-profile severity ramp (see the ANOMALY_WAIT_PROFILE arm). Floor matches the detectors' DefaultRatioThreshold.
    // Uncalibrated (#3538 A5): the fleet measurement graded each wait type's fraction of a window, not this
    // peak-over-baseline-mean ratio. Calibrating needs the detector's own ratio distribution, so 4x/12x stand as reasoned.
    private const double WaitProfileRatioFloor = 4.0;
    private const double WaitProfileRatioSpan = 8.0;

    // Bounded-metric low-quality fallback ramp (see the z-score anomaly arm). On a thin baseline (baseline_low_quality=1)
    // the stored deviation_sigma is a small real z that the 2σ gate would zero out, so grade off the absolute
    // exceedance (peak / the absolute-fallback bar, >= 1.0 on a fire): 0.5 at the bar (clears InferenceEngine's 0.5
    // entry-point), 1.0 at 2x the bar. Uncalibrated: 2x is the span every deviation ramp saturates at, and calibrating
    // needs a young store's exceedance distribution.
    private const double LowQualityFallbackSpan = 1.0;

    /* #3538 A7: the per-observed-hour gates two wait facts carry before their fraction is graded. Both
       were absolute totals before — THREADPOOL >= 3,600,000 ms, PAGELATCH_UP > 10,000 ms — applied to
       whatever window the caller asked for, so hours_back changed the verdict on an unchanged server:
       a THREADPOOL total that is a quarter of a 4 h window (the shipped default, where these were tuned)
       is the WHOLE of a 1 h window and 0.6% of a 168 h one, while a PAGELATCH_UP bar meant for one hour
       of wait_stats was met by 42x the exposure at a week. Dividing by ObservedHours(fact) makes the
       same per-hour rate score the same at every window; dividing by OBSERVED rather than nominal hours
       (#3538 A2) keeps collector downtime from deflating the rate the way it deflated the fractions. */

    /// <summary>
    /// THREADPOOL: the wait total per observed hour below which the fact is thread-pool housekeeping, not exhaustion.
    /// 15 min/hr is an absolute 1 h bar expressed at the 4 h default window, so behavior there is the 1 h bar
    /// and window-invariant elsewhere. In fraction terms it is 0.25 of observed time (the numerator sums concurrent
    /// waiters), so THREADPOOL's GetWaitThresholds pair (0.01, null) is dominated by this gate. The bar is set by what
    /// exhaustion is, not by where a healthy fleet sits.
    /// </summary>
    private const double ThreadpoolMinWaitMsPerObservedHour = 900_000;

    /// <summary>
    /// THREADPOOL: the minimum average wait per task. A one-second average means tasks are queued for a worker, not
    /// briefly parked during pool growth. Not a rate, so it needs no window scaling.
    /// </summary>
    private const double ThreadpoolMinAvgMsPerWait = 1_000;

    /// <summary>
    /// PAGELATCH_UP: the wait total per observed hour above which the fact scores its flat 0.5. 10 s/hr is the ported
    /// source's own bar at its own window: report.tempdb_contention_analysis sums PAGELATCH_UP for the last hour
    /// (install/47) and trips at &gt; 10000 ms. A one-hour bar applied to a longer window is more sensitive at
    /// the default 4 h and far more at a week (#3538 A7). A 2.5 s/hr bar was rejected because it would make the
    /// default window length the calibration. A 10 s burst inside one hour of a longer window averages out
    /// (the per-sample-vs-window class, #3538 A8).
    /// </summary>
    private const double PagelatchUpMinWaitMsPerObservedHour = 10_000;

    /// <summary>
    /// QUERY_SPILLS (#7884): spilled 8 KB pages per observed hour at which the fact enters the warning ramp (0.5) and
    /// saturates (1.0). Value is the window's page total, so <see cref="ScoreQueryFact"/> divides it by
    /// <see cref="ObservedHours"/> first, from the <c>period_duration_ms</c> and <c>coverage_fraction</c> both
    /// producers stamp. The pair marks the tail of the fleet (about p90 and p99), because a bar at the median would
    /// flag half of all server-hours. A total-pages bar cannot work since it scales with hours_back. A spill burst
    /// inside one hour of a long window averages out (the per-sample-vs-window class, #3538 A8).
    /// </summary>
    internal const double QuerySpillsWarningPagesPerObservedHour = 57_000;
    internal const double QuerySpillsCriticalPagesPerObservedHour = 173_000;

    // Layer-3 tuning-class severity ceiling (see ScoreAll). Parallelism/anomaly signals describe a tuning
    // opportunity, not an outage — their FINAL severity is capped here (bands are >= 1.5 CRITICAL) unless an
    // impact peer co-fired or (#3526, ANOMALY_* only) the anomaly's own deviation is extreme. 1.49 keeps a
    // capped fact in the WARNING band without touching SeverityBand.
    private const double TuningClassSeverityCeiling = 1.49;

    /* #3526: the extremity escape's multiple (see IsExtremeAnomaly). An anomaly leaves the tuning-class cap
       when its deviation is this many times the cutoff it FIRED at. Every deviation ramp saturates its base
       at 2x its anchor (ScoreAnomalyFact: 0.5 at the anchor, 1.0 at 2x), so 3x sits a full anchor PAST the
       point where the ramp stopped distinguishing — "extreme" means "so far out the scorer ran out of
       scale", not "the top of the ramp". The arithmetic per path, with the detectors' shipped cutoffs
       (AnomalyThresholds): robust modified-z 3.5 → the escape opens at 10.5σ; heavy-tail modified-z 5.0
       (waits, query duration) → 15σ; classical z 2.0 (rollup-bound metrics, pre-#1743 facts) → 6σ — the
       #1743 fleet measurement read a busy tenant's REAL 2-3x evening surge at 1.4-2.0 classical sigmas,
       so 6 classical sigmas against a stddev that history has already inflated is a genuinely rare
       reading, not a busy evening. All three sit under the 25σ display cap (SigmaDisplayCap), so a fact
       can actually carry them. The never-blind fallback path (baseline_low_quality) has no meaningful
       sigma, so it escapes only at 3x its ABSOLUTE bar (fallback_exceedance >= 3): I/O latency 150 ms,
       batch requests 15,000/s, sessions 1,500, query duration 15 s total elapsed — and CPU (bar 90%) and
       memory total/target (bar 101%) can never reach 3x their bars, so a young store's CPU or memory
       anomaly cannot escape on an untrustworthy baseline at all, which is correct: "we do not know your
       normal yet" is not evidence of an outage. An operator who scales a metric's deviation threshold
       scales its fire_threshold with it (ModifiedZThresholdFor), so the escape bar tracks the knob — up
       to the display cap: AnomalyGate clamps the stored deviation_sigma at SigmaDisplayCap (25σ) BEFORE
       the scorer ever sees it, so a bar above 25σ would be unreachable and the escape would go silently
       dead for exactly the deployments that tuned a metric hard (a knob past ~8.3x the shipped anchor
       puts 3x over 25) — the same "structurally quietest" defect this constant exists to fix, just for a
       differently-tuned store. IsExtremeAnomaly therefore takes min(3x anchor, SigmaDisplayCap): a sigma
       pinned at the cap means "at least 25σ", which is extreme under any anchor an operator can set. The
       wait profile's modified_z is not display-capped (BaselineMath.ModifiedZScore) and needs no such
       bound. */
    private const double ExtremeAnomalyMultiple = 3.0;

    /// <summary>
    /// Tuning-class keys whose final severity is capped at the WARNING ceiling (Layer 3) unless an impact peer
    /// co-fired: parallelism (CXPACKET/CXCONSUMER), excessive-DOP queries, and every anomaly fact. An anomaly leaves the
    /// cap only when <see cref="IsExtremeAnomaly"/> holds (#3526). QUERY_HIGH_DOP membership is forward-safety.
    /// </summary>
    private static bool IsTuningClassKey(string key) =>
        key is "CXPACKET" or "CXCONSUMER" or "QUERY_HIGH_DOP"
        || key.StartsWith("ANOMALY_", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The deviation-scored anomaly families (z-score / modified-z detectors graded off <c>deviation_sigma</c> against
    /// <c>fire_threshold</c>, or off <c>fallback_exceedance</c> on the low-quality path). Shared by
    /// <see cref="ScoreAnomalyFact"/> and <see cref="IsExtremeAnomaly"/> so the two cannot route a key differently.
    /// </summary>
    private static bool IsDeviationScoredAnomalyKey(string key) =>
        /* #3542: the PostgreSQL z-score families are registered in PgTargetScorer, not here — the shared
           extremity escape and ramp then read the same AnomalyGate metadata for both engines (#3584). */
        PgTargetScorer.IsDeviationScoredAnomalyKey(key)
        || key.StartsWith("ANOMALY_CPU_SPIKE", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_READ_LATENCY", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_WRITE_LATENCY", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_BATCH_REQUESTS", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_SESSION_SPIKE", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_QUERY_DURATION", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("ANOMALY_MEMORY_PRESSURE", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #1743: the cutoff a deviation-scored anomaly fired at (the detector's <c>fire_threshold</c>), or 2.0 when the
    /// fact carries none. The severity ramp anchors here and the extremity escape is a multiple of it.
    /// </summary>
    private static double FireAnchor(Fact fact)
    {
        var anchor = fact.Metadata.GetValueOrDefault("fire_threshold", 2.0);
        return anchor <= 0 ? 2.0 : anchor;
    }

    /// <summary>
    /// #3526: whether an ANOMALY_* fact's deviation is extreme enough to leave the Layer-3 cap on its own evidence (see
    /// <see cref="ExtremeAnomalyMultiple"/>). Routes each family off the same metadata its severity ramp grades from:
    /// <list type="bullet">
    ///   <item>Deviation-scored, trustworthy baseline: <c>deviation_sigma &gt;= 3 x fire_threshold</c>.</item>
    ///   <item>Deviation-scored, low-quality baseline: <c>fallback_exceedance &gt;= 3</c>, because the stored sigma is
    ///     the small z the detector refused to trust.</item>
    ///   <item>ANOMALY_WAIT_PROFILE on the robust trigger: <c>modified_z &gt;= 3 x 5.0</c>. On the ratio trigger:
    ///     <c>ratio &gt;= 3 x 4.0</c>. Never for <c>is_new</c>, whose sentinel ratio (NoBaselineRatio, 100) is a scoring
    ///     device, not a measurement.</item>
    ///   <item>ANOMALY_PG_WAIT_PROFILE (#3691): the same readings through
    ///     <see cref="PgTargetScorer.IsExtremeWaitProfileAnomaly"/>, with the ratio arm anchored on the PostgreSQL
    ///     profile's own firing multiple. The PostgreSQL deadlock-rate ratio family stays capped.</item>
    /// </list>
    /// The ratio, count and delta families (blocking and deadlock spikes, day-over-day growth, legacy per-type
    /// ANOMALY_WAIT_ facts) stay capped: none is graded in sigmas, and the blocking and deadlock classes reach CRITICAL
    /// through their never-capped impact keys (BLOCKING_EVENTS, BLOCKING_CHAIN, DEADLOCKS).
    /// </summary>
    private static bool IsExtremeAnomaly(Fact fact)
    {
        if (!fact.Key.StartsWith("ANOMALY_", StringComparison.OrdinalIgnoreCase)) return false;

        if (IsDeviationScoredAnomalyKey(fact.Key))
        {
            if (fact.Metadata.GetValueOrDefault("baseline_low_quality") >= 1.0)
                return fact.Metadata.GetValueOrDefault("fallback_exceedance") >= ExtremeAnomalyMultiple;

            // Bounded at the display cap — see ExtremeAnomalyMultiple: the stored sigma can never exceed it.
            var escapeBar = Math.Min(ExtremeAnomalyMultiple * FireAnchor(fact), Baselines.AnomalyThresholds.SigmaDisplayCap);
            return fact.Metadata.GetValueOrDefault("deviation_sigma") >= escapeBar;
        }

        /* #3691 (#3689 §5 residue): the PostgreSQL wait profile escapes the same way its SQL Server twin
           below does — the one PG arm, delegating so the predicate sits beside the ramp it must agree with
           (PgTargetScorer.ScoreRatioAnomaly): same is_new refusal, same 3x heavy-tail modified-z bar on a
           robust bucket, and 3x ITS OWN ratio anchor (PgRatioAnomalyThreshold) otherwise, where the arm below
           reads 3x WaitProfileRatioFloor. The multiple is passed so "extreme" is one number for both engines. */
        if (PgTargetScorer.IsPgRatioAnomalyKey(fact.Key))
            return PgTargetScorer.IsExtremeWaitProfileAnomaly(fact, ExtremeAnomalyMultiple);

        if (fact.Key.StartsWith("ANOMALY_WAIT_PROFILE", StringComparison.OrdinalIgnoreCase))
        {
            if (fact.Metadata.GetValueOrDefault("is_new") > 0) return false;
            var modifiedZ = fact.Metadata.GetValueOrDefault("modified_z");
            if (modifiedZ > 0)
                return modifiedZ >= ExtremeAnomalyMultiple * Baselines.AnomalyThresholds.HeavyTailModifiedZThreshold;
            return fact.Metadata.GetValueOrDefault("ratio") >= ExtremeAnomalyMultiple * WaitProfileRatioFloor;
        }

        return false;
    }

    /// <summary>
    /// Scores anomaly facts by deviation from baseline: 2σ is 0.5 and 4σ is 1.0. Count-based anomalies (blocking and
    /// deadlock spikes) use the ratio instead.
    /// </summary>
    private static double ScoreAnomalyFact(Fact fact)
    {
        /* #3542: the PostgreSQL ratio families (deadlock rate) have their own ramp — the SQL Server ratio
           arms below recognise ANOMALY_BLOCKING_SPIKE / ANOMALY_DEADLOCK_SPIKE by literal prefix and would
           never see them. The PostgreSQL z-score families deliberately fall THROUGH to the shared
           deviation ramp below via IsDeviationScoredAnomalyKey. */
        if (PgTargetScorer.IsPgRatioAnomalyKey(fact.Key))
            return PgTargetScorer.ScoreRatioAnomaly(fact);

        if (IsDeviationScoredAnomalyKey(fact.Key))
        {
            // Deviation-based scoring: 2σ = 0.5, 4σ = 1.0
            var deviation = fact.Metadata.GetValueOrDefault("deviation_sigma");
            var confidence = fact.Metadata.GetValueOrDefault("confidence", 1.0);

            // Thin baseline: the detector's quality gate fired on the absolute-fallback bar, so deviation_sigma is the
            // real (small) z. The 2σ gate below would zero it and InferenceEngine would drop the finding (Severity must
            // clear 0.5 to root), defeating the guarantee to fire on the absolute bar. Grade off the absolute exceedance
            // instead: >= 1.0 on a fire, floor 0.5, ramping to 1.0 at 2x the bar.
            if (fact.Metadata.GetValueOrDefault("baseline_low_quality") >= 1.0)
            {
                var over = Math.Max(0.0, fact.Metadata.GetValueOrDefault("fallback_exceedance") - 1.0);
                // Floor after the confidence multiply. Confidence (BaselineBucket.Confidence, metadata["confidence"]) sits
                // below 1.0 on exactly this thin baseline, so the unfloored product would fall under InferenceEngine's 0.5
                // root entry-point and drop a fired anomaly. Math.Max(0.5, ...) keeps it rootable.
                return Math.Max(0.5, (0.5 + 0.5 * Math.Min(over / LowQualityFallbackSpan, 1.0)) * confidence);
            }

            /* #1743: the ramp anchors on the cutoff the fact actually FIRED at (carried by the
               detector as fire_threshold), saturating at 2x the anchor — exactly the old 2σ→4σ
               shape for classical fires and for pre-#1743 facts (default 2.0), and the same
               proportional shape for robust fires at 3.5 or 5.0. Without the anchor, a family
               firing at 5σ scores saturated-flat 1.0 forever against a ramp built for 2σ fires. */
            var anchor = FireAnchor(fact);
            if (deviation < anchor) return 0.0;
            var base_score = 0.5 + 0.5 * Math.Min((deviation - anchor) / anchor, 1.0);
            return base_score * confidence;
        }

        // ANOMALY_WAIT_PROFILE must precede the generic ANOMALY_WAIT_ branch below, which it also prefix-matches.
        // The ratio is per-second (peak window all-types ms/sec over baseline mean): 4x is 0.5, saturating at 12x.
        // Starting values matching the detectors' DefaultRatioThreshold, uncalibrated (see WaitProfileRatioFloor).
        if (fact.Key.StartsWith("ANOMALY_WAIT_PROFILE", StringComparison.OrdinalIgnoreCase))
        {
            /* #1743: detectors with robust baselines fire this fact on the MODIFIED z-score, and
               carry it as modified_z — grade off the same statistic, or the masked-surge class the
               robust trigger exists to catch (real sustained deviations whose ratio sits under 4x
               against a burst-inflated mean) would be zeroed right after being caught. Ramp mirrors
               the ratio's shape: 0.5 at the 5.0 firing cutoff, saturating to 1.0 at 15σ. A fact
               without modified_z (pre-#1743 detector, robust-less bucket, or the is_new fallback
               whose sentinel ratio must keep scoring) keeps the ratio ramp unchanged. */
            var modifiedZ = fact.Metadata.GetValueOrDefault("modified_z");
            var isNewProfile = fact.Metadata.GetValueOrDefault("is_new") > 0;
            if (modifiedZ > 0 && !isNewProfile)
            {
                if (modifiedZ < Baselines.AnomalyThresholds.HeavyTailModifiedZThreshold) return 0.0;
                return 0.5 + 0.5 * Math.Min(
                    (modifiedZ - Baselines.AnomalyThresholds.HeavyTailModifiedZThreshold) / 10.0, 1.0);
            }
            var ratio = fact.Metadata.GetValueOrDefault("ratio");
            if (ratio < WaitProfileRatioFloor) return 0.0;
            return 0.5 + 0.5 * Math.Min((ratio - WaitProfileRatioFloor) / WaitProfileRatioSpan, 1.0);
        }

        if (fact.Key.StartsWith("ANOMALY_WAIT_", StringComparison.OrdinalIgnoreCase))
        {
            // Legacy per-type wait anomaly (detectors now emit ANOMALY_WAIT_PROFILE instead; kept for
            // any pre-upgrade persisted facts). Ratio-based scoring: 5x = 0.5, 20x = 1.0.
            var ratio = fact.Metadata.GetValueOrDefault("ratio");
            if (ratio < 5) return 0.0;
            return 0.5 + 0.5 * Math.Min((ratio - 5.0) / 15.0, 1.0);
        }

        if (fact.Key.StartsWith("ANOMALY_BLOCKING_SPIKE", StringComparison.OrdinalIgnoreCase) || fact.Key.StartsWith("ANOMALY_DEADLOCK_SPIKE", StringComparison.OrdinalIgnoreCase))
        {
            // Ratio-based: 3x = 0.5, 10x = 1.0
            var ratio = fact.Metadata.GetValueOrDefault("ratio");
            if (ratio < 3) return 0.0;
            return 0.5 + 0.5 * Math.Min((ratio - 3.0) / 7.0, 1.0);
        }

        if (fact.Key.StartsWith("ANOMALY_OBJECT_GROWTH", StringComparison.OrdinalIgnoreCase))
        {
            // Ratio of growth vs the trip threshold: 1x = 0.4, 5x = 1.0 (day-over-day table growth)
            var ratio = fact.Metadata.GetValueOrDefault("growth_ratio");
            if (ratio < 1.0) return 0.0;
            return 0.4 + 0.6 * Math.Min((ratio - 1.0) / 4.0, 1.0);
        }

        if (fact.Key.StartsWith("ANOMALY_OBJECT_CONTENTION", StringComparison.OrdinalIgnoreCase))
        {
            // Ratio of new lock-wait ms vs the trip threshold: 1x = 0.4, 10x = 1.0
            var ratio = fact.Metadata.GetValueOrDefault("contention_ratio");
            if (ratio < 1.0) return 0.0;
            return 0.4 + 0.6 * Math.Min((ratio - 1.0) / 9.0, 1.0);
        }

        return 0.0;
    }

    /// <summary>
    /// Generic threshold formula used by waits, latency, and count-based metrics.
    /// Critical == null means "concerning only" — hitting concerning = 1.0.
    /// </summary>
    internal static double ApplyThresholdFormula(double value, double concerning, double? critical)
    {
        if (value <= 0) return 0.0;

        if (critical == null)
            return Math.Min(value / concerning, 1.0);

        if (value >= critical.Value)
            return 1.0;

        if (value >= concerning)
            return 0.5 + 0.5 * (value - concerning) / (critical.Value - concerning);

        return 0.5 * (value / concerning);
    }

    /// <summary>
    /// Returns amplifier definitions for a fact. Each has a description, a boost value, and a predicate that evaluates
    /// against the current fact set.
    /// </summary>
    private static List<AmplifierDefinition> GetAmplifiers(Fact fact)
    {
        return fact.Key switch
        {
            "SOS_SCHEDULER_YIELD" => SosSchedulerYieldAmplifiers(),
            "CXPACKET" => CxPacketAmplifiers(),
            "THREADPOOL" => ThreadpoolAmplifiers(),
            "PAGEIOLATCH_SH" or "PAGEIOLATCH_EX" => PageiolatchAmplifiers(),
            "LATCH_EX" or "LATCH_SH" => LatchAmplifiers(),
            "BLOCKING_EVENTS" => BlockingEventsAmplifiers(),
            "BLOCKING_CHAIN" => BlockingChainAmplifiers(),
            "RESOURCE_SEMAPHORE_QUERY_COMPILE" => ResourceSemaphoreQueryCompileAmplifiers(),
            "DEADLOCKS" => DeadlockAmplifiers(),
            "LCK" => LckAmplifiers(),
            "CPU_SQL_PERCENT" => CpuSqlPercentAmplifiers(),
            "CPU_SPIKE" => CpuSpikeAmplifiers(),
            "IO_READ_LATENCY_MS" => IoReadLatencyAmplifiers(),
            "IO_WRITE_LATENCY_MS" => IoWriteLatencyAmplifiers(),
            "MEMORY_GRANT_PENDING" => MemoryGrantAmplifiers(),
            "QUERY_SPILLS" => QuerySpillAmplifiers(),
            "PARAMETER_SENSITIVITY" => ParameterSensitivityAmplifiers(),
            "PLAN_REGRESSION" => PlanRegressionAmplifiers(),
            "DB_CONFIG" => DbConfigAmplifiers(),
            "DISK_SPACE" => DiskSpaceAmplifiers(),
            /* #3542: BEFORE the ANOMALY_ arm, so ANOMALY_PG_* routes to the PostgreSQL table and not to the
               SQL Server load-family confirmers (CPU_SQL_PERCENT is not a fact a PostgreSQL pass can emit). */
            _ when PgTargetScorer.IsPgKey(fact.Key) => PgTargetScorer.Amplifiers(fact.Key),
            _ when fact.Key.StartsWith("ANOMALY_", StringComparison.OrdinalIgnoreCase) => AnomalyAmplifiers(fact.Key),
            _ => []
        };
    }

    /// <summary>
    /// #3526: the anomaly co-fire arm, so baseline-engine findings can leave their 1.0 base. A sibling anomaly family
    /// firing in the same window (BaseSeverity &gt; 0, since the scorer zeroes anything under its cutoff) is a co-fire,
    /// and so is a measured absolute fact confirming the same pressure (SQL CPU &gt;= 80%, the I/O-latency fact at its
    /// concerning bar, grant waiters, the buffer-pool and log waits at their own arms' bars).
    ///
    /// <para>The magnitudes let corroboration carry an extreme anomaly past the 1.5 notify floor and nothing carry a
    /// routine one there:</para>
    /// <list type="bullet">
    ///   <item>Base at the fire threshold (0.5) with two co-fires: 0.5 x 1.6 = 0.8. Never reaches 1.5, and the Layer-3
    ///     cap holds because the anomaly is not extreme.</item>
    ///   <item>Base saturated but routine (2x the anchor, 1.0) with three co-fires: 1.9, capped to 1.49. Saturation is
    ///     not extremity, and the cap keeps a busy evening from paging.</item>
    ///   <item>Base extreme (&gt;= 3x the anchor, cap released) alone: 1.0. A lone extreme reading does not page, since
    ///     it is the shape a collector hiccup or a variance-collapsed baseline produces.</item>
    ///   <item>Base extreme with one +0.3 co-fire: 1.3, WARNING. With two: 1.6, pages. A +0.3 and a +0.2 land on 1.5
    ///     exactly, so two independent corroborators is the bar.</item>
    /// </list>
    /// </summary>
    private static List<AmplifierDefinition> AnomalyAmplifiers(string key)
    {
        if (key.StartsWith("ANOMALY_SESSION_SPIKE", StringComparison.OrdinalIgnoreCase)
            || key.StartsWith("ANOMALY_BATCH_REQUESTS", StringComparison.OrdinalIgnoreCase)
            || key.StartsWith("ANOMALY_CPU_SPIKE", StringComparison.OrdinalIgnoreCase)
            || key.StartsWith("ANOMALY_QUERY_DURATION", StringComparison.OrdinalIgnoreCase))
            return LoadAnomalyAmplifiers(key);

        if (key.StartsWith("ANOMALY_READ_LATENCY", StringComparison.OrdinalIgnoreCase))
            return ReadLatencyAnomalyAmplifiers();

        if (key.StartsWith("ANOMALY_WRITE_LATENCY", StringComparison.OrdinalIgnoreCase))
            return WriteLatencyAnomalyAmplifiers();

        if (key.StartsWith("ANOMALY_WAIT_PROFILE", StringComparison.OrdinalIgnoreCase))
            return WaitProfileAnomalyAmplifiers();

        if (key.StartsWith("ANOMALY_MEMORY_PRESSURE", StringComparison.OrdinalIgnoreCase))
            return MemoryPressureAnomalyAmplifiers();

        // Blocking/deadlock spikes and the object-stats anomalies have no arm: they are not released from
        // the cap (IsExtremeAnomaly) and their impact lives in the never-capped BLOCKING_* / DEADLOCKS keys.
        return [];
    }

    /// <summary>
    /// A sibling anomaly family fired in the same window against its own baseline. The self-key is
    /// skipped by the callers, so a family never corroborates itself.
    /// </summary>
    private static bool AnomalyCoFired(Dictionary<string, Fact> facts, string siblingKey) =>
        facts.TryGetValue(siblingKey, out var sibling) && sibling.BaseSeverity > 0;

    /// <summary>
    /// The load family (sessions, batch requests, CPU, query duration) corroborate one another and are confirmed by
    /// measured SQL CPU at the 80% bar the SOS and compile-gateway arms use. Each sibling is +0.3 and the root's own
    /// key is omitted.
    /// </summary>
    private static List<AmplifierDefinition> LoadAnomalyAmplifiers(string selfKey)
    {
        var amplifiers = new List<AmplifierDefinition>();
        void Sibling(string siblingKey, string description)
        {
            if (selfKey.StartsWith(siblingKey, StringComparison.OrdinalIgnoreCase)) return;
            amplifiers.Add(new()
            {
                Description = description,
                Boost = 0.3,
                Predicate = facts => AnomalyCoFired(facts, siblingKey)
            });
        }

        Sibling("ANOMALY_SESSION_SPIKE", "Session-count anomaly co-fired: the surge is visible in connections too");
        Sibling("ANOMALY_BATCH_REQUESTS", "Batch-request anomaly co-fired: the surge is visible in throughput too");
        Sibling("ANOMALY_CPU_SPIKE", "CPU anomaly co-fired: the surge is consuming CPU far above this server's norm");
        Sibling("ANOMALY_QUERY_DURATION", "Query-duration anomaly co-fired: the surge is slowing queries");
        amplifiers.Add(new()
        {
            Description = "SQL Server CPU >= 80%: the surge is consuming real CPU, not just moving a counter",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("CPU_SQL_PERCENT", out var cpu) && cpu.Value >= 80
        });
        return amplifiers;
    }

    /// <summary>
    /// ANOMALY_READ_LATENCY: a per-server read-latency deviation confirmed by the absolute read-latency fact at its
    /// concerning bar (20 ms), the wait profile shifting, write latency deviating alongside (a storage-side event, not
    /// one hot file), and PAGEIOLATCH at the IO_READ_LATENCY_MS arm's own 10% bar.
    /// </summary>
    private static List<AmplifierDefinition> ReadLatencyAnomalyAmplifiers() =>
    [
        new()
        {
            Description = "Read latency at the absolute concerning bar: slow for any server, not only against this baseline",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("IO_READ_LATENCY_MS", out var io) && io.BaseSeverity >= 0.5
        },
        new()
        {
            Description = "Wait-profile anomaly co-fired: queries are waiting on the slow reads",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_WAIT_PROFILE")
        },
        new()
        {
            Description = "Write-latency anomaly co-fired: the storage path is slow in both directions",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_WRITE_LATENCY")
        },
        new()
        {
            Description = "PAGEIOLATCH waits elevated: buffer pool misses confirm the read pressure",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "PAGEIOLATCH_SH", 0.10)
                              || HasSignificantWait(facts, "PAGEIOLATCH_EX", 0.10)
        }
    ];

    /// <summary>
    /// ANOMALY_WRITE_LATENCY: the write-side twin, confirmed by the absolute write-latency fact at its concerning bar
    /// (10 ms), the wait profile shifting, read latency deviating, and WRITELOG at the IO_WRITE_LATENCY_MS arm's 5% bar.
    /// </summary>
    private static List<AmplifierDefinition> WriteLatencyAnomalyAmplifiers() =>
    [
        new()
        {
            Description = "Write latency at the absolute concerning bar: slow for any server, not only against this baseline",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("IO_WRITE_LATENCY_MS", out var io) && io.BaseSeverity >= 0.5
        },
        new()
        {
            Description = "Wait-profile anomaly co-fired: queries are waiting on the slow writes",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_WAIT_PROFILE")
        },
        new()
        {
            Description = "Read-latency anomaly co-fired: the storage path is slow in both directions",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_READ_LATENCY")
        },
        new()
        {
            Description = "WRITELOG waits elevated: transaction log I/O confirms the write pressure",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "WRITELOG", 0.05)
        }
    ];

    /// <summary>
    /// ANOMALY_WAIT_PROFILE: the all-types wait rate shifting, corroborated by what the waiting costs: I/O latency
    /// deviating (+0.3 each side), query duration deviating (+0.3), and the load family moving (+0.2 each).
    /// </summary>
    private static List<AmplifierDefinition> WaitProfileAnomalyAmplifiers() =>
    [
        new()
        {
            Description = "Read-latency anomaly co-fired: the wait shift is storage-bound",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_READ_LATENCY")
        },
        new()
        {
            Description = "Write-latency anomaly co-fired: the wait shift is log/storage-bound",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_WRITE_LATENCY")
        },
        new()
        {
            Description = "Query-duration anomaly co-fired: the waits are landing on user queries",
            Boost = 0.3,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_QUERY_DURATION")
        },
        new()
        {
            Description = "CPU anomaly co-fired: a load surge is driving the wait shift",
            Boost = 0.2,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_CPU_SPIKE")
        },
        new()
        {
            Description = "Session-count anomaly co-fired: a connection surge is driving the wait shift",
            Boost = 0.2,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_SESSION_SPIKE")
        }
    ];

    /// <summary>
    /// ANOMALY_MEMORY_PRESSURE: total-over-target deviating, corroborated by ring-buffer pressure notifications, grant
    /// waiters at the PAGEIOLATCH arm's bar, RESOURCE_SEMAPHORE, PAGEIOLATCH at the 10% bar, and read latency deviating.
    /// </summary>
    private static List<AmplifierDefinition> MemoryPressureAnomalyAmplifiers() =>
    [
        new()
        {
            Description = "Memory-pressure notifications present: the engine itself is reporting pressure",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("MEMORY_PRESSURE_EVENTS", out var mp) && mp.BaseSeverity > 0
        },
        new()
        {
            Description = "Memory grant waiters present: grants competing for the same memory",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("MEMORY_GRANT_PENDING", out var mg) && mg.Value >= 1
        },
        new()
        {
            Description = "RESOURCE_SEMAPHORE waits present: grant pressure visible in wait stats",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("RESOURCE_SEMAPHORE", out var rs) && ClearsRootBar(rs)
        },
        new()
        {
            Description = "PAGEIOLATCH waits elevated: buffer pool churning under the pressure",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "PAGEIOLATCH_SH", 0.10)
                              || HasSignificantWait(facts, "PAGEIOLATCH_EX", 0.10)
        },
        new()
        {
            Description = "Read-latency anomaly co-fired: the churn is reaching storage",
            Boost = 0.2,
            Predicate = facts => AnomalyCoFired(facts, "ANOMALY_READ_LATENCY")
        }
    ];

    /// <summary>
    /// PARAMETER_SENSITIVITY: a single plan with wildly varying per-execution cost.
    /// Corroborated by grant/spill divergence and memory-grant pressure.
    /// </summary>
    private static List<AmplifierDefinition> ParameterSensitivityAmplifiers() =>
    [
        new()
        {
            Description = "Three or more sensitive plans: systemic parameter-sniffing problem",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("PARAMETER_SENSITIVITY", out var f)
                              && f.Metadata.GetValueOrDefault("offender_count") >= 3
        },
        new()
        {
            Description = "Memory grant varies with the plan: classic sniffing fingerprint",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("PARAMETER_SENSITIVITY", out var f)
                              && f.Metadata.GetValueOrDefault("grant_divergence") > 0
        },
        new()
        {
            Description = "Worst plan spills on some parameter values but not others",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("PARAMETER_SENSITIVITY", out var f)
                              && f.Metadata.GetValueOrDefault("spill_divergence") > 0
        },
        new()
        {
            Description = "Memory grant pressure present: sensitive plans competing for grants",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("MEMORY_GRANT_PENDING", out var f) && f.BaseSeverity > 0
        }
    ];

    /// <summary>
    /// PLAN_REGRESSION: a query running a worse plan than one it performed well with.
    /// Corroborated by a failing forced plan and by CPU pressure.
    /// </summary>
    private static List<AmplifierDefinition> PlanRegressionAmplifiers() =>
    [
        new()
        {
            Description = "Three or more regressed queries: systemic plan-choice instability",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("PLAN_REGRESSION", out var f)
                              && f.Metadata.GetValueOrDefault("offender_count") >= 3
        },
        new()
        {
            Description = "Worst regression is on a forced plan that is failing to apply",
            Boost = 0.4,
            Predicate = facts => facts.TryGetValue("PLAN_REGRESSION", out var f)
                              && f.Metadata.GetValueOrDefault("latest_is_forced") > 0
                              && f.Metadata.GetValueOrDefault("force_failure_count") > 0
        },
        new()
        {
            Description = "CPU spike present: regressed plan likely driving it",
            Boost = 0.25,
            Predicate = facts => facts.TryGetValue("CPU_SPIKE", out var f) && ClearsRootBar(f)
        },
        new()
        {
            Description = "SQL Server CPU elevated: regressed plan contributing",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("CPU_SQL_PERCENT", out var f) && ClearsRootBar(f)
        }
    ];

    /// <summary>
    /// SOS_SCHEDULER_YIELD: CPU starvation confirmed by parallelism waits.
    /// More amplifiers added when config and CPU utilization facts are available.
    /// </summary>
    private static List<AmplifierDefinition> SosSchedulerYieldAmplifiers() =>
    [
        new()
        {
            Description = "CXPACKET significant: parallelism consuming schedulers",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "CXPACKET", 0.10)
        },
        new()
        {
            Description = "THREADPOOL waits present: escalating to thread exhaustion",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("THREADPOOL") && facts["THREADPOOL"].BaseSeverity > 0
        },
        new()
        {
            Description = "SQL Server CPU > 80%: confirmed CPU saturation",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("CPU_SQL_PERCENT", out var cpu) && cpu.Value >= 80
        }
    ];

    /// <summary>
    /// CXPACKET: parallelism waits confirmed by CPU pressure and bad config.
    /// CXCONSUMER is grouped into CXPACKET by the collector.
    /// </summary>
    private static List<AmplifierDefinition> CxPacketAmplifiers() =>
    [
        new()
        {
            Description = "SOS_SCHEDULER_YIELD high: CPU starvation from parallelism",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.25)
        },
        new()
        {
            Description = "THREADPOOL waits present: thread exhaustion cascade",
            Boost = 0.4,
            Predicate = facts => facts.ContainsKey("THREADPOOL") && facts["THREADPOOL"].BaseSeverity > 0
        },
        new()
        {
            Description = "CTFP at default (5): too low for most workloads",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("CONFIG_CTFP", out var ctfp) && ctfp.Value <= 5
        },
        new()
        {
            Description = "MAXDOP at 0: unlimited parallelism",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("CONFIG_MAXDOP", out var maxdop) && maxdop.Value == 0
        },
        new()
        {
            Description = "Queries running with DOP > 8: excessive parallelism confirmed",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("QUERY_HIGH_DOP", out var dop) && dop.BaseSeverity > 0
        }
    ];

    /// <summary>
    /// THREADPOOL: thread exhaustion, the impact-bearing escalation path for a parallelism to worker-exhaustion
    /// meltdown. The CXPACKET amplifier is heavy (+0.5) because CXPACKET is capped at WARNING (Layer-3 cap in ScoreAll),
    /// so a real meltdown must reach CRITICAL through THREADPOOL, an impact key that is never capped. The runnable-queue
    /// amplifier reads the RUNNABLE_TASKS fact's runnable_tasks_warning flag (SUM(runnable_tasks_count) >= cpu_count).
    /// </summary>
    private static List<AmplifierDefinition> ThreadpoolAmplifiers() =>
    [
        new()
        {
            Description = "CXPACKET significant: parallel queries consuming thread pool",
            Boost = 0.5,
            Predicate = facts => HasSignificantWait(facts, "CXPACKET", 0.10)
        },
        new()
        {
            Description = "Runnable-task queue backed up: schedulers under real CPU pressure",
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue("RUNNABLE_TASKS", out var rt)
                              && rt.Metadata.GetValueOrDefault("runnable_tasks_warning") >= 1.0
        },
        new()
        {
            Description = "Lock contention present: blocked queries holding worker threads",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("LCK") && facts["LCK"].BaseSeverity >= 0.5
        }
    ];

    /// <summary>
    /// PAGEIOLATCH: memory pressure confirmed by other waits.
    /// Buffer pool, query, and config amplifiers added when those facts are available.
    /// </summary>
    private static List<AmplifierDefinition> PageiolatchAmplifiers() =>
    [
        new()
        {
            Description = "SOS_SCHEDULER_YIELD elevated: CPU pressure alongside I/O pressure",
            Boost = 0.1,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.15)
        },
        new()
        {
            Description = "Read latency > 20ms: confirmed disk I/O bottleneck",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("IO_READ_LATENCY_MS", out var io) && io.Value >= 20
        },
        new()
        {
            Description = "Memory grant waiters present: grants competing with buffer pool",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("MEMORY_GRANT_PENDING", out var mg) && mg.Value >= 1
        }
    ];

    /// <summary>
    /// LATCH_EX/LATCH_SH: in-memory page latch contention (TempDB allocation, hot page updates, parallel insert into
    /// heaps or narrow indexes).
    /// </summary>
    private static List<AmplifierDefinition> LatchAmplifiers() =>
    [
        new()
        {
            Description = "TempDB usage elevated: latch contention likely on TempDB allocation pages",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("TEMPDB_USAGE", out var t) && ClearsRootBar(t)
        },
        new()
        {
            Description = "CXPACKET significant: parallel operations amplifying latch contention",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "CXPACKET", 0.10)
        },
        new()
        {
            Description = "SOS_SCHEDULER_YIELD elevated: latch spinning contributing to CPU pressure",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.15)
        }
    ];

    /// <summary>
    /// BLOCKING_EVENTS: blocking confirmed by lock waits and deadlocks.
    /// </summary>
    private static List<AmplifierDefinition> BlockingEventsAmplifiers() =>
    [
        new()
        {
            Description = "Head blocker sleeping with open transaction: abandoned transaction pattern",
            Boost = 0.4,
            Predicate = facts => facts.TryGetValue("BLOCKING_EVENTS", out var f)
                              && f.Metadata.GetValueOrDefault("sleeping_blocker_count") > 0
        },
        new()
        {
            Description = "Lock contention waits elevated: blocking visible in wait stats",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("LCK") && facts["LCK"].BaseSeverity >= 0.3
        },
        new()
        {
            Description = "Deadlocks also present: blocking escalating to deadlocks",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("DEADLOCKS") && facts["DEADLOCKS"].BaseSeverity > 0
        }
    ];

    /// <summary>
    /// BLOCKING_CHAIN: a reconstructed blocking pile-up, amplified by an abandoned apex
    /// transaction and by the cascade symptoms a deep/wide chain produces.
    /// </summary>
    private static List<AmplifierDefinition> BlockingChainAmplifiers() =>
    [
        new()
        {
            Description = "Apex head blocker is sleeping: abandoned transaction at the top of the chain",
            Boost = 0.4,
            Predicate = facts => facts.TryGetValue("BLOCKING_CHAIN", out var f)
                              && f.Metadata.GetValueOrDefault("worst_apex_sleeping") > 0
        },
        new()
        {
            Description = "Deadlocks also present: chain blocking escalating to deadlocks",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("DEADLOCKS") && facts["DEADLOCKS"].BaseSeverity > 0
        },
        new()
        {
            Description = "THREADPOOL waits present: chain victims pinning worker threads",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("THREADPOOL") && facts["THREADPOOL"].BaseSeverity > 0
        }
    ];

    /// <summary>
    /// RESOURCE_SEMAPHORE_QUERY_COMPILE: compile-gateway memory pressure. Corroborated by
    /// CPU signals (compilation is CPU-heavy), not by runtime-grant signals.
    /// </summary>
    private static List<AmplifierDefinition> ResourceSemaphoreQueryCompileAmplifiers() =>
    [
        new()
        {
            Description = "SOS_SCHEDULER_YIELD elevated: compilation competing for CPU",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.25)
        },
        new()
        {
            Description = "SQL Server CPU > 80%: compilation a measurable share of CPU load",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("CPU_SQL_PERCENT", out var cpu) && cpu.Value >= 80
        },
        new()
        {
            Description = "RESOURCE_SEMAPHORE also present: broad memory starvation, not isolated compile pressure",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("RESOURCE_SEMAPHORE", out var rs) && ClearsRootBar(rs)
        }
    ];

    /// <summary>
    /// DEADLOCKS: deadlocks confirmed by blocking patterns.
    /// </summary>
    private static List<AmplifierDefinition> DeadlockAmplifiers() =>
    [
        new()
        {
            Description = "Blocking events also present: systemic contention pattern",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("BLOCKING_EVENTS") && facts["BLOCKING_EVENTS"].BaseSeverity > 0
        },
        new()
        {
            Description = "Reader/writer lock waits present: RCSI could prevent some deadlocks",
            Boost = 0.3,
            Predicate = facts => (facts.TryGetValue("LCK_M_S", out var lckS) && ClearsRootBar(lckS))
                              || (facts.TryGetValue("LCK_M_IS", out var lckIS) && ClearsRootBar(lckIS))
        },
        new()
        {
            Description = "Databases without RCSI: reader/writer isolation amplifying deadlocks",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("DB_CONFIG", out var db) && db.Metadata.GetValueOrDefault("rcsi_off_count") > 0
        }
    ];

    /// <summary>
    /// LCK (grouped general lock contention): confirmed by blocking reports and deadlocks.
    /// </summary>
    private static List<AmplifierDefinition> LckAmplifiers() =>
    [
        new()
        {
            Description = "Blocked process reports present: confirmed blocking events",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("BLOCKING_EVENTS") && facts["BLOCKING_EVENTS"].BaseSeverity > 0
        },
        new()
        {
            Description = "Deadlocks present: lock contention escalating to deadlocks",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("DEADLOCKS") && facts["DEADLOCKS"].BaseSeverity > 0
        },
        new()
        {
            Description = "THREADPOOL waits present: blocking causing thread exhaustion",
            Boost = 0.3,
            Predicate = facts => facts.ContainsKey("THREADPOOL") && facts["THREADPOOL"].BaseSeverity > 0
        }
    ];

    /// <summary>
    /// DB_CONFIG: database misconfiguration amplified by related symptoms. RCSI-off amplifiers fire only on
    /// reader/writer lock contention (LCK_M_S, LCK_M_IS), which RCSI removes. Writer/writer conflicts (LCK_M_X,
    /// LCK_M_U) are not helped by RCSI and must not trigger it.
    /// </summary>
    private static List<AmplifierDefinition> DbConfigAmplifiers() =>
    [
        new()
        {
            Description = "I/O latency elevated: auto_shrink may be causing fragmentation and I/O pressure",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("DB_CONFIG", out var db)
                              && db.Metadata.GetValueOrDefault("auto_shrink_on_count") > 0
                              && facts.TryGetValue("IO_READ_LATENCY_MS", out var io) && ClearsRootBar(io)
        },
        new()
        {
            Description = "LCK_M_S waits: readers blocked by writers, RCSI would eliminate shared lock waits",
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue("DB_CONFIG", out var db)
                              && db.Metadata.GetValueOrDefault("rcsi_off_count") > 0
                              && facts.TryGetValue("LCK_M_S", out var lckS) && ClearsRootBar(lckS)
        },
        new()
        {
            Description = "LCK_M_IS waits: intent-shared locks blocked by writers, RCSI would eliminate these",
            Boost = 0.4,
            Predicate = facts => facts.TryGetValue("DB_CONFIG", out var db)
                              && db.Metadata.GetValueOrDefault("rcsi_off_count") > 0
                              && facts.TryGetValue("LCK_M_IS", out var lckIS) && ClearsRootBar(lckIS)
        },
        new()
        {
            Description = "Deadlocks with reader/writer lock waits: RCSI eliminates reader/writer deadlocks",
            Boost = 0.4,
            Predicate = facts => facts.TryGetValue("DB_CONFIG", out var db)
                              && db.Metadata.GetValueOrDefault("rcsi_off_count") > 0
                              && facts.TryGetValue("DEADLOCKS", out var dl) && dl.BaseSeverity > 0
                              && (facts.TryGetValue("LCK_M_S", out var s) && ClearsRootBar(s)
                               || facts.TryGetValue("LCK_M_IS", out var i) && ClearsRootBar(i))
        }
    ];

    /// <summary>
    /// DISK_SPACE: low disk space amplified by I/O activity and TempDB pressure.
    /// </summary>
    private static List<AmplifierDefinition> DiskSpaceAmplifiers() =>
    [
        new()
        {
            Description = "TempDB usage elevated: growing TempDB on a nearly full volume",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("TEMPDB_USAGE", out var t) && ClearsRootBar(t)
        },
        new()
        {
            Description = "Query spills present: spills to disk on a nearly full volume",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("QUERY_SPILLS", out var s) && ClearsRootBar(s)
        }
    ];

    /// <summary>
    /// CPU_SQL_PERCENT: CPU saturation confirmed by scheduler yields and parallelism.
    /// </summary>
    private static List<AmplifierDefinition> CpuSqlPercentAmplifiers() =>
    [
        new()
        {
            Description = "SOS_SCHEDULER_YIELD elevated: scheduler pressure confirms CPU saturation",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.25)
        },
        new()
        {
            Description = "CXPACKET significant: parallelism contributing to CPU load",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "CXPACKET", 0.10)
        }
    ];

    /// <summary>
    /// CPU_SPIKE: bursty CPU event (max >> average) confirmed by scheduler
    /// pressure, parallelism, or query spills during the spike.
    /// </summary>
    private static List<AmplifierDefinition> CpuSpikeAmplifiers() =>
    [
        new()
        {
            Description = "SOS_SCHEDULER_YIELD elevated: scheduler pressure during CPU spike",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "SOS_SCHEDULER_YIELD", 0.25)
        },
        new()
        {
            Description = "CXPACKET significant: parallelism contributing to CPU spike",
            Boost = 0.2,
            Predicate = facts => HasSignificantWait(facts, "CXPACKET", 0.10)
        },
        new()
        {
            Description = "THREADPOOL waits present: CPU spike causing thread exhaustion",
            Boost = 0.4,
            Predicate = facts => facts.ContainsKey("THREADPOOL") && facts["THREADPOOL"].BaseSeverity > 0
        }
    ];

    /// <summary>
    /// IO_READ_LATENCY_MS: read latency confirmed by PAGEIOLATCH waits.
    /// </summary>
    private static List<AmplifierDefinition> IoReadLatencyAmplifiers() =>
    [
        new()
        {
            Description = "PAGEIOLATCH waits elevated: buffer pool misses confirm I/O pressure",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "PAGEIOLATCH_SH", 0.10)
                              || HasSignificantWait(facts, "PAGEIOLATCH_EX", 0.10)
        }
    ];

    /// <summary>
    /// IO_WRITE_LATENCY_MS: write latency confirmed by WRITELOG waits.
    /// </summary>
    private static List<AmplifierDefinition> IoWriteLatencyAmplifiers() =>
    [
        new()
        {
            Description = "WRITELOG waits elevated: transaction log I/O bottleneck confirmed",
            Boost = 0.3,
            Predicate = facts => HasSignificantWait(facts, "WRITELOG", 0.05)
        }
    ];

    /// <summary>
    /// MEMORY_GRANT_PENDING: grant pressure confirmed by RESOURCE_SEMAPHORE waits and spills.
    /// </summary>
    private static List<AmplifierDefinition> MemoryGrantAmplifiers() =>
    [
        new()
        {
            Description = "RESOURCE_SEMAPHORE waits present: memory grant pressure in wait stats",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("RESOURCE_SEMAPHORE", out var rs) && ClearsRootBar(rs)
        },
        new()
        {
            Description = "Query spills present: queries running with insufficient memory grants",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("QUERY_SPILLS", out var s) && ClearsRootBar(s)
        }
    ];

    /// <summary>
    /// QUERY_SPILLS: spills confirmed by memory grant pressure.
    /// </summary>
    private static List<AmplifierDefinition> QuerySpillAmplifiers() =>
    [
        new()
        {
            Description = "Memory grant waiters present: insufficient memory for query grants",
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue("MEMORY_GRANT_PENDING", out var mg) && mg.Value >= 1
        },
        new()
        {
            Description = "RESOURCE_SEMAPHORE waits: grant pressure visible in wait stats",
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue("RESOURCE_SEMAPHORE", out var rs) && ClearsRootBar(rs)
        }
    ];

    /// <summary>
    /// Whether this fact's base severity clears the bar a fact needs to root a story alone
    /// (<see cref="InferenceEngine.MinimumSeverityThreshold"/>, 0.5). Amplifiers and relationship edges use it on a
    /// continuously scored peer (wait fraction, latency, CPU %, TEMPDB_USAGE).
    ///
    /// <para>#7464: those facts score a tiny positive base on any trace (<see cref="ApplyThresholdFormula"/> grades
    /// 0.5 * value / concerning below the bar), so <c>BaseSeverity &gt; 0</c> matched 15 ms of LCK_M_S on an idle
    /// server and the boost lifted a 0.3 settings fact past the root bar it exists to stay under.</para>
    ///
    /// <para>Not for a presence fact, whose base is 0 or a real band: an event count that is 0 when nothing happened
    /// (DEADLOCKS, BLOCKING_EVENTS, MEMORY_PRESSURE_EVENTS), a gated fact (THREADPOOL, see <see cref="ScoreAll"/>), or
    /// an anomaly that fired. Those keep <c>&gt; 0</c>.</para>
    /// </summary>
    internal static bool ClearsRootBar(Fact fact) => fact.BaseSeverity >= InferenceEngine.MinimumSeverityThreshold;

    /// <summary>
    /// Checks if a wait type is present with at least the given fraction of period.
    /// </summary>
    private static bool HasSignificantWait(Dictionary<string, Fact> facts, string waitType, double minFraction)
    {
        return facts.TryGetValue(waitType, out var fact) && fact.Value >= minFraction;
    }

    /// <summary>
    /// Thresholds for wait types: (concerning, critical) as a fraction of the observed period, graded by
    /// <see cref="ApplyThresholdFormula"/>: 0.5 at concerning (the InferenceEngine root entry point), 1.0 at critical,
    /// and a null critical saturates at concerning. Null for a wait type with no entry, which scores 0 and never roots.
    ///
    /// <para>Every entry carries its measurement lineage (#3538 A5), from the alerting layer's method (ServerHealthBands.cs,
    /// #3368): the concerning bar sits at the top of the routine mode (about p99 of windows) and the critical bar above
    /// every window measured. A null critical means the bar is already at p99.9 (SOS) or the fleet never approaches it
    /// (PAGEIOLATCH, CXPACKET, LCK_M_S, LCK_M_IS), and lowering a bar on one fleet's silence would calibrate to an
    /// absence. A wait the data never showed says "unmeasured", and its bar is set by what the wait means.</para>
    ///
    /// <para>The numerator sums the wait time of every concurrent task, so a fraction above 1.0 is legal and the same
    /// 0.25 means different things on 4 and on 64 schedulers. The bars use the raw fraction because normalising by
    /// scheduler count would re-scale every measured figure.</para>
    /// </summary>
    private static (double concerning, double? critical)? GetWaitThresholds(string waitType)
    {
        return waitType switch
        {
            // ── CPU pressure ──
            // SOS_SCHEDULER_YIELD: the bar sits at the 99.9th percentile of the measured fleet (#3538 A5).
            // No critical: SOS is the CPU story's root and reaches CRITICAL through its amplifiers (CPU %, CXPACKET,
            // THREADPOOL), not on its own fraction.
            "SOS_SCHEDULER_YIELD" => (0.75, null),
            // Dominated by the ScoreWaitFact gate (ThreadpoolMinWaitMsPerObservedHour is 0.25 of observed time plus a 1 s
            // average): a fact that clears it has fraction >= 0.25 and saturates here, so the base is effectively 0 or
            // 1.0. Exhaustion is an outage, not a gradient, and the gate already refuses to score a trace.
            "THREADPOOL"          => (0.01, null),

            // ── Memory pressure ──
            // Measured: SH p50 0.012, p90 0.047, p99 0.098, max 0.154 (10 windows >= 0.10, 0 >= 0.25);
            // EX p99 0.046, max 0.093. Neither reaches the inherited bar on this fleet — a buffer pool
            // that fits its working set. Conservative, not wrong; lineage only, not lowered on silence.
            "PAGEIOLATCH_SH"      => (0.25, null),
            "PAGEIOLATCH_EX"      => (0.25, null),
            // RESOURCE_SEMAPHORE was unmeasured in the fleet read (#3538 A5), so the inherited (0.01, null), base 1.0 on
            // any trace, is replaced by the RS_QUERY_COMPILE ramp shape: 1% of observed time queued for a grant roots a
            // story at 0.5, and 10% (the Layer-3 cap-release bar in ScoreAll) saturates. The 0.01 floor stays because a
            // trace is abnormal on a healthy server. The ramp stops a trace from reading as a storm.
            "RESOURCE_SEMAPHORE"  => (0.01, 0.10),
            // Query-compile memory pressure — ramped: healthy servers see some compile-gateway waits, so
            // 1% of period is concerning but 10% is critical. Measured: 4 non-zero windows on 1 server,
            // max 2.2e-4 (a scheduled compile burst, ~3 s at the same hour daily) — under the floor.
            "RESOURCE_SEMAPHORE_QUERY_COMPILE" => (0.01, 0.10),

            // ── Parallelism (every CX* wait is grouped into CXPACKET by the collector) ──
            // Measured: 25 non-zero windows, max 0.0187 (CXPACKET) / 0.068 (CXCONSUMER) — this fleet runs
            // little parallelism, so the bar is unmeasured in the sense that matters. Inherited; the
            // Layer-3 tuning-class cap, not this bar, is what keeps parallelism out of the CRITICAL band.
            "CXPACKET"            => (0.25, null),

            // ── Log I/O ──
            // WRITELOG (#3538 A5): the inherited (0.10, null) saturated base 1.0 on about a third of routine windows,
            // because WRITELOG is a commit-heavy OLTP fleet's steady-state cost. Concerning 0.25 is about p99 (the top of
            // the routine mode) and critical 0.50 is above every window measured: half of observed time in log-flush
            // waits summed across committers is a log that is not keeping up. The IO_WRITE_LATENCY_MS amplifier's
            // corroboration bar (HasSignificantWait 0.05) is a different question and is unchanged.
            "WRITELOG"            => (0.25, 0.50),

            // ── Availability-group synchronous commit ──
            // HADR_SYNC_COMMIT (#3538 A5): the primary waiting for a synchronous secondary to harden the log, the AG
            // sibling of WRITELOG. Concerning 0.30 is about p99 and critical 0.50 sits above p99.9, so only the worst
            // measured window saturates. Ramped because every window carries some of it. The advice (FactAdvice) is
            // evidence-gated and never says "switch to async", since synchronous commit is a durability policy.
            "HADR_SYNC_COMMIT"    => (0.30, 0.50),

            // ── Lock waits: serializable / repeatable-read range-lock modes ──
            // Ramped (#3538 A5) from the inherited (0.01, null), which saturated base 1.0 on any trace. A range lock is
            // abnormal (it means SERIALIZABLE), so the 0.01 floor stays and the ramp to 0.10 lets a trace root at 0.5
            // while only sustained range-locking saturates. The RIn_* and RX_* bars are unmeasured and inherit the
            // shape of RS_*.
            "LCK_M_RS_S"  => (0.01, 0.10),
            "LCK_M_RS_U"  => (0.01, 0.10),
            "LCK_M_RIn_NL" => (0.01, 0.10),
            "LCK_M_RIn_S" => (0.01, 0.10),
            "LCK_M_RIn_U" => (0.01, 0.10),
            "LCK_M_RIn_X" => (0.01, 0.10),
            "LCK_M_RX_S"  => (0.01, 0.10),
            "LCK_M_RX_U"  => (0.01, 0.10),
            "LCK_M_RX_X"  => (0.01, 0.10),

            // ── Reader/writer blocking locks (the RCSI signal) ──
            // Measured: LCK_M_S max 8.6e-4 (971 windows), LCK_M_IS max 0.0117 (104 windows) — never within
            // 4x of the inherited bar. Conservative; lineage only.
            "LCK_M_S"  => (0.05, null),
            "LCK_M_IS" => (0.05, null),

            // ── General lock contention (X, U, IX, SIX, BU, ... grouped into LCK by the collector) ──
            // Measured per constituent, not as the grouped sum the scorer sees: LCK_M_U max 0.129 (1 window
            // >= 0.10), LCK_M_IX max 0.048, LCK_M_X max 0.020. The grouped fraction is their sum, so at most
            // a handful of windows reach 0.10 on this fleet. Inherited; lineage only.
            "LCK" => (0.10, null),

            // ── Schema locks — DDL, index rebuilds ──
            // RAMPED (#3538 A5) from (0.01, null) for the same reason as the range locks: a trace of SCH_M
            // during maintenance saturated a finding. Unmeasured: below the measurement's top-70 cut
            // (< 1.7e-4 in every window).
            "SCH_M" => (0.01, 0.10),

            // ── Latch contention (page latch, not I/O latch — in-memory hot pages, tempdb allocation) ──
            // Measured: LATCH_EX p99 0.0051, p99.9 0.351, max 0.378 — 2 of 1,075 windows (0.19%) reach the
            // inherited 0.25, a heavy tail on an otherwise silent wait. At the bar already; kept. LATCH_SH
            // did not reach the top-70 cut: unmeasured, inherited.
            "LATCH_EX" => (0.25, null),
            "LATCH_SH" => (0.25, null),

            // ── Benign by measurement: no bar, spelled out so nobody adds one ──
            // PREEMPTIVE_OS_QUERYREGISTRY is present in every window at a uniform rate on every server, unrelated to
            // workload and to this product's collectors. That is the managed platform's own polling, so a bar on it never
            // fires or fires on noise. The entry equals the default arm below and records the measurement with the
            // decision. It is unrelated to sp_HealthParser's #ignore_waits copy in SystemHealthSignificance and to the
            // collector-side IgnoredWaitDefaults, which decides what is stored.
            "PREEMPTIVE_OS_QUERYREGISTRY" => null,

            _ => null
        };
    }
}

/// <summary>
/// An amplifier definition: a named predicate that boosts severity when matched.
/// </summary>
internal sealed class AmplifierDefinition
{
    public string Description { get; set; } = string.Empty;
    public double Boost { get; set; }
    public Func<Dictionary<string, Fact>, bool> Predicate { get; set; } = _ => false;
}
