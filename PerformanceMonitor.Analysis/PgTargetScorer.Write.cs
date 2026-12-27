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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_write</c>: checkpoint / WAL pressure. <c>PG_CHECKPOINT_PRESSURE</c> grades the requested-vs-timed checkpoint ratio, as a rate.
///
/// <para>WAL that reaches <c>max_wal_size</c>, a <c>CHECKPOINT</c> statement and a base backup each request a
/// checkpoint, and the counters do not say which. The finding share is not an engine line, so the fact
/// carries <c>threshold_lineage = 0</c>. One-minute counters cannot resolve the <c>checkpoint_warning</c> spacing, so it is not a
/// bar.</para>
///
/// <para>Aurora (#3691): a fact stamped <c>not_applicable</c> (Aurora storage owns checkpointing) scores 0 with no lineage stamp, so
/// no edge, amplifier or root forms from it.</para>
///
/// <para><c>PG_WAL_VOLUME_SHIFT</c> is context: WAL volume is server-relative, so it scores 0 (<c>unavailable</c> included) with
/// <c>threshold_lineage = 1</c>. <c>ANOMALY_PG_WAL_VOLUME</c> does the grading and feeds the amplifier below.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* unmeasured: chosen, not measured — calibrate against pg_write_stats before the next release. Three is
       the smallest count at which a share has any resolution (one requested of two is 50 %, one of three is
       33 %); below it a single manual CHECKPOINT or base backup would read as total pressure. */
    public const double CheckpointShareMinimumCheckpoints = 3;

    /* unmeasured: chosen, not measured — calibrate against pg_write_stats before the next release. 0.5 is the
       majority line (requested checkpoints outnumber timed ones: WAL volume, not the clock, is deciding);
       0.9 is near-total (the timer almost never gets to fire because WAL fills max_wal_size first). */
    public const double CheckpointRequestedShareConcerning = 0.5;
    public const double CheckpointRequestedShareCritical = 0.9;

    /// <summary>
    /// The requested share graded through the shared formula: 0 below <see cref="CheckpointShareMinimumCheckpoints"/>
    /// total checkpoints, 0 below the majority line (not fired), 0.5 at it, 1.0 at near-total. Any other
    /// <c>pg_write</c> key not routed above is 0.
    /// </summary>
    private static partial double ScoreWriteFact(Fact fact)
    {
        if (fact.Key == PgTargetFactKeys.WalBuffersFull) return ScoreWalBuffersFull(fact);
        if (fact.Key == PgTargetFactKeys.BackendFsync) return ScoreBackendFsync(fact);
        if (fact.Key == PgTargetFactKeys.SlruMiss) return ScoreSlruMiss(fact);
        if (fact.Key != PgTargetFactKeys.CheckpointPressure) return 0.0;

        /* Lane 15 (#3691 §A4): not_applicable on Aurora — nothing to grade, no lineage to stamp (class summary). */
        if (fact.Metadata.GetValueOrDefault("not_applicable") > 0) return 0.0;

        /* unmeasured: the minimum-count gate, CheckpointShareMinimumCheckpoints (see the constant). */
        var total = fact.Metadata.GetValueOrDefault("checkpoints_total");
        if (total < CheckpointShareMinimumCheckpoints) return 0.0;

        /* unmeasured: the share ramp, CheckpointRequestedShareConcerning / Critical (see the constants); the
           fact says so for get_analysis_facts. BELOW the concerning line the fact scores 0, not the shared
           formula's fraction: BaseSeverity > 0 is the co-fire predicate that lifts CONFIG_PG_MAX_WAL_SIZE to the
           incident line (D5), and one nightly bulk load's 7 % requested share must not arm a knob on every
           server that ships with the default — "fired" has to mean "at least concerning". */
        fact.Metadata["threshold_lineage"] = 0;
        if (fact.Value < CheckpointRequestedShareConcerning) return 0.0;
        return FactScorer.ApplyThresholdFormula(fact.Value, CheckpointRequestedShareConcerning, CheckpointRequestedShareCritical);
    }

    /* The auto-tune cap: wal_buffers = -1 sizes the buffers at shared_buffers / 32, capped at one 16 MB WAL segment. Healthy
       servers at the cap fill it routinely under heavy WAL, and the count follows WAL volume rather than trouble, so a server
       at or above the cap is not graded: the fact does not score there (and the collector does not emit it). Only a buffer
       below the cap is a finding, because the default would have given it more. */
    public const double WalBuffersAutoTuneCapBytes = 16.0 * 1024 * 1024;

    /* unmeasured: chosen, not measured - calibrate against pg_write_stats before the next release (#12136). A single
       full-buffer flush is routine on any busy server, so the finding needs the counter to have risen in at least this
       many collection intervals: sustained, not one burst. */
    public const double WalBuffersFullMinimumIntervals = 3;

    /* unmeasured: chosen, not measured - the per-hour ramp for wal_buffers_full (#12136): one a minute is the
       concerning line, one a second is critical. */
    public const double WalBuffersFullPerHourConcerning = 60;
    public const double WalBuffersFullPerHourCritical = 3600;

    /// <summary><c>PG_WAL_BUFFERS_FULL</c> (#12136): 0 unless the snapshot's <c>wal_buffers_bytes</c> is below
    /// <see cref="WalBuffersAutoTuneCapBytes"/> (at the cap, or with no snapshot value, the count is not graded). Below
    /// the cap, 0 until the counter rose in <see cref="WalBuffersFullMinimumIntervals"/> intervals, then the per-hour
    /// rate through the shared ramp. Below the concerning line the fact scores 0 so "fired" means "at least
    /// concerning". The bars are unmeasured and the fact says so.</summary>
    private static double ScoreWalBuffersFull(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 0;
        if (!fact.Metadata.TryGetValue("wal_buffers_bytes", out var walBuffersBytes) || walBuffersBytes >= WalBuffersAutoTuneCapBytes) return 0.0;
        if (fact.Metadata.GetValueOrDefault("full_intervals") < WalBuffersFullMinimumIntervals) return 0.0;
        if (fact.Value < WalBuffersFullPerHourConcerning) return 0.0;
        return FactScorer.ApplyThresholdFormula(fact.Value, WalBuffersFullPerHourConcerning, WalBuffersFullPerHourCritical);
    }

    /// <summary><c>PG_BACKEND_FSYNC</c> (#12136): the engine draws this line. A backend only fsyncs for itself when the
    /// checkpointer's request queue is full, so any rise scores 1.0 and the fact carries <c>threshold_lineage = 1</c>.</summary>
    private static double ScoreBackendFsync(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 1;
        return fact.Value > 0 ? 1.0 : 0.0;
    }

    /* unmeasured: chosen, not measured - calibrate against pg_slru_stats before the next release (#12136). A healthy SLRU cache serves
       well over 99 percent of its accesses from memory, so a tenth of them reading from disk is the concerning line and half is critical. */
    public const double SlruMissPercentConcerning = 10;
    public const double SlruMissPercentCritical = 50;

    /* unmeasured: chosen, not measured - the floor on hit plus read blocks a cache must have seen over the window before its share counts (#12136).
       An idle server reads a few blocks in total and a high share of a handful is noise, so a cache under the floor is not measured. */
    public const double SlruMinimumBlocks = 10000;

    /// <summary><c>PG_SLRU_MISS</c> (#12136): the worst watched cache's read share through the shared ramp. The collector emits the fact only for a cache over
    /// <see cref="SlruMinimumBlocks"/>, so an idle server has no fact. Below the concerning line the fact scores 0, so "fired" means "at least concerning".</summary>
    private static double ScoreSlruMiss(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 0;
        if (fact.Value < SlruMissPercentConcerning) return 0.0;
        return FactScorer.ApplyThresholdFormula(fact.Value, SlruMissPercentConcerning, SlruMissPercentCritical);
    }

    /* unmeasured: chosen, not measured — the boost that lifts the 0.4 advisory to exactly the 0.5 incident line
       (0.4 × 1.25 = 0.5), so a knob at its default crosses into a finding precisely when, and only when, the
       engine's own exhaustion signal co-fires (D5). Shared by the buffer arm for the same reason. */
    public const double KnobCoFireBoost = 0.25;

    /* unmeasured: chosen, not measured — calibrate against pg_write_stats before the next release. The
       pressure fact's corroborations: the knob at its default names the cause (0.3), the WAL-volume anomaly
       (lane 15) names the trigger (0.2). Neither alone lifts a 0.5 base to the 1.5 notify line — corroboration,
       not a page. */
    public const double CheckpointCauseBoost = 0.3;
    /* unmeasured: chosen, not measured - the lift a firing Subtrans or MultiXact LWLock wait gives the SLRU miss finding (#12136). */
    public const double SlruWaitBoost = 0.2;
    public const double CheckpointTriggerBoost = 0.2;

    /// <summary>
    /// The write chain's Layer-2 amplifiers. <c>PG_CHECKPOINT_PRESSURE</c> must be firing (<c>BaseSeverity &gt; 0</c>, not merely present)
    /// to lift <c>CONFIG_PG_MAX_WAL_SIZE</c>, since a quiet server's 0 %-requested fact must not arm the knob. It is
    /// corroborated by the knob at its default and by <c>ANOMALY_PG_WAL_VOLUME</c>. Never on Aurora (base 0).
    /// <c>PG_WAL_VOLUME_SHIFT</c> has no amplifier.
    /// </summary>
    private static partial List<AmplifierDefinition> WriteAmplifiers(string key)
    {
        switch (key)
        {
            case PgTargetFactKeys.ConfigMaxWalSize:
                return
                [
                    new AmplifierDefinition
                    {
                        Description = "PG_CHECKPOINT_PRESSURE co-fires: requested checkpoints dominate",
                        /* unmeasured: KnobCoFireBoost (see the constant) — 0.4 × 1.25 = 0.5, the D5 line. */
                        Boost = KnobCoFireBoost,
                        Predicate = facts => facts.TryGetValue(PgTargetFactKeys.CheckpointPressure, out var pressure) && pressure.BaseSeverity > 0,
                    },
                ];

            case PgTargetFactKeys.CheckpointPressure:
                return
                [
                    new AmplifierDefinition
                    {
                        Description = "max_wal_size is at the shipped default",
                        /* unmeasured: CheckpointCauseBoost (see the constant). */
                        Boost = CheckpointCauseBoost,
                        Predicate = facts => facts.TryGetValue(PgTargetFactKeys.ConfigMaxWalSize, out var knob) && knob.BaseSeverity > 0,
                    },
                    new AmplifierDefinition
                    {
                        Description = "ANOMALY_PG_WAL_VOLUME fired, WAL volume moved against this server's own hour-of-week baseline this window: the leading edge of the pressure",
                        /* unmeasured: CheckpointTriggerBoost (see the constant). */
                        Boost = CheckpointTriggerBoost,
                        Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AnomalyWalVolume, out var shift) && shift.BaseSeverity > 0,
                    },
                ];

            case PgTargetFactKeys.SlruMiss:
                return
                [
                    new AmplifierDefinition
                    {
                        Description = "The LWLock waits on the same SLRU (Subtrans or MultiXact) are heavy in the window: the cache misses are costing sessions time, not only reads",
                        /* unmeasured: SlruWaitBoost (see the constant). */
                        Boost = SlruWaitBoost,
                        Predicate = SlruWaitFired,
                    },
                ];

            default:
                return [];
        }
    }

    /// <summary>The watched SLRUs with an LWLock wait of their own: the metadata prefix of the miss fact, and the start of the wait event's
    /// name without underscores (SubtransBuffer, SubtransSLRU, SubtransControlLock, multixact_offset).</summary>
    private static readonly (string Prefix, string Event)[] s_slruWaits =
    [
        ("subtrans", "subtrans"),
        ("multixact_member", "multixactmember"),
        ("multixact_offset", "multixactoffset"),
    ];

    /// <summary>The cache an LWLock wait event is on, as the miss fact's metadata prefix, or null for any other event.</summary>
    public static string? SlruWaitCache(string? waitEvent)
    {
        if (waitEvent is null) return null;
        var name = waitEvent.Replace("_", "", StringComparison.Ordinal);
        foreach (var (prefix, start) in s_slruWaits)
            if (name.StartsWith(start, StringComparison.OrdinalIgnoreCase)) return prefix;
        return null;
    }

    /// <summary>Metadata key on the LWLock rollup: the fraction of observed time sessions waited on one SLRU's locks (#13483).</summary>
    public static string SlruWaitFractionKey(string prefix) => "slru_" + prefix + "_wait_fraction";

    /// <summary>Metadata key on the LWLock rollup: the waits (samples, on a sampled profile) behind <see cref="SlruWaitFractionKey"/>.</summary>
    public static string SlruWaitCountKey(string prefix) => "slru_" + prefix + "_wait_count";

    /// <summary>True when a cache over the miss bar also has LWLock waits over the bar of a single named wait event.</summary>
    internal static bool SlruWaitFired(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.SlruMiss, out var miss)
            || !facts.TryGetValue(PgTargetFactKeys.WaitKey("LWLock", null), out var waits))
            return false;

        var minimumCount = waits.Metadata.GetValueOrDefault(WaitIsSampledKey) > 0 ? WaitSampledMinimumSamples : 0;
        foreach (var (prefix, _) in s_slruWaits)
        {
            if (miss.Metadata.GetValueOrDefault(prefix + "_read_pct") >= SlruMissPercentConcerning
                && waits.Metadata.GetValueOrDefault(SlruWaitFractionKey(prefix)) >= WaitStandoutConcerning
                && waits.Metadata.GetValueOrDefault(SlruWaitCountKey(prefix)) >= minimumCount)
                return true;
        }
        return false;
    }
}
