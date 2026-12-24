/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V118 / #3282: the built-in alert catalog's persistence-gate state (config.alert_persistence_state).
///
/// <para>The "I am the top rung" claims have MOVED OFF this file to
/// <see cref="RetentionHoldRatioKnobRungTests"/> (V119), the same way they moved off
/// <c>MuteRuleReloadBeaconTests</c> (V117) when this rung landed. What is left here is this rung's own
/// claims, and they are stated against this rung's own NUMBER — read out of the ladder rather than taken
/// from <see cref="StorageVersion.SchemaVersion"/>, which is no longer it.</para>
/// </summary>
public sealed class BuiltinAlertPersistenceRungTests
{
    /// <summary>
    /// The batch read is bounded and floors its lower bound at the freshness window, so a subject with no
    /// memory (or a collector that was away) considers only readings recent enough to describe "right now"
    /// — the same bound the single-reading path applies, so the gate and the card cannot disagree about
    /// what counts as current.
    /// </summary>
    [Fact]
    public void TheBatchReadIsBoundedAndSharesTheFreshnessWindow()
    {
        Assert.Contains("sample_time > $2", DarlingPgCpuUtilizationReader.SamplesSinceSql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $3", DarlingPgCpuUtilizationReader.SamplesSinceSql, StringComparison.Ordinal);

        /* OLDEST FIRST. Descending order would feed the gate backwards, which produces a plausible count
           from an impossible sequence: a recovery followed by a breach would read as a breach followed by
           a recovery, and the streak would be built out of samples in the wrong direction. */
        Assert.Contains("ORDER BY sample_time\n", DarlingPgCpuUtilizationReader.SamplesSinceSql.Replace("\r\n", "\n"), StringComparison.Ordinal);
        Assert.DoesNotContain("ORDER BY sample_time DESC", DarlingPgCpuUtilizationReader.SamplesSinceSql, StringComparison.Ordinal);

        /* A null capacity is stored as NULL rather than 0, and the gate must never see a fabricated
           reading — so the read filters on cpu_percent only, like its sibling, and leaves the capacity
           nullable for the evaluator's own named no-capacity state. */
        Assert.Contains("cpu_percent IS NOT NULL", DarlingPgCpuUtilizationReader.SamplesSinceSql, StringComparison.Ordinal);
        Assert.DoesNotContain("acu_utilization_percent IS NOT NULL", DarlingPgCpuUtilizationReader.SamplesSinceSql, StringComparison.Ordinal);

        /* Bounded above by a constant that cannot change the outcome — the gate's counters saturate at
           their thresholds — so this only stops one pass reading an unbounded list. */
        Assert.True(DarlingPgCpuUtilizationReader.GateBatchLimit >= AlertEngine.CpuBreachSamples + AlertEngine.CpuClearSamples);
        Assert.True(DarlingPgCpuUtilizationReader.GateBatchLimit <= 128);
    }
}
