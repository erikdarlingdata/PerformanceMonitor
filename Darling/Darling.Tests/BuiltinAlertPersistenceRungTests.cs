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
    /// <summary>This rung's number, DERIVED from the ladder entry that owns the name rather than written as
    /// a literal — so a renumber moves it here instead of leaving a silent copy, which is the property the
    /// citation pin at the bottom of this file rests on.</summary>
    private static int RungVersion =>
        PgMigrations.Scripts.Single(s => s.Name == "builtin-alert-persistence").Version;

    private const int PreviousVersion = 117;

    /// <summary>This rung's sentinel ordinal in the viewer probe.</summary>
    private const int ProbeOrdinal = 93;

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal(118, RungVersion);
    }

    [Fact]
    public void TheRungCreatesTheStateTable_SchemaQualified_WithNoBumpTrigger()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        /* Schema-qualified for the reason every config rung is: the migrate session's search_path puts
           collect first, so a bare name would resolve to the wrong schema (and the wrong ACL). */
        Assert.Contains("CREATE TABLE IF NOT EXISTS config.alert_persistence_state", rung, StringComparison.Ordinal);

        /* The subject is (server_id, metric_name) — the key the engine's other state already uses, and
           the reason this could not be a row in custom_alert_state (keyed on a rule that does not exist
           for a built-in alert). */
        Assert.Contains("PRIMARY KEY (server_id, metric_name)", rung, StringComparison.Ordinal);

        /* The gate's three state fields plus its observation identity. last_observed_sample_at is the one
           that makes the counters mean SAMPLES rather than sweeps, so it is asserted explicitly: without
           it "three consecutive breaches" is satisfied inside ninety seconds by one re-read row. */
        foreach (var column in new[]
                 {
                     "consecutive_breaches", "consecutive_clears", "firing", "last_observed_sample_at",
                 })
        {
            Assert.Contains(column, rung, StringComparison.Ordinal);
        }

        /* Naive UTC, the store convention — a timestamptz here would be zone-shifted against every other
           timestamp it is compared with. */
        Assert.Contains("timestamp", rung, StringComparison.Ordinal);
        Assert.DoesNotContain("timestamptz", rung, StringComparison.Ordinal);

        /* No reload beacon: this is evaluator state written on every new sample, and a bump would force a
           fleet-wide ReloadFromStoreAsync about once a minute per server. */
        Assert.DoesNotContain("config_bump_version", rung, StringComparison.Ordinal);
    }

    [Fact]
    public void TheProbeMapsAStoreAtThisRungToThisRung()
    {
        Assert.Contains(
            "table_name = 'alert_persistence_state'",
            ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);

        var method = typeof(ViewerDataService)
            .GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        /* A store that stopped at THIS rung: everything up to and including this sentinel is true, and
           every sentinel ABOVE it is false. Built by reflection so the arity tracks the signature — and
           expressed as "false above" rather than as one named ordinal, so a rung landing on top of this one
           does not quietly turn this case into a test of that rung instead. */
        var atThisRung = Enumerable.Range(0, arity).Select(i => (object)(i <= ProbeOrdinal)).ToArray();
        Assert.Equal(RungVersion, (int)method.Invoke(null, atThisRung)!);

        /* One rung behind: the same store WITHOUT this rung's sentinel reports the previous rung. */
        var behind = (object[])atThisRung.Clone();
        behind[ProbeOrdinal] = false;
        Assert.Equal(PreviousVersion, (int)method.Invoke(null, behind)!);
    }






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
