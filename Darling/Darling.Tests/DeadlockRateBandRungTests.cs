/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V120 / #3368: the deadlock health band's warn/critical tiers move into
/// <c>config.config_alert_settings</c>, in deadlocks per HOUR.
///
/// <para>They were the hardcoded <c>count &gt; 0</c> ladder — no threshold at all, so the number an
/// operator most needs per workload was one no surface exposed. #3297 is the precedent: a threshold whose
/// right value differs per workload does not belong in a compile-time constant.</para>
///
/// <para>The "I am the top rung" claims have moved ON to <see cref="OversizedPlanBacklogPins"/> (V121), the
/// same handoff this file received from <see cref="RetentionHoldRatioKnobRungTests"/> (V119). What stays here
/// is everything true of this rung wherever it sits in the ladder; what left is every claim that was really
/// about being NEWEST. Keeping a copy of those would assert this rung is still the top, which is how the
/// NEXT rung's build goes red — the note V119's file left for this one.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DeadlockRateBandRungTests
{
    private const int RungVersion = 120;
    private const int PreviousVersion = 119;

    /// <summary>This rung's sentinel ordinal in the viewer probe. No longer the last argument — V121
    /// appended its own — so this is a position within the signature rather than its end.</summary>
    private const int ProbeOrdinal = 95;

    private const string WarnColumn = "deadlock_warn_per_hour";
    private const string CriticalColumn = "deadlock_critical_per_hour";

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var versions = PgMigrations.Scripts.Select(s => s.Version).ToList();

        Assert.Equal(
            "deadlock-rate-band-knobs",
            PgMigrations.Scripts.Single(s => s.Version == RungVersion).Name);

        Assert.Equal(RungVersion, versions.Single(v => v == RungVersion));
    }

    /// <summary>
    /// The rung adds both columns to the singleton settings row, schema-qualified, with the shipped
    /// constants as their defaults.
    ///
    /// <para>The DEFAULTS are compared against the constants rather than against literals, which is the half
    /// that matters: the C# seed, the viewer row, the Restore-Defaults button and the band's own fallback
    /// all name the same two constants, so if the rung text alone held a literal a moved default would
    /// leave the column behind and an upgraded store would band at a threshold no surface reports.</para>
    /// </summary>
    [Fact]
    public void TheRungAddsBothColumns_SchemaQualified_WithTheShippedDefaults()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        /* config-qualified: the migrate session's search_path puts collect FIRST, so a bare ALTER TABLE
           would look for the wrong relation. */
        Assert.Contains("ALTER TABLE config.config_alert_settings", rung, StringComparison.Ordinal);
        Assert.Equal(2, CountOf(rung, "ALTER TABLE config.config_alert_settings"));

        /* IF NOT EXISTS on both, so re-running the ladder over a store that already has them is a no-op
           rather than a 42701 that aborts the whole migration. */
        Assert.Equal(2, CountOf(rung, "ADD COLUMN IF NOT EXISTS"));

        Assert.Contains($"{WarnColumn} double precision NOT NULL DEFAULT", rung, StringComparison.Ordinal);
        Assert.Contains($"{CriticalColumn} double precision NOT NULL DEFAULT", rung, StringComparison.Ordinal);

        Assert.Contains(
            "DEFAULT " + ServerHealthThresholds.DeadlockWarnPerHourDefault.ToString("0.0", CultureInfo.InvariantCulture),
            rung, StringComparison.Ordinal);
        Assert.Contains(
            "DEFAULT " + ServerHealthThresholds.DeadlockCriticalPerHourDefault.ToString("0.0", CultureInfo.InvariantCulture),
            rung, StringComparison.Ordinal);

        /* No reload beacon of its own: config_alert_settings already carries V17's statement-level
           trg_bump_alert_settings, so a second trigger here would be a duplicate bump per write. */
        Assert.DoesNotContain("config_bump_version", rung, StringComparison.Ordinal);

        /* And no per-table GRANT: this table carries table-level grants with no column carve, which is what
           every earlier knob rung on it says. A grant appearing here would mean the carve had changed and
           this rung had quietly taken on an ACL decision. */
        Assert.DoesNotContain("GRANT", rung, StringComparison.Ordinal);
    }

    [Fact]
    public void TheProbeCarriesThisRungsSentinel_AndAFullyMigratedStoreMapsToTheLaddersTop()
    {
        Assert.Contains($"column_name = '{WarnColumn}'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);

        Assert.Equal(StorageVersion.SchemaVersion, ViewerDataService.RequiredStoreSchemaVersion);

        var method = typeof(ViewerDataService)
            .GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        /* The ordinal has to be a position that exists, and one that is no longer the last: `arity - 1`
           asserted this rung is the NEWEST sentinel, which stopped being true the moment V121 appended its
           own. Strictly-less is the form every other non-top rung's test here uses. */
        Assert.True(ProbeOrdinal < arity - 1);

        /* Every sentinel true = a fully-migrated store, which must map to exactly the ladder's top. Stated
           against StorageVersion rather than this rung's number, so it survives every later rung instead of
           needing an edit per rung. Built by reflection so the arity tracks the signature. */
        var all = Enumerable.Repeat((object)true, arity).ToArray();
        Assert.Equal(PgStoreVersionsFunction.Version, (int)method.Invoke(null, all)!);

        /* This rung's own arm still answers. Expressed as "false above" rather than as one named ordinal, so
           a rung landing on top of this one does not quietly turn this case into a test of that rung. */
        var atThisRung = Enumerable.Range(0, arity).Select(i => (object)(i <= ProbeOrdinal)).ToArray();
        Assert.Equal(RungVersion, (int)method.Invoke(null, atThisRung)!);

        /* One rung behind: the same store WITHOUT this rung's sentinel reports the previous rung. */
        var behind = (object[])atThisRung.Clone();
        behind[ProbeOrdinal] = false;
        Assert.Equal(PreviousVersion, (int)method.Invoke(null, behind)!);
    }

    /// <summary>Non-overlapping occurrences of <paramref name="needle"/>.</summary>
    private static int CountOf(string haystack, string needle)
    {
        var count = 0;
        var at = haystack.IndexOf(needle, StringComparison.Ordinal);
        while (at >= 0)
        {
            count++;
            at = haystack.IndexOf(needle, at + needle.Length, StringComparison.Ordinal);
        }

        return count;
    }
}
