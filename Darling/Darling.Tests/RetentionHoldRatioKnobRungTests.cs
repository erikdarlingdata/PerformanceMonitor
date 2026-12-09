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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V119 / #3297: the Retention Held warn/critical ratios move into <c>config.config_alert_settings</c>.
///
/// <para>They were compile-time constants, which made the alert an operator most needs to tune the one alert
/// that could not be — #3296's reporter received an hourly CRITICAL named <c>Retention Held</c> against
/// <c>Monitor Store</c>, went looking in Settings for either phrase, and found neither.</para>
///
/// <para>The "I am the top rung" claims have MOVED OFF this file to
/// <see cref="DeadlockRateBandRungTests"/> (V120), the same way they moved off
/// <c>BuiltinAlertPersistenceRungTests</c> (V118) when this rung landed. What is left here is this rung's
/// own claims, stated against this rung's own NUMBER — read out of the ladder rather than taken from
/// <see cref="StorageVersion.SchemaVersion"/>, which is no longer it.</para>
/// </summary>
public sealed class RetentionHoldRatioKnobRungTests
{
    /// <summary>This rung's number, DERIVED from the ladder entry that owns the name rather than written as
    /// a literal — so a renumber moves it here instead of leaving a silent copy.</summary>
    private static int RungVersion =>
        PgMigrations.Scripts.Single(s => s.Name == "retention-hold-ratio-knobs").Version;

    private const int PreviousVersion = 118;

    /// <summary>This rung's sentinel ordinal in the viewer probe.</summary>
    private const int ProbeOrdinal = 94;

    private const string WarnColumn = "retention_hold_warn_ratio";
    private const string CriticalColumn = "retention_hold_critical_ratio";

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal(119, RungVersion);
    }

    /// <summary>
    /// The rung adds both columns to the singleton settings row, schema-qualified, with the shipped constants
    /// as their defaults.
    ///
    /// <para>The DEFAULTS are compared against the constants rather than against literals, which is the half
    /// that matters: the C# seed, the viewer row, the Restore-Defaults button and the evaluator's fallback
    /// all name the same two constants, so if the rung text alone held a literal a moved default would leave
    /// the column behind and an upgraded store would fire at a threshold no surface reports.</para>
    /// </summary>
    [Fact]
    public void TheRungAddsBothColumns_SchemaQualified_WithTheShippedDefaults()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        /* Schema-qualified for the reason every config rung is: the migrate session's search_path puts
           collect first, so a bare name would resolve to the wrong schema (and the wrong ACL). */
        Assert.Equal(2, CountOf(rung, "ALTER TABLE config.config_alert_settings"));
        Assert.DoesNotContain("ALTER TABLE config_alert_settings", rung, StringComparison.Ordinal);

        /* IF NOT EXISTS so a replay is a harmless no-op, the idiom every additive config rung uses. */
        foreach (var column in new[] { WarnColumn, CriticalColumn })
        {
            Assert.Contains(
                $"ADD COLUMN IF NOT EXISTS {column} double precision NOT NULL DEFAULT",
                rung, StringComparison.Ordinal);
        }

        /* double precision, not integer: the value is a ratio whose fractional part is the whole point —
           the healthy ceiling this threshold has to clear is 1.4x. analysis_notify_severity is the same
           type on this table, so this is the established shape rather than a new one. */
        Assert.DoesNotContain("integer", rung, StringComparison.Ordinal);

        /* The defaults ARE the constants. Formatted the way Postgres accepts and the way the rung writes
           them, derived from the constants so a moved default reds here. */
        Assert.Contains(
            $"{WarnColumn} double precision NOT NULL DEFAULT "
            + TimescaleSupport.RetentionHoldWarnRatioDefault.ToString("0.0", CultureInfo.InvariantCulture),
            rung, StringComparison.Ordinal);
        Assert.Contains(
            $"{CriticalColumn} double precision NOT NULL DEFAULT "
            + TimescaleSupport.RetentionHoldCriticalRatioDefault.ToString("0.0", CultureInfo.InvariantCulture),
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
    public void TheProbeMapsAStoreAtThisRungToThisRung()
    {
        Assert.Contains($"column_name = '{WarnColumn}'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);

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
