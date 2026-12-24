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
}
