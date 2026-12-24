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
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins Darling rung V146 (#4215): <c>collect.managed_conf_verdicts</c>, the per-key verdict a managed store's
/// owner connection computes once at every service-owned start. This file is the RUNG: the ladder, the DDL, and
/// the viewer probe; the writer is pinned where it lives.
///
/// <para>This file took over the "I am the top rung" claim that moved off
/// <see cref="QueryStoreIntervalWideRungTests"/> (V145) when this rung landed, and hands it on to
/// <c>ComposeStatementTimeoutV147MigrationLiveTests</c> (V147, #4442) when that one did.</para>
/// </summary>
public sealed class ManagedConfVerdictsRungTests
{
    private const int RungVersion = 146;
    private const int PreviousVersion = 145;

    /// <summary>This rung's sentinel ordinal in the viewer probe. No longer the last argument — V147
    /// appended its own — so the invariant that outlives the handoff is that the ordinal is FIXED: a later
    /// rung appends after it and never shifts it.</summary>
    private const int ProbeOrdinal = 121;

    /// <summary>
    /// The viewer's schema map, given every sentinel up to this rung's ordinal, returns this rung's version, and with
    /// this rung's sentinel clear, the previous rung's: a sentinel at the wrong ordinal maps a store one rung off.
    /// </summary>
    [Fact]
    public void TheProbeMapsAStoreStoppedHereToThisRung()
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;
        Assert.True(ProbeOrdinal < arity - 1);
        var atThisRung = Enumerable.Range(0, arity).Select(i => (object)(i <= ProbeOrdinal)).ToArray();
        Assert.Equal(RungVersion, (int)method.Invoke(null, atThisRung)!);
        var behind = (object[])atThisRung.Clone();
        behind[ProbeOrdinal] = false;
        Assert.Equal(PreviousVersion, (int)method.Invoke(null, behind)!);
    }
}
