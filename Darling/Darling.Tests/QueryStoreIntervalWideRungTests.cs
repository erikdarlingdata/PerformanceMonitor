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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins Darling rung V145 (#3953): the wide interval table beside V143's — three more tables, all engine-plain,
/// nothing on an existing table (V143's three included). The writer and the retention are pinned where they live
/// (<see cref="QueryStoreIntervalWideWriterTests"/>); this file is the RUNG: the ladder, the DDL, and the viewer
/// probe. Mirrors <c>QueryStoreIntervalLatestRungTests</c> (V143's own rung file) column for column.
///
/// <para>This file took over the "I am the top rung" claims that moved off <c>QueryStoreIntervalLatestRungTests</c>
/// (V143) when this rung landed, and hands them on to <c>ManagedConfVerdictsRungTests</c> (V146, #4215) when
/// that one did.</para>
/// </summary>
public sealed class QueryStoreIntervalWideRungTests
{
    private const int RungVersion = 145;
    private const int PreviousVersion = 144;

    /// <summary>This rung's sentinel ordinal in the viewer probe — a position within the signature, not its
    /// end, now that V146 has appended its own.</summary>
    private const int ProbeOrdinal = 120;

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
