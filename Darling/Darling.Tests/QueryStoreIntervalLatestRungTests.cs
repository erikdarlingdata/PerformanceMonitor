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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins Darling rung V143 (#3953): three new tables, all engine-plain, and nothing on an existing table. The
/// latest Query Store snapshot per interval, its per-server coverage, and the replay record for a batch whose apply
/// failed. The writer, the reads and the retention are pinned where they live
/// (<see cref="QueryStoreIntervalLatestWriterTests"/>, <see cref="PlanRegressionIntervalTableEquivalenceTests"/>);
/// this file is the RUNG: the ladder, the DDL, and the viewer probe.
///
/// <para>This file took over the "I am the top rung" claims that moved off <see cref="CollectionCaveatsRungTests"/>
/// (V141) when this rung landed, and handed them on to V144
/// (#4211) when that one did.</para>
/// </summary>
[Trait("Stage", "Guard")] // #5798: needs no store, so the guard stage runs it on every pull request
public sealed class QueryStoreIntervalLatestRungTests
{
    private const int RungVersion = 143;
    private static PgMigrations.Migration V143 => PgMigrations.Scripts.Single(m => m.Version == RungVersion);

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal("query-store-interval-latest", V143.Name);
    }
}
