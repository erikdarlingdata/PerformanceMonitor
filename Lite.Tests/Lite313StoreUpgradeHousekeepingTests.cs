/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

using static PerformanceMonitorLite.Tests.Lite313StoreUpgradeTests;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// <see cref="Lite313StoreUpgradeTests"/>, continued: the housekeeping passes on the upgraded store. The run and its helpers stay on that class.
/// <para>#10584: this test was one class with the climb and the reads or housekeeping test beside it, and a class runs whole on one
/// CI test leg. Each test builds the v81 store, climbs it and loads a fresh one, so the one class outlasted a leg. Split by test, the
/// packer spreads the parts over legs. Each test keeps its own temp folder and stores, since the housekeeping passes change them.</para>
/// </summary>
[Collection(Lite313StoreUpgradeHousekeepingCollection.Name)]
public sealed class Lite313StoreUpgradeHousekeepingTests : IDisposable
{
    private readonly string _root;

    public Lite313StoreUpgradeHousekeepingTests()
    {
        _root = Path.Combine(Path.GetTempPath(), "LiteTests_v81_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_root);
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task AnUpgraded313Store_RunsTheHousekeepingPasses_LikeAFreshStoreOfTheSameRows()
    {
        var run = await RunAsync(_root, FromFixtureAsync, reads: false, housekeeping: true);
        Assert.True(run.Housekeeping.Count == 0, Report("the housekeeping passes", run.Housekeeping, run));
    }
}

/// <summary>
/// The non-parallel bucket for <see cref="Lite313StoreUpgradeHousekeepingTests"/> (#10606). The test runs the archival, purge and size-reset passes
/// on an upgraded store and then a fresh one and compares the outcomes. The purge (<c>DuckDbInvestigationStore.PurgeAsync</c>) waits a fixed 5 s
/// (<c>LocalDataService.DefaultWriteLockBudget</c>) for the process-wide database write lock, while compaction and the other passes wait the test host's
/// 150 s budget, so the purge is the exposed step: another class's compaction holding the lock past 5 s reads as a store difference.
/// <c>DisableParallelization</c> runs this collection alone, after the parallel classes. It has a collection of its own so no other class is held back with it.
/// </summary>
[CollectionDefinition(Lite313StoreUpgradeHousekeepingCollection.Name, DisableParallelization = true)]
public sealed class Lite313StoreUpgradeHousekeepingCollection
{
    public const string Name = "lite-313-upgrade-housekeeping";
}
