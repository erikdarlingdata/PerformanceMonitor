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
/// <see cref="Lite313StoreUpgradeTests"/>, continued: every tab and MCP read on the upgraded store. The run and its helpers stay on that class.
/// <para>#10584: this test was one class with the climb and the reads or housekeeping test beside it, and a class runs whole on one
/// CI test leg. Each test builds the v81 store, climbs it and loads a fresh one, so the one class outlasted a leg. Split by test, the
/// packer spreads the parts over legs. Each test keeps its own temp folder and stores, since the housekeeping passes change them.</para>
/// </summary>
[Collection(Lite313StoreUpgradeReadsCollection.Name)]
public sealed class Lite313StoreUpgradeReadsTests : IDisposable
{
    private readonly string _root;

    public Lite313StoreUpgradeReadsTests()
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
    public async Task AnUpgraded313Store_AnswersEveryTabAndMcpRead_LikeAFreshStoreOfTheSameRows()
    {
        var run = await RunAsync(_root, FromFixtureAsync, reads: true, housekeeping: false);
        Assert.True(run.ReadsSwept > 250, $"only {run.ReadsSwept} reads were swept: the reflection under-enumerated LocalDataService and the MCP tools");
        Assert.True(run.ReadsWithRows > 40, $"only {run.ReadsWithRows} reads returned rows on the fresh store: the seeded rows are not visible to the reads");
        Assert.True(run.McpReadsWithRows > 20, $"only {run.McpReadsWithRows} MCP tools answered rows on the fresh store: the row count reads nothing, or the seeded rows are not visible to the tools");
        Assert.True(run.Reads.Count == 0, Report("the reads", run.Reads, run));
    }
}

/// <summary>
/// The non-parallel bucket for <see cref="Lite313StoreUpgradeReadsTests"/> (#10606). The test sweeps every read on an upgraded store and a fresh one and
/// compares the answers. <c>LocalDataService.GetDatabaseStateDeviationsAsync</c> takes the process-wide database write lock under a 5 s budget and,
/// when another class's compaction holds it, skips its maintenance and answers without it, so the two stores could differ for a reason that is not
/// the upgrade. <c>DisableParallelization</c> runs this collection alone, after the parallel classes. It has a collection of its own so no other class is held back with it.
/// </summary>
[CollectionDefinition(Lite313StoreUpgradeReadsCollection.Name, DisableParallelization = true)]
public sealed class Lite313StoreUpgradeReadsCollection
{
    public const string Name = "lite-313-upgrade-reads";
}
