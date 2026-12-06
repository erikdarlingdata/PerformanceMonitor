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
