/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10250 review: <c>McpRuntimePrecondition.NeverRanAsync</c> turns an <c>empty</c> answer into <c>unavailable</c> only when the
/// never-ran probe says so. A probe that throws gives no verdict, so the empty answer has to come back exactly as it went in (a store
/// that cannot be read is no proof the collector never ran). The failing store here is a database file that was never initialized, so
/// <c>v_collection_log</c> does not exist and <c>HasCollectorRunAsync</c> throws a real DuckDB error.
/// </summary>
public sealed class McpRuntimePreconditionNeverRanProbeTests : IDisposable
{
    private const string ServerName = "NeverRanProbeSrv";
    private const string Collector = "waiting_tasks";

    private readonly string _folder;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;

    public McpRuntimePreconditionNeverRanProbeTests()
    {
        _folder = Path.Combine(Path.GetTempPath(), "pmlite-neverranprobe-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_folder);
        _duckDb = new DuckDbInitializer(Path.Combine(_folder, "never-initialized.duckdb"));
        _dataService = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            Directory.Delete(_folder, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort temp cleanup: a file DuckDB still holds is removed with the temp folder later. */
        }
    }

    [Fact]
    public async Task AFailedProbe_KeepsTheEmptyAnswer_ExactlyAsItWentIn()
    {
        /* The control: the store really cannot answer the probe, so the next assert is about the catch and not about a store that says "ran". */
        await Assert.ThrowsAnyAsync<Exception>(() => _dataService.HasCollectorRunAsync(1, Collector));

        var empty = McpHelpers.Status("empty", "No waiting tasks in the window.");

        var answer = await McpRuntimePrecondition.NeverRanAsync(_dataService, 1, ServerName, Collector, empty);

        Assert.Equal(empty, answer);
    }

    [Fact]
    public async Task ANonEmptyAnswer_ComesBackUnchanged()
    {
        var unavailable = McpHelpers.Status("unavailable", "Offline.");
        var data = "{\"rows\":[]}";

        Assert.Equal(unavailable, await McpRuntimePrecondition.NeverRanAsync(_dataService, 1, ServerName, Collector, unavailable));
        Assert.Equal(data, await McpRuntimePrecondition.NeverRanAsync(_dataService, 1, ServerName, Collector, data));
    }
}
