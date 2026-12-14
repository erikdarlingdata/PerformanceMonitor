/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10250 review: <c>DarlingRuntimePrecondition.NeverRanAsync</c> turns an <c>empty</c> answer into <c>unavailable</c> only when the
/// never-ran probe says so. A probe that throws gives no verdict, so the empty answer has to come back exactly as it went in (a store
/// that cannot be reached is no proof the collector never ran). The failing store is a data source pointed at a port nothing listens on,
/// so the probe throws a real connection error and the test needs no database.
/// </summary>
public sealed class DarlingRuntimePreconditionNeverRanProbeTests
{
    private const string ServerName = "never-ran-probe";
    private const string Collector = "waiting_tasks";

    private static NpgsqlDataSource Unreachable() =>
        NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=probe;Database=probe;Timeout=2;Pooling=false");

    [Fact]
    public async Task AFailedProbe_KeepsTheEmptyAnswer_ExactlyAsItWentIn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = Unreachable();

        /* The control: the store really cannot answer the probe, so the next assert is about the catch and not about a store that says "ran". */
        await Assert.ThrowsAnyAsync<Exception>(() => DarlingDataReader.CollectorEverRanAsync(postgres, 1, Collector, ct));

        var empty = McpHelpers.Status("empty", "No waiting tasks in the window.");

        var answer = await DarlingRuntimePrecondition.NeverRanAsync(postgres, 1, ServerName, Collector, empty, ct);

        Assert.Equal(empty, answer);
    }

    [Fact]
    public async Task ANonEmptyAnswer_ComesBackUnchanged()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = Unreachable();
        var unavailable = McpHelpers.Status("unavailable", "Offline.");
        var data = "{\"rows\":[]}";

        Assert.Equal(unavailable, await DarlingRuntimePrecondition.NeverRanAsync(postgres, 1, ServerName, Collector, unavailable, ct));
        Assert.Equal(data, await DarlingRuntimePrecondition.NeverRanAsync(postgres, 1, ServerName, Collector, data, ct));
    }
}
