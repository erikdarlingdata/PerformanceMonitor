/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#13722: a database that cannot be opened costs one attempt, not SqlClient's ten-second retry on every run.</summary>
public sealed class DatabaseOpenRetryTests
{
    private static readonly int DefaultRetries = new SqlConnectionStringBuilder().ConnectRetryCount;

    [Fact]
    public async Task ADatabaseThatFailedToOpen_IsOpenedWithoutTheRetry_UntilAnOpenSucceeds()
    {
        var denied = true;
        var provider = new FakeAzureTargetProvider(db => !denied || db == "beta", _ => new DataTable());
        var server = Server(-1372201, "master");

        await OpenAsync(provider, server, "alpha");
        await OpenAsync(provider, server, "alpha");
        await OpenAsync(provider, server, "beta");
        await OpenAsync(provider, Server(-1372202, "master"), "alpha");
        denied = false;
        await OpenAsync(provider, server, "alpha");
        await OpenAsync(provider, server, "alpha");

        Assert.Equal(
            new[] { DefaultRetries, 0, DefaultRetries, DefaultRetries, 0, DefaultRetries },
            provider.Opened.Select(o => o.ConnectRetryCount));
    }

    [Fact]
    public async Task TheDatabaseTheServerWasAddedWith_KeepsTheRetry()
    {
        var provider = new FakeAzureTargetProvider(_ => false, _ => new DataTable());
        var server = Server(-1372203, "Alpha");

        await OpenAsync(provider, server, "alpha");
        await OpenAsync(provider, server, "alpha");

        Assert.Equal(new[] { DefaultRetries, DefaultRetries }, provider.Opened.Select(o => o.ConnectRetryCount));
    }

    private static async Task OpenAsync(FakeAzureTargetProvider provider, ServerRuntime server, string database)
    {
        try
        {
            await using var connection = await DarlingCollectorRunner.OpenDatabaseConnectionAsync(
                provider, server, database, TestContext.Current.CancellationToken);
        }
        catch (InvalidOperationException)
        {
            /* The refused open is the case under test. */
        }
    }

    private static ServerRuntime Server(int serverId, string database) => new()
    {
        Config = new MonitoredServer { Name = "t", Host = "h" },
        ConnectionString = "Server=azure;Database=" + database,
        Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
        StorageName = "h",
        ServerId = serverId,
    };
}
