/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13722: a database that cannot be opened costs one attempt, not SqlClient's ten-second retry on every run.</summary>
public sealed class DatabaseOpenRetryLiteTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private static readonly int DefaultRetries = new SqlConnectionStringBuilder().ConnectRetryCount;
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

    public DatabaseOpenRetryLiteTests(SharedDuckDbFixture fixture)
    {
        _duckDb = fixture.DuckDb;
        Directory.CreateDirectory(_configDir);
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_configDir, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort cleanup of a temp folder. */
        }
    }

    private sealed class OpenProbe(DuckDbInitializer duckDb, ServerManager servers, ScheduleManager schedules)
        : RemoteCollectorService(duckDb, servers, schedules)
    {
        public HashSet<string> Denied { get; } = new(StringComparer.OrdinalIgnoreCase);
        public List<int> Retries { get; } = new();

        protected override Task OpenSqlConnectionAsync(SqlConnection connection, CancellationToken cancellationToken)
        {
            var opened = new SqlConnectionStringBuilder(connection.ConnectionString);
            Retries.Add(opened.ConnectRetryCount);
            return Denied.Contains(opened.InitialCatalog)
                ? Task.FromException(new InvalidOperationException("the login may not open " + opened.InitialCatalog))
                : Task.CompletedTask;
        }

        public async Task TryOpenAsync(ServerConnection server, string database)
        {
            try
            {
                using var connection = await OpenAzureDatabaseConnectionAsync(server, database, TestContext.Current.CancellationToken);
            }
            catch (InvalidOperationException)
            {
                /* The refused open is the case under test. */
            }
        }
    }

    [Fact]
    public async Task ADatabaseThatFailedToOpen_IsOpenedWithoutTheRetry_UntilAnOpenSucceeds()
    {
        var (probe, server) = Build(databaseName: null);
        probe.Denied.Add("alpha");

        await probe.TryOpenAsync(server, "alpha");
        await probe.TryOpenAsync(server, "alpha");
        await probe.TryOpenAsync(server, "beta");
        probe.Denied.Clear();
        await probe.TryOpenAsync(server, "alpha");
        await probe.TryOpenAsync(server, "alpha");

        Assert.Equal(new[] { DefaultRetries, 0, DefaultRetries, 0, DefaultRetries }, probe.Retries);
    }

    [Fact]
    public async Task TheDatabaseTheServerWasAddedWith_KeepsTheRetry()
    {
        var (probe, server) = Build(databaseName: "Alpha");
        probe.Denied.Add("alpha");

        await probe.TryOpenAsync(server, "alpha");
        await probe.TryOpenAsync(server, "alpha");

        Assert.Equal(new[] { DefaultRetries, DefaultRetries }, probe.Retries);
    }

    private (OpenProbe Probe, ServerConnection Server) Build(string? databaseName)
    {
        var servers = new ServerManager(_configDir);
        var server = new ServerConnection
        {
            ServerName = "example.database.windows.net",
            DisplayName = "open-retry-" + Guid.NewGuid().ToString("N")[..8],
            DatabaseName = databaseName,
            AuthenticationType = AuthenticationTypes.Windows,
        };
        servers.AddServer(server);
        return (new OpenProbe(_duckDb, servers, new ScheduleManager(_configDir)), server);
    }
}
