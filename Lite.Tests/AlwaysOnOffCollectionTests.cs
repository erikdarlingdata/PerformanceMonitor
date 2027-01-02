/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14704: a server with Always On off gets no Availability Group query, and the run is still recorded as a success with no rows.
/// Nothing listens on the address, so a query would fail the run.</summary>
public sealed class AlwaysOnOffCollectionTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly DuckDbInitializer _duckDb;
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

    public AlwaysOnOffCollectionTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    [Theory]
    [InlineData(false, AuthenticationTypes.Windows, true)]
    [InlineData(true, AuthenticationTypes.Windows, false)]
    [InlineData(null, AuthenticationTypes.Windows, false)]
    [InlineData(false, AuthenticationTypes.EntraMFA, false)]
    public async Task OnlyAServerKnownToHaveAlwaysOnOff_IsSentNoQuery(bool? isHadrEnabled, string authentication, bool skipped)
    {
        var ct = TestContext.Current.CancellationToken;
        var serverManager = new ServerManager(_tempDir);
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = "127.0.0.1,1", DisplayName = "always-on-off", AuthenticationType = authentication,
        };
        serverManager.AddServer(server);
        var status = serverManager.GetConnectionStatus(server.Id);
        status.IsOnline = true;
        status.SqlEngineEdition = 3;
        status.SqlMajorVersion = 16;
        status.IsHadrEnabled = isHadrEnabled;
        var service = new RemoteCollectorService(_duckDb, serverManager, new ScheduleManager(_tempDir));

        if (!skipped)
        {
            await Assert.ThrowsAnyAsync<Exception>(() => service.RunCollectorDefinitionAsync(
                PerformanceMonitor.Collectors.AgReplicaStatesCollector.Instance, server, ct));
            return;
        }

        string[] collectors = ["ag_replica_states", "ag_database_replica_states", "dag_link_states", "dag_link_db_states"];
        foreach (var collector in collectors)
        {
            await service.RunCollectorAsync(server, collector, ct);
        }

        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(DISTINCT collector_name) FROM collection_log WHERE status = 'SUCCESS' AND rows_collected = 0";
        Assert.Equal((long)collectors.Length, Convert.ToInt64(await command.ExecuteScalarAsync(ct)));
    }
}
