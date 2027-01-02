/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14704: with Always On off, the four Availability Group batches end without a result set. Each run is a success with no rows.</summary>
public sealed class AlwaysOnNoResultSetTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly DuckDbInitializer _duckDb;
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

    public AlwaysOnNoResultSetTests(SharedDuckDbFixture fixture)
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
    [InlineData("ag_replica_states")]
    [InlineData("ag_database_replica_states")]
    [InlineData("dag_link_states")]
    [InlineData("dag_link_db_states")]
    public async Task ABatchWithNoResultSet_IsASuccessWithZeroRows(string collector)
    {
        var ct = TestContext.Current.CancellationToken;
        var servers = new ServerManager(_tempDir);
        var server = new ServerConnection { ServerName = "always-on-off", DisplayName = "always-on-off" };
        servers.AddServer(server);

        /* No columns and no rows: the shape a provider's reader has when the batch returned no result set. */
        using var noColumns = new DataTable();
        var reads = 0;
        var service = new RemoteCollectorService(_duckDb, servers, new ScheduleManager(_tempDir))
        {
            ServerReaderOverrideForTests = _ =>
            {
                reads++;
                return noColumns.CreateDataReader();
            },
        };

        await service.RunCollectorAsync(server, collector, ct);

        Assert.Equal(1, reads);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT status || ' ' || rows_collected FROM collection_log WHERE collector_name = '{collector}'";
        Assert.Equal("SUCCESS 0", await command.ExecuteScalarAsync(ct));
    }
}
