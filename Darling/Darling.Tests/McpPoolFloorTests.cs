/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#11356: the MCP host's store pool keeps a floor of open connections, so a call after a quiet spell does not open fresh ones.</summary>
public sealed class McpPoolFloorTests
{
    private const string Store = "Host=127.0.0.1;Port=5432;Username=u;Password=pw;Database=d";

    private static int FloorOf(string connectionString) => new NpgsqlConnectionStringBuilder(connectionString).MinPoolSize;

    private static int KeepAliveOf(string connectionString) => new NpgsqlConnectionStringBuilder(connectionString).KeepAlive;

    [Fact]
    public void AStringWithNoFloor_GetsTheMcpFloor_AndAMinimumTheOperatorSetIsLeftAlone()
    {
        Assert.Equal(DarlingWorker.McpPoolFloor, FloorOf(DarlingWorker.WithPoolFloor(Store, DarlingWorker.McpPoolFloor)));
        Assert.Equal(3, FloorOf(DarlingWorker.WithPoolFloor(Store + ";Minimum Pool Size=3", DarlingWorker.McpPoolFloor)));
    }

    [Fact]
    public void AStringWhoseMaximumIsBelowTheFloor_GetsTheMaximum_SoNpgsqlAcceptsIt()
    {
        var cut = DarlingWorker.WithPoolFloor(Store + ";Maximum Pool Size=5", DarlingWorker.McpPoolFloor);

        Assert.Equal(5, FloorOf(cut));
        using var source = NpgsqlDataSource.Create(cut);
    }

    [Fact]
    public async Task TheHostDataSource_TakesTheFloorOnlyWhenAskedFor()
    {
        await using var mcp = DarlingWorker.CreateHostStoreDataSource(Store, "PerformanceMonitorDarling-Mcp", DarlingWorker.McpPoolFloor);
        await using var web = DarlingWorker.CreateHostStoreDataSource(Store, "PerformanceMonitorDarling-Web");

        Assert.Equal(DarlingWorker.McpPoolFloor, FloorOf(mcp.ConnectionString));
        Assert.Equal(0, FloorOf(web.ConnectionString));
    }

    [Fact]
    public async Task TheFloor_CarriesAKeepalive_AnOperatorKeepaliveStays_AndTheDataSourceWithoutTheFloorHasNone()
    {
        Assert.Equal(DarlingWorker.McpKeepAliveSeconds, KeepAliveOf(DarlingWorker.WithPoolFloor(Store, DarlingWorker.McpPoolFloor)));
        Assert.Equal(90, KeepAliveOf(DarlingWorker.WithPoolFloor(Store + ";Keepalive=90", DarlingWorker.McpPoolFloor)));

        await using var mcp = DarlingWorker.CreateHostStoreDataSource(Store, "PerformanceMonitorDarling-Mcp", DarlingWorker.McpPoolFloor);
        await using var web = DarlingWorker.CreateHostStoreDataSource(Store, "PerformanceMonitorDarling-Web");

        Assert.Equal(DarlingWorker.McpKeepAliveSeconds, KeepAliveOf(mcp.ConnectionString));
        Assert.Equal(0, KeepAliveOf(web.ConnectionString));
    }
}
