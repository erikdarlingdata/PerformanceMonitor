/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>The hardware a server is shown with comes from its newest server_properties row, not from the memory collector.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ServerPropertiesHardwareRowsLiveTests
{
    [Fact]
    public async Task BothPropertyReads_GiveTheNewestPropertiesRowsMemory_WhenTheMemoryCollectorSaysOtherwise()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var now = LiveClock.NowNotAfterReal();

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled) VALUES (1, 'a', 'a', TRUE), (2, 'b', 'b', TRUE)");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, cpu_count, physical_memory_mb)
VALUES (1, $1, 1, 'a', 2, 1000), (2, $2, 1, 'a', 4, 2000), (3, $3, 2, 'b', 8, 3000)", now.AddHours(-2), now.AddHours(-1), now);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb)
VALUES (1, $1, 1, 'a', 7777), (2, $1, 2, 'b', 8888)", now);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var latest = await DarlingDataReader.GetLatestServerPropertiesAsync(postgres, 1, ct);
        Assert.Equal((4, 2000L), (latest!.CpuCount, latest.PhysicalMemoryMb));
        Assert.Equal([(1, 4, 2000L), (2, 8, 3000L)], (await DarlingFinOpsInventoryReader.GetServerInventoryAsync(postgres, 30, cancellationToken: ct))
            .Select(s => (s.ServerId, s.CpuCount, s.PhysicalMemoryMb)).OrderBy(s => s.ServerId));
    }
}
