/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests.Helpers;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8570: the readable-secondary facts count the databases of the newest <c>query_store_health</c> capture only. An older capture
/// does not count, tempdb and a database whose Query Store is OFF are left out of both counts, and a server with no capture reads
/// as no role and no databases.
/// </summary>
public sealed class ReadableSecondaryFactsReadTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 85701;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private long _nextId = -1;

    public ReadableSecondaryFactsReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);
    }

    [Fact]
    public async Task TheFacts_CountTheNewestCaptureOnly_AndLeaveOutTempdbAndOffDatabases()
    {
        var older = DateTime.UtcNow.AddHours(-2);
        var newest = DateTime.UtcNow.AddMinutes(-5);
        foreach (var name in new[] { "Old1", "Old2", "Old3" })
        {
            await SeedHealthAsync(older, name, "READ_ONLY", 8);
        }

        await SeedHealthAsync(newest, "tempdb", "READ_WRITE", 8);
        await SeedHealthAsync(newest, "RwDb", "READ_WRITE", 0);
        await SeedHealthAsync(newest, "SecDb", "READ_ONLY", 8);
        await SeedHealthAsync(newest, "OffDb", "OFF", 8);

        var (role, databases, secondaries) = await _dataService.GetReadableSecondaryFactsAsync(ServerId);

        Assert.Null(role);
        Assert.Equal(2, databases);
        Assert.Equal(1, secondaries);

        var none = await _dataService.GetReadableSecondaryFactsAsync(ServerId + 1);
        Assert.Equal((null, 0, 0), none);
    }

    /// <summary>#13684: with no database in the capture the role decides, and it is the one of the newest Availability Group snapshot since the
    /// properties row. RESOLVING answers nothing, the primary of any group is a primary, and a snapshot older than the row or without one is not used.</summary>
    [Theory]
    [InlineData("Primary", 5, "SECONDARY", null, true)]
    [InlineData("Secondary", 5, "PRIMARY", null, false)]
    [InlineData("Secondary", 5, "PRIMARY", "SECONDARY", false)]
    [InlineData("Primary", 5, "SECONDARY", "RESOLVING", true)]
    [InlineData("Primary", 240, "SECONDARY", null, false)]
    [InlineData(null, 5, "SECONDARY", null, false)]
    public async Task AnEmptyCapture_TakesTheRoleOfTheNewestSnapshotSinceThePropertiesRow(string? storedRole, int minutesBack, string role, string? otherGroup, bool secondary)
    {
        if (storedRole is not null)
        {
            await SeedRoleAsync("INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role) VALUES ($1, $2, $3, 'TestServer', 'Enterprise Edition', '16.0', 'RTM', 3, 8, 1, 16384, $4)",
                DateTime.UtcNow.AddHours(-3), storedRole);
        }

        /* One snapshot holds every group under one collection_time. */
        var snapshot = DateTime.UtcNow.AddMinutes(-minutesBack);
        foreach (var (group, local) in new[] { ("ag", role), ("ag2", otherGroup) })
        {
            if (local is not null)
            {
                await SeedRoleAsync($"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, role_desc, ag_name, replica_server_name, is_local) VALUES ($1, $2, $3, 'TestServer', $4, '{group}', 'one', true)",
                    snapshot, local);
            }
        }

        var message = await McpRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(_dataService, ServerId, "TestServer");

        Assert.Equal(secondary, message is not null);
    }

    private async Task SeedRoleAsync(string sql, DateTime at, string role)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId-- });
        cmd.Parameters.Add(new DuckDBParameter { Value = at });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = role });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedHealthAsync(DateTime captureTime, string databaseName, string actualState, int readonlyReason)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_store_health
            (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state,
             readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode,
             stale_query_threshold_days, max_plans_per_query, interval_length_minutes)
            VALUES ($1, $2, $3, 'TestServer', $4, $5, 'READ_WRITE', $6, 0, 1000, 'AUTO', 30, 200, 60)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId-- });
        cmd.Parameters.Add(new DuckDBParameter { Value = captureTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName });
        cmd.Parameters.Add(new DuckDBParameter { Value = actualState });
        cmd.Parameters.Add(new DuckDBParameter { Value = readonlyReason });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
