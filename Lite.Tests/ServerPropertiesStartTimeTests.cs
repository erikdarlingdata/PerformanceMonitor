/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11197: <c>get_server_properties</c> says when the instance started, so an agent comparing a window before a change
/// with one after it can tell a restart from the change. The store keeps <c>sqlserver_start_time</c> in the monitored
/// server's LOCAL wall clock, so the tool moves it to UTC with the snapshot's own offset (or zone), and a start time the
/// engine never reported stays null.
/// </summary>
public sealed class ServerPropertiesStartTimeTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = -11_197_001;
    private readonly SharedDuckDbFixture _fixture;
    private DuckDBConnection? _seedConn;

    public ServerPropertiesStartTimeTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
    }

    public void Dispose() => _seedConn?.Dispose();

    [Fact]
    public async Task StoredStartTime_ComesBackAsTheUtcInstant_ThroughTheSnapshotsOwnOffset()
    {
        /* 08:30 on the server's wall clock, five hours behind UTC, is 13:30 UTC. */
        await SeedAsync(-300, new DateTime(2026, 3, 10, 8, 30, 0, DateTimeKind.Unspecified));

        var json = await PayloadAsync();

        Assert.Equal(JsonValueKind.String, json.GetProperty("sqlserver_start_time").ValueKind);
        Assert.Equal(
            new DateTime(2026, 3, 10, 13, 30, 0, DateTimeKind.Utc),
            json.GetProperty("sqlserver_start_time").GetDateTime().ToUniversalTime());
        Assert.EndsWith("Z", json.GetProperty("sqlserver_start_time").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task NullStartTime_ComesBackAsNull()
    {
        await SeedAsync(-300, null);

        var json = await PayloadAsync();

        Assert.Equal(JsonValueKind.Null, json.GetProperty("sqlserver_start_time").ValueKind);
    }

    [Fact]
    public void StartTime_OfASnapshotWithNoClock_IsNullAndNotTheLocalValueCalledUtc()
    {
        var row = new ServerPropertiesRow
        {
            Edition = "Enterprise Edition (64-bit)",
            EngineEdition = 3,
            CollectionTime = new DateTime(2026, 3, 11, 0, 0, 0, DateTimeKind.Utc),
            SqlServerStartTime = new DateTime(2026, 3, 10, 8, 30, 0, DateTimeKind.Unspecified),
        };

        var json = JsonDocument.Parse(McpServerInfoTools.ServerPropertiesPayload("Srv", row)).RootElement;

        Assert.Equal(JsonValueKind.Null, json.GetProperty("sqlserver_start_time").ValueKind);
    }

    private async Task<JsonElement> PayloadAsync()
    {
        var row = await new LocalDataService(_fixture.DuckDb).GetLatestServerPropertiesAsync(ServerId);
        Assert.NotNull(row);
        return JsonDocument.Parse(McpServerInfoTools.ServerPropertiesPayload("Srv", row!)).RootElement.Clone();
    }

    private async Task SeedAsync(int offsetMinutes, DateTime? startTime)
    {
        using var readLock = _fixture.DuckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _fixture.DuckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
     cpu_count, utc_offset_minutes, sqlserver_start_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
        void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        P(-11_197_001L); P(DateTime.UtcNow); P(ServerId); P("StartTimeSrv"); P("Enterprise Edition (64-bit)"); P("16.0.1000.6"); P("RTM");
        P(3); P(8); P(offsetMinutes); P(startTime);
        await cmd.ExecuteNonQueryAsync();
    }
}
