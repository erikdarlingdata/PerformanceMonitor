// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11197: <c>get_server_properties</c> says when the instance started, so an agent comparing a window before a change
/// with one after it can tell a restart from the change. The store keeps <c>sqlserver_start_time</c> in the monitored
/// server's LOCAL wall clock, so the tool moves it to UTC with the snapshot's own offset (or zone), and a start time the
/// engine never reported stays null. Lite's twin pins the same table.
/// </summary>
public sealed class ServerPropertiesStartTimeTests
{
    private static DarlingDataReader.ServerPropertiesReadRow Row(int? offsetMinutes, DateTime? startTime) => new(
        new DateTime(2026, 3, 11, 0, 0, 0, DateTimeKind.Utc), "Enterprise Edition (64-bit)", "16.0.1000.6", "RTM", null,
        3, 8, 2, 65_536L, 1, 4, false, false, null, null, offsetMinutes, null, null, startTime);

    private static JsonElement Payload(DarlingDataReader.ServerPropertiesReadRow row) =>
        JsonDocument.Parse(DarlingMcpDataTools.ServerPropertiesPayload("Srv", row)).RootElement.Clone();

    [Fact]
    public void StoredStartTime_ComesBackAsTheUtcInstant_ThroughTheSnapshotsOwnOffset()
    {
        /* 08:30 on the server's wall clock, five hours behind UTC, is 13:30 UTC. */
        var json = Payload(Row(-300, new DateTime(2026, 3, 10, 8, 30, 0, DateTimeKind.Unspecified)));

        Assert.Equal(JsonValueKind.String, json.GetProperty("sqlserver_start_time").ValueKind);
        Assert.Equal(
            new DateTime(2026, 3, 10, 13, 30, 0, DateTimeKind.Utc),
            json.GetProperty("sqlserver_start_time").GetDateTime().ToUniversalTime());
        Assert.EndsWith("Z", json.GetProperty("sqlserver_start_time").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void NullStartTime_ComesBackAsNull()
    {
        var json = Payload(Row(-300, null));

        Assert.Equal(JsonValueKind.Null, json.GetProperty("sqlserver_start_time").ValueKind);
    }

    [Fact]
    public void StartTime_OfASnapshotWithNoClock_IsNullAndNotTheLocalValueCalledUtc()
    {
        var json = Payload(Row(null, new DateTime(2026, 3, 10, 8, 30, 0, DateTimeKind.Unspecified)));

        Assert.Equal(JsonValueKind.Null, json.GetProperty("sqlserver_start_time").ValueKind);
    }
}

/// <summary>
/// #11197: the same answer end to end, through the store read, so a stored start time that the reader drops or reads from the
/// wrong column shows up here and not only in the payload builder.
/// </summary>
[Collection("live-postgres")]
public sealed class ServerPropertiesStartTimeLiveTests
{
    [Fact]
    public async Task GetServerProperties_ReturnsTheStoredStartTimeAsUtc_AndANullAsNull_AgainstDevPostgres()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the start time live test.");
        var ct = TestContext.Current.CancellationToken;

        var suffix = Guid.NewGuid().ToString("N");
        var started = (Key: "starttime_set_" + suffix, Start: (DateTime?)new DateTime(2026, 3, 10, 8, 30, 0, DateTimeKind.Unspecified));
        var never = (Key: "starttime_null_" + suffix, Start: (DateTime?)null);
        var servers = new[] { started, never };

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var when = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2));
            await using (var seed = new NpgsqlConnection(cs))
            {
                await seed.OpenAsync(ct);
                await PgMigrations.MigrateAsync(seed, ct);
                foreach (var s in servers)
                {
                    var id = ServerIdHelper.GetDeterministicHashCode(s.Key);
                    await DarlingMcpTestData.ExecAsync(seed, ct,
                        @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, sql_engine_edition, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 16, 3, $3, $3)", id, s.Key, when);
                    await DarlingMcpTestData.ExecAsync(seed, ct,
                        @"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
    cpu_count, is_hadr_enabled, is_clustered, utc_offset_minutes, sqlserver_start_time)
VALUES ($1,$2,$3,$4,'Enterprise Edition (64-bit)','16.0.1000.6','RTM',3,8,false,false,-300,$5)",
                        CollectionIdGenerator.Next(), when, id, s.Key, s.Start);
                }
            }

            using (var props = JsonDocument.Parse(await DarlingMcpDataTools.GetServerProperties(postgres, started.Key, ct)))
            {
                Assert.Equal(
                    new DateTime(2026, 3, 10, 13, 30, 0, DateTimeKind.Utc),
                    props.RootElement.GetProperty("sqlserver_start_time").GetDateTime().ToUniversalTime());
            }

            using (var props = JsonDocument.Parse(await DarlingMcpDataTools.GetServerProperties(postgres, never.Key, ct)))
            {
                Assert.Equal(JsonValueKind.Null, props.RootElement.GetProperty("sqlserver_start_time").ValueKind);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                foreach (var s in servers)
                {
                    var id = ServerIdHelper.GetDeterministicHashCode(s.Key);
                    foreach (var table in new[] { "server_properties", "servers" })
                        await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM collect.{table} WHERE server_id = $1", id);
                }
            });
        }
    }
}
