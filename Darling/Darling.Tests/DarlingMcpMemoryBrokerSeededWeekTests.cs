/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11244: get_health_parser_memory_broker over a week of broker events with a few SHRINK among many STABLE and GROW. The tool counts every
/// event by notification value and shows the SHRINK ones, which is what shredding every event answers.
/// Lite's twin is <c>MemoryBrokerSeededReadTests</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpMemoryBrokerSeededWeekTests
{
    private const string ServerName = "darling-mcp-broker-week";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task WeekOfBrokerEvents_CountsEveryNotificationAndShowsTheShrinks_11244()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker test.");

        var ct = TestContext.Current.CancellationToken;
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim();
        Assert.Contains("<value>GROW</value>", fixture, StringComparison.Ordinal);

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* 2400 events across the last 160 hours: a SHRINK every 80th, a STABLE every 4th of the rest, GROW for the others. */
            const int events = 2400;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT $1 + i, now() AT TIME ZONE 'UTC', $2, $3, (now() AT TIME ZONE 'UTC') - make_interval(secs => (i * 160.0 * 3600 / $4)::float8), $5,
       replace(replace($6, '<value>GROW</value>',
           CASE WHEN i % 80 = 0 THEN '<value>SHRINK</value>' WHEN i % 4 = 0 THEN '<value>STABLE</value>' ELSE '<value>GROW</value>' END),
           'timestamp=""2026-09-24T16:26:29.279Z""', 'timestamp=""2026-09-24T16:26:' || lpad((i % 60)::text, 2, '0') || '.279Z""')
FROM generate_series(1, $4::int) AS g(i)",
                CollectionIdGenerator.Next() * 1000, ServerId, ServerName, events, SystemHealthParser.MemoryBrokerEvent, fixture);

            var broker = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 500)).RootElement;

            Assert.Equal(events, broker.GetProperty("events_in_window").GetInt32());
            var counts = broker.GetProperty("notification_counts");
            Assert.Equal(events / 80, counts.GetProperty("SHRINK").GetInt32());
            Assert.Equal(events / 4 - events / 80, counts.GetProperty("STABLE").GetInt32());
            Assert.Equal(events - events / 4, counts.GetProperty("GROW").GetInt32());
            Assert.Equal(events, counts.EnumerateObject().Sum(p => p.Value.GetInt32()));
            Assert.Equal(events / 80, broker.GetProperty("event_count").GetInt32());
            Assert.All(broker.GetProperty("events").EnumerateArray(), e => Assert.Equal("SHRINK", e.GetProperty("notification").GetString()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }
}
