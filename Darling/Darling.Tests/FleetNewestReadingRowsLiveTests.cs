/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which reading the fleet page takes for a server, and that the fleet's own row is no server.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class FleetNewestReadingRowsLiveTests
{
    [Fact]
    public async Task TheCpuOfAServer_IsTheNewestSampleOfItsNewestCollection_AndTheFleetRowIsNoServer()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live fleet newest-reading test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = LiveClock.Now();
        foreach (var id in new[] { 0, 1, 2 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.servers (server_id, server_name, is_enabled, created_date, modified_date) VALUES ($1, $2, TRUE, $3, $3)",
                id, "server-" + id, DateTime.SpecifyKind(now.AddDays(-1), DateTimeKind.Unspecified));
        }

        /* Two collections inside the freshness limit. The newest holds two samples, stored in either order. */
        async Task SeedAsync(int id, int minutesAgo, int sampleMinutesAgo, int cpu) =>
            await StoreRowSeed.InsertAsync(connection, "cpu_utilization_stats", id, "server-" + id, now.AddMinutes(-minutesAgo), ct,
                ("sample_time", DateTime.SpecifyKind(now.AddMinutes(-sampleMinutesAgo), DateTimeKind.Unspecified)),
                ("sqlserver_cpu_utilization", cpu), ("other_process_cpu_utilization", 1));
        await SeedAsync(1, 3, 0, 10);
        await SeedAsync(1, 1, 2, 30);
        await SeedAsync(1, 1, 1, 71);
        await SeedAsync(2, 3, 0, 10);
        await SeedAsync(2, 1, 1, 72);
        await SeedAsync(2, 1, 2, 30);

        var at = DateTime.SpecifyKind(now, DateTimeKind.Unspecified);
        Assert.Equal(["1|71", "2|72"], await ReadAsync(DarlingFleetReader.FleetCpuSql, at, CpuReadingFreshnessSql.FloorMinutes));

        Assert.Equal(["1|", "2|"], await ReadAsync(DarlingFleetReader.FleetLastCollectionSql, at.AddHours(-48)));

        async Task<List<string>> ReadAsync(string sql, params object[] args)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            foreach (var arg in args)
            {
                command.Parameters.AddWithValue(arg);
            }

            var rows = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetInt32(0) + "|" + reader.GetValue(1));
            }

            rows.Sort(StringComparer.Ordinal);
            return rows;
        }
    }
}
