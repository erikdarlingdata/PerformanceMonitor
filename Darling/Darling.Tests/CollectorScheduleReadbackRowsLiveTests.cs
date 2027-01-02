/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The schedule rows a collector command prints back (#14673).</summary>
public sealed class CollectorScheduleReadbackRowsLiveTests
{
    [Fact]
    public Task TheReadBack_ReturnsTheCollectorsRows_FleetFirst_UnderEachServersName() => RunAsync(async (scratch, connection, ct) =>
    {
        await StoreRowSeed.InsertAsync(connection, "servers", 7, "HOST-B", Now(), ct, ("display_name", "Billing"));
        await StoreRowSeed.InsertAsync(connection, "servers", 8, "HOST-A", Now(), ct, ("display_name", "Accounts"));
        await using (var insert = new NpgsqlCommand("""
            INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled)
            VALUES (8, 'WAIT_STATS', 8, true), (7, 'wait_stats', 7, false), (9, 'wait_stats', 9, true), (NULL, 'Wait_Stats', 1, true), (7, 'cpu_utilization', 5, true)
            """, connection))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        /* A search path without the store's schemas: the verb runs on a plain connection. */
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "public" }.ConnectionString);

        var rows = await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, "wait_STATS", ct);
        Assert.Equal(
            [(null, 1, null, null), (7, 7, "Billing", "HOST-B"), (8, 8, "Accounts", "HOST-A"), (9, 9, null, null)],
            rows.Select(r => (r.ServerId, r.FrequencyMinutes ?? 0, r.ServerLabel, r.ServerName)).ToArray());

        Assert.Equal(5, (await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, null, ct)).Count);
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }

    private static DateTime Now()
    {
        var now = LiveClock.Now();
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
