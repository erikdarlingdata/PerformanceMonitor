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

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The schedule command prints the rows that the service resolves (#14673).</summary>
public sealed class CollectorScheduleReadbackRowsLiveTests
{
    [Fact]
    public Task TheReadback_ListsTheFleetRowFirst_ThenEachServer_WithItsRegistryNames() => RunAsync(async (scratch, connection, ct) =>
    {
        await StoreRowSeed.InsertAsync(connection, "servers", 9, "storage9", new DateTime(2026, 7, 1), ct, ("display_name", "display9"));
        await using (var insert = new NpgsqlCommand(
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES (9, 'wait_stats', 3), (NULL, 'wait_stats', 1), (7, 'wait_stats', 2), (7, 'cpu_utilization', 4)",
            connection))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        /* The command line does not set a search path, so the statement has to find its tables without one. */
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "pg_catalog" }.ConnectionString);
        var rows = await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, "WAIT_STATS", ct);
        Assert.Equal(
            new (int?, string, int?, string?, string?)[] { (null, "wait_stats", 1, null, null), (7, "wait_stats", 2, null, null), (9, "wait_stats", 3, "display9", "storage9") },
            rows.Select(r => (r.ServerId, r.CollectorName, r.FrequencyMinutes, r.ServerLabel, r.ServerName)).ToArray());
        Assert.Equal(4, (await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, null, ct)).Count);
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
}
