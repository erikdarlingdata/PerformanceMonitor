/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The reload sync over a registry of several servers: a server with no config row is disabled and kept, and
/// every configured server keeps its own enable state and cost.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class OrphanedServerSweepLiveTests
{
    private const int Enabled = 1;
    private const int DisabledInConfig = 2;
    private const int Removed = 3;
    private const int RemovedEarlier = 4;

    private static readonly DateTime Registered = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private sealed record Observed(string Name, bool IsEnabled, decimal Cost, DateTime Modified);

    [Fact]
    public async Task ARemovedServer_IsDisabledAndKept_AndEveryConfiguredServerKeepsItsOwnState()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live removed-server test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await ObserveAsync(connection, Enabled, isEnabled: true, cost: 10m, ct);
        await ObserveAsync(connection, DisabledInConfig, isEnabled: true, cost: 20m, ct);
        await ObserveAsync(connection, Removed, isEnabled: true, cost: 30m, ct);
        await ObserveAsync(connection, RemovedEarlier, isEnabled: false, cost: 40m, ct);
        await ConfigureAsync(connection, Enabled, isEnabled: true, cost: 10m, ct);
        await ConfigureAsync(connection, DisabledInConfig, isEnabled: false, cost: 20m, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingObservability.SyncServerEnabledStatesAsync(postgres, null, ct);

        var first = await ReadAsync(connection, ct);
        Assert.Equal(4, first.Count);
        Assert.Equal(new Observed("server-1", true, 10m, Registered), first[Enabled]);
        Assert.Equal(("server-2", false, 20m), (first[DisabledInConfig].Name, first[DisabledInConfig].IsEnabled, first[DisabledInConfig].Cost));
        Assert.Equal(("server-3", false, 30m), (first[Removed].Name, first[Removed].IsEnabled, first[Removed].Cost));
        Assert.True(first[Removed].Modified > Registered);
        Assert.Equal(new Observed("server-4", false, 40m, Registered), first[RemovedEarlier]);

        /* A reload with nothing to change writes no row. */
        await DarlingObservability.SyncServerEnabledStatesAsync(postgres, null, ct);
        Assert.Equal(first, await ReadAsync(connection, ct));

        /* A server added again resumes its own row. */
        await ConfigureAsync(connection, Removed, isEnabled: true, cost: 35m, ct);
        await DarlingObservability.SyncServerEnabledStatesAsync(postgres, null, ct);
        var again = await ReadAsync(connection, ct);
        Assert.Equal(("server-3", true, 35m), (again[Removed].Name, again[Removed].IsEnabled, again[Removed].Cost));
        Assert.Equal(first[Enabled], again[Enabled]);
        Assert.Equal(first[DisabledInConfig], again[DisabledInConfig]);
        Assert.Equal(first[RemovedEarlier], again[RemovedEarlier]);
    }

    private static Task ObserveAsync(NpgsqlConnection connection, int id, bool isEnabled, decimal cost, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, is_enabled, monthly_cost_usd, created_date, modified_date) VALUES ($1, $2, $3, $4, $5, $5)",
            id, "server-" + id, isEnabled, cost, Registered);

    private static Task ConfigureAsync(NpgsqlConnection connection, int id, bool isEnabled, decimal cost, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled, monthly_cost_usd) VALUES ($1, $2, $2, $3, $4)",
            id, "server-" + id, isEnabled, cost);

    private static async Task<SortedDictionary<int, Observed>> ReadAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var rows = new SortedDictionary<int, Observed>();
        await using var command = new NpgsqlCommand(
            "SELECT server_id, server_name, is_enabled, monthly_cost_usd, modified_date FROM collect.servers", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetInt32(0), new Observed(reader.GetString(1), reader.GetBoolean(2), reader.GetDecimal(3), reader.GetDateTime(4)));
        }

        return rows;
    }
}
