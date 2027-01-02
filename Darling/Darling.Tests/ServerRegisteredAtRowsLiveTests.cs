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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Every server list carries the instant the server was registered, which bounds how old its silence can be (#14673).</summary>
public sealed class ServerRegisteredAtRowsLiveTests
{
    [Fact]
    public Task EveryServerList_CarriesEachServersOwnRegistration() => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        var registered = new (int Id, string Name, DateTime At)[] { (71, "HOST-1", now.AddDays(-90)), (72, "HOST-2", now.AddDays(-3)) };
        foreach (var (id, name, at) in registered)
        {
            await StoreRowSeed.InsertAsync(connection, "servers", id, name, now, ct, ("display_name", name), ("is_enabled", true), ("created_date", at));
        }

        var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var expected = registered.Select(r => (r.Id, (DateTime?)r.At)).ToList();
        Assert.Equal(expected, (await viewer.GetServersAsync(ct)).Select(s => (s.ServerId, s.RegisteredAt)).Order().ToList());

        await using (var insert = new NpgsqlCommand(
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (71, 'HOST-1', 'HOST-1'), (72, 'HOST-2', 'HOST-2'), (73, 'HOST-3', 'HOST-3')", connection))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        var listed = (await DarlingDataReader.GetServerListAsync(postgres, ct)).Select(s => (s.ServerId, s.RegisteredAt)).Order().ToList();
        Assert.Equal(expected, listed);

        /* HOST-3 is configured and has never connected, so nothing has observed its registration. */
        expected.Add((73, null));
        Assert.Equal(expected, (await viewer.GetManagedServersAsync(ct)).Select(s => (s.ServerId, s.RegisteredAt)).Order().ToList());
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
