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

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>Every server list carries the date of the server's first connection (#14673).</summary>
public sealed class ServerRegisteredAtRowsLiveTests
{
    private const int ServerId = 890001;
    private const int OtherServerId = 890002;
    private const int NeverConnectedServerId = 890003;

    [Fact]
    public Task EachServerList_CarriesTheRegistrationDate_AndKeepsAServerThatNeverConnected() => RunAsync(async (scratch, connection, ct) =>
    {
        var first = new DateTime(2026, 3, 1, 8, 0, 0, DateTimeKind.Unspecified);
        foreach (var (server, created) in new[] { (ServerId, first), (OtherServerId, first.AddDays(40)) })
        {
            await StoreRowSeed.InsertAsync(connection, "servers", server, "HOST" + server, first.AddDays(90), ct, ("is_enabled", true), ("created_date", created));
        }

        await using (var insert = new NpgsqlCommand($"""
            INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled)
            VALUES ({ServerId}, 'a', 'HOST{ServerId}', true), ({OtherServerId}, 'b', 'HOST{OtherServerId}', true), ({NeverConnectedServerId}, 'c', 'HOST{NeverConnectedServerId}', true);
            INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT DO NOTHING;
            """, connection))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        var connected = new (int, DateTime?)[] { (ServerId, first), (OtherServerId, first.AddDays(40)) };
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(connected, (await viewer.GetServersAsync(ct)).Select(s => (s.ServerId, s.RegisteredAt)).Order().ToArray());
        Assert.Equal(connected, (await DarlingDataReader.GetServerListAsync(postgres, ct)).Select(s => (s.ServerId, s.RegisteredAt)).Order().ToArray());
        Assert.Equal(
            connected.Append((NeverConnectedServerId, null)),
            (await viewer.GetConfigManagedServersAsync(ct))!.Select(s => (s.ServerId, s.RegisteredAt)).Order().ToArray());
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
