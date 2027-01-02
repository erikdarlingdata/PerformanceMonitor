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
using Xunit;

namespace Darling.Tests;

/// <summary>The alert history read covers one window, one server when it is asked for one, and hides dismissed rows unless asked.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingAlertReaderRowsLiveTests
{
    private const int ServerId = 14682;
    private const int OtherServerId = 14683;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task History_CoversItsWindowAndServer_AndCapsAfterTheDismissedFilter()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            async Task Fire(int server, int minute, bool dismissed = false)
            {
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed) VALUES ($1, $2, $3, 'High CPU', 90, 80, $4)", connection);
                insert.Parameters.AddWithValue(Start.AddMinutes(minute));
                insert.Parameters.AddWithValue(server);
                insert.Parameters.AddWithValue("pm14673-" + server);
                insert.Parameters.AddWithValue(dismissed);
                await insert.ExecuteNonQueryAsync(ct);
            }

            await Fire(ServerId, 30);
            await Fire(ServerId, 60);                  /* the window includes its end */
            await Fire(ServerId, 50, dismissed: true);
            await Fire(ServerId, 0);                   /* and not its start */
            await Fire(ServerId, 61);
            await Fire(OtherServerId, 40);

            async Task<(int Server, int Minute, bool Dismissed)[]> Read(int? server, int limit, bool includeDismissed) =>
                (await DarlingAlertReader.GetAlertHistoryPageAsync(postgres, Start, Start.AddHours(1), server, limit, includeDismissed, cancellationToken: ct))
                .Select(r => (r.ServerId, (int)(r.AlertTime - Start).TotalMinutes, r.Dismissed)).ToArray();

            Assert.Equal(new[] { (ServerId, 60, false), (ServerId, 30, false) }, await Read(ServerId, 50, false));
            Assert.Equal(new[] { (ServerId, 60, false), (ServerId, 50, true), (ServerId, 30, false) }, await Read(ServerId, 50, true));
            Assert.Equal(new[] { (ServerId, 60, false), (ServerId, 30, false) }, await Read(ServerId, 2, false));
            Assert.Equal(new[] { (ServerId, 60, false) }, await Read(ServerId, 1, false));

            Assert.Equal(new[] { (ServerId, 60, false), (OtherServerId, 40, false), (ServerId, 30, false) }, await Read(null, 50, false));
            Assert.Equal(new[] { (ServerId, 60, false), (ServerId, 50, true), (OtherServerId, 40, false), (ServerId, 30, false) }, await Read(null, 50, true));
            Assert.Equal(new[] { (ServerId, 60, false), (OtherServerId, 40, false) }, await Read(null, 2, false));
        });
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run these live reads.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }
}
