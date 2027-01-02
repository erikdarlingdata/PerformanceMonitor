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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored alerts the viewer lists, and which ones a dismiss of the whole window hides.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerAlertHistoryRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheList_AndTheDismiss_CoverOneServerAndOneWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        async Task Add(string metric, int minute, int server = ServerId, bool dismissed = false)
        {
            await using var insert = new NpgsqlCommand("INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed) VALUES ($1, $2, 'stored', $3, 1, 1, $4)", connection);
            insert.Parameters.AddWithValue(Start.AddMinutes(minute));
            insert.Parameters.AddWithValue(server);
            insert.Parameters.AddWithValue(metric);
            insert.Parameters.AddWithValue(dismissed);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await Add("before", -1);
        await Add("middle", 30);
        await Add("at start", 0);
        await Add("newest", 59);
        await Add("at end", 60);
        await Add("dismissed", 40, dismissed: true);
        await Add("other", 20, OtherServerId);

        async Task<string[]> List(int? server, int limit = 50) =>
            (await viewer.GetAlertHistoryWindowAsync(Start, End, server, limit, ct)).Select(r => r.MetricName).ToArray();

        Assert.Equal(["newest", "middle", "at start"], await List(ServerId));
        Assert.Equal(["newest", "middle"], await List(ServerId, 2));
        Assert.Equal(["newest", "middle", "other", "at start"], await List(null));
        Assert.Equal(["newest", "middle"], await List(null, 2));

        async Task<string[]> Shown()
        {
            await using var command = new NpgsqlCommand("SELECT metric_name FROM config.config_alert_log WHERE NOT dismissed ORDER BY alert_time", connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var names = new System.Collections.Generic.List<string>();
            while (await reader.ReadAsync(ct))
            {
                names.Add(reader.GetString(0));
            }

            return names.ToArray();
        }

        /* The count leaves out the alert that is already dismissed. */
        Assert.Equal(4, await viewer.DismissAllVisibleAlertsAsync(Start, ServerId, ct));
        Assert.Equal(["before", "other"], await Shown());

        await Add("later", 50);
        Assert.Equal(2, await viewer.DismissAllVisibleAlertsAsync(Start, null, ct));
        Assert.Equal(["before"], await Shown());
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
