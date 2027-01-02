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

/// <summary>The system_health reads place an event by the time it happened and name the newest capture.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingSystemHealthReaderRowsLiveTests
{
    private const int Server = 1;
    private const int OtherServer = 2;

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, LiveClock.NowNotAfterReal(), ct);
    }

    private static Task EventAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collected, DateTime happened, string? xml, string type = "wait_info", int server = Server) =>
        StoreRowSeed.InsertAsync(connection, "system_health_events", server, "s" + server, collected, ct,
            ("event_time", happened), ("event_type", type), ("event_xml", xml));

    [Fact]
    public Task Events_AreWindowedAndOrderedByWhenTheyHappened() => RunAsync(async (connection, postgres, now, ct) =>
    {
        var end = now.AddMinutes(-30);
        var start = end.AddHours(-1);
        await EventAsync(connection, ct, now, start.AddMinutes(10), "first");
        await EventAsync(connection, ct, now.AddMinutes(-10), start.AddMinutes(20), "second");
        await EventAsync(connection, ct, now.AddMinutes(-5), end, "at the end");
        await EventAsync(connection, ct, end, start, "at the start");
        await EventAsync(connection, ct, end, start.AddMinutes(-20), "collected in the window");
        await EventAsync(connection, ct, now, end.AddSeconds(1), "after the end");
        await EventAsync(connection, ct, now, end, null);
        await EventAsync(connection, ct, now, end, "other type", type: "error_reported");
        await EventAsync(connection, ct, now, end, "other server", server: OtherServer);

        Assert.Equal(
            new[] { "at the end", "second", "first" },
            await DarlingSystemHealthReader.ReadEventXmlAsync(postgres, Server, start, end, "wait_info", ct));
    });

    [Fact]
    public Task LastCapture_IsTheNewestEventWithText_OfTheServerAndOfTheType() => RunAsync(async (connection, postgres, now, ct) =>
    {
        /* The events happened long before they were collected. */
        var happened = now.AddDays(-2);
        await EventAsync(connection, ct, now.AddMinutes(-50), happened, "a");
        await EventAsync(connection, ct, now.AddMinutes(-40), happened, "b");
        await EventAsync(connection, ct, now.AddMinutes(-30), happened, "c", type: "error_reported");
        await EventAsync(connection, ct, now.AddMinutes(-20), happened, null);
        await EventAsync(connection, ct, now.AddMinutes(-10), happened, "d", server: OtherServer);

        Assert.Equal(now.AddMinutes(-30), await DarlingSystemHealthReader.GetLastCaptureAsync(postgres, Server, ct));
        Assert.Equal(now.AddMinutes(-40), await DarlingSystemHealthReader.GetLastCaptureOfTypeAsync(postgres, Server, "wait_info", ct));
        Assert.Null(await DarlingSystemHealthReader.GetLastCaptureOfTypeAsync(postgres, Server, "xml_deadlock_report", ct));
    });
}
