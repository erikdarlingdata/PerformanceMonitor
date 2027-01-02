/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored waits the wait read adds up, how it names an event without a name, and its average.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgWaitStatsReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_AddsUpOneServersWaitsInTheWindow_AndNamesAnEventWithoutANameByItsNumbers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live wait read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string? type, string? name, long waits, long microseconds, int typeId = 1, long eventId = 1, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_wait_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("wait_type", type), ("wait_event", name), ("wait_type_id", typeId), ("wait_event_id", eventId),
                ("delta_waits", waits), ("delta_wait_time_us", microseconds));

        await Add(0, "IO", "DataFileRead", 1, 1_000_000);
        await Add(30, "IO", "DataFileRead", 10, 100_000);
        await Add(60, "IO", "DataFileRead", 10, 50_000);
        await Add(61, "IO", "DataFileRead", 1, 2_000_000);
        await Add(30, "IO", "DataFileRead", 1, 4_000_000, server: OtherServerId);
        await Add(30, "Client", "ClientRead", 1, 4_000_000, server: OtherServerId);

        await Add(30, null, null, 4, 80_000, 7, 9);
        await Add(30, null, null, 2, 60_000, 7, 10);
        await Add(30, null, null, 1, 40_000, 8, 9);
        await Add(30, "LWLock", null, 1, 30_000, 3, 11);

        /* Time without a finished wait, and a wait that took no time. */
        await Add(30, "Lock", "relation", 0, 20_000);
        await Add(30, "Timeout", "PgSleep", 3, 0);

        var rows = await DarlingPgWaitReader.GetPgWaitStatsAsync(postgres, ServerId, Start, End, 50, ct);

        Assert.Equal(
            [
                "IO/DataFileRead: 20 waits, 150 ms, 7.5 each",
                "unknown_type_7/unknown_event_9: 4 waits, 80 ms, 20 each",
                "unknown_type_7/unknown_event_10: 2 waits, 60 ms, 30 each",
                "unknown_type_8/unknown_event_9: 1 waits, 40 ms, 40 each",
                "LWLock/unknown_event_11: 1 waits, 30 ms, 30 each",
                "Lock/relation: 0 waits, 20 ms, 0 each",
            ],
            rows.Select(r => FormattableString.Invariant($"{r.WaitType}/{r.WaitEvent}: {r.TotalWaits} waits, {r.TotalWaitTimeMs} ms, {r.AvgWaitTimeMs} each")));
    }
}
