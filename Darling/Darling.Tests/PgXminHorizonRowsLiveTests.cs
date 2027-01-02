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

/// <summary>The xmin holders of one server: the newest row per source, with that source's figures over the window.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so the class is left
   out of [Collection("live-postgres")] deliberately. */
public sealed class PgXminHorizonRowsLiveTests
{
    private const int ServerId = 14681;
    private const int OtherServerId = 14682;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task EachSource_ShowsItsNewestHolder_AndItsFiguresOverTheWindow_OldestFirst()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live xmin horizon read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        Task Add(int server, string source, int minute, long age, string holder, bool winner) =>
            StoreRowSeed.InsertAsync(connection, "pg_xmin_horizon", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("source", source), ("xmin_age", age), ("holder", holder), ("detail", "detail " + holder), ("is_winner", winner));

        await Add(ServerId, "session", 0, 9_000_000, "before", true);   /* the window leaves out its start */
        await Add(ServerId, "session", 10, 500, "a", true);
        await Add(ServerId, "session", 30, 900, "b", true);
        await Add(ServerId, "session", 60, 300, "c", false);            /* and includes its end */
        await Add(ServerId, "session", 61, 9_000_000, "after", true);
        await Add(ServerId, "replication_slot", 20, 100, "slot", false);
        await Add(ServerId, "prepared_transaction", 20, 200, "gid", true);
        await Add(OtherServerId, "session", 50, 8_000_000, "other", true);
        await Add(OtherServerId, "replication_slot", 50, 8_000_000, "other", true); /* newer than this server's own */
        await Add(OtherServerId, "standby_feedback", 50, 8_000_000, "other", true);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingPgXminReader.GetPgXminHorizonAsync(postgres, ServerId, Start, End, includeCleared: true, ct);

        Assert.Equal(
            new[] { ("session", "c", 300L), ("prepared_transaction", "gid", 200L), ("replication_slot", "slot", 100L) },
            rows.Select(r => (r.Source, r.Holder!, r.XminAge)));
        Assert.Equal(("detail c", false, End), (rows[0].Detail, rows[0].IsWinner, DateTime.SpecifyKind(rows[0].MeasuredAt, DateTimeKind.Utc)));
        Assert.Equal(new[] { (900L, 2L, 3L), (200L, 1L, 1L), (100L, 0L, 1L) }, rows.Select(r => (r.PeakXminAge, r.SamplesAsWinner, r.Samples)));
    }
}
