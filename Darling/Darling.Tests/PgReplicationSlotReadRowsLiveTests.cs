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

/// <summary>Which stored samples the replication slot read takes as the latest and the earliest of each slot, and their order.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgReplicationSlotReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_ReturnsEachSlotOfOneServerOnce_WithItsLatestStateAndItsFirstRetainedSize_LargestFirst()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live replication slot read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string slot, long retained, string walStatus, long catalogAge, DateTime? inactiveSince = null, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_replication_slot_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("slot_name", slot), ("retained_wal_bytes", retained), ("wal_status", walStatus), ("catalog_xmin_age", catalogAge),
                ("inactive_since", inactiveSince is { } at ? (object)DateTime.SpecifyKind(at, DateTimeKind.Unspecified) : null), ("stats_reset", null));

        await Add(-1, "audit", 1, "before", 1);
        await Add(0, "audit", 100, "reserved", 2);
        await Add(30, "audit", 800, "reserved", 3);
        await Add(60, "audit", 500, "extended", 4, Start.AddMinutes(40));
        await Add(61, "audit", 9_000, "after", 5);

        await Add(10, "warehouse", 600, "reserved", 6);
        await Add(50, "warehouse", 700, "unreserved", 7);
        await Add(5, "warehouse", 2, "other", 8, server: OtherServerId);
        await Add(55, "warehouse", 3, "other", 9, server: OtherServerId);

        await Add(0, "dropped_at_the_start", 400, "reserved", 1);

        var rows = await DarlingPgSlotReader.GetPgSlotsAsync(postgres, ServerId, Start, End, cancellationToken: ct);

        Assert.Equal(
            [
                "warehouse: 600 bytes at 12:10, 700 at 12:50, unreserved, catalog age 7, inactive since ",
                "audit: 100 bytes at 12:00, 500 at 13:00, extended, catalog age 4, inactive since 12:40",
            ],
            rows.Select(r => $"{r.SlotName}: {r.FirstRetainedWalBytes} bytes at {r.FirstSeenAt:HH:mm}, {r.RetainedWalBytes} at {r.MeasuredAt:HH:mm}, {r.WalStatus}, catalog age {r.CatalogXminAge}, inactive since {r.InactiveSince:HH:mm}"));
    }
}
