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

/// <summary>Which stored samples the index usage read and its probe count, and which stored facts about an index reach the caller.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgIndexUsageReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_AndItsProbe_CountOneServersSamples_BetweenTheWindowsEnds()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live index usage read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string index, long scans, int server = ServerId, long bytes = 8192) =>
            StoreRowSeed.InsertAsync(connection, "pg_index_usage_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("database_name", "appdb"), ("schema_name", "public"), ("table_name", "orders"), ("index_name", index),
                ("index_scans", scans), ("index_bytes", bytes), ("is_valid", true), ("stats_reset", null));

        await Add(-1, "orders_date", 5);
        await Add(0, "orders_date", 100);
        await Add(30, "orders_date", 140);
        await Add(60, "orders_date", 170);
        await Add(61, "orders_date", 999);

        await Add(10, "orders_customer", 20, bytes: 16384);
        await Add(50, "orders_customer", 50, bytes: 16384);
        await Add(5, "orders_customer", 1, OtherServerId, 16384);
        await Add(55, "orders_customer", 900, OtherServerId, 16384);

        await Add(0, "orders_dropped_at_the_start", 7);

        async Task<string[]> Read(int limit) =>
            (await DarlingPgIndexUsageReader.GetPgIndexUsageAsync(postgres, ServerId, Start, End, limit, ct))
            .Select(r => $"{r.IndexName}: {r.TotalScans} scans, {r.ScansInWindow} in the window, {r.SampleCount} samples from {r.FirstSeenAt:HH:mm} to {r.MeasuredAt:HH:mm}, reset {r.StatsWereResetInWindow}")
            .ToArray();

        string[] expected =
        [
            "orders_customer: 50 scans, 30 in the window, 2 samples from 12:10 to 12:50, reset False",
            "orders_date: 170 scans, 70 in the window, 3 samples from 12:00 to 13:00, reset False",
        ];
        Assert.Equal(expected, await Read(50));
        Assert.Equal(expected.Take(1), await Read(1));

        /* Two indexes share the 12:30 snapshot, so rows and snapshots differ. */
        await Add(30, "orders_status", 1);
        Assert.Equal(
            new DarlingPgIndexUsageReader.PgIndexUsageProbe(RowsInWindow: 5, SnapshotsInWindow: 4, RowsEver: 9),
            await DarlingPgIndexUsageReader.ProbePgIndexUsageAsync(postgres, ServerId, Start, End, ct));
    }

    [Fact]
    public async Task TheRead_CarriesEachFactThatDecidesWhetherAnIndexCanBeDropped()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live index usage read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        string[] flags =
        [
            "is_unique", "is_primary_key", "is_replica_identity", "is_partial", "is_expression", "supports_constraint", "is_valid", "is_ready",
        ];

        /* One index per fact, each with only that fact unlike an ordinary index. */
        foreach (var odd in flags.Append("ordinary"))
        {
            var facts = flags.Select(f => (f, (object?)((f is "is_valid" or "is_ready") != (f == odd))));
            await StoreRowSeed.InsertAsync(connection, "pg_index_usage_stats", ServerId, "pm14673", Start.AddMinutes(30), ct,
                [("database_name", "appdb"), ("schema_name", "public"), ("table_name", "orders"), ("index_name", odd),
                 ("index_definition", "CREATE INDEX " + odd), .. facts]);
        }

        var rows = await DarlingPgIndexUsageReader.GetPgIndexUsageAsync(postgres, ServerId, Start, End, 50, ct);

        static string Facts(DarlingPgIndexUsageReader.PgIndexUsageRow r) =>
            string.Join(" ", new[]
            {
                r.IsUnique ? "is_unique" : null, r.IsPrimaryKey ? "is_primary_key" : null, r.IsReplicaIdentity ? "is_replica_identity" : null,
                r.IsPartial ? "is_partial" : null, r.IsExpression ? "is_expression" : null, r.SupportsConstraint ? "supports_constraint" : null,
                r.IsValid ? null : "is_valid", r.IsReady ? null : "is_ready",
            }.Where(f => f is not null).DefaultIfEmpty("ordinary"));

        Assert.Equal(
            flags.Append("ordinary").Order(StringComparer.Ordinal).Select(f => $"{f}: {f}, CREATE INDEX {f}"),
            rows.OrderBy(r => r.IndexName, StringComparer.Ordinal).Select(r => $"{r.IndexName}: {Facts(r)}, {r.IndexDefinition}"));
    }
}
