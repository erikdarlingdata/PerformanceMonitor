/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The data start of the two baseline collectors that write a row only while the thing exists (#12887): blocking and replication.
/// </summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to create and drop its own database through ScratchPostgres. */
public sealed class SparseBaselineDataStartLiveTests
{
    [Theory]
    [InlineData("pg_blocking_edges", "pg_blocking")]
    [InlineData("pg_replication_stats", "pg_replication_stats")]
    public async Task ASparseBaselineTable_StartsAtItsPurgeCutoffOrAKeptRow_NotAtItsOldestRow_AgainstDevPostgres(string table, string collector)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SparseBaselineStore.CreateAsync(ct);
        var source = DataWindowFloor.Source.ForCollectorTable(table);
        var end = store.End;
        var edge = end.AddDays(-30);

        /* One row an hour ago on a server collected all along: a week's window has no note. */
        await store.SeedServerAsync(-128871, "sparse-quiet", collector, end.AddDays(-45), ct);
        await store.SeedRowAsync(table, -128871, "sparse-quiet", end.AddHours(-1), ct);
        var quiet = await store.StartAsync(source, -128871, end.AddDays(-7), ct);
        Assert.False(RawWindowFloor.IsTruncated(quiet, end.AddDays(-7)));

        /* The window crosses the purge cutoff: the start is the cutoff, not the row. */
        var past = await store.StartAsync(source, -128871, edge.AddDays(-2), ct);
        Assert.NotNull(past);
        Assert.InRange(past.Value, edge.AddHours(-1), edge.AddHours(1));

        /* A row the purge has not taken yet is on screen, so the start is no later than it. */
        var kept = edge.AddHours(-20);
        await store.SeedRowAsync(table, -128871, "sparse-quiet", kept, ct);
        Assert.Equal(kept, await store.StartAsync(source, -128871, edge.AddDays(-2), ct));

        /* A server the collector never ran on answers nothing. */
        await store.SeedServerAsync(-128872, "sparse-never", null, end.AddDays(-45), ct);
        Assert.Null(await store.StartAsync(source, -128872, end.AddDays(-7), ct));
    }

    [Fact]
    public async Task ACustomViewOverReplication_OnAServerCollectedAllAlong_HasNoDataStartNotice_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SparseBaselineStore.CreateAsync(ct);
        var end = store.End;
        await store.SeedServerAsync(-128873, "sparse-view", "pg_replication_stats", end.AddDays(-45), ct);
        await store.SeedRowAsync("pg_replication_stats", -128873, "sparse-view", end.AddHours(-1), ct);

        Assert.Null(await ComposeStoreAvailability.FindDataStartNoticeAsync(
            store.DataSource, "pg_replication_stats", ComposeRoute.Raw, ["sparse-view"], end.AddDays(-7), end, 30, ct));
    }
}

/// <summary>A migrated scratch store with servers, their logged runs and single rows.</summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to create and drop its own database through ScratchPostgres. */
internal sealed class SparseBaselineStore : IAsyncDisposable
{
    private readonly ScratchPostgres _scratch;

    private SparseBaselineStore(ScratchPostgres scratch, DateTime end)
    {
        _scratch = scratch;
        DataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        End = end;
    }

    public NpgsqlDataSource DataSource { get; }

    public string ConnectionString => _scratch.ConnectionString;

    /// <summary>The minute the seeded history ends at.</summary>
    public DateTime End { get; }

    public static async Task<SparseBaselineStore> CreateAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live data-start tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var now = DateTime.UtcNow;
            return new SparseBaselineStore(scratch, new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc));
        }
        catch
        {
            await scratch.DisposeAsync();
            throw;
        }
    }

    public Task<DateTime?> StartAsync(DataWindowFloor.Source source, int serverId, DateTime startUtc, CancellationToken ct) =>
        DataWindowFloor.GetForServerAsync(DataSource, source, serverId, startUtc, End, 30, ct);

    /// <summary>A server added at <paramref name="added"/>, with a run every 30 minutes to the end when a collector is named.</summary>
    public async Task SeedServerAsync(int serverId, string name, string? collector, DateTime added, CancellationToken ct)
    {
        await using var connection = await DataSource.OpenConnectionAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", serverId, DarlingMcpTestData.Naive(added));
        if (collector is not null)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, $3, t, 12, 'SUCCESS', 0
FROM generate_series($4::timestamp, $5::timestamp, interval '30 minutes') AS t",
                serverId, name, collector, DarlingMcpTestData.Naive(added), DarlingMcpTestData.Naive(End));
        }
    }

    public async Task SeedRowAsync(string table, int serverId, string name, DateTime at, CancellationToken ct)
    {
        await using var connection = await DataSource.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $"INSERT INTO collect.{table} (collection_id, collection_time, server_id, server_name) VALUES ($1, $2, $3, $4)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, name);
    }

    public async ValueTask DisposeAsync()
    {
        await DataSource.DisposeAsync();
        await _scratch.DisposeAsync();
    }
}
