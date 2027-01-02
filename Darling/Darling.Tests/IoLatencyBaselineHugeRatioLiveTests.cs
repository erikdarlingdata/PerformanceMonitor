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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The read-latency baseline survives a file whose stall counter is far out of range (#14673).</summary>
public sealed class IoLatencyBaselineHugeRatioLiveTests
{
    [Fact]
    public Task AHugeStallPerRead_StillGivesABaseline() => RunAsync(async (scratch, connection, ct) =>
    {
        const int ServerId = 884001;
        var start = Now().Date.AddDays(-8).AddHours(10);
        var stalls = new[] { 9_000_000_000_000_000_000L, 3_000_000_000_000_000_000L };
        for (var i = 0; i < stalls.Length; i++)
        {
            await StoreRowSeed.InsertAsync(connection, "file_io_stats", ServerId, "HOST", start.AddMinutes(5 * i), ct,
                ("delta_reads", 7L), ("delta_writes", 0L), ("delta_stall_read_ms", stalls[i]));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bucket = await new PgBaselineProvider(postgres).GetBaselineAsync(ServerId, MetricNames.IoLatency, start.AddDays(7));

        Assert.Equal(2, bucket.SampleCount);
        Assert.Equal(1.0, bucket.Mean / (6_000_000_000_000_000_000d / 7), 6);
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
