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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The Aurora local storage and host memory findings over planted samples in a real store (#13470, #13471).</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgTargetLocalStorageMemoryLiveTests
{
    private const long GiB = 1024L * 1024 * 1024;

    private static async Task<Fact?> FactAsync(NpgsqlDataSource source, int serverId, DateTime end, string key, CancellationToken ct) =>
        (await new PgTargetFactCollector(source).CollectFactsAsync(new AnalysisContext
        {
            ServerId = serverId, ServerName = "s" + serverId, TimeRangeStart = end.AddHours(-12), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero,
            CancellationToken = ct,
        })).SingleOrDefault(f => f.Key == key);

    [Fact]
    public async Task TheLowestReportingMember_MakesTheLocalStorageFinding()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the local storage finding test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const int serverId = 913470;
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, "s" + serverId, MonitoredEngineKind.AuroraPostgres, 17, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var end = DateTime.UtcNow.Date.AddHours(-1);
        foreach (var (member, minutesAgo, free) in new[] { ("writer", 40, 60 * GiB), ("writer", 6, 2 * GiB), ("reader", 5, 80 * GiB), ("removed", 300, GiB) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit) " +
                "VALUES ($1, $2, $3, $4, $2, $5, 'FreeLocalStorage', $6, 'Bytes')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-minutesAgo)), serverId, "s" + serverId, member, (double)free);
        }

        var fact = await FactAsync(source, serverId, end, PgTargetFactKeys.LocalStorageLow, ct);

        Assert.NotNull(fact);
        Assert.Equal(2.0 * GiB, fact.Value);
        Assert.Equal("writer", fact.ObjectName);
        Assert.True(PgTargetScorer.ScoreBase(fact) > 0);
    }

    /// <summary>The bare case has a memory size and no use figure. The others are 97 percent in use, some minutes apart.</summary>
    [Fact]
    public async Task HostMemoryPressure_NeedsMeasuredSamplesCloseTogether()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the host memory finding test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = DateTime.UtcNow.Date.AddHours(-1);

        async Task<double> SeverityAsync(int serverId, int minutesApart, double? percent, long? free)
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, "s" + serverId, MonitoredEngineKind.CloudSqlPostgres, 17, ct);
            for (var i = 1; i <= 3; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent, memory_total_bytes, memory_percent, memory_free_bytes) " +
                    "VALUES ($1, $2, $3, $4, $2, 40, $5, $6::double precision, $7::bigint)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-i * minutesApart)), serverId, "s" + serverId, 100 * GiB,
                    (object?)percent ?? DBNull.Value, (object?)free ?? DBNull.Value);
            }

            var fact = await FactAsync(source, serverId, end, PgTargetFactKeys.HostMemoryPressure, ct);
            return fact is null ? 0 : PgTargetScorer.ScoreBase(fact);
        }

        var bare = await SeverityAsync(913471, 1, null, null);
        var percentApart = await SeverityAsync(913472, 180, 97, null);
        var bytesApart = await SeverityAsync(913473, 180, null, 3 * GiB);
        Assert.Equal((0.0, 0.0, 0.0), (bare, percentApart, bytesApart));
        Assert.True(await SeverityAsync(913474, 5, 97, null) > 0);
        Assert.True(await SeverityAsync(913475, 5, null, 3 * GiB) > 0);
    }
}
