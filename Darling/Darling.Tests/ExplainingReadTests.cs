/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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

/// <summary>#13660: which failures of a side read become "not known", and which go through.</summary>
public sealed class ExplainingReadTests
{
    [Fact]
    public async Task AFailureAndATimeLimitOfItsOwn_AreNotKnown_AndLogged()
    {
        var logged = new List<Exception>();
        Exception[] failures = [new InvalidOperationException(), new NpgsqlException("limit", new TimeoutException()), new OperationCanceledException()];
        foreach (var failure in failures)
        {
            Assert.Null(await ExplainingRead.OrElseAsync<int?>(_ => throw failure, null, logged.Add, TestContext.Current.CancellationToken));
        }

        Assert.Equal(failures, logged);
        Assert.Equal(7, await ExplainingRead.OrElseAsync<int?>(_ => Task.FromResult<int?>(7), null, logged.Add, TestContext.Current.CancellationToken));
        Assert.Equal(failures.Length, logged.Count);
    }

    [Fact]
    public async Task ACallersCancellation_GoesThrough_WhateverTheDriverThrows()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var logged = new List<Exception>();
        foreach (var thrown in new Exception[] { new OperationCanceledException(), new NpgsqlException("closed") })
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => ExplainingRead.OrElseAsync<int?>(_ => throw thrown, null, logged.Add, cancelled.Token));
        }

        Assert.Empty(logged);
    }
}

/// <summary>#13660: the write-pressure facts of the analysis with a settings table that cannot be read.</summary>
[Collection("live-postgres")]
public sealed class ExplainingReadWalFactsLiveTests
{
    /// <summary><c>vartype</c> breaks the history of <c>track_wal_io_timing</c> alone, <c>setting</c> breaks the settings snapshot too, and
    /// null makes every read of the table lose its connection.</summary>
    [Theory]
    [InlineData("vartype", true)]
    [InlineData("setting", false)]
    [InlineData(null, false)]
    public async Task AnUnreadableSettingsTable_KeepsTheFactsThatDoNotNeedIt(string? column, bool walBuffersKnown)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the WAL facts test.");
        const int serverId = -1366002;
        const string name = "pg-wal-unread";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath });
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 16, ct);
        var end = new DateTime(2026, 3, 5, 14, 0, 0);
        var start = end.AddHours(-4);
        for (var minute = 0; minute <= 241; minute++)
        {
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, serverId, name, start.AddMinutes(minute - 1), ct);
        }

        /* 50 syncs and 200 ms of sync time a minute, all of it recorded. */
        await PgTargetWalPressureTests.PlantSeriesAsync(connection, serverId, name, start.AddMinutes(-1), 241, 2, 2, 50, 200,
            int.MaxValue, int.MaxValue, int.MaxValue, int.MaxValue, -1, 241, ct);
        await PgTargetWalPressureTests.PlantConfigAsync(connection, serverId, name, end, "wal_buffers", "1024", "8kB", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, column is null
            ? "ALTER TABLE pg_server_config RENAME TO pg_server_config_kept; CREATE VIEW pg_server_config AS SELECT * FROM pg_server_config_kept WHERE pg_terminate_backend(pg_backend_pid()) AND pg_sleep(1) IS NOT NULL OFFSET 0"
            : $"ALTER TABLE pg_server_config RENAME COLUMN {column} TO {column}_gone");

        var context = new AnalysisContext
        {
            ServerId = serverId, ServerName = name, TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero,
            Coverage = new WindowCoverage { NominalMs = 4 * 3_600_000, ObservedMs = 4 * 3_600_000, SampleCount = 240 },
        };
        var facts = (await new PgTargetFactCollector(postgres).CollectFactsAsync(context)).ToList();

        Assert.Equal(480, Assert.Single(facts, f => f.Key == PgTargetFactKeys.BackendFsync).Value);
        Assert.Contains(context.CollectionFailures, f => f.Family == "write");
        var full = facts.SingleOrDefault(f => f.Key == PgTargetFactKeys.WalBuffersFull);
        Assert.Equal(walBuffersKnown, full is not null);
        if (full is not null)
        {
            Assert.Equal(12_000, full.Metadata["wal_sync_count"]);
            Assert.Equal(1, full.Metadata[PgTargetScorer.IoReasonTimingUnreadKey]);
            Assert.False(full.Metadata.ContainsKey("avg_wal_sync_ms"));
            Assert.False(full.Metadata.ContainsKey("wal_io_timing_off"));
        }
    }
}
