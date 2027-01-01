/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact clones its own scratch database, so it is not [Collection("live-postgres")]. It is in
   darling-config-env because it points DARLING_CONFIG at a temp folder for the service's key and state files. */

/// <summary>
/// #14525: the start's retention pass runs beside the collection loop, and the store-maintenance tick, which runs the raw
/// purge (#4299), waits for it. Both facts run the worker's real loop and hold the pass at its tally line.
/// </summary>
[Collection("darling-config-env")]
public sealed class StartupRetentionBesideLoopLiveTests
{
    private const string LoopStarted = "collection loop started";
    private const string TickWaits = "Store maintenance waits for the startup retention pass";
    private const string HourlySweep = "Retention re-evaluation:";

    [Fact]
    public async Task TheCollectionLoopStarts_WhileTheRetentionPassIsStillRunning_AndStopsCleanlyWithIt()
    {
        await RunAsync(async (_, logger, _, stopAsync) =>
        {
            await logger.Held.WaitAsync(TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken);
            await TestWait.UntilAsync(
                () => logger.Has(LoopStarted), "the collection loop to start while the retention pass is held",
                TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);
            Assert.False(logger.Has("Startup retention pass finished"), "the pass must still be running when the loop starts");

            /* A stop while the pass runs: the pass ends at its next store call and the loop's drain takes it. */
            var stopping = stopAsync();
            logger.Release();
            await stopping;
            Assert.False(logger.Has("Startup retention pass finished"), "a stopped pass must not run to its end");
            Assert.False(logger.Has("The startup retention pass could not finish"), "a stop is not a failure");
        });
    }

    [Fact]
    public async Task TheRawPurge_WaitsForTheStartsRetentionPass_ThenRuns()
    {
        await RunAsync(async (connection, logger, loop, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var before = await ChunkCountAsync(connection, ct);
            Assert.True(before > 5, $"the seed must leave chunks past the 4-day horizon, got {before}");

            await logger.Held.WaitAsync(TimeSpan.FromMinutes(2), ct);
            await TestWait.UntilAsync(
                () => logger.Has(TickWaits) || logger.Has(HourlySweep), "the first store-maintenance tick",
                TimeSpan.FromSeconds(60), ct);
            Assert.False(logger.Has(HourlySweep), "the hourly retention step ran before the start's pass had judged the policies");
            Assert.Equal(before, await ChunkCountAsync(connection, ct));

            logger.Release();
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (await ChunkCountAsync(connection, ct) == before && waited.Elapsed < TimeSpan.FromMinutes(2) && !loop.IsCompleted)
            {
                await Task.Delay(250, ct);
            }

            var after = await ChunkCountAsync(connection, ct);
            Assert.True(after < before, $"the purge must run once the start's pass is done (before={before}, after={after}); log: {logger.Matching("etention", "purge")}");
            Assert.True(
                logger.IndexOf("Startup retention pass finished") < logger.IndexOf(HourlySweep),
                "the start's pass must finish before the hourly step begins");
        });
    }

    private static async Task RunAsync(Func<NpgsqlConnection, HoldingLogger, Task, Func<Task>, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #14525 tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-startup-retention-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var logger = new HoldingLogger();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(TimeSpan.FromMinutes(5));
        Task? loop = null;
        var bodySucceeded = false;

        async Task StopAsync()
        {
            stop.Cancel();
            try
            {
                await loop!.WaitAsync(TimeSpan.FromSeconds(60), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
            }
        }

        try
        {
            await using var connection = new NpgsqlConnection(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { MaxAutoPrepare = 0 }.ConnectionString);
            await connection.OpenAsync(ct);
            await SeedPurgeableRawAsync(connection, ct);

            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }", ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);

            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            loop = (Task)typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(
                worker, [DarlingConfig.Load(), scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            await body(connection, logger, loop, StopAsync);
            bodySucceeded = true;
        }
        finally
        {
            logger.Release();
            if (loop is not null)
            {
                try
                {
                    await StopAsync();
                }
                catch (Exception) when (!bodySucceeded)
                {
                }
            }

            Environment.SetEnvironmentVariable("DARLING_CONFIG", previousConfig);
            try
            {
                Directory.Delete(configFolder, recursive: true);
            }
            catch (IOException)
            {
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>Ten days of hourly query_stats rows, held by every rollup the purge gate measures, with the raw job armed and the
    /// repair stamped under this PostgreSQL start: a store whose next raw purge drops chunks.</summary>
    private static async Task SeedPurgeableRawAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var now = LiveClock.Now();
        await using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT -1, $1::timestamp - (n || ' hours')::interval, 1, 'startup-retention', 'ProbeDb',
       decode(md5('startup-retention-' || n), 'hex'), decode(md5('startup-retention-h-' || n), 'hex'), 1, 1, 1, 30
FROM generate_series(24, 240) AS n", connection))
        {
            seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
            await seed.ExecuteNonQueryAsync(ct);
        }

        var to = TimescaleSupport.AlignDown(now, TimeSpan.FromHours(1));
        foreach (var view in new[]
        {
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView,
            TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsBaselineView,
        })
        {
            await using var refresh = new NpgsqlCommand(
                $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 60 };
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(to.AddDays(-12), DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, ct);

        await using var epochRead = new NpgsqlCommand(TimescaleSupport.PostmasterStartEpochMicrosecondsSql, connection);
        var epoch = (long)(await epochRead.ExecuteScalarAsync(ct))!;
        await using var stamp = new NpgsqlCommand(TimescaleSupport.RawRepairEpochStampSql("query_stats"), connection);
        stamp.Parameters.AddWithValue(epoch);
        await stamp.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ChunkCountAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats'",
            connection);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Records every line and blocks the writer of the start pass's own tally line until <see cref="Release"/>, which
    /// holds the pass unfinished for as long as a test needs.</summary>
    private sealed class HoldingLogger : ILogger<DarlingWorker>
    {
        private readonly List<string> _lines = [];
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();

        public Task Held => _held.Task;

        public void Release() => _release.Set();

        public bool Has(string text) => IndexOf(text) >= 0;

        public int IndexOf(string text)
        {
            lock (_lines)
            {
                return _lines.FindIndex(l => l.Contains(text, StringComparison.Ordinal));
            }
        }

        public string Matching(params string[] texts)
        {
            lock (_lines)
            {
                return string.Join(" | ", _lines.Where(l => texts.Any(t => l.Contains(t, StringComparison.Ordinal))));
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var line = formatter(state, exception);
            lock (_lines)
            {
                _lines.Add(line);
            }

            if (line.StartsWith("Retention evaluation at startup:", StringComparison.Ordinal))
            {
                _held.TrySetResult();
                _release.Wait(TimeSpan.FromMinutes(4));
            }
        }
    }
}
