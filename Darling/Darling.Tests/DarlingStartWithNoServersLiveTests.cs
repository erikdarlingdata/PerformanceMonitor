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
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. It is in darling-config-env because it points
   DARLING_CONFIG at a temp folder, so the service's key and state files go there and not beside the test binary. */

/// <summary>
/// #6468: the service starts with no monitored servers. This runs the worker's real collection loop (the code
/// ExecuteAsync reaches after it loads and validates darling.json) against a throwaway store with an empty server list,
/// and checks that it migrates the store, seeds the configuration, publishes an empty registry, says in one plain
/// Information line that no servers are configured yet, and logs nothing at Warning or above.
/// </summary>
[Collection("darling-config-env")]
public sealed class DarlingStartWithNoServersLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheCollectionLoop_StartsWithAnEmptyServerList_MigratesTheStore_AndLogsOnePlainLine()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live start-with-no-servers test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-no-servers-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);

            /* The file as an install writes it: store settings only, no servers key at all. */
            var config = DarlingConfig.Load();
            Assert.Empty(config.Servers);
            Assert.Empty(config.Validate());

            var logger = new RecordingLogger();
            var registry = new MonitoredServerRegistryState();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), registry,
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            stop.CancelAfter(TimeSpan.FromMinutes(3));
            var task = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            /* The loop runs until it is stopped. Wait for the line that says it is up and waiting, then stop it. */
            while (!logger.Lines.Any(l => l.Contains("No monitored servers are configured yet", StringComparison.Ordinal))
                && !task.IsCompleted)
            {
                await Task.Delay(100, ct);
            }

            Assert.False(task.IsFaulted, "the loop failed instead of waiting for a first server: " + task.Exception?.GetBaseException().Message);
            Assert.False(task.IsCompleted && !stop.IsCancellationRequested, "the loop returned instead of waiting for a first server");
            stop.Cancel();
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
            }

            var plain = Assert.Single(
                logger.Entries, e => e.Message.Contains("No monitored servers are configured yet", StringComparison.Ordinal));
            Assert.Equal(LogLevel.Information, plain.Level);
            Assert.Contains("--add-server", plain.Message, StringComparison.Ordinal);
            Assert.True(
                !Faults(logger).Any(),
                "nothing at Warning or above may be logged: " + string.Join(" || ", Faults(logger).Select(e => e.Level + " " + e.Message)));

            var published = registry.Read();
            Assert.NotNull(published);
            Assert.Empty(published!.Servers);

            /* The store was migrated and seeded, so the Viewer, web and MCP have something to read and a place to add a server. */
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand(
                "SELECT (SELECT count(*) FROM config.config_service), (SELECT count(*) FROM config.config_monitored_servers)", connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1L, reader.GetInt64(0));
            Assert.Equal(0L, reader.GetInt64(1));
            bodySucceeded = true;
        }
        finally
        {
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

    /// <summary>
    /// #13427: while the start waits for settings it cannot read, nothing is monitored, so the health check must not answer 200. It
    /// answers 200 again when the read works.
    /// </summary>
    [Fact]
    public async Task WhileTheStartWaitsForTheSettings_TheHealthCheckSaysDegraded_ThenOk()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live settings wait test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-settings-wait-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(TimeSpan.FromMinutes(3));
        Task? loopTask = null;
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
            await new StoreConfigProvider(owner).SeedIfEmptyAsync(config, ct);
            await using (var hide = owner.CreateCommand("ALTER TABLE config.config_notification RENAME TO config_notification_held"))
            {
                await hide.ExecuteNonQueryAsync(ct);
            }

            var logger = new RecordingLogger();
            var state = new CollectorRuntimeState();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                state, new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            loopTask = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            await TestWait.UntilAsync(
                () => logger.Lines.Any(l => l.Contains("The settings in the store cannot be read", StringComparison.Ordinal)) || loopTask.IsCompleted,
                "the start to say that it waits for the settings", TimeSpan.FromMinutes(2), ct);
            Assert.False(loopTask.IsCompleted, "the loop returned instead of waiting for the settings");

            var waiting = DarlingWebEndpoints.DescribePing(state.Read());
            Assert.Equal(503, waiting.HttpStatus);
            Assert.Equal("degraded", waiting.Status);
            Assert.Equal("settings", waiting.Step);
            Assert.True(waiting.Attempt >= 1);
            Assert.Null(waiting.Attempts);

            await using (var show = owner.CreateCommand("ALTER TABLE config.config_notification_held RENAME TO config_notification"))
            {
                await show.ExecuteNonQueryAsync(ct);
            }

            await TestWait.UntilAsync(
                () => DarlingWebEndpoints.DescribePing(state.Read()).Status == "ok" || loopTask.IsCompleted,
                "collection to start once the settings can be read", TimeSpan.FromMinutes(1), ct);
            Assert.False(loopTask.IsCompleted, "the loop returned instead of collecting");
            bodySucceeded = true;
        }
        finally
        {
            stop.Cancel();
            if (loopTask is not null)
            {
                try
                {
                    await loopTask.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
                }
                catch (Exception)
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

    /// <summary>
    /// #1757: the baseline provider reads the baseline relations by name and a missing one reads as an empty baseline, so the
    /// start gives a store without TimescaleDB a plain view for each. A schema with one of the extension's own names makes
    /// CREATE EXTENSION fail, so this start runs in plain-PostgreSQL mode on any server.
    /// </summary>
    [Fact]
    public async Task TheCollectionLoop_OnAStoreWithoutTimescaleDb_HasEveryBaselineViewBeforeItWaitsForServers()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live plain-store start test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-plain-start-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(TimeSpan.FromMinutes(3));
        Task? loopTask = null;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using (var block = new NpgsqlCommand("DROP EXTENSION IF EXISTS timescaledb CASCADE; CREATE SCHEMA _timescaledb_catalog", connection))
            {
                await block.ExecuteNonQueryAsync(ct);
            }

            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            var logger = new RecordingLogger();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            loopTask = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            while (!logger.Lines.Any(l => l.Contains("No monitored servers are configured yet", StringComparison.Ordinal))
                && !loopTask.IsCompleted)
            {
                await Task.Delay(100, ct);
            }

            Assert.Contains(logger.Lines, l => l.Contains("plain-PostgreSQL mode", StringComparison.Ordinal));
            foreach (var (_, view) in TimescaleSupport.BaselineAggregates)
            {
                await using var probe = new NpgsqlCommand("SELECT to_regclass('collect.' || $1) IS NOT NULL", connection);
                probe.Parameters.AddWithValue(view);
                Assert.True((bool)(await probe.ExecuteScalarAsync(ct))!, "the start left no relation named collect." + view);
            }

            bodySucceeded = true;
        }
        finally
        {
            stop.Cancel();
            if (loopTask is not null)
            {
                try
                {
                    await loopTask;
                }
                catch (OperationCanceledException)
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

    /// <summary>
    /// #10981: the store's data source is disposed when the collection loop ends, so a background sweep still running at a stop used to find it
    /// gone and log a false Error. The fleet sweep and the oversized-plan backlog sweep both run on that data source. A stand-in for each,
    /// still working after the stop token is cancelled, takes the loop's own data source up to three seconds after the stop (or as soon as the
    /// loop has finished, if it did not wait), and the loop's teardown must wait for it. Dropping the wait fails this: the stand-in finds a
    /// disposed data source.
    /// </summary>
    [Theory]
    [InlineData("_fleetSweep")]
    [InlineData("_oversizedPlanSweep")]
    public async Task TheCollectionLoopStop_WaitsForABackgroundSweepOnTheStoreBeforeItDisposesTheStore(string sweepField)
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live shutdown drain test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-sweep-drain-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        /* #10996: declared before the try so the finally can cancel and join the loop and the stand-in before it deletes the config folder
           and drops the database, whichever line threw. */
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(TimeSpan.FromMinutes(3));
        Task? loopTask = null;
        Task? standIn = null;
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            var logger = new RecordingLogger();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var storeField = typeof(DarlingWorker).GetField("_postgres", BindingFlags.Instance | BindingFlags.NonPublic)!;

            Exception? standInFault = null;
            /* #10996: raised by the loop's own teardown right before it waits for the in-flight sweeps, with the tasks it will wait for.
               Signals only when this test's stand-in is one of them, so a drain that skips the sweep never signals. */
            var drainTookTheSweep = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            worker.ShutdownDrainStartingForTest = waitingFor =>
            {
                if (standIn is not null && waitingFor.Contains(standIn))
                {
                    drainTookTheSweep.TrySetResult();
                }
            };
            standIn = Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, stop.Token);
                }
                catch (OperationCanceledException)
                {
                }

                /* Still working after the stop. A loop that does not wait for this task has finished, and its store is gone, before this ends.
                   #10996: the open below runs when the drain says it took this task, or as soon as the loop has finished. A loop that
                   skips the drain finishes first and the open finds a disposed store, however slow its teardown is. A correct teardown blocks
                   in the drain on this held task, so the signal has to come from the drain itself, before it waits (a later one cannot come).
                   The 30 second delay only fails the test when neither happens: a loop that is stuck, never a correct loop on a slow machine. */
                var neverCame = Task.Delay(TimeSpan.FromSeconds(30), CancellationToken.None);
                if (await Task.WhenAny(loopTask!, drainTookTheSweep.Task, neverCame) == neverCame)
                {
                    standInFault = new TimeoutException("the loop's teardown never took this sweep into its drain wait within 30 seconds of the stop");
                    return;
                }

                try
                {
                    await using var connection = await ((NpgsqlDataSource)storeField.GetValue(worker)!).OpenConnectionAsync(CancellationToken.None);
                }
                catch (Exception ex)
                {
                    standInFault = ex;
                }
            }, CancellationToken.None);
            typeof(DarlingWorker).GetField(sweepField, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(worker, standIn);

            loopTask = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            await TestWait.UntilAsync(
                () => logger.Lines.Any(l => l.Contains("No monitored servers are configured yet", StringComparison.Ordinal)) || loopTask.IsCompleted,
                "the loop to say it is up and waiting for a first server", TimeSpan.FromMinutes(2), ct);
            Assert.False(loopTask.IsCompleted, "the loop returned instead of waiting for a first server");
            stop.Cancel();
            try
            {
                await loopTask.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
            }
            catch (TimeoutException)
            {
                Assert.Fail("the collection loop did not stop within 30 seconds of the stop");
            }

            await standIn.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
            Assert.True(standInFault is null, "the sweep found the store's data source gone: " + standInFault);
            Assert.True(
                !Faults(logger).Any(),
                "nothing at Warning or above may be logged: " + string.Join(" || ", Faults(logger).Select(e => e.Level + " " + e.Message)));
            bodySucceeded = true;
        }
        finally
        {
            /* #10996: a startup timeout (or any early throw) leaves the loop and the stand-in running. Stop them and wait, bounded, before
               the config folder and the database go, so cleanup never runs under a live loop. Their exceptions are the test's own to
               report, not this cleanup's. */
            stop.Cancel();
            foreach (var running in new[] { loopTask, standIn })
            {
                if (running is null)
                {
                    continue;
                }

                try
                {
                    await running.WaitAsync(TimeSpan.FromSeconds(10), CancellationToken.None);
                }
                catch (Exception)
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

    /// <summary>
    /// #7153: stopping the collection loop writes the read-latency samples recorded since the last hourly tick. A read is recorded
    /// after the loop is up and the loop is stopped at once, well inside the first hour, so the only way the row reaches the store is
    /// the stop-time flush at the end of the loop. Deleting that call fails this fact.
    /// </summary>
    [Fact]
    public async Task StoppingTheCollectionLoop_WritesTheReadLatencySamplesRecordedSinceTheLastHourlyTick()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live stop-time flush test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-stop-flush-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            var logger = new RecordingLogger();
            var latency = new ReadLatencyAccumulator();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), latency);
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            stop.CancelAfter(TimeSpan.FromMinutes(3));
            var task = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            while (!logger.Lines.Any(l => l.Contains("No monitored servers are configured yet", StringComparison.Ordinal))
                && !task.IsCompleted)
            {
                await Task.Delay(100, ct);
            }

            Assert.False(task.IsCompleted, "the loop ended before it was stopped: " + task.Exception?.GetBaseException().Message);
            latency.Record(ReadSurface.Web, "get_wait_stats", ReadOutcome.Ok, 70);
            stop.Cancel();
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
            }

            Assert.Contains(logger.Lines, l => l.Contains("collection loop stopped", StringComparison.Ordinal));
            Assert.False(latency.HasSamples, "the stop did not drain the read-latency samples");

            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand(
                "SELECT coalesce(sum(run_count), 0), coalesce(sum(total_ms), 0) FROM collect.read_latency WHERE route = 'get_wait_stats'",
                connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal((1L, 70L), (reader.GetInt64(0), reader.GetInt64(1)));
            bodySucceeded = true;
        }
        finally
        {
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

    /// <summary>
    /// #6468: <c>--validate-config</c> (and the installer's <c>--test-connection</c> pre-flight) on a config with no servers passes and
    /// says plainly that there is nothing to test, rather than printing "All servers reachable." over an empty list.
    /// </summary>
    [Fact]
    public async Task ValidateConfig_WithNoServers_PassesAndSaysThereIsNothingToTest()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live --validate-config no-servers test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var root = Directory.CreateTempSubdirectory("darling-validate-no-servers-");
        try
        {
            var configPath = Path.Combine(root.FullName, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"connectionString\": " + System.Text.Json.JsonSerializer.Serialize(scratch.ConnectionString) + " } }",
                ct);

            var output = new StringWriter();
            var error = new StringWriter();
            var exit = await DarlingCliCommands.ValidateConfigAsync(configPath, output, error, ct);

            Assert.Equal(0, exit);
            Assert.Contains("No monitored servers are configured yet", output.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain("All servers reachable", output.ToString(), StringComparison.Ordinal);
            Assert.Equal(string.Empty, error.ToString());
        }
        finally
        {
            Directory.Delete(root.FullName, recursive: true);
        }
    }

    /// <summary>
    /// A stop that lands while a pass is waiting on the store ends the collection loop cleanly. The config beacon read is held on a
    /// table lock (and the external alert pass on another), then the service is stopped the moment the beacon read is seen waiting:
    /// the loop must return without raising, which means it reached the drain of the background loops before the store sources
    /// were disposed, and nothing at Warning or above may be logged after the stop. Before the loop's pass body was inside the stop
    /// handler, the cancelled beacon read left the method by exception, skipping the drain and disposing the store sources under
    /// the alert loop. The beacon read (3 s) and the alert pass (10 s) have command deadlines that log a Warning when they expire
    /// while the lock is held, so only what is logged after the stop is judged: those expiries happen with or without a stop and
    /// say nothing about it. Whether the alert pass is also waiting at that moment depends on how the two 15 second loops line up;
    /// the assertion holds either way, and the cancelled beacon read alone fails the old code on the loop's return.
    /// </summary>
    [Fact]
    public async Task AStopWhilePassesWaitOnTheStore_EndsTheLoopCleanly_AfterTheBackgroundLoopsDrain()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live stop-during-a-pass test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var configFolder = Directory.CreateTempSubdirectory("darling-stop-pass-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        var bodySucceeded = false;
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + scratch.ConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            var logger = new RecordingLogger();
            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator());
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            stop.CancelAfter(TimeSpan.FromMinutes(3));
            var task = (Task)loop.Invoke(
                worker, [config, scratch.ConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            while (!logger.Lines.Any(l => l.Contains("No monitored servers are configured yet", StringComparison.Ordinal))
                && !task.IsCompleted)
            {
                await Task.Delay(100, ct);
            }

            Assert.False(task.IsFaulted, "the loop failed before the test could hold it: " + task.Exception?.GetBaseException().Message);
            Assert.False(task.IsCompleted, "the loop ended before the test could hold it");

            /* From here every read of the config beacon and every external alert statement waits on a lock this connection holds. */
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await using (var begin = new NpgsqlCommand(
                "BEGIN; LOCK TABLE config.config_service IN ACCESS EXCLUSIVE MODE; LOCK TABLE config.external_alert_pending IN ACCESS EXCLUSIVE MODE;",
                holder))
            {
                await begin.ExecuteNonQueryAsync(ct);
            }

            /* The beacon is read once a pass and a pass starts every 15 seconds (a read held on the lock gives up after 3 seconds), so a
               read is waiting on the lock within about 18 seconds. The stop goes as soon as one is seen. */
            await using var probe = new NpgsqlConnection(scratch.ConnectionString);
            await probe.OpenAsync(ct);
            var deadline = DateTime.UtcNow.AddSeconds(45);
            var held = false;
            while (!held && DateTime.UtcNow < deadline)
            {
                await using var look = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query ILIKE '%config_version%'", probe);
                await using var reader = await look.ExecuteReaderAsync(ct);
                await reader.ReadAsync(ct);
                held = reader.GetInt64(0) > 0;
                if (!held)
                {
                    await Task.Delay(50, ct);
                }
            }

            Assert.True(held, "the beacon read was not seen waiting on the lock within 45 seconds");

            /* Anything logged up to here (a deadline that expired on the held lock) is not about the stop. */
            var loggedBeforeStop = logger.Entries.Count;
            stop.Cancel();
            var finished = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(60), ct));
            Assert.True(ReferenceEquals(finished, task), "the loop did not finish within 60 seconds of the stop");
            await task;

            var afterStop = Faults(logger.Entries.Skip(loggedBeforeStop)).ToList();
            Assert.True(
                afterStop.Count == 0,
                "nothing at Warning or above may be logged after the stop: " + string.Join(" || ", afterStop.Select(e => e.Level + " " + e.Message)));
            bodySucceeded = true;
        }
        finally
        {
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

    /* A store the test borrows can carry settings of its own that the service rightly warns about (pg_stat_statements.track_utility on
       a plain cluster), and states of its own that depend on the time of day. Those say nothing about the server list, so they are the
       two kinds left out, each by its fixed text.
       The second is ONE of the TimescaleDB compression warnings, the no-clearance one ("TimescaleDB: compression of <table> last ran
       ... which is a minute an hourly refresh ALSO starts on ..."). The running warning, the overrun warning and the percent-of-clearance
       warning stay faults: only the no-clearance sentence is one a clone's catch-up run can produce. The test's
       store is a clone of a template whose compression job came due while the template sat idle, so the clone's scheduler runs that
       job the moment it starts, on whatever minute of the hour that is. At a minute an hourly refresh also starts on (the clearance
       there is zero) the service reports the run as it reports any run on that minute: a warning about the store's schedule, which
       the server list does not touch. */
    private static IEnumerable<(LogLevel Level, string Message)> Faults(IEnumerable<(LogLevel Level, string Message)> entries) =>
        entries.Where(e => e.Level >= LogLevel.Warning
            && !e.Message.StartsWith("Statement statistics:", StringComparison.Ordinal)
            && !IsNoClearanceWarning(e.Message));

    /// <summary>The no-clearance compression warning, matched by the fixed parts of its template and not the filled values.</summary>
    private static bool IsNoClearanceWarning(string message) =>
        message.StartsWith("TimescaleDB: compression of ", StringComparison.Ordinal)
        && message.Contains("which is a minute an hourly refresh ALSO starts on", StringComparison.Ordinal);

    private static IEnumerable<(LogLevel Level, string Message)> Faults(RecordingLogger logger) => Faults(logger.Entries);

    /// <summary>
    /// The compression clearance warning at a minute an hourly refresh also starts on is the one a clone's first scheduler run can
    /// log, and it must not count as a fault of starting with no servers. Runs the product's own report on a reading of that run
    /// at that minute (no store and no clock needed: the minute is in the reading), so it fails at every minute, not only at the
    /// ones CI happens to land on.
    /// </summary>
    [Fact]
    public void ACompressionRunOnARefreshMinute_IsNotAFaultOfStartingWithNoServers()
    {
        var refreshMinute = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HourlyRefreshPhaseOrder[0]);
        Assert.Equal(0, TimescaleSupport.CompressionMinuteClearanceSeconds(refreshMinute));
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(TimescaleSupport.CollectionLogTable, out _));

        var started = new DateTime(2026, 11, 8, 4, refreshMinute, 0, DateTimeKind.Utc);
        var reading = new CompressionActivity(
            TimescaleSupport.CollectionLogTable, "Scheduled", started, TimeSpan.Zero, 0L);
        var logger = new RecordingLogger();

        TimescaleSupport.LogCompressionActivity([reading], started.AddMinutes(1), logger);

        Assert.Contains(
            logger.Entries, e => e.Level == LogLevel.Warning
                && IsNoClearanceWarning(e.Message));
        Assert.Empty(Faults(logger));
    }

    /// <summary>
    /// The filter leaves out only the no-clearance sentence. A run that overran a refresh minute with clearance to spare is a real
    /// finding about the store and must still count as a fault, as must any other compression warning.
    /// </summary>
    [Fact]
    public void ACompressionOverrun_OnAMinuteWithClearance_IsStillAFault()
    {
        var minute = Enumerable.Range(0, 60).First(m =>
            TimescaleSupport.CompressionMinuteClearanceSeconds(m) > 0);
        var clearance = TimescaleSupport.CompressionMinuteClearanceSeconds(minute);
        var started = new DateTime(2026, 11, 8, 4, minute, 0, DateTimeKind.Utc);
        var reading = new CompressionActivity(
            TimescaleSupport.CollectionLogTable, "Scheduled", started, TimeSpan.FromSeconds(clearance + 30), 0L);
        var logger = new RecordingLogger();

        TimescaleSupport.LogCompressionActivity([reading], started.AddHours(1), logger);

        Assert.Contains(
            logger.Entries, e => e.Level == LogLevel.Warning
                && e.Message.StartsWith("TimescaleDB: compression of ", StringComparison.Ordinal)
                && !IsNoClearanceWarning(e.Message));
        Assert.NotEmpty(Faults(logger));
    }

    internal sealed class RecordingLogger : ILogger<DarlingWorker>
    {
        private readonly List<(LogLevel Level, string Message)> _entries = new();

        public IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get
            {
                lock (_entries)
                {
                    return _entries.ToList();
                }
            }
        }

        public IReadOnlyList<string> Lines => Entries.Select(e => e.Message).ToList();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_entries)
            {
                _entries.Add((logLevel, formatter(state, exception) + (exception is null ? string.Empty : " | " + exception.Message)));
            }
        }
    }
}
