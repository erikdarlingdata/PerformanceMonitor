/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14046: the retention purge and the module map repair keep their 24 hours across a restart. Each test gives a new worker a store
/// with step rows an earlier process left, launches the pass the way the main loop does, and counts the ok rows it adds.
/// </summary>
[Collection("live-postgres")]
public sealed class RetentionPurgeRestartLiveTests
{
    private const string Purge = StorePassSteps.PurgeStep;
    private const string Repair = StorePassSteps.ModuleMapRepairStep;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime Now() => DateTime.SpecifyKind(LiveClock.NowNotAfterReal(), DateTimeKind.Utc);

    [Fact]
    public async Task ARestartAnHourAfterBothRan_StartsNeither_AndTheNextDailyPassStartsBoth()
    {
        await RunAsync(async (store, worker, _, ct) =>
        {
            var now = Now();
            var purgeStart = now.AddHours(-2);
            await SeedAsync(store, Purge, purgeStart, StorePassSteps.OutcomeOk, ct);
            await SeedAsync(store, Repair, now.AddHours(-1), StorePassSteps.OutcomeOk, ct);

            await LaunchAsync(worker, store, now, ct);
            Assert.Equal((1L, 1L), await OkRowsAsync(store, ct));

            Assert.False(worker.TryStartScheduledPurge(purgeStart.AddHours(24).AddMinutes(-1), _ => Task.CompletedTask, ct));
            await LaunchAsync(worker, store, purgeStart.AddHours(24), ct);
            Assert.Equal((2L, 2L), await OkRowsAsync(store, ct));
        });
    }

    [Theory]
    [InlineData(null, 0)]
    [InlineData(StorePassSteps.OutcomeFailed, -1)]
    [InlineData(StorePassSteps.OutcomeOk, 3)]
    [InlineData(StorePassSteps.OutcomeOk, -25)]
    public async Task NoFinishedRunInTheLastDay_StartsBothAtOnce(string? outcome, int startedHours)
    {
        await RunAsync(async (store, worker, _, ct) =>
        {
            var now = Now();
            if (outcome is not null)
            {
                await SeedAsync(store, Purge, now.AddHours(startedHours), outcome, ct);
                await SeedAsync(store, Repair, now.AddHours(startedHours), outcome, ct);
            }

            var (purges, repairs) = await OkRowsAsync(store, ct);
            await LaunchAsync(worker, store, now, ct);
            Assert.Equal((purges + 1, repairs + 1), await OkRowsAsync(store, ct));
        });
    }

    [Fact]
    public async Task ARepairThatFailedAfterAGoodPurge_RunsAloneAfterTheRestart_AndAgainWithTheNextPurge()
    {
        await RunAsync(async (store, worker, _, ct) =>
        {
            var now = Now();
            var purgeStart = now.AddHours(-5);
            await SeedAsync(store, Purge, purgeStart, StorePassSteps.OutcomeOk, ct);
            await SeedAsync(store, Repair, now.AddHours(-4), StorePassSteps.OutcomeFailed, ct);

            await LaunchAsync(worker, store, now, ct);
            Assert.Equal((1L, 1L), await OkRowsAsync(store, ct));

            await LaunchAsync(worker, store, purgeStart.AddHours(24), ct);
            Assert.Equal((2L, 2L), await OkRowsAsync(store, ct));
        });
    }

    [Fact]
    public async Task AFailedReadOfTheLastRuns_LogsOneLine_AndRunsThePass()
    {
        await RunAsync(async (store, worker, log, ct) =>
        {
            await ExecAsync(store, "ALTER TABLE collect.store_pass_steps RENAME TO store_pass_steps_gone", ct);

            await LaunchAsync(worker, store, Now(), ct);

            Assert.Single(log.Lines, line => line.Contains("times could not be read", StringComparison.Ordinal));
            Assert.Contains(log.Lines, line => line.Contains("Retention purge: ", StringComparison.Ordinal));
            Assert.Contains(log.Lines, line => line.Contains("module_map: read", StringComparison.Ordinal));
            Assert.DoesNotContain(log.Lines, line => line.StartsWith("Error:", StringComparison.Ordinal));
        });
    }

    [Theory]
    [InlineData(StorePassSteps.OutcomeOk, -1445, -1425, 1, 1)]
    [InlineData(StorePassSteps.OutcomeFailed, -90, -60, 1, 1)]
    [InlineData(StorePassSteps.OutcomeOk, -10, -1430, 0, 1)]
    public async Task ARepairIsSkippedOnlyWhenItFollowedAPurgeThatStillCounts(
        string purgeOutcome, int purgeMinutes, int repairMinutes, long newPurges, long newRepairs)
    {
        await RunAsync(async (store, worker, _, ct) =>
        {
            var now = Now();
            await SeedAsync(store, Purge, now.AddMinutes(purgeMinutes), purgeOutcome, ct);
            await SeedAsync(store, Repair, now.AddMinutes(repairMinutes), StorePassSteps.OutcomeOk, ct);

            var (purges, repairs) = await OkRowsAsync(store, ct);
            await LaunchAsync(worker, store, now, ct);
            Assert.Equal((purges + newPurges, repairs + newRepairs), await OkRowsAsync(store, ct));
        });
    }

    [Fact]
    public async Task APurgeNowThatStoppedOnItsBudget_IsFinishedAfterARestart()
    {
        await RunAsync(async (store, worker, log, ct) =>
        {
            var now = Now();
            await SeedAsync(store, Purge, now.AddHours(-3), StorePassSteps.OutcomeOk, ct);
            await SeedAsync(store, Repair, now.AddHours(-2), StorePassSteps.OutcomeOk, ct);
            await worker.NoteManualPurgeEndedAsync(new PurgeSummary(1, 1, 0, TablesLeftOnBudget: 3), now.AddMinutes(-40), now.AddMinutes(-10));

            await LaunchAsync(NewWorker(store, log), store, now, ct);
            Assert.Equal(2L, (await OkRowsAsync(store, ct)).Purges);
        });
    }

    private static async Task LaunchAsync(DarlingWorker worker, NpgsqlDataSource store, DateTime at, CancellationToken ct)
    {
        Assert.True(worker.TryStartScheduledPurge(at, token => worker.RunScheduledPurgeAsync(at, store, new DarlingConfig(), token), ct));
        await worker.PurgeTaskForTests!.WaitAsync(TimeSpan.FromMinutes(2), ct);
    }

    private static async Task SeedAsync(NpgsqlDataSource store, string step, DateTime startedUtc, string outcome, CancellationToken ct)
    {
        await using var command = store.CreateCommand(StorePassSteps.InsertSql);
        var started = DateTime.SpecifyKind(startedUtc, DateTimeKind.Unspecified);
        foreach (var value in new object[] { StorePassSteps.RetentionPurgePass, step, started, started.AddMinutes(5), outcome, 0L, 0L, "seeded" })
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(long Purges, long Repairs)> OkRowsAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        await using var command = store.CreateCommand(
            "SELECT count(*) FILTER (WHERE step = $2), count(*) FILTER (WHERE step = $3) FROM collect.store_pass_steps WHERE pass = $1 AND outcome = 'ok'");
        command.Parameters.AddWithValue(StorePassSteps.RetentionPurgePass);
        command.Parameters.AddWithValue(Purge);
        command.Parameters.AddWithValue(Repair);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task ExecAsync(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var command = store.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static DarlingWorker NewWorker(NpgsqlDataSource store, CapturingTestLogger log)
    {
        var worker = new DarlingWorker(
            new WorkerLogger(log), NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
            new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };
        /* A process that just started reports collection pressure, and a purge then waits minutes before its first table. */
        typeof(DarlingWorker).GetField("_collectionPressure", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(worker, null);
        return worker;
    }

    private static async Task RunAsync(Func<NpgsqlDataSource, DarlingWorker, CapturingTestLogger, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the retention restart tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await DarlingModuleMap.EnsureTableAsync(connection, null, ct));
        }

        var succeeded = false;
        try
        {
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            var log = new CapturingTestLogger();
            await body(store, NewWorker(store, log), log, ct);
            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, succeeded, (_, _) => Task.CompletedTask);
        }
    }

    private sealed class WorkerLogger(CapturingTestLogger inner) : ILogger<DarlingWorker>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            inner.Log(logLevel, eventId, state, exception, formatter);
    }
}
