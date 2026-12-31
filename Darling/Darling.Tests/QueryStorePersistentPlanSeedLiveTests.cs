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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch store, so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #11365: after a service restart the first Query Store run per server seeds the persistent-plan trackers from <c>collect.query_store_interval_wide</c>, so the
/// plans that had qualified are offered again at once. Needs <c>DARLING_TEST_PG</c>; skips without it.
/// </summary>
public sealed class QueryStorePersistentPlanSeedLiveTests
{
    private const int ServerId = 11365;
    private const string Database = "seeddb";

    private sealed class CapturingLogger : ILogger
    {
        public List<(LogLevel Level, string Message, Dictionary<string, object?> Fields)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            /* The structured fields of the message template ({ServerId}, {Plans}, ...) beside the rendered text, so a test reads a value without parsing the sentence. */
            var fields = new Dictionary<string, object?>();
            if (state is IEnumerable<KeyValuePair<string, object?>> pairs)
            {
                foreach (var pair in pairs) fields[pair.Key] = pair.Value;
            }

            Entries.Add((logLevel, formatter(state, exception), fields));
        }

        /// <summary>The entries that are the seed's own lines for <paramref name="serverId"/>, at any level.</summary>
        public List<(LogLevel Level, string Message, Dictionary<string, object?> Fields)> SeedLinesOf(int serverId) =>
            Entries.Where(e => e.Message.Contains("persistent-plan seed", StringComparison.Ordinal) && Equals(e.Fields.GetValueOrDefault("ServerId"), serverId)).ToList();
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        foreach (var value in values) command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One wide row of <paramref name="plan"/> in the interval that started <paramref name="start"/> (interval id = hours of the day-count epoch, so it is distinct per hour).</summary>
    private static Task WideRowAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string database, long plan, DateTime start) =>
        ExecAsync(connection, ct, @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, execution_count,
 runtime_stats_interval_id, interval_start_time_utc)
VALUES ($1, $2, $3, $4, $5, 'Regular', $6, $6, 1, $7, $8)",
            DarlingMcpTestData.Naive(start.AddMinutes(30)), serverId, database, plan + 1000, plan, DarlingMcpTestData.Naive(start.AddMinutes(5)),
            (long)(start - new DateTime(2020, 1, 1)).TotalHours, DarlingMcpTestData.Naive(start));

    /// <summary>Hourly intervals of one plan: <paramref name="count"/> of them, the first starting <paramref name="firstHoursAgo"/> hours before <paramref name="now"/>.</summary>
    private static async Task PlanAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string database, long plan, DateTime now, int firstHoursAgo, int count)
    {
        for (var i = 0; i < count; i++)
        {
            await WideRowAsync(connection, ct, serverId, database, plan, now.AddHours(-(firstHoursAgo - i)));
        }
    }

    [Fact]
    public async Task ARestart_SeedsTheUnmappedQualifyingPlansOnce_InFirstSeenOrder_AndCountsThemAsPending()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);

            var now = LiveClock.NowNotAfterReal();
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));

            /* Three unmapped plans seen in six hourly intervals each, first seen 10, 9 and 8 hours back, so first-seen order is 103, 102, 101 (not id order).
               Plan 104 has a map row, plan 105 a NULL-digest marker, plan 106 was seen once, and plan 107 in two intervals. Plan 201 is a qualifier of another database. */
            await PlanAsync(connection, ct, ServerId, Database, 101, now, 8, 6);
            await PlanAsync(connection, ct, ServerId, Database, 102, now, 9, 6);
            await PlanAsync(connection, ct, ServerId, Database, 103, now, 10, 6);
            await PlanAsync(connection, ct, ServerId, Database, 104, now, 8, 6);
            await PlanAsync(connection, ct, ServerId, Database, 105, now, 8, 6);
            await PlanAsync(connection, ct, ServerId, Database, 106, now, 8, 1);
            await PlanAsync(connection, ct, ServerId, Database, 107, now, 8, 2);
            await PlanAsync(connection, ct, ServerId, "seeddb2", 201, now, 7, 6);

            /* A plan older than the window does not count either: six intervals that all started 30 to 25 hours back. */
            await PlanAsync(connection, ct, ServerId, Database, 108, now, 30, 6);

            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, 104, '\\x01'::bytea, 'h', $3)",
                ServerId, Database, DarlingMcpTestData.Naive(now));
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, 105, NULL, NULL, $3)",
                ServerId, Database, DarlingMcpTestData.Naive(now));

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator()) { PersistentSeedClockForTests = () => now };

            runner.StartPersistentSeed(ServerId);
            var seedTask = runner.PersistentSeedTaskFor(ServerId);
            Assert.NotNull(seedTask);
            Assert.True(await seedTask, "the first pass seeds");

            var tracker = runner.PersistentPlansFor(ServerId, Database);
            Assert.Equal(new long[] { 103, 102, 101 }, tracker.Qualifying(now).PlanIds.ToArray());
            Assert.Equal(1103L, tracker.Qualifying(now).QueryIds[103]);

            /* Plan 107 was seen in two intervals, so it is tracked but does not qualify yet: it counts as left out. */
            var summary = tracker.Summarize(now);
            Assert.Equal(3, summary.Qualifying);
            Assert.Equal(1, summary.LeftOut);

            /* Plan 103 was first seen 10 hours back and qualified at its sixth interval, which started 5 hours back. */
            Assert.Equal(DarlingMcpTestData.Naive(now.AddHours(-5)), summary.OldestQualifiedAt);

            Assert.Equal(new long[] { 201 }, runner.PersistentPlansFor(ServerId, "seeddb2").Qualifying(now).PlanIds.ToArray());

            /* The seed runs once per server per process: a plan stored after it is not read by a second pass. */
            await PlanAsync(connection, ct, ServerId, Database, 109, now, 8, 6);
            runner.StartPersistentSeed(ServerId);
            Assert.Same(seedTask, runner.PersistentSeedTaskFor(ServerId));
            Assert.DoesNotContain(109L, tracker.Qualifying(now).PlanIds);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ASeedThatCannotRun_LeavesTheTrackersEmpty_LogsOneWarning_AndIsNotRetried()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);

            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId + 1, "seedhost2", ct);

            var now = LiveClock.NowNotAfterReal();
            await PlanAsync(connection, ct, ServerId, Database, 101, now, 8, 6);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var logger = new CapturingLogger();
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger) { PersistentSeedClockForTests = () => now };

            /* No coverage row: the wide table does not cover the window, so the seed reads nothing and the tracker starts empty, as before this change. */
            runner.StartPersistentSeed(ServerId);
            Assert.False(await runner.PersistentSeedTaskFor(ServerId)!);
            Assert.Equal(0, runner.PersistentPlansFor(ServerId, Database).Count);

            /* A covered table whose read fails (the column the seed reads is gone): one warning naming the server, an empty tracker, a usable connection. */
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId + 1, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));
            await ExecAsync(connection, ct, "ALTER TABLE collect.query_store_interval_wide RENAME COLUMN interval_start_time_utc TO interval_start_gone");

            runner.StartPersistentSeed(ServerId + 1);
            Assert.False(await runner.PersistentSeedTaskFor(ServerId + 1)!);
            Assert.Equal(0, runner.PersistentPlansFor(ServerId + 1, Database).Count);
            var warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning).ToList();
            Assert.Single(warnings);
            Assert.Contains((ServerId + 1).ToString(), warnings[0].Message, StringComparison.Ordinal);

            var failed = runner.PersistentSeedTaskFor(ServerId + 1);
            runner.StartPersistentSeed(ServerId + 1);
            Assert.Same(failed, runner.PersistentSeedTaskFor(ServerId + 1));
            Assert.Single(logger.Entries, e => e.Level == LogLevel.Warning);

            await using var probe = new NpgsqlCommand("SELECT 1", connection);
            Assert.Equal(1, (int)(await probe.ExecuteScalarAsync(ct))!);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#11403: the service file log runs at Information, so the restore line is an Information line, once per server per start, never a Debug one.</summary>
    [Fact]
    public async Task ACoveredStoresSeed_LogsExactlyOneInformationLine_WithThePlanCountAndTheElapsedMs_AndNoDebugLine()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);

            var now = LiveClock.NowNotAfterReal();
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));

            /* Two plans seen in six hourly intervals each restore. Plan 106 was seen once, so the seed does not count it. */
            await PlanAsync(connection, ct, ServerId, Database, 101, now, 8, 6);
            await PlanAsync(connection, ct, ServerId, Database, 102, now, 9, 6);
            await PlanAsync(connection, ct, ServerId, Database, 106, now, 8, 1);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var logger = new CapturingLogger();
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger) { PersistentSeedClockForTests = () => now };

            runner.StartPersistentSeed(ServerId);
            Assert.True(await runner.PersistentSeedTaskFor(ServerId)!, "the seed restores");

            var lines = logger.SeedLinesOf(ServerId);
            Assert.True(lines.Count == 1, $"the seed writes one line for the server, found {lines.Count}: {string.Join(" | ", lines.Select(l => $"{l.Level}: {l.Message}"))}");
            var line = lines[0];
            Assert.True(line.Level == LogLevel.Information, $"the restore line is written at Information (the file log's level), not {line.Level}: {line.Message}");
            Assert.Equal(2, line.Fields["Plans"]);
            Assert.Contains("2 plan(s) restored", line.Message, StringComparison.Ordinal);

            /* The elapsed time is a field of the line. Its value is the wall clock's, so only its presence and its sign are pinned. */
            Assert.True(line.Fields.TryGetValue("ElapsedMs", out var elapsed), $"the restore line carries the seed's elapsed ms: {line.Message}");
            Assert.True(elapsed is long ms && ms >= 0, $"the elapsed ms is a non-negative number: {elapsed}");
            Assert.DoesNotContain(logger.Entries, e => e.Level == LogLevel.Debug);

            /* The seed runs once per server per start: a second start adds no line. */
            runner.StartPersistentSeed(ServerId);
            Assert.Single(logger.SeedLinesOf(ServerId));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#11403: a seed the coverage gate refuses is a skip with its own Information line, so a skipped seed reads differently from one that never ran.</summary>
    [Fact]
    public async Task AnUncoveredStoresSeed_LogsOneInformationSkipLine_AndNoRestoreLine()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId + 1, "seedhost2", ct);

            /* Server one has no coverage row: its wide table was never filled from the window start. Server two is filled from 30 hours back but has a failed batch pending. */
            var now = LiveClock.NowNotAfterReal();
            await PlanAsync(connection, ct, ServerId, Database, 101, now, 8, 6);
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId + 1, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));
            await PlanAsync(connection, ct, ServerId + 1, Database, 101, now, 8, 6);
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at, failure) VALUES ($1, $2, $3, $2, 'x')",
                ServerId + 1, DarlingMcpTestData.Naive(now), Database);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var logger = new CapturingLogger();
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger) { PersistentSeedClockForTests = () => now };

            foreach (var id in new[] { ServerId, ServerId + 1 })
            {
                runner.StartPersistentSeed(id);
                Assert.False(await runner.PersistentSeedTaskFor(id)!, "a seed the gate refuses restores nothing");
                Assert.Equal(0, runner.PersistentPlansFor(id, Database).Count);

                var lines = logger.SeedLinesOf(id);
                Assert.True(lines.Count == 1, $"server {id}: the skipped seed writes one skip line, found {lines.Count}: {string.Join(" | ", lines.Select(l => $"{l.Level}: {l.Message}"))}");
                var line = lines[0];
                Assert.True(line.Level == LogLevel.Information, $"the skip line is written at Information (the file log's level), not {line.Level}: {line.Message}");
                Assert.Contains("skipped", line.Message, StringComparison.Ordinal);
                Assert.DoesNotContain("restored", line.Message, StringComparison.Ordinal);
                Assert.Equal(24, line.Fields["Hours"]);
            }

            Assert.DoesNotContain(logger.Entries, e => e.Level >= LogLevel.Warning || e.Message.Contains("restored", StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheFetchPass_ReturnsWhileTheSeedIsHeld_AndTheSeededPlansAreOfferedOnceItLands()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);

            var now = LiveClock.NowNotAfterReal();
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));
            await PlanAsync(connection, ct, ServerId, Database, 101, now, 8, 6);
            await PlanAsync(connection, ct, ServerId, Database, 102, now, 8, 6);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), queryStoreFetchTopN: () => 3) { PersistentSeedClockForTests = () => now };
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            runner.SeedBeforeReadHook = _ =>
            {
                entered.TrySetResult();
                return release.Task;
            };

            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "seedhost", Host = "seedhost" },
                ConnectionString = "Server=seedhost",
                Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
                StorageName = "seedhost",
                ServerId = ServerId,
                EngineEdition = 3,
            };
            var context = new CollectorContext { ServerId = ServerId, ServerName = "seedhost", CollectionTime = now, Deltas = new CollectorDeltaCalculator() };
            var batch = new List<QueryStoreCollector.Row>
            {
                new() { DatabaseName = Database, PlanId = 9999, QueryId = 10999, RuntimeStatsIntervalId = 1, IntervalStartTimeUtc = now.AddMinutes(-30), ExecutionTypeDesc = "Regular", ExecutionCount = 5 },
            };

            /* The pass starts the seed, which holds at the hook. The pass must finish without it: the timeout only turns a pass that waits on the seed into a failure. */
            var pass = runner.SelectQueryStoreFetchAsync(connection, server, Database, context, batch, ct, ct);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(await pass.WaitAsync(TimeSpan.FromSeconds(30), ct));

            var seedTask = runner.PersistentSeedTaskFor(ServerId);
            Assert.NotNull(seedTask);
            Assert.False(seedTask.IsCompleted, "the seed is still held");
            Assert.Empty(runner.PersistentPlansFor(ServerId, Database).Qualifying(now).PlanIds);

            /* A later pass fetches plan 102 while the seed read is held, so the read, which began before that, must not offer it when it lands. */
            runner.PersistentPlansFor(ServerId, Database).Forget(102);

            release.SetResult();
            Assert.True(await seedTask.WaitAsync(TimeSpan.FromSeconds(30), ct));
            Assert.Equal(new long[] { 101 }, runner.PersistentPlansFor(ServerId, Database).Qualifying(now).PlanIds.ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TwoServersSeeds_NeverRunTogether_TheSecondWaitsUntilTheFirstHasFinished()
    {
        var ct = TestContext.Current.CancellationToken;

        /* A store that refuses the connection: the seeds fail after the hook, which is all this fact needs. They never reach a read. */
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Timeout=3;Pooling=false;Username=seed;Password=seed;Database=seed");
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var queued = new Dictionary<int, TaskCompletionSource> { [1] = NewSignal(), [2] = NewSignal() };
        var entered = new Dictionary<int, TaskCompletionSource> { [1] = NewSignal(), [2] = NewSignal() };
        var release = new Dictionary<int, TaskCompletionSource> { [1] = NewSignal(), [2] = NewSignal() };
        var active = 0;
        var mostAtOnce = 0;
        runner.SeedQueuedHook = id => queued[id].TrySetResult();
        runner.SeedBeforeReadHook = async id =>
        {
            var running = Interlocked.Increment(ref active);
            InterlockedMax(ref mostAtOnce, running);
            entered[id].TrySetResult();
            try
            {
                await release[id].Task;
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        };

        runner.StartPersistentSeed(1);
        await entered[1].Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

        runner.StartPersistentSeed(2);
        await queued[2].Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.False(entered[2].Task.IsCompleted, "the second server's seed waits while the first holds the gate");

        release[1].SetResult();
        await entered[2].Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        release[2].SetResult();
        await runner.PersistentSeedTaskFor(1)!.WaitAsync(TimeSpan.FromSeconds(30), ct);
        await runner.PersistentSeedTaskFor(2)!.WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.Equal(1, mostAtOnce);
    }

    [Fact]
    public async Task ASeedQueuedBehindAnotherServer_ReadsAWindowAnchoredAtItsOwnStart_NotAtTheTimeItWasQueued()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the restart seed live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "seedhost", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId + 1, "seedhost2", ct);

            /* The second server's wide table is filled from ten hours back. A window of the last 24 hours that ends when the seed was queued starts before that, so the
               coverage gate refuses it. A window that ends twenty hours later, when the held seed lets go, starts four hours before the queue time and is covered. */
            var queuedAt = LiveClock.NowNotAfterReal();
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId + 1, DarlingMcpTestData.Naive(queuedAt.AddHours(-10)), DarlingMcpTestData.Naive(queuedAt.AddHours(21)));
            var readsAt = queuedAt.AddHours(20);
            await PlanAsync(connection, ct, ServerId + 1, Database, 101, readsAt, 6, 6);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var clock = queuedAt;
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator()) { PersistentSeedClockForTests = () => clock };
            var entered = NewSignal();
            var queued = NewSignal();
            var release = NewSignal();
            runner.SeedQueuedHook = id =>
            {
                if (id == ServerId + 1) queued.TrySetResult();
            };
            runner.SeedBeforeReadHook = id =>
            {
                if (id != ServerId) return Task.CompletedTask;
                entered.TrySetResult();
                return release.Task;
            };

            runner.StartPersistentSeed(ServerId);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            runner.StartPersistentSeed(ServerId + 1);
            await queued.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

            clock = readsAt;
            release.SetResult();
            await runner.PersistentSeedTaskFor(ServerId)!.WaitAsync(TimeSpan.FromSeconds(30), ct);
            Assert.True(await runner.PersistentSeedTaskFor(ServerId + 1)!.WaitAsync(TimeSpan.FromSeconds(30), ct), "the seed read its window from the clock at its own start");
            Assert.Equal(new long[] { 101 }, runner.PersistentPlansFor(ServerId + 1, Database).Qualifying(readsAt).PlanIds.ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11365: catches a queued seed that waits on the gate without the stop token. It would hold the stop until the running seed finished and then read after the stop.
    /// </summary>
    [Fact]
    public async Task AStop_CancelsASeedStillWaitingForItsTurn_WithoutItEverReading_AndReturnsAtOnce()
    {
        var ct = TestContext.Current.CancellationToken;

        /* A store that refuses the connection. The first seed never reaches it either: a seed that gets past its hook is one that would read. */
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Timeout=3;Pooling=false;Username=seed;Password=seed;Database=seed");
        using var stop = new CancellationTokenSource();
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator()) { StopToken = stop.Token };

        var queued = NewSignal();
        var firstEntered = NewSignal();
        var release = NewSignal();
        var reachedTheRead = new List<int>();
        runner.SeedQueuedHook = id =>
        {
            if (id == 2) queued.TrySetResult();
        };
        runner.SeedBeforeReadHook = id =>
        {
            lock (reachedTheRead) reachedTheRead.Add(id);
            if (id != 1) return Task.CompletedTask;
            firstEntered.TrySetResult();
            return release.Task;
        };

        runner.StartPersistentSeed(1);
        await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        runner.StartPersistentSeed(2);
        await queued.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

        /* The first seed still holds the gate. A stop must end the waiting one on its own, not when the gate frees up. */
        stop.Cancel();
        Assert.False(await runner.PersistentSeedTaskFor(2)!.WaitAsync(TimeSpan.FromSeconds(10), ct), "a stopped, waiting seed ends quietly without seeding");

        release.SetResult();
        await runner.PersistentSeedTaskFor(1)!.WaitAsync(TimeSpan.FromSeconds(30), ct);
        lock (reachedTheRead)
        {
            Assert.Equal(new[] { 1 }, reachedTheRead);
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        do
        {
            seen = Volatile.Read(ref target);
        }
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) != seen);
    }
}
