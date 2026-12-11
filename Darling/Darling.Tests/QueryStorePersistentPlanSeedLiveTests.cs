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
        public List<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, formatter(state, exception)));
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
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

            Assert.True(await runner.SeedPersistentPlansOnceAsync(connection, ServerId, now, ct), "the first pass seeds");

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
            Assert.False(await runner.SeedPersistentPlansOnceAsync(connection, ServerId, now, ct), "the second pass does not read");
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
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger);

            /* No coverage row: the wide table does not cover the window, so the seed reads nothing and the tracker starts empty, as before this change. */
            Assert.False(await runner.SeedPersistentPlansOnceAsync(connection, ServerId, now, ct));
            Assert.Equal(0, runner.PersistentPlansFor(ServerId, Database).Count);

            /* A covered table whose read fails (the column the seed reads is gone): one warning naming the server, an empty tracker, a usable connection. */
            await ExecAsync(connection, ct, "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                ServerId + 1, DarlingMcpTestData.Naive(now.AddHours(-30)), DarlingMcpTestData.Naive(now));
            await ExecAsync(connection, ct, "ALTER TABLE collect.query_store_interval_wide RENAME COLUMN interval_start_time_utc TO interval_start_gone");

            Assert.False(await runner.SeedPersistentPlansOnceAsync(connection, ServerId + 1, now, ct));
            Assert.Equal(0, runner.PersistentPlansFor(ServerId + 1, Database).Count);
            var warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning).ToList();
            Assert.Single(warnings);
            Assert.Contains((ServerId + 1).ToString(), warnings[0].Message, StringComparison.Ordinal);

            Assert.False(await runner.SeedPersistentPlansOnceAsync(connection, ServerId + 1, now, ct), "a failed seed is not retried");
            Assert.Single(logger.Entries.Where(e => e.Level == LogLevel.Warning));

            await using var probe = new NpgsqlCommand("SELECT 1", connection);
            Assert.Equal(1, (int)(await probe.ExecuteScalarAsync(ct))!);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
