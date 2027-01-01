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

/// <summary>
/// #12134: <c>PG_PARALLEL_WORKER_STARVATION</c> reads the window's unlaunched share of the PostgreSQL 18 parallel worker counters kept on
/// <c>pg_database_stats</c> (V386), fires at an unlaunched share of 0.2 and at least 50 unlaunched workers, leaves a reset or a falling counter
/// out, and never reads a NULL pair (PostgreSQL below 18, or no sample yet) as zero.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetParallelWorkerStarvationTests
{
    private const string Prefix = "pgtarget-parallel-";
    private static readonly string[] Names = ["fires", "bars", "resets", "falling", "below18"];
    private static readonly Dictionary<string, int> Ids = Names.ToDictionary(n => n, n => ServerIdHelper.GetDeterministicHashCode(Prefix + n));

    [Fact]
    public async Task AShareOfAFifthWithFiftyUnlaunched_FiresNamingTheCountsTheDatabaseAndTheSettings()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker starvation test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["fires"], Prefix + "fires", "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            /* 5 planned and 3 launched per minute over 240 minutes in appdb: 1200 planned, 720 launched, 480 unlaunched, share 0.4.
               A second database with 20 planned and 20 launched adds planned workers and no refusals. */
            await PlantAsync(connection, "fires", start, "appdb", 1, "5 * n", "3 * n", "NULL", ct);
            await PlantAsync(connection, "fires", start, "quiet", 2, "n / 12", "n / 12", "NULL", ct);
            await PlantConfigAsync(connection, "fires", end.AddMinutes(-40), "max_parallel_workers", "8", ct);
            await PlantConfigAsync(connection, "fires", end.AddMinutes(-40), "max_worker_processes", "8", ct);
            await PlantConfigAsync(connection, "fires", end.AddMinutes(-40), "max_parallel_workers_per_gather", "2", ct);

            var facts = await CollectAsync(postgres, "fires", start, end);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);
            Assert.Equal(480.0 / 1220.0, fact.Value, precision: 6);
            Assert.Equal("appdb", fact.DatabaseName);
            Assert.Equal(1220, fact.Metadata["workers_planned"]);
            Assert.Equal(740, fact.Metadata["workers_launched"]);
            Assert.Equal(480, fact.Metadata["workers_unlaunched"]);
            Assert.Equal(8, fact.Metadata["max_parallel_workers"]);
            Assert.Equal(1.0, PgTargetScorer.ScoreBase(fact));
            Assert.Equal(0, fact.Metadata["threshold_lineage"]);

            var advice = PgTargetAdvice.Compose(PgTargetFactKeys.ParallelWorkerStarvation, new Dictionary<string, Fact> { [fact.Key] = fact });
            Assert.NotNull(advice);
            Assert.Contains("39.3%", advice!.Headline, StringComparison.Ordinal);
            Assert.Contains("480 of 1,220", advice.Headline, StringComparison.Ordinal);
            Assert.Contains("max_worker_processes", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("max_parallel_workers_per_gather", advice.Remediation, StringComparison.Ordinal);
            Assert.Contains("ALTER SYSTEM SET max_worker_processes = 14;", advice.Remediation, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Theory]
    [InlineData(8, 8)]
    [InlineData(10, 8)]
    public void OnDefaultsWhereTheParallelLimitIsNotBelowTheProcessLimit_TheAdviceRaisesBothSettings(double parallelWorkers, double workerProcesses)
    {
        /* #12134 review: 1220 planned, 740 launched on max_worker_processes 8 gives 14. With max_parallel_workers at 8 or 10 a restart that
           raised only max_worker_processes leaves max_parallel_workers as the cap, so the advice has to name both. */
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.ParallelWorkerStarvation,
            Value = 480.0 / 1220.0,
            DatabaseName = "appdb",
            Metadata =
            {
                ["workers_planned"] = 1220,
                ["workers_launched"] = 740,
                ["workers_unlaunched"] = 480,
                ["window_hours"] = 4,
                ["stats_reset_count"] = 0,
                ["max_parallel_workers"] = parallelWorkers,
                ["max_worker_processes"] = workerProcesses,
                ["max_parallel_workers_per_gather"] = 2,
            },
        };

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.ParallelWorkerStarvation, new Dictionary<string, Fact> { [fact.Key] = fact });

        Assert.NotNull(advice);
        Assert.Contains("ALTER SYSTEM SET max_worker_processes = 14;", advice!.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET max_parallel_workers = 14;", advice.Remediation, StringComparison.Ordinal);
        /* The memory check is asked for before the first command (#13627). */
        Assert.InRange(advice.Remediation.IndexOf("check memory first", StringComparison.Ordinal), 0, advice.Remediation.IndexOf("ALTER SYSTEM", StringComparison.Ordinal));
        Assert.Contains("restart", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("pg_reload_conf()", advice.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void WhenTheParallelLimitAlreadyCoversTheWantedFigure_OnlyTheProcessLimitIsRaised()
    {
        /* max_parallel_workers 64 is above the 14 wanted: raising it would change nothing, so only the restart-requiring line is given. */
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.ParallelWorkerStarvation,
            Value = 480.0 / 1220.0,
            Metadata =
            {
                ["workers_planned"] = 1220,
                ["workers_launched"] = 740,
                ["workers_unlaunched"] = 480,
                ["window_hours"] = 4,
                ["max_parallel_workers"] = 64,
                ["max_worker_processes"] = 8,
            },
        };

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.ParallelWorkerStarvation, new Dictionary<string, Fact> { [fact.Key] = fact });

        Assert.NotNull(advice);
        Assert.Contains("ALTER SYSTEM SET max_worker_processes = 14;", advice!.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM SET max_parallel_workers =", advice.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public async Task UnderEitherBar_TheFactIsMeasuredAndUngraded()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker bar test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["bars"], Prefix + "bars", "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            /* 2400 planned, 2160 launched: 240 unlaunched is over the floor of 50 but a share of 0.1 is under 0.2. */
            await PlantAsync(connection, "bars", start, "lowshare", 1, "10 * n", "9 * n", "NULL", ct);
            var low = Assert.Single(await CollectAsync(postgres, "bars", start, end), f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);
            Assert.Equal(0.1, low.Value, precision: 6);
            Assert.Equal(0.0, PgTargetScorer.ScoreBase(low));

            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["bars"], Prefix + "bars", "postgres", 18, ct);

            /* 40 planned, 20 launched: a share of 0.5 but only 20 unlaunched, under the floor of 50. */
            await PlantAsync(connection, "bars", start, "fewworkers", 1, "n / 6", "n / 12", "NULL", ct);
            var few = Assert.Single(await CollectAsync(postgres, "bars", start, end), f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);
            Assert.Equal(0.5, few.Value, precision: 6);
            Assert.Equal(0.0, PgTargetScorer.ScoreBase(few));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AResetOrAFallingCounterInTheWindow_IsLeftOutAndNeverFires()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker reset test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["resets"], Prefix + "resets", "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);
            var resetAt = "CASE WHEN n >= 100 THEN TIMESTAMP '2000-01-01 00:00:00' END";

            /* A reset where the planned counter climbs back past its old value inside one interval: 100 planned and 100 launched
               before, 1000 planned and 100 launched after. Read as a difference it is 900 planned and 0 launched. */
            await PlantAsync(connection, "resets", start, "climbed", 1, "CASE WHEN n >= 100 THEN 1000 ELSE 100 END", "100", resetAt, ct);
            /* A restart the timestamp cannot see: both counters fall and stats_reset is unchanged. */
            await PlantAsync(connection, "resets", start, "restarted", 2, "CASE WHEN n >= 100 THEN 10 ELSE 1000 END", "CASE WHEN n >= 100 THEN 5 ELSE 500 END", "NULL", ct);

            var facts = await CollectAsync(postgres, "resets", start, end);
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12239: a counter that falls with no <c>stats_reset</c> change (a restart the timestamp cannot see) is left out of the sums by the
    /// falling-counter half of the guard. The planted fall (planned -10, launched -500 in one interval) is small enough that server-wide planned
    /// stays above zero, so the <c>planned &lt;= 0</c> early return does not hide a missing guard: with it removed the sums read 730 unlaunched
    /// of 2390 planned (0.31, over both bars) and the fact fires. With it the quiet database's 0.1 share stays the measured, ungraded value.
    /// </summary>
    [Fact]
    public async Task AFallingCounterWithNoReset_IsLeftOutAndTheFactStaysUnderItsBars()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker falling counter test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["falling"], Prefix + "falling", "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            /* appdb grows normally: 2400 planned, 2160 launched over the window, 240 unlaunched, share 0.1, under both bars on its own. */
            await PlantAsync(connection, "falling", start, "appdb", 1, "10 * n", "9 * n", "NULL", ct);
            /* restarted: planned falls 1000 to 990 and launched falls 500 to 0 at n = 120, stats_reset unchanged (NULL throughout). */
            await PlantAsync(connection, "falling", start, "restarted", 2, "CASE WHEN n >= 120 THEN 990 ELSE 1000 END", "CASE WHEN n >= 120 THEN 0 ELSE 500 END", "NULL", ct);

            var fact = Assert.Single(await CollectAsync(postgres, "falling", start, end), f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);
            Assert.Equal(0.1, fact.Value, precision: 6);
            Assert.Equal(0.0, PgTargetScorer.ScoreBase(fact));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task BelowPostgreSql18TheCountersAreNull_AndGiveNoFactRatherThanAZeroOne()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker below-18 test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, Ids["below18"], Prefix + "below18", "postgres", 17, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            await PlantAsync(connection, "below18", start, "appdb", 1, "NULL", "NULL", "NULL", ct);

            var facts = await CollectAsync(postgres, "below18", start, end);
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.ParallelWorkerStarvation);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Live: on a PostgreSQL 18 test server the collector's own statement returns the two counters, and the row it builds carries
    /// them. Skipped below 18, where the columns do not exist and the collector reads NULL.</summary>
    [Fact]
    public async Task OnPostgreSql18TheCollectorWritesTheCounters()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the parallel worker collector test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);

        await using var versionCommand = new NpgsqlCommand("SHOW server_version_num", connection);
        var major = int.Parse((string)(await versionCommand.ExecuteScalarAsync(ct))!, System.Globalization.CultureInfo.InvariantCulture) / 10000;
        Assert.SkipWhen(major < 18, $"The test PostgreSQL is {major}: pg_stat_database has no parallel_workers_* columns before 18.");

        await using var command = new NpgsqlCommand(PgDatabaseStatsCollector.BuildQueryText(major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var sawRow = false;
        while (await reader.ReadAsync(ct))
        {
            if (reader.IsDBNull(0)) continue;
            sawRow = true;
            Assert.False(reader.IsDBNull(28), "parallel_workers_to_launch is NULL on PostgreSQL 18");
            Assert.False(reader.IsDBNull(29), "parallel_workers_launched is NULL on PostgreSQL 18");
            Assert.True(reader.GetInt64(28) >= reader.GetInt64(29), "launched never exceeds planned");
            Assert.True(reader.GetDateTime(30) < DateTime.UtcNow, "the server started before it answered");
        }

        Assert.True(sawRow, "pg_stat_database returned no named database");
    }

    private static async Task<IReadOnlyList<Fact>> CollectAsync(NpgsqlDataSource postgres, string name, DateTime start, DateTime end)
    {
        var collector = new PgTargetFactCollector(postgres);
        var context = new AnalysisContext
        {
            ServerId = Ids[name],
            ServerName = Prefix + name,
            TimeRangeStart = start,
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        };
        return await collector.CollectFactsAsync(context);
    }

    /// <summary>One database's minute-by-minute rows over the window (n = 0..240), shaped like the collector's: the two counters and
    /// <c>tup_returned</c> are stored on every 15th row (the collector's FillInterval) and NULL on the rows between. The three expressions are
    /// test-owned SQL over <c>n</c>. <paramref name="series"/> keeps the collection ids apart.</summary>
    private static async Task PlantAsync(
        NpgsqlConnection connection, string name, DateTime start, string? database, int series,
        string plannedExpr, string launchedExpr, string resetExpr, CancellationToken ct)
    {
        await PlantAsync(connection, name, start, database ?? "x", series, plannedExpr, launchedExpr, resetExpr, ct, nullDatabase: database is null);
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, string name, DateTime start, string database, int series,
        string plannedExpr, string launchedExpr, string resetExpr, CancellationToken ct, bool nullDatabase)
    {
        using var command = new NpgsqlCommand($@"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, tup_returned,
     parallel_workers_to_launch, parallel_workers_launched)
SELECT $1 + n + $5 * 1000, $2 + (n * interval '1 minute'), $3, $4, $6::text,
       100 * n, 0, 0, 1000 * n, 0, 0, 0, {resetExpr},
       CASE WHEN n % 15 = 0 THEN 500 * n END,
       CASE WHEN n % 15 = 0 THEN CAST({plannedExpr} AS bigint) END,
       CASE WHEN n % 15 = 0 THEN CAST({launchedExpr} AS bigint) END
FROM generate_series(0, 240) AS n", connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(Ids[name]);
        command.Parameters.AddWithValue(Prefix + name);
        command.Parameters.AddWithValue(series);
        command.Parameters.AddWithValue(nullDatabase ? DBNull.Value : database);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantConfigAsync(NpgsqlConnection connection, string name, DateTime at, string setting, string value, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Resource Usage', 'postmaster', 'integer', 'default', $6, $6, NULL, NULL, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(Ids[name]);
        command.Parameters.AddWithValue(Prefix + name);
        command.Parameters.AddWithValue(setting);
        command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = string.Join(", ", Ids.Values);
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM analysis_findings WHERE server_id IN ({ids}); " +
            $"DELETE FROM analysis_muted WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
