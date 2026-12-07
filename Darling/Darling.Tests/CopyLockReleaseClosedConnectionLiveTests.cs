/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10645: a corrected daily copy lock release that fails closes the session, and the release's exception is what the refresh throws.
/// The two callers that kept using the connection afterwards (the <c>--backfill-rollups</c> verb and the partial-daily heal) stop at
/// the failure and report it, not "Connection is not open". The release fails here because a function named
/// <c>public.pg_advisory_unlock</c> shadows the catalog's for a session whose search path names <c>public</c> first.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class CopyLockReleaseClosedConnectionLiveTests
{
    private const string FailingUnlockSql =
        "CREATE FUNCTION public.pg_advisory_unlock(bigint) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the release failed'; END $$";

    private const int ServerId = -1064501;
    private const string ServerName = "copy-lock-release";

    private static readonly DateTime D0 = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// The verb's slice for the corrected daily completes, its release fails and the session closes. The verb ends with its INCOMPLETE
    /// report naming the release's message and exits 1. Before this the floor read and the probe ran on the closed connection and the
    /// verb ended in "Connection is not open".
    /// </summary>
    [Fact]
    public async Task BackfillRollupsVerb_WhenTheCopyLockReleaseFails_ReportsIncompleteWithTheReleasesMessage_AndExits1()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10645 verb test.");
        Assert.SkipUnless(OperatingSystem.IsWindows(), "--backfill-rollups is Windows-only (DPAPI store credential in managed mode).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        var configPath = Path.Combine(Path.GetTempPath(), $"darling-10645-verb-{Guid.NewGuid():N}.json");
        try
        {
            await using (var setup = new NpgsqlConnection(scratch.ConnectionString))
            {
                await setup.OpenAsync(ct);
                await PgMigrations.MigrateAsync(setup, ct);
                var timescale = await TimescaleSupport.TryEnableAsync(setup, null, ct);
                Assert.SkipWhen(!timescale, "The live #10645 verb test needs TimescaleDB.");
                await TimescaleSupport.ConvertToHypertablesAsync(setup, null, ct);
                await TimescaleSupport.EnsureContinuousAggregatesAsync(setup, null, ct);
                await ExecAsync(setup, "SELECT _timescaledb_functions.stop_background_workers()", ct);
                await ExecAsync(setup, FailingUnlockSql, ct);

                /* One raw row an hour over three days, so every rollup is empty and the verb has slices to run. */
                var now = LiveClock.AnchoredEndNotAfterNow();
                await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
SELECT
    n, $1::timestamp - (n * INTERVAL '1 hour'), 1, 'SQL01', 'ReleaseDb', 'dbo.ReleaseProc', '0xABCD',
    7, 9, 'Regular', 'PRIMARY',
    100000 - n, $1::timestamp - (n * INTERVAL '1 hour'), $1::timestamp - (n * INTERVAL '1 hour'),
    10, 1000, 500, 900, 400
FROM generate_series(1, 72) AS n", setup);
                seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
                await seed.ExecuteNonQueryAsync(ct);
            }

            /* The verb's own connection names public first, so its release finds the failing function. */
            var verbConnectionString = scratch.ConnectionString + ";Search Path=public,pg_catalog";
            await File.WriteAllTextAsync(
                configPath,
                $$"""{"postgres":{"managed":false,"connectionString":{{System.Text.Json.JsonSerializer.Serialize(verbConnectionString)}}},"servers":[]}""",
                ct);

            var output = new StringWriter();
            var error = new StringWriter();
            var exit = await DarlingCliCommands.BackfillRollupsAsync(configPath, dryRun: false, output, error, ct, freeSpaceBytes: 200L * 1024 * 1024 * 1024);

            var report = error.ToString();
            Assert.True(exit == 1, $"the verb must exit 1.\nSTDOUT:\n{output}\nSTDERR:\n{report}");
            Assert.Contains("INCOMPLETE", report, StringComparison.Ordinal);
            Assert.Contains(TimescaleSupport.QueryStoreStatsCorrectedDailyView, report[report.IndexOf("INCOMPLETE", StringComparison.Ordinal)..], StringComparison.Ordinal);
            Assert.Contains("the release failed", report[report.IndexOf("INCOMPLETE", StringComparison.Ordinal)..], StringComparison.Ordinal);
            Assert.DoesNotContain("Connection is not open", report + output, StringComparison.Ordinal);
            Assert.DoesNotContain("DONE.", output.ToString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            if (File.Exists(configPath))
            {
                File.Delete(configPath);
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The heal's rebuild of a partial day of the corrected daily completes and its release fails, which closes the session. The heal
    /// stops there with the release's failure code. It does not read the marker of the daily queued after it, which on the closed
    /// connection threw "Connection is not open" out of the run and lost the code.
    /// </summary>
    [Fact]
    public async Task ThePartialDailyHeal_WhenTheCopyLockReleaseFails_StopsWithTheReleasesCode_AndReadsNoLaterMarker()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10645 heal test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var connection = await dataSource.OpenConnectionAsync(ct);
            var (_, daily, _, _) = await SeedPartialDayAsync(connection, ct);

            /* From here this session's unlock fails. The lock take is the catalog's, so the release is what raises. */
            await ExecAsync(connection, FailingUnlockSql, ct);
            await ExecAsync(connection, "SET search_path = public, pg_catalog", ct);

            var order = TimescaleSupport.PartialDailyHealOrder().Select(p => p.Daily).ToList();
            var position = order.IndexOf(daily);
            Assert.True(position >= 0 && position < order.Count - 1, "the corrected daily must have a daily queued after it");

            var summary = await PartialDailyHeal.RunAsync(connection, null, D0.AddDays(12), ct, dataSource);

            Assert.Equal(System.Data.ConnectionState.Closed, connection.State);
            Assert.Equal(1, summary.Failures);
            Assert.Equal("P0001", summary.FailureCode);
            Assert.Equal(position + 1, summary.DailiesChecked);

            await using var other = await dataSource.OpenConnectionAsync(ct);
            await TestWait.UntilAsync(
                async () =>
                {
                    await using var take = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", other);
                    take.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                    return await take.ExecuteScalarAsync(ct) is true;
                },
                "the copy lock to be free for another session after the failed release",
                TimeSpan.FromSeconds(5), ct);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The service's hole repair runs the partial-daily heal and then the daily-child hole repair (#6070) on one connection. The heal's
    /// rebuild of the corrected daily completes, its copy-lock release fails and the session closes. The #6070 repair is skipped with ONE
    /// WARNING that names the closed session, so the start does not log it as "could not run" with an InvalidOperationException
    /// ("Connection is not open"), which names the wrong cause. Driven through the worker's own hole-repair method.
    /// </summary>
    [Fact]
    public async Task TheHoleRepair_WhenTheHealsCopyLockReleaseClosesTheSession_SkipsTheDailyChildRepair_NamingTheClosedSession()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10645 hole repair test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var setup = new NpgsqlConnection(scratch.ConnectionString))
            {
                await setup.OpenAsync(ct);
                await SeedPartialDayAsync(setup, ct);
                await ExecAsync(setup, FailingUnlockSql, ct);
            }

            /* The repair's own connection names public first, so its release finds the failing function. The seed above ran on the default
               search path, where the catalog's function wins. */
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString + ";Search Path=public,pg_catalog");

            var logger = new CapturingTestLogger();
            var worker = (DarlingWorker)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(DarlingWorker));
            typeof(DarlingWorker).GetField("_logger", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(worker, new WorkerLogger(logger));
            var repair = (Task)typeof(DarlingWorker).GetMethod("RunMaterializationHoleRepairAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .Invoke(worker, new object[] { dataSource, ct })!;
            await repair;

            var lines = logger.Joined;
            Assert.True(
                logger.Lines.Count(l => l.StartsWith("Warning: Daily-child hole repair (#6070) did not run on this start because the session closed", StringComparison.Ordinal)) == 1,
                "the skip must be logged once, at Warning. Lines: " + lines);
            Assert.DoesNotContain("Daily-child hole repair (#6070) could not run", lines, StringComparison.Ordinal);
            Assert.DoesNotContain("InvalidOperationException", lines, StringComparison.Ordinal);
            Assert.DoesNotContain("Connection is not open", lines, StringComparison.Ordinal);
            Assert.DoesNotContain("Daily-child hole repair (#6070): ", lines, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10807: a daily's marker write ends the writing session, as a store failover would. The trigger fires on the first marker the heal
    /// writes, which belongs to a daily ahead of the corrected daily in the heal order (the walk ends there, DailiesChecked is 1). Only the corrected daily takes the copy lock, so no lock is taken and no release runs at all.
    /// The heal therefore reports no release failure.
    /// </summary>
    private const string KillSessionOnMarkerWriteSql = @"
CREATE FUNCTION public.end_marker_session() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_terminate_backend(pg_backend_pid());
    PERFORM pg_sleep(30);
    RETURN NEW;
END $$;
CREATE TRIGGER end_marker_session BEFORE INSERT OR UPDATE ON collect.collector_state
FOR EACH ROW WHEN (NEW.collector_name = 'partial_daily_heal') EXECUTE FUNCTION public.end_marker_session()";

    /// <summary>
    /// #10807: a daily completes and its marker write fails because the session closed. The heal counts the failure and ends the walk.
    /// Before this the next daily's marker read threw "Connection is not open" out of the run, which lost the summary.
    /// </summary>
    [Fact]
    public async Task ThePartialDailyHeal_WhenTheMarkerWriteFailsOnAClosedSession_EndsTheWalk_WithNoSecondException()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10807 marker test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var connection = await dataSource.OpenConnectionAsync(ct);
            await SeedPartialDayAsync(connection, ct);
            await ExecAsync(connection, KillSessionOnMarkerWriteSql, ct);

            var order = TimescaleSupport.PartialDailyHealOrder().Select(p => p.Daily).ToList();
            Assert.True(order.Count > 1, "the heal must have a daily queued after the first");

            var summary = await PartialDailyHeal.RunAsync(connection, null, D0.AddDays(12), ct, dataSource);

            Assert.Equal(System.Data.ConnectionState.Closed, connection.State);
            Assert.Equal(1, summary.Failures);
            Assert.Equal(1, summary.DailiesChecked);
            Assert.False(summary.CopyLockReleaseClosedSession);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10807: the session closes under the heal's marker write, which is not its copy-lock release. The #6070 repair is still skipped,
    /// and the line says the session is no longer open. It does not name the copy-lock release (#10645), which did not close it.
    /// </summary>
    [Fact]
    public async Task TheHoleRepair_WhenTheSessionClosesForAnotherReason_SkipsTheDailyChildRepair_WithTheGenericCause()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10807 hole repair test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var setup = new NpgsqlConnection(scratch.ConnectionString))
            {
                await setup.OpenAsync(ct);
                await SeedPartialDayAsync(setup, ct);
                await ExecAsync(setup, KillSessionOnMarkerWriteSql, ct);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

            var logger = new CapturingTestLogger();
            var worker = (DarlingWorker)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(DarlingWorker));
            typeof(DarlingWorker).GetField("_logger", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(worker, new WorkerLogger(logger));
            var repair = (Task)typeof(DarlingWorker).GetMethod("RunMaterializationHoleRepairAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .Invoke(worker, new object[] { dataSource, ct })!;
            await repair;

            var lines = logger.Joined;
            var skip = logger.Lines.Where(l => l.StartsWith("Warning: Daily-child hole repair (#6070) did not run on this start", StringComparison.Ordinal)).ToList();
            Assert.True(skip.Count == 1, "the skip must be logged once, at Warning. Lines: " + lines);
            Assert.Contains("the store session is no longer open", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("copy-lock", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("#10645", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("Partial-daily heal (#4716) could not run", lines, StringComparison.Ordinal);
            Assert.DoesNotContain("Connection is not open", lines, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10824: a session ended under the corrected daily's own rebuild (a failover, a 57P01, a network cut), which is not a failed copy-lock
    /// release. The rebuild's insert into the daily's materialization table ends the writing session, so the refresh throws with the
    /// session closed, and its release then finds no open session. The #6070 repair is skipped with the line that says the store session
    /// is no longer open. Before this the release ran its unlock on the closed session, raised "Connection is not open" and told the worker
    /// a copy-lock release closed it, so the line named #10645.
    /// </summary>
    [Fact]
    public async Task TheHoleRepair_WhenTheSessionEndsUnderTheCorrectedDailysRebuild_SkipsTheDailyChildRepair_WithTheGenericCause()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10824 hole repair test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (var setup = await dataSource.OpenConnectionAsync(ct))
            {
                var (_, daily, _, _) = await SeedPartialDayAsync(setup, ct);

                await using var find = new NpgsqlCommand(
                    "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_name = $1",
                    setup);
                find.Parameters.AddWithValue(daily);
                var materialization = (string?)await find.ExecuteScalarAsync(ct);
                Assert.False(string.IsNullOrEmpty(materialization), "the corrected daily must have a materialization table");

                await ExecAsync(setup, @"
CREATE FUNCTION public.end_rebuild_session() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_terminate_backend(pg_backend_pid());
    PERFORM pg_sleep(30);
    RETURN NEW;
END $$;
CREATE TRIGGER end_rebuild_session BEFORE INSERT ON " + materialization + @"
FOR EACH ROW EXECUTE FUNCTION public.end_rebuild_session()", ct);
            }

            var logger = new CapturingTestLogger();
            var worker = (DarlingWorker)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(DarlingWorker));
            typeof(DarlingWorker).GetField("_logger", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(worker, new WorkerLogger(logger));
            var repair = (Task)typeof(DarlingWorker).GetMethod("RunMaterializationHoleRepairAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .Invoke(worker, new object[] { dataSource, ct })!;
            await repair;

            var lines = logger.Joined;
            var skip = logger.Lines.Where(l => l.StartsWith("Warning: Daily-child hole repair (#6070) did not run on this start", StringComparison.Ordinal)).ToList();
            Assert.True(skip.Count == 1, "the skip must be logged once, at Warning. Lines: " + lines);
            Assert.Contains("the store session is no longer open", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("copy-lock", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("#10645", skip[0], StringComparison.Ordinal);
            Assert.DoesNotContain("Daily-child hole repair (#6070) could not run", lines, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The worker's typed logger over a <see cref="CapturingTestLogger"/>.</summary>
    private sealed class WorkerLogger(CapturingTestLogger inner) : Microsoft.Extensions.Logging.ILogger<DarlingWorker>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => inner.Log(logLevel, eventId, state, exception, formatter);
    }

    /// <summary>
    /// A migrated store with five whole days of raw (one row an hour) built into the hourly and corrected daily rollups, then the last
    /// hour of D2 landing with only the hourly source refreshed, so D2 of the corrected daily is short: the day the heal exists for.
    /// </summary>
    private static async Task<(string Interval, string Daily, DateTime D2, DateTime D5)> SeedPartialDayAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescale = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescale, "The live #10645 heal tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var interval = TimescaleSupport.QueryStoreStatsIntervalHourlyView;
        var daily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
        var d2 = D0.AddDays(2);
        var d5 = D0.AddDays(5);

        /* Five whole days of raw, one row an hour, but D2 without its last hour. Both rollups are built over all of it. */
        var collectionId = 1L;
        foreach (var day in new[] { D0, D0.AddDays(1), D0.AddDays(3), D0.AddDays(4) })
        {
            await InsertAsync(connection, day, 0, 23, collectionId, ct);
            collectionId += 100_000;
        }

        await InsertAsync(connection, d2, 0, 22, collectionId, ct);
        await RefreshAsync(connection, interval, D0, d5, ct);
        await RefreshAsync(connection, daily, D0, d5, ct);

        /* The defect the heal exists for: the last hour of D2 lands and only the source is refreshed, so D2 of the daily is short. */
        await InsertAsync(connection, d2, 23, 23, collectionId + 50_000, ct);
        await RefreshAsync(connection, interval, d2, d2.AddDays(1), ct);

        return (interval, daily, d2, d5);
    }

    /// <summary>Raw rows for hours <paramref name="fromHour"/> to <paramref name="toHour"/> of <paramref name="day"/>: one row an hour, each in its own runtime interval.</summary>
    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime day, int fromHour, int toHour, long collectionIdBase, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT $4::bigint + h, $1::timestamp + (h * interval '1 hour') + interval '10 minutes', $2::int, $3::text, 'ReleaseDb', 100, 1000,
    'Regular', $1::timestamp, 'mod', md5('release'), 10, 500, 300, 900, 700, 'PRIMARY', 9000 + h, $1::timestamp + (h * interval '1 hour')
FROM generate_series($5::int, $6::int) AS h", connection);
        seed.Parameters.AddWithValue(day);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        seed.Parameters.AddWithValue(collectionIdBase);
        seed.Parameters.AddWithValue(fromHour);
        seed.Parameters.AddWithValue(toHour);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
