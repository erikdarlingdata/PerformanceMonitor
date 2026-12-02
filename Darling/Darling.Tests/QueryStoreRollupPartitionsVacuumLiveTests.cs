/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The hourly step of the day-partitioned Query Store rollups (#10222) runs <c>VACUUM</c> on the day partition that holds the clock, and adds
/// <c>ANALYZE</c> when the partition was never analyzed or the rows changed since its last ANALYZE reach its own analyze threshold. An
/// ANALYZE writes statistics and sets no all-visible bit, so the index-only scans of the closed-hours reads fetch the heap page of every row of an
/// insert-only partition until a vacuum has been through it. The day that closed is analyzed once. Every fact reads the catalogs after the step, with
/// no timing: the all-visible page count (<c>relallvisible</c> against <c>relpages</c>), the analyze count, the session's <c>lock_timeout</c> at the
/// statement and after it, and the leaf's last vacuum.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsVacuumLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup vacuum live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    /* A clock far enough in the past that every day partition the passes make ends before the database's own now(), so a vacuum that runs here
       is always later than one hour past the end of the day it vacuums. */
    private static readonly DateTime T0 = new(2026, 3, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static readonly QueryStoreRollupPartitions.RollupTable Table = QueryStoreRollupPartitions.ClutterPlan;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    /* Rows for one hour of the plan table: servers times plans, enough for the partition to span several pages. */
    private static string RowsSql(DateTime hour) =>
        $"INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen) "
        + $"SELECT s, TIMESTAMP '{Literal(hour)}', 'db', q, 1, TIMESTAMP '{Literal(hour)}', TIMESTAMP '{Literal(hour)}' FROM generate_series(1, 5) AS s CROSS JOIN generate_series(1, 400) AS q";

    private static string Literal(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task<(long Pages, long AllVisible)> PagesAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        (await CountAsync(connection, $"SELECT relpages FROM pg_class WHERE oid = '{relation}'::regclass", ct),
            await CountAsync(connection, $"SELECT relallvisible FROM pg_class WHERE oid = '{relation}'::regclass", ct));

    /* The pass the background loop runs for this one table, at a clock: the first ANALYZE of the parent, then convert, create ahead, the
       parent's ANALYZE, the current partition's step and the closed partition's, so the last two results are those two steps. */
    private static Task<IReadOnlyList<QueryStoreRollupPartitions.StepResult>> PassAsync(
        NpgsqlConnection connection, DateTime clock, QueryStoreIntervalPartitionsLiveTests.ListLogger log, CancellationToken ct) =>
        QueryStoreRollupPartitions.MaintainAsync(connection, new[] { Table }, clock, dropFloor: null, RetentionDays, log, validate: true, ct);

    /* The pass the facts below share: the table armed at T0, three hours of rows in the partition that holds the later clock, an ANALYZE of it (the
       premise: statistics, no all-visible page), and the session's own lock timeout of 7 s. */
    private static async Task<(string Leaf, DateTime Later, (long Pages, long AllVisible) Analyzed)> SeedAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitionsLiveTests.ListLogger log, CancellationToken ct)
    {
        await PassAsync(connection, T0, log, ct);
        var later = T0.AddDays(QueryStoreRollupPartitions.ArmDays);
        var leaf = Table.DayPartition(QueryStoreRollupPartitions.ArmBound(T0));
        for (var hour = 0; hour < 3; hour++)
        {
            await ExecAsync(connection, RowsSql(later.Date.AddHours(hour)), ct);
        }

        /* Autovacuum is off on the leaf, so every analyze the facts count is the step's. The session's own change counts reach the statistics
           system before the ANALYZE, which resets them: a count that arrives after it would read as a change since. */
        await ExecAsync(connection, $"ALTER TABLE {leaf} SET (autovacuum_enabled = false)", ct);
        await FlushStatsAsync(connection, ct);
        await ExecAsync(connection, $"ANALYZE {leaf}", ct);
        await FlushStatsAsync(connection, ct);
        var analyzed = await PagesAsync(connection, leaf, ct);
        Assert.True(analyzed.Pages > 1, $"the partition spans {analyzed.Pages} pages");
        Assert.Equal(0, analyzed.AllVisible);
        await ExecAsync(connection, "SET lock_timeout = '7s'", ct);
        return (leaf, later, analyzed);
    }

    /* Pending counters are flushed by this session at the end of the next statement. */
    private static async Task FlushStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
    }

    /* The ANALYZEs of the relation so far, by hand and by autovacuum. */
    private static async Task<long> AnalyzesAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        await FlushStatsAsync(connection, ct);
        return await CountAsync(
            connection, $"SELECT COALESCE(analyze_count + autoanalyze_count, 0) FROM pg_stat_user_tables WHERE relid = '{relation}'::regclass", ct);
    }

    /* The rows changed since the relation's last ANALYZE, as the statistics system counts them. */
    private static async Task<long> ChangesAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        await FlushStatsAsync(connection, ct);
        return await CountAsync(connection, $"SELECT n_mod_since_analyze FROM pg_stat_user_tables WHERE relid = '{relation}'::regclass", ct);
    }

    /* Rows that change a partition by far less than its analyze threshold: one server, a hundred statements, in an hour the seed did not fill. */
    private static string FewRowsSql(DateTime hour) =>
        $"INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen) "
        + $"SELECT 1, TIMESTAMP '{Literal(hour)}', 'db', q, 1, TIMESTAMP '{Literal(hour)}', TIMESTAMP '{Literal(hour)}' FROM generate_series(1, 100) AS q";

    /* The seeded partition holds three hours of rows (6000) and was analyzed, so its analyze threshold is 50 + 0.1 * 6000 = 650 changed rows. A
       hundred new rows are under it: the step vacuums the partition and leaves its statistics alone. */
    [Fact]
    public async Task ACurrentDaysPartitionUnderItsAnalyzeThreshold_IsVacuumedAndNotAnalyzed_SoItsPagesAreAllVisible()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (leaf, later, analyzed) = await SeedAsync(connection, log, ct);
            await ExecAsync(connection, FewRowsSql(later.Date.AddHours(5)), ct);
            Assert.Equal(100, await ChangesAsync(connection, leaf, ct));
            var analyzesBefore = await AnalyzesAsync(connection, leaf, ct);
            var results = await PassAsync(connection, later, log, ct);

            /* Every page of the partition is all-visible, which an ANALYZE does not do. This is the first assertion after the pass: the step that
               only analyzed fails here. */
            var vacuumed = await PagesAsync(connection, leaf, ct);
            Assert.True(vacuumed.Pages >= analyzed.Pages);
            Assert.Equal(vacuumed.Pages, vacuumed.AllVisible);
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM pg_stat_user_tables WHERE relid = '{leaf}'::regclass AND last_vacuum IS NOT NULL", ct));
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, results[^2].Outcome);
            Assert.Contains("vacuumed ", results[^2].Detail, StringComparison.Ordinal);
            Assert.DoesNotContain("analyzed", results[^2].Detail, StringComparison.Ordinal);
            Assert.Contains(leaf, results[^2].Detail, StringComparison.Ordinal);

            /* The statistics are the ones the seed's ANALYZE wrote: no ANALYZE ran, and the changes it did not read are still counted. */
            Assert.Equal(analyzesBefore, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(100, await ChangesAsync(connection, leaf, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* A fourth hour of rows (2000) is over the 650 changes the seeded partition's threshold allows. */
    [Fact]
    public async Task ACurrentDaysPartitionOverItsAnalyzeThreshold_IsVacuumedAndAnalyzed()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (leaf, later, analyzed) = await SeedAsync(connection, log, ct);
            await ExecAsync(connection, RowsSql(later.Date.AddHours(3)), ct);
            Assert.Equal(2000, await ChangesAsync(connection, leaf, ct));
            var analyzesBefore = await AnalyzesAsync(connection, leaf, ct);
            var results = await PassAsync(connection, later, log, ct);

            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, results[^2].Outcome);
            Assert.Contains("vacuumed and analyzed", results[^2].Detail, StringComparison.Ordinal);
            Assert.Contains(leaf, results[^2].Detail, StringComparison.Ordinal);
            Assert.Equal(analyzesBefore + 1, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(0, await ChangesAsync(connection, leaf, ct));
            var vacuumed = await PagesAsync(connection, leaf, ct);
            Assert.True(vacuumed.Pages > analyzed.Pages);
            Assert.Equal(vacuumed.Pages, vacuumed.AllVisible);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The statistics counters of the partition are cleared after its rows are in, so the catalog holds no ANALYZE for it, by hand or by autovacuum. */
    [Fact]
    public async Task ACurrentDaysPartitionThatWasNeverAnalyzed_IsVacuumedAndAnalyzed()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            await PassAsync(connection, T0, log, ct);
            var later = T0.AddDays(QueryStoreRollupPartitions.ArmDays);
            var leaf = Table.DayPartition(QueryStoreRollupPartitions.ArmBound(T0));
            await ExecAsync(connection, $"ALTER TABLE {leaf} SET (autovacuum_enabled = false)", ct);
            await ExecAsync(connection, RowsSql(later.Date.AddHours(1)), ct);
            await FlushStatsAsync(connection, ct);
            await ExecAsync(connection, $"SELECT pg_stat_reset_single_table_counters('{leaf}'::regclass)", ct);
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM pg_stat_user_tables WHERE relid = '{leaf}'::regclass AND (last_analyze IS NOT NULL OR last_autoanalyze IS NOT NULL)", ct));
            Assert.Equal(0, await AnalyzesAsync(connection, leaf, ct));

            var results = await PassAsync(connection, later, log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, results[^2].Outcome);
            Assert.Contains("vacuumed and analyzed", results[^2].Detail, StringComparison.Ordinal);
            Assert.Equal(1, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM pg_stat_user_tables WHERE relid = '{leaf}'::regclass AND last_analyze IS NOT NULL", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The threshold is the partition's own: its autovacuum_analyze_threshold and autovacuum_analyze_scale_factor when it sets them, the server's
       otherwise (the facts above). A threshold of 100000 leaves 2000 changed rows alone, and one of 10 analyzes the same 2000, which the server's
       650 would also analyze, then 100 changed rows, which the server's 650 would leave alone. */
    [Fact]
    public async Task TheAnalyzeThreshold_IsReadFromThePartitionsOwnReloptions()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (leaf, later, _) = await SeedAsync(connection, log, ct);
            await ExecAsync(connection, RowsSql(later.Date.AddHours(3)), ct);
            await ExecAsync(connection, $"ALTER TABLE {leaf} SET (autovacuum_analyze_threshold = 100000, autovacuum_analyze_scale_factor = 0)", ct);
            Assert.Equal(2000, await ChangesAsync(connection, leaf, ct));
            var analyzesBefore = await AnalyzesAsync(connection, leaf, ct);

            var high = await PassAsync(connection, later, log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, high[^2].Outcome);
            Assert.DoesNotContain("analyzed", high[^2].Detail, StringComparison.Ordinal);
            Assert.Equal(analyzesBefore, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(2000, await ChangesAsync(connection, leaf, ct));

            await ExecAsync(connection, $"ALTER TABLE {leaf} SET (autovacuum_analyze_threshold = 10, autovacuum_analyze_scale_factor = 0)", ct);
            var low = await PassAsync(connection, later, log, ct);
            Assert.Contains("vacuumed and analyzed", low[^2].Detail, StringComparison.Ordinal);
            Assert.Equal(analyzesBefore + 1, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(0, await ChangesAsync(connection, leaf, ct));

            await ExecAsync(connection, FewRowsSql(later.Date.AddHours(6)), ct);
            Assert.Equal(100, await ChangesAsync(connection, leaf, ct));
            var few = await PassAsync(connection, later, log, ct);
            Assert.Contains("vacuumed and analyzed", few[^2].Detail, StringComparison.Ordinal);
            Assert.Equal(analyzesBefore + 2, await AnalyzesAsync(connection, leaf, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The day that closed is analyzed once. The clock runs ten years ahead of the database's, so a vacuum by the database's own clock is always
       earlier than one hour past the day's end: the closed day's vacuum stays due, which is the state of the pass after midnight and the one after
       it (a vacuum at the first pass is before the hour is out). The passes are the step calls of the background pass in its order, with no
       parent ANALYZE: before PostgreSQL 18 that one recurses into every partition and is a daily step of its own. Autovacuum is off on the leaf. */
    [Fact]
    public async Task TheDayThatClosed_IsAnalyzedOnce_ByTheClosedDaysVacuum_AndTheChangedPartitionStepLeavesItAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var ahead = new DateTime(2036, 3, 10, 10, 30, 0, DateTimeKind.Unspecified);
            await PassAsync(connection, ahead, log, ct);
            var day = QueryStoreRollupPartitions.ArmBound(ahead);
            var leaf = Table.DayPartition(day);
            var interval = Table.AsIntervalTable(RetentionDays);
            await ExecAsync(connection, $"ALTER TABLE {leaf} SET (autovacuum_enabled = false)", ct);
            for (var hour = 0; hour < 22; hour++)
            {
                await ExecAsync(connection, RowsSql(day.AddHours(hour)), ct);
            }

            /* The last pass of the day vacuums and analyzes the partition that holds the clock (the changes since its last ANALYZE are over its
               threshold). Its last hours land after it. */
            var started = await AnalyzesAsync(connection, leaf, ct);
            var hourly = await QueryStoreIntervalPartitions.VacuumCurrentPartitionAsync(connection, interval, day.AddHours(22).AddMinutes(30), log, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, hourly.Outcome);
            var baseline = await AnalyzesAsync(connection, leaf, ct);
            Assert.Equal(started + 1, baseline);
            await ExecAsync(connection, RowsSql(day.AddHours(22)), ct);
            Assert.Equal(2000, await ChangesAsync(connection, leaf, ct));

            /* The pass a minute after midnight: the hour is not out, so the closed day's step vacuums the partition and leaves its statistics for
               the pass that ends the wait, and the changed-partition step leaves it to that step. */
            var firstPass = day.AddDays(1).AddMinutes(1);
            Assert.Equal(0, await QueryStoreIntervalPartitions.AnalyzeChangedLeavesAsync(connection, interval, firstPass, log, ct));
            var first = await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, firstPass, log, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, first.Outcome);
            Assert.DoesNotContain("analyzed", first.Detail, StringComparison.Ordinal);
            Assert.Equal(baseline, await AnalyzesAsync(connection, leaf, ct));

            /* The last hour's rows land, and the pass after the hour is out analyzes the partition once, with them. */
            await ExecAsync(connection, RowsSql(day.AddHours(23)), ct);
            Assert.Equal(4000, await ChangesAsync(connection, leaf, ct));
            var secondPass = day.AddDays(1).AddHours(1).AddMinutes(1);
            Assert.Equal(0, await QueryStoreIntervalPartitions.AnalyzeChangedLeavesAsync(connection, interval, secondPass, log, ct));
            var second = await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, secondPass, log, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, second.Outcome);
            Assert.Contains("vacuumed and analyzed", second.Detail, StringComparison.Ordinal);
            Assert.Equal(baseline + 1, await AnalyzesAsync(connection, leaf, ct));
            Assert.Equal(0, await ChangesAsync(connection, leaf, ct));

            /* Nothing changed since: the next pass analyzes nothing, by either step. */
            var thirdPass = day.AddDays(1).AddHours(2).AddMinutes(1);
            Assert.Equal(0, await QueryStoreIntervalPartitions.AnalyzeChangedLeavesAsync(connection, interval, thirdPass, log, ct));
            var third = await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, thirdPass, log, ct);
            Assert.DoesNotContain("analyzed", third.Detail, StringComparison.Ordinal);
            Assert.Equal(baseline + 1, await AnalyzesAsync(connection, leaf, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheVacuumRunsOutsideATransactionBlock_UnderTheStepsLockTimeoutAndNotTheSessions()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (_, later, _) = await SeedAsync(connection, log, ct);

            /* At the statement the session is in no transaction block (a SAVEPOINT outside one is the error 25P01 and inside one it succeeds) and
               the lock timeout is the step's, in milliseconds, not the session's 7 s. The seam runs just before the VACUUM statement. */
            var seamRuns = 0;
            var atStatement = (OutsideTransaction: false, LockTimeout: string.Empty);
            QueryStoreIntervalPartitions.BeforeVacuumSeam.Value = async token =>
            {
                seamRuns++;
                var lockTimeout = await TextAsync(connection, "SELECT current_setting('lock_timeout')", ct);
                var outside = false;
                try
                {
                    await ExecAsync(connection, "SAVEPOINT vacuum_seam_probe", token);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.NoActiveSqlTransaction)
                {
                    outside = true;
                }

                atStatement = (outside, lockTimeout);
            };

            try
            {
                await PassAsync(connection, later, log, ct);
            }
            finally
            {
                QueryStoreIntervalPartitions.BeforeVacuumSeam.Value = null;
            }

            Assert.Equal(1, seamRuns);
            Assert.True(atStatement.OutsideTransaction, "the VACUUM runs outside a transaction block");
            Assert.NotEqual("7s", atStatement.LockTimeout);
            Assert.EndsWith("ms", atStatement.LockTimeout, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheSessionsLockTimeoutIsPutBack_AfterTheVacuumStep()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (_, later, _) = await SeedAsync(connection, log, ct);
            var results = await PassAsync(connection, later, log, ct);

            /* The session's own 7 s is back, read straight after the pass, before anything else is asserted. */
            Assert.Equal("7s", await TextAsync(connection, "SHOW lock_timeout", ct));
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, results[^2].Outcome);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* A partition held under ACCESS EXCLUSIVE (a DROP, a TRUNCATE or a rewrite in flight) blocks the catalog read of the partitions that every
       hourly step starts with. The step's own bound covers that read, so the step ends as RetryLater with a lock timeout, not as a refused step
       that waited out the session's lock timeout. The session has no lock timeout here (0), so the step's bound is the only thing that ends the
       wait: a read that is not bounded waits out the command's own 60 s deadline and the step fails. The step is called directly, so no other
       step of the pass waits on the held partition. */
    [Fact]
    public async Task APartitionHeldUnderAccessExclusive_MakesTheCurrentDaysVacuumStepARetryLater_NotRefused()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var (leaf, later, _) = await SeedAsync(connection, log, ct);
            await ExecAsync(connection, "SET lock_timeout = 0", ct);
            var interval = Table.AsIntervalTable(RetentionDays);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await ExecAsync(holder, $"LOCK TABLE {leaf} IN ACCESS EXCLUSIVE MODE", ct);
            var blocked = await QueryStoreIntervalPartitions.VacuumCurrentPartitionAsync(connection, interval, later, log, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, blocked.Outcome);
            Assert.Contains("lock timeout", blocked.Detail, StringComparison.Ordinal);
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM pg_stat_user_tables WHERE relid = '{leaf}'::regclass AND last_vacuum IS NOT NULL", ct));

            await hold.RollbackAsync(ct);
            Assert.Equal(
                QueryStoreIntervalPartitions.StepOutcome.Done,
                (await QueryStoreIntervalPartitions.VacuumCurrentPartitionAsync(connection, interval, later, log, ct)).Outcome);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADayHeldUnderAccessExclusive_MakesTheClosedDaysVacuumStepARetryLater_NotRefused()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            await PassAsync(connection, T0, log, ct);
            var day = QueryStoreRollupPartitions.ArmBound(T0);
            var leaf = Table.DayPartition(day);
            await ExecAsync(connection, RowsSql(day.AddHours(5)), ct);
            await ExecAsync(connection, "SET lock_timeout = 0", ct);
            var interval = Table.AsIntervalTable(RetentionDays);

            /* The first pass of the next day asks for the day that closed; the day is held, so the step ends as a lock timeout. */
            var morning = day.AddDays(1).AddMinutes(20);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await ExecAsync(holder, $"LOCK TABLE {leaf} IN ACCESS EXCLUSIVE MODE", ct);
            var blocked = await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, morning, log, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, blocked.Outcome);
            Assert.Contains("lock timeout", blocked.Detail, StringComparison.Ordinal);

            await hold.RollbackAsync(ct);
            Assert.Equal(
                QueryStoreIntervalPartitions.StepOutcome.Done,
                (await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, morning, log, ct)).Outcome);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AVacuumThatCannotGetItsLockOnThePartition_IsARetryLater_AndTheSessionsLockTimeoutIsPutBack()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            await PassAsync(connection, T0, log, ct);
            var later = T0.AddDays(QueryStoreRollupPartitions.ArmDays);
            var leaf = Table.DayPartition(QueryStoreRollupPartitions.ArmBound(T0));
            await ExecAsync(connection, RowsSql(later.Date.AddHours(1)), ct);
            await ExecAsync(connection, "SET lock_timeout = '7s'", ct);

            /* Another session holds the lock a vacuum or an auto-analyze holds on the partition: the statement's lock wait ends at the step's own
               timeout, not at the session's. (A stronger lock would block the catalog reads of the step too, before the statement.) */
            await using var hold = await holder.BeginTransactionAsync(ct);
            await ExecAsync(holder, $"LOCK TABLE {leaf} IN SHARE UPDATE EXCLUSIVE MODE", ct);
            var results = await PassAsync(connection, later, log, ct);
            Assert.True(
                results[^2].Outcome == QueryStoreRollupPartitions.StepOutcome.RetryLater,
                $"{results[^2].Outcome}: {results[^2].Detail} | {string.Join(" | ", log.Lines.Where(l => l.Level >= Microsoft.Extensions.Logging.LogLevel.Warning).Select(l => l.Message))}");
            Assert.Contains("lock timeout", results[^2].Detail, StringComparison.Ordinal);
            Assert.Equal("7s", await TextAsync(connection, "SHOW lock_timeout", ct));
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM pg_stat_user_tables WHERE relid = '{leaf}'::regclass AND last_vacuum IS NOT NULL", ct));

            /* The next pass, once the lock is gone, vacuums it. */
            await hold.RollbackAsync(ct);
            var next = await PassAsync(connection, later, log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next[^2].Outcome);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDayThatClosed_GetsOneMoreVacuumForItsLastHour_UntilAVacuumHasRunAnHourPastItsEnd()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            await PassAsync(connection, T0, log, ct);
            var day = QueryStoreRollupPartitions.ArmBound(T0);
            var leaf = Table.DayPartition(day);
            var during = day.AddHours(22).AddMinutes(30);
            for (var hour = 0; hour < 23; hour++)
            {
                await ExecAsync(connection, RowsSql(day.AddHours(hour)), ct);
            }

            /* The pass of the day's last hours vacuums the partition (it holds the clock). Then its last hour's rows arrive, after the day changed in
               the field: they land on pages no vacuum has been through. */
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await PassAsync(connection, during, log, ct))[^2].Outcome);
            await ExecAsync(connection, RowsSql(day.AddHours(23)), ct);
            var before = await PagesAsync(connection, leaf, ct);

            /* The first pass of the next day vacuums the day that closed, once the database's own clock is past one hour after its end. The counters
               are cleared first: the vacuum above ran at the database's now(), which is not on the test's clock. */
            await ExecAsync(connection, $"SELECT pg_stat_reset_single_table_counters('{leaf}'::regclass)", ct);
            var morning = day.AddDays(1).AddMinutes(20);
            var boundary = await PassAsync(connection, morning, log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, boundary[^1].Outcome);
            Assert.Contains("vacuumed and analyzed", boundary[^1].Detail, StringComparison.Ordinal);
            Assert.Contains(leaf, boundary[^1].Detail, StringComparison.Ordinal);
            var after = await PagesAsync(connection, leaf, ct);
            Assert.True(after.Pages >= before.Pages);
            Assert.Equal(after.Pages, after.AllVisible);

            /* The next pass finds a vacuum later than one hour past the day's end, and leaves the partition alone. */
            var later = await PassAsync(connection, day.AddDays(1).AddHours(1).AddMinutes(20), log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, later[^1].Outcome);
            Assert.Contains("vacuumed after its day ended", later[^1].Detail, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
