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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The upkeep of the day-partitioned Query Store rollups (#10222) under the conditions that break it in the field: an older build writing into a
/// table that has not finished converting, two passes over one table at once (the hourly tick and the background loop), a retention delete that meets
/// the drop of the legacy table, a day that DEFAULT holds rows for, and a legacy table that holds a row at or after its bound. Every race is held by
/// a lock the test takes, and every wait ends on a state the test reads from the catalogs, so no test depends on timing.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsHardeningLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup upkeep hardening live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    /* The query of docs/darling/admin.md under V330: for each table that has not finished converting it returns the statement that drops the CHECK
       an older build's insert at or after S would meet. */
    private const string RollbackStatementsSql =
        "SELECT format('ALTER TABLE collect.%I DROP CONSTRAINT IF EXISTS %I;', c.relname, 'ck_' || c.relname || '_before') FROM pg_class AS c "
        + "WHERE c.relnamespace = 'collect'::regnamespace AND c.relname ~ '^(query_store_compose_(stamp|fleet)|query_store_(top|hash)_hourly|query_store_clutter_(plan|collections)_hourly|query_heatmap_hourly|query_stats_host_hourly)_legacy$' "
        + "AND pg_get_expr(c.relpartbound, c.oid) LIKE '%MAXVALUE%' ORDER BY c.relname";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static string InsertSql(QueryStoreRollupPartitions.RollupTable table, DateTime at) => QueryStoreRollupPartitionsLiveTests.InsertSql(table, at);

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static NpgsqlCommand UpkeepLockCommand(NpgsqlConnection connection, string sql, QueryStoreRollupPartitions.RollupTable table, int lockClass, NpgsqlTransaction? transaction = null)
    {
        var command = new NpgsqlCommand(sql, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = lockClass });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = table.Parent });
        return command;
    }

    private static async Task<bool> TryUpkeepLockAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct)
    {
        await using var command = UpkeepLockCommand(connection, QueryStoreRollupPartitions.TryUpkeepLockSql, table, QueryStoreRollupPartitions.UpkeepLockClass);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ReleaseUpkeepLockAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct)
    {
        await using var command = UpkeepLockCommand(connection, QueryStoreRollupPartitions.ReleaseUpkeepLockSql, table, QueryStoreRollupPartitions.UpkeepLockClass);
        Assert.True((bool)(await command.ExecuteScalarAsync(ct))!, "the session held the upkeep lock");
    }

    /* Waits until the backend <paramref name="pid"/> waits on a lock, the state a held race needs before the holder lets go. */
    private static async Task WaitUntilBlockedAsync(NpgsqlConnection observer, int pid, CancellationToken ct)
    {
        for (var attempt = 0; attempt < 160; attempt++)
        {
            if (await CountAsync(observer, $"SELECT count(*) FROM pg_locks WHERE pid = {pid.ToString(CultureInfo.InvariantCulture)} AND NOT granted", ct) > 0)
            {
                return;
            }

            await Task.Delay(25, ct);
        }

        Assert.Fail($"backend {pid} never waited on a lock");
    }

    /* The table's own storage parameters as name=value pairs, sorted. */
    private static async Task<string[]> StorageOptionsAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        var pairs = new List<string>();
        await using var command = new NpgsqlCommand(
            $"SELECT option_name || '=' || option_value FROM pg_options_to_table((SELECT c.reloptions FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')))", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            pairs.Add(reader.GetString(0));
        }

        pairs.Sort(StringComparer.Ordinal);
        return pairs.ToArray();
    }

    private static string[] ExpectedOptions(QueryStoreRollupPartitions.RollupTable table) =>
        string.IsNullOrEmpty(table.DayStorageOptions)
            ? []
            : table.DayStorageOptions.Split(',').Select(part => part.Split('=')).Select(kv => kv[0].Trim() + "=" + kv[1].Trim()).Order(StringComparer.Ordinal).ToArray();

    private static string Unqualified(string relation) => relation[(relation.IndexOf('.', StringComparison.Ordinal) + 1)..];

    [Fact]
    public async Task AnOlderBuildsInsertAtS_IsRefusedWhileTheBoundIsArmed_AndLandsOnceTheRollbackStepDropsTheChecks()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var s = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* This build's tick armed the bound and has not promoted the table: the legacy table still takes every time, under a CHECK below S. */
                var armed = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, armed.Outcome);
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(state.LegacyUnbounded);
                Assert.Equal(s, state.CheckBound);

                /* An older build, rolled back to, writes through the parent and never promotes or arms again: its insert before S lands, and its insert at S is refused. */
                await ExecAsync(connection, InsertSql(table, s.AddHours(-1)), ct);
                var refused = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, InsertSql(table, s), ct));
                Assert.Equal(PostgresErrorCodes.CheckViolation, refused.SqlState);
            }

            /* The rollback step of the admin guide: its query names one statement for each of the eight tables, and running them drops the checks. */
            var statements = new List<string>();
            await using (var command = new NpgsqlCommand(RollbackStatementsSql, connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    statements.Add(reader.GetString(0));
                }
            }

            Assert.Equal(QueryStoreRollupPartitions.All.Count, statements.Count);
            foreach (var statement in statements)
            {
                await ExecAsync(connection, statement, ct);
            }

            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).CheckPresent);
                await ExecAsync(connection, InsertSql(table, s), ct);
                Assert.Equal(2L, await CountAsync(connection, $"SELECT count(*) FROM {table.Legacy}", ct));
            }

            /* The guide says this build arms the bound again: the next pass of this build does, with a later S that the rows at S stay below. */
            var later = T0.AddDays(1);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var again = await QueryStoreRollupPartitions.ConvertAsync(connection, table, later, validate: false, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, again.Outcome);
                Assert.Equal(QueryStoreRollupPartitions.ArmBound(later), (await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).CheckBound);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheUpkeepOfATable_IsSkippedWhileAnotherSessionHoldsItsLock_ReleasesItAfterAPass_AndRunsOnceTheHolderLetsGo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var held = QueryStoreRollupPartitions.Stamp;
            var free = QueryStoreRollupPartitions.Fleet;
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

            /* The other pass (the tick, the loop of a second service) is inside its steps of the stamp table. */
            Assert.True(await TryUpkeepLockAsync(holder, held, ct));
            var skipped = await QueryStoreRollupPartitions.MaintainAsync(connection, new[] { held, free }, T0, dropFloor: null, RetentionDays, log, validate: true, ct);

            /* The first ANALYZE of each parent runs first and takes no upkeep lock (one result each). The held table then has one result and nothing else ran
               on it. The free table ran its four steps and is promoted. */
            Assert.Equal(2 + 1 + 4, skipped.Count);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, skipped[2].Outcome);
            Assert.Contains("another pass", skipped[2].Detail, StringComparison.Ordinal);
            Assert.True(log.Has(LogLevel.Information, "another pass holds its upkeep"));
            Assert.DoesNotContain(log.Lines, line => line.Level >= LogLevel.Warning);
            var heldState = await QueryStoreRollupPartitions.ReadStateAsync(connection, held, ct);
            Assert.False(heldState.CheckPresent);
            Assert.True(heldState.LegacyUnbounded);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, free, ct)).LegacyUnbounded);

            /* A pass releases the lock of every table it ran, so the other session takes the free table's lock at once. */
            Assert.True(await TryUpkeepLockAsync(holder, free, ct));
            await ReleaseUpkeepLockAsync(holder, free, ct);

            /* The holder lets go, and the next pass converts the table. */
            await ReleaseUpkeepLockAsync(holder, held, ct);
            var ran = await QueryStoreRollupPartitions.MaintainAsync(connection, new[] { held }, T0, dropFloor: null, RetentionDays, log, validate: true, ct);
            Assert.Equal(1 + 4, ran.Count);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, held, ct)).LegacyUnbounded);
            Assert.True(await TryUpkeepLockAsync(holder, held, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADayACompetingPassCreatedFirst_IsLoggedAsAlreadyThere_AndTheRestOfTheDaysAreCreated()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var blocker = await OpenAsync(scratch, ct);
        await using var observer = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var table = QueryStoreRollupPartitions.Stamp;
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);

            /* The competing pass creates a day while holding the parent, and a CREATE of a partition locks DEFAULT too, which a pass that probed DEFAULT
               already holds shared (a deadlock the step reports as a lock wait). The store has no DEFAULT here, so the wait is only for the parent. */
            await ExecAsync(connection, $"DROP TABLE {table.Default}", ct);

            /* Two days later the create-ahead has days to make. */
            var later = T0.AddDays(2);
            var days = QueryStoreIntervalPartitions.CreateAheadDays(
                QueryStoreIntervalPartitions.NewestUpper(await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct)), later, RetentionDays).ToList();
            Assert.True(days.Count >= 2, "the clock is two days on, so at least two days are missing");

            /* The competing pass holds the parent. This pass has read the partitions and waits at its first CREATE. */
            await using (var hold = await blocker.BeginTransactionAsync(ct))
            {
                await ExecAsync(blocker, $"LOCK TABLE ONLY {table.Parent} IN ACCESS EXCLUSIVE MODE", ct);
                var pass = QueryStoreRollupPartitions.CreateAheadAsync(connection, table, later, RetentionDays, log, ct);
                await WaitUntilBlockedAsync(observer, connection.ProcessID, ct);

                /* It creates that very day and lets go: the waiting CREATE then finds its table there. */
                await ExecAsync(blocker, QueryStoreRollupPartitions.CreateDaySql(table, days[0]), ct);
                await hold.CommitAsync(ct);
                var result = await pass;

                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, result.Outcome);
                Assert.Equal(days.Count - 1, result.Count);
            }

            Assert.True(log.Has(LogLevel.Information, "already exists; a competing pass created it"));
            Assert.DoesNotContain(log.Lines, line => line.Level >= LogLevel.Warning);
            var names = (await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct)).Select(p => Unqualified(p.Name)).ToHashSet(StringComparer.Ordinal);
            Assert.All(days, day => Assert.Contains(Unqualified(table.DayPartition(day)), names));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ARetentionDelete_WaitsOutADropOfTheLegacyTableInFlight_AndFindsItGone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var dropper = await OpenAsync(scratch, ct);
        await using var observer = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var table = QueryStoreRollupPartitions.Stamp;
            var s = QueryStoreRollupPartitions.ArmBound(T0);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, NullLogger.Instance, ct)).Outcome);
            await ExecAsync(connection, InsertSql(table, T0.AddDays(-5)), ct);
            await ExecAsync(connection, InsertSql(table, s.AddDays(40)), ct);
            Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.Legacy}", ct));
            Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));

            /* The drop of the legacy table is in flight: its transaction holds the relation lock exclusive, as DropExpiredAsync takes it, and has dropped the table. */
            await using var drop = await dropper.BeginTransactionAsync(ct);
            await using (var relationLock = UpkeepLockCommand(dropper, QueryStoreRollupPartitions.DropLockSql, table, QueryStoreRollupPartitions.RelationLockClass, drop))
            {
                await relationLock.ExecuteNonQueryAsync(ct);
            }

            await ExecAsync(dropper, $"DROP TABLE {table.Legacy}", ct);

            /* The retention delete starts now and waits for the drop, whichever lock it meets first. */
            var floor = s.AddDays(60);
            var delete = Task.Run(
                async () =>
                {
                    await using var transaction = await connection.BeginTransactionAsync(ct);
                    var removed = await QueryStoreRollupPartitions.DeleteBelowFloorAsync(connection, transaction, new[] { table }, floor, 60, ct);
                    await transaction.CommitAsync(ct);
                    return removed;
                },
                ct);
            await WaitUntilBlockedAsync(observer, connection.ProcessID, ct);
            await drop.CommitAsync(ct);

            /* The delete found the legacy table gone and removed the row of the DEFAULT partition alone. */
            Assert.Equal(1L, await delete);
            Assert.Equal("false", await TextAsync(connection, $"SELECT (to_regclass('{table.Legacy}') IS NOT NULL)::text", ct));
            Assert.Equal(0L, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDefaultPartition_TheStandaloneDays_AndTheDrainedDays_CarryTheTablesStorageParameters()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var later = T0.AddDays(2);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var expected = ExpectedOptions(table);
                Assert.Equal(expected, await StorageOptionsAsync(connection, table.Default, ct));

                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
                Assert.Equal(expected, await StorageOptionsAsync(connection, table.Default, ct));
                var days = QueryStoreIntervalPartitions.CreateAheadDays(
                    QueryStoreIntervalPartitions.NewestUpper(await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct)), later, RetentionDays).ToList();
                Assert.True(days.Count >= 2);

                /* A row of the first missing day sits in DEFAULT, so that day is made by the drain: a standalone table that takes the row and is attached. */
                await ExecAsync(connection, InsertSql(table, days[0].AddHours(5)), ct);
                Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
                var created = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, later, RetentionDays, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, created.Outcome);
                Assert.Equal(0L, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
                Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.DayPartition(days[0])}", ct));

                Assert.Equal(expected, await StorageOptionsAsync(connection, table.DayPartition(days[0]), ct));
                Assert.Equal(expected, await StorageOptionsAsync(connection, table.DayPartition(days[1]), ct));
                Assert.Equal(expected, await StorageOptionsAsync(connection, table.Default, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AValidateThatFindsARowAtOrAfterS_DropsTheBound_ReportsIt_AndTheNextPassArmsALaterOneThatPromotes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var later = T0.AddDays(2);
            var s1 = QueryStoreRollupPartitions.ArmBound(later);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* A row dated at S plus an hour is in the unbounded legacy table before the bound is armed (a clock ahead of the store's, an older build). */
                await ExecAsync(connection, InsertSql(table, s0.AddHours(1)), ct);
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

                /* The arm succeeds without a scan, and the VALIDATE in the same pass finds the row: the pass drops the bound it could never validate and says so. */
                var refused = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Refused, refused.Outcome);
                Assert.Contains("at or after the bound", refused.Detail, StringComparison.Ordinal);
                Assert.True(log.Has(LogLevel.Warning, "holds a row at or after the legacy bound"));
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.False(state.CheckPresent);
                Assert.True(state.LegacyUnbounded);
                Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.Legacy}", ct));

                /* Two days later S is past the row: the next pass arms the later bound, validates it and promotes, and the row stays in the legacy table. */
                var promoted = await QueryStoreRollupPartitions.ConvertAsync(connection, table, later, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, promoted.Outcome);
                Assert.Equal($"FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s1)}')",
                    await TextAsync(connection, $"SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass('{table.Legacy}')", ct));
                Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM {table.Legacy}", ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheHourlyTick_ArmsTheComposeTables_AndTheBackgroundLoop_PromotesEveryTable_AndCreatesTheDaysAhead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var started = DateTime.UtcNow;

            /* The compose tick runs the compose group's upkeep with no VALIDATE: it arms the bound of the four compose tables and leaves the hourly four alone. */
            var tick = await QueryStoreComposeStamp.RunTickAsync(source, started, RetentionDays, log, () => TimeSpan.Zero, ct, new QueryStoreComposeStamp.TickOptions(StoreNow: started));
            Assert.Equal(0, tick.Failed);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(state.LegacyUnbounded);
                Assert.Equal(table.Group == QueryStoreRollupPartitions.RollupGroup.Compose, state.CheckPresent);
                Assert.False(state.CheckValid);
            }

            /* The background loop's first pass converts every group: it validates, promotes and creates the days ahead. It ends when its token does. */
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var loop = QueryStoreRollupPartitions.RunDelayedAsync(source, log, TimeSpan.Zero, RetentionDays, stop.Token);
            var promoted = false;
            for (var attempt = 0; attempt < 600 && !promoted; attempt++)
            {
                promoted = true;
                foreach (var table in QueryStoreRollupPartitions.All)
                {
                    var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                    var partitions = state.ParentIsPartitioned ? await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct) : [];
                    promoted &= !state.LegacyUnbounded && !QueryStoreIntervalPartitions.CreateAheadDays(QueryStoreIntervalPartitions.NewestUpper(partitions), started, RetentionDays).Any();
                }

                if (!promoted)
                {
                    await Task.Delay(50, ct);
                }
            }

            await stop.CancelAsync();
            await loop;
            Assert.True(promoted, "the background pass promoted every table and created its days ahead");
            Assert.DoesNotContain(log.Lines, line => line.Level >= LogLevel.Warning);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AReadOfATimeWindow_ScansExactlyThePartitionsTheWindowSelects_NeverDefaultNorADayOutsideIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var s = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(4), RetentionDays, log, ct)).Outcome);
                var legacy = Unqualified(table.Legacy);
                string Day(int offset) => Unqualified(table.DayPartition(s.AddDays(offset)));

                /* Below S the legacy table alone, inside one day that day alone, across a midnight the two days, and astride S the legacy table and the first day. */
                Assert.Equal(new[] { legacy }, await ScannedAsync(connection, table, T0.AddDays(-3), T0.AddDays(-1), ct));
                Assert.Equal(new[] { Day(1) }, await ScannedAsync(connection, table, s.AddDays(1).AddHours(2), s.AddDays(1).AddHours(5), ct));
                Assert.Equal(new[] { Day(1), Day(2) }.Order(StringComparer.Ordinal).ToArray(), await ScannedAsync(connection, table, s.AddDays(1).AddHours(23), s.AddDays(2).AddHours(1), ct));
                Assert.Equal(new[] { Day(0), legacy }.Order(StringComparer.Ordinal).ToArray(), await ScannedAsync(connection, table, s.AddHours(-1), s.AddHours(1), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The relations the plan of a read of [from, to) over the table scans, sorted: found from the plan's nodes, never from the table's layout. */
    private static async Task<string[]> ScannedAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"EXPLAIN (FORMAT JSON) SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{ComposeStampLiveSupport.At(from)}' AND {table.TimeColumn} < TIMESTAMP '{ComposeStampLiveSupport.At(to)}'", connection);
        var json = Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
        using var document = JsonDocument.Parse(json);
        var relations = new SortedSet<string>(StringComparer.Ordinal);
        void Walk(JsonElement node)
        {
            if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() is { } name)
            {
                relations.Add(name);
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child);
                }
            }
        }

        Walk(document.RootElement[0].GetProperty("Plan"));
        return relations.ToArray();
    }
}
