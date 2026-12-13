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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the legacy drain of the plan dimension. NULL-routed stamps read <c>query_plan_dim</c>; once the store is old enough the drain
/// copies their rows into today's partition and routes the stamps in the same statement; the finish truncates the empty legacy table.
/// Every run takes its clock as a parameter, and the two-session cases hold a row lock open instead of timing anything.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentLegacyDrainLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.";

    private const int RetentionDays = 30;

    /// <summary>The instant V361 is recorded as applied; the move is due at this plus the retention window, a day and the grace days.</summary>
    private static readonly DateTime AppliedAt = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime DueAt = AppliedAt.AddDays(RetentionDays + 1 + PlanContentLegacyDrain.GraceDays);

    private static readonly DateTime Now = new(2026, 2, 5, 12, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateOnly Today = DateOnly.FromDateTime(Now);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static byte[] Dg(int n) => Convert.FromHexString(n.ToString("x64", CultureInfo.InvariantCulture));

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static NpgsqlParameter Ts(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters) =>
        Convert.ToInt64(await ScalarAsync(connection, sql, ct, parameters), CultureInfo.InvariantCulture);

    private static NpgsqlParameter RungVersion() => new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = PlanContentPartitions.Version };

    private static Task SetAppliedAtAsync(NpgsqlConnection connection, DateTime appliedAt, CancellationToken ct) =>
        ExecAsync(connection, "UPDATE darling_schema_version SET applied_at = $1 WHERE version = $2", ct, Ts(appliedAt), RungVersion());

    private static async Task SeedLegacyAsync(NpgsqlConnection connection, int n, DateTime lastSeen, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3)",
            ct, Bytea(Dg(n)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "legacy-" + n.ToString(CultureInfo.InvariantCulture) }, Ts(lastSeen));
        await SeedNullStampAsync(connection, n, lastSeen, ct);
    }

    private static Task SeedNullStampAsync(NpgsqlConnection connection, int n, DateTime lastSeen, CancellationToken ct) =>
        ExecAsync(connection, "INSERT INTO collect.query_plan_dim_seen (digest, last_seen) VALUES ($1, $2) ON CONFLICT (digest) DO NOTHING", ct, Bytea(Dg(n)), Ts(lastSeen));

    private static async Task<DateOnly?> StampDayAsync(NpgsqlConnection connection, int n, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT content_day FROM collect.query_plan_dim_seen WHERE digest = $1", connection);
        command.Parameters.Add(Bytea(Dg(n)));
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return reader.IsDBNull(0) ? null : reader.GetFieldValue<DateOnly>(0);
    }

    /// <summary>The routed read of digests 1..<paramref name="through"/>: each digest's content text, or null.</summary>
    private static async Task<Dictionary<int, string?>> ReadAsync(NpgsqlConnection connection, int through, CancellationToken ct)
    {
        var digests = Enumerable.Range(1, through).Select(Dg).ToArray();
        var sql =
            "SELECT u.digest, c.query_plan_xml, c.query_plan_gz FROM unnest($1::bytea[]) AS u(digest)"
            + PayloadDimensions.RoutedPlanContentLateral("s", "u.digest");
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = digests });
        var found = new Dictionary<int, string?>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var n = int.Parse(Convert.ToHexString(reader.GetFieldValue<byte[]>(0)).TrimStart('0'), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
            found[n] = PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2));
        }

        return found;
    }

    private static async Task TouchAsync(NpgsqlConnection connection, IEnumerable<int> ns, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PayloadDimensions.TouchSql(PayloadDimensions.QueryPlanDimTable), connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = ns.Select(Dg).ToArray() });
        command.Parameters.Add(Ts(at));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
        }
    }

    private static Task<PlanContentLegacyDrain.DrainResult> DrainAsync(
        NpgsqlDataSource source, DateTime now, CancellationToken ct, int batchCap = PlanContentLegacyDrain.BatchCap,
        TimeSpan? lockTimeout = null, Func<int, CancellationToken, Task>? afterBatch = null,
        int stampsPerPass = PlanContentLegacyDrain.DrainStampsPerPass) =>
        PlanContentLegacyDrain.RunAsync(
            source, now, RetentionDays, logger: null, ct, batchCap: batchCap, lockTimeout: lockTimeout, afterBatch: afterBatch,
            stampsPerPass: stampsPerPass);

    private static async Task<long> RoutedWithoutContentAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await CountAsync(
            connection,
            "SELECT count(*) FROM collect.query_plan_dim_seen s WHERE s.content_day IS NOT NULL "
            + "AND NOT EXISTS (SELECT 1 FROM collect.plan_content c WHERE c.digest = s.digest AND c.day = s.content_day)",
            ct);

    [Fact]
    public async Task TheDrain_MovesNullRoutedStampsInKeysetBatches_AndTheFinishTruncatesOnlyWhenNoneIsLeft()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);

        for (var n = 1; n <= 5; n++)
        {
            await SeedLegacyAsync(connection, n, AppliedAt, ct);
        }

        /* NULL-routed stamps read the legacy table. */
        var before = await ReadAsync(connection, 5, ct);
        for (var n = 1; n <= 5; n++)
        {
            Assert.Equal("legacy-" + n.ToString(CultureInfo.InvariantCulture), before[n]);
        }

        var batches = 0;
        var first = await DrainAsync(
            source, Now, ct, batchCap: 2,
            afterBatch: async (number, token) =>
            {
                batches = number;
                if (number == 1)
                {
                    /* A touch between two batches: it refreshes last_seen of stamps of both kinds and never changes a route. */
                    await TouchAsync(connection, [1, 2, 3, 4, 5], Now, token);

                    /* A stamp and its legacy row that appear below the cursor, as an older build's write does: the pass has walked past
                       it, so the finish must refuse while it exists. */
                    await SeedLegacyAsync(connection, 0, AppliedAt, token);
                }
            });

        Assert.True(first.Due);
        Assert.False(first.Failed);
        Assert.Equal(5, first.Moved);
        Assert.Equal(0, first.Dropped);
        Assert.Equal(3, batches);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.NotReady, first.Finish);
        for (var n = 1; n <= 5; n++)
        {
            Assert.Equal(Today, await StampDayAsync(connection, n, ct));
        }

        Assert.Null(await StampDayAsync(connection, 0, ct));
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
        Assert.Equal(5L, await CountAsync(connection, "SELECT count(*) FROM collect.plan_content WHERE day = $1", ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today }));
        Assert.Equal(6L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal(Now, (DateTime)(await ScalarAsync(connection, "SELECT last_seen FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(1))))!);
        var routed = await ReadAsync(connection, 5, ct);
        for (var n = 1; n <= 5; n++)
        {
            Assert.Equal("legacy-" + n.ToString(CultureInfo.InvariantCulture), routed[n]);
        }

        /* The next pass starts at the first stamp again: it moves the late one and truncates. */
        var second = await DrainAsync(source, Now, ct, batchCap: 2);
        Assert.Equal(1, second.Moved);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, second.Finish);
        Assert.Equal(Today, await StampDayAsync(connection, 0, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        var afterFinish = await ReadAsync(connection, 5, ct);
        for (var n = 1; n <= 5; n++)
        {
            Assert.Equal("legacy-" + n.ToString(CultureInfo.InvariantCulture), afterFinish[n]);
        }

        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.AlreadyEmpty, (await DrainAsync(source, Now, ct, batchCap: 2)).Finish);

        /* An older build rolled back inserts into query_plan_dim; its trigger writes a NULL-routed stamp, which reads through the legacy
           branch and moves on a later pass. */
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, 'older-build', $2)",
            ct, Bytea(Dg(7)), Ts(Now));
        Assert.Null(await StampDayAsync(connection, 7, ct));
        Assert.Equal("older-build", (await ReadAsync(connection, 7, ct))[7]);

        var third = await DrainAsync(source, Now, ct, batchCap: 2);
        Assert.Equal(1, third.Moved);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, third.Finish);
        Assert.Equal(Today, await StampDayAsync(connection, 7, ct));
        Assert.Equal("older-build", (await ReadAsync(connection, 7, ct))[7]);
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
    }

    [Fact]
    public async Task ANullRoutedStampWithNoLegacyRow_IsDeletedByThePass_SoTheFinishTruncatesWhileItIsStillSeen()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);

        /* A pair, and a NULL-routed stamp with no legacy row that is still seen: the touch refreshes its last_seen, so the legacy GC
           never retires it and no upsert writes its content again. */
        await SeedLegacyAsync(connection, 1, AppliedAt, ct);
        await SeedNullStampAsync(connection, 2, AppliedAt, ct);
        await TouchAsync(connection, [1, 2], Now, ct);
        Assert.Equal(Now, (DateTime)(await ScalarAsync(connection, "SELECT last_seen FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(2))))!);

        var pass = await DrainAsync(source, Now, ct);

        Assert.True(pass.Due);
        Assert.False(pass.Failed);
        Assert.Equal(1, pass.Moved);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, pass.Finish);
        Assert.Equal(1, pass.Dropped);
        Assert.False(pass.StoppedOnCap);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(2))));
        Assert.Equal(Today, await StampDayAsync(connection, 1, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal("legacy-1", (await ReadAsync(connection, 1, ct))[1]);
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
    }

    [Fact]
    public async Task ANullRoutedStampWithNoLegacyRow_ThatIsRoutedWhileTheBatchRuns_IsLeftAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var writerSession = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);
        await SeedNullStampAsync(connection, 2, AppliedAt, ct);

        /* The index exists before the writer opens its transaction: a concurrent index build would wait on that transaction instead of the
           move batch. */
        await PlanContentLegacyDrain.EnsureLegacyIndexAsync(connection, ct);

        /* A writer is routing the stamp to today, with its content, in a transaction that is open while the move batch starts. */
        var day = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today };
        await using (var writer = await writerSession.BeginTransactionAsync(ct))
        {
            await ExecAsync(
                writerSession,
                "INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES ($1, 'routed-2', $2)",
                ct, Bytea(Dg(2)), day);
            await ExecAsync(
                writerSession,
                "UPDATE collect.query_plan_dim_seen SET content_day = $2 WHERE digest = $1",
                ct, Bytea(Dg(2)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });

            var drain = Task.Run(() => DrainAsync(source, Now, ct), ct);
            await WaitForALockWaitAsync(connection, ct);
            await writer.CommitAsync(ct);

            var pass = await drain;
            Assert.False(pass.Failed);
            Assert.Equal(0, pass.Moved);
            Assert.Equal(0, pass.Dropped);
        }

        Assert.Equal(Today, await StampDayAsync(connection, 2, ct));
        Assert.Equal("routed-2", (await ReadAsync(connection, 2, ct))[2]);
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
    }

    [Fact]
    public async Task APass_CoversAtMostItsStampCap_AndOnlyThePassThatWalksToTheEndTruncates()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);
        for (var n = 1; n <= 12; n++)
        {
            await SeedLegacyAsync(connection, n, AppliedAt, ct);
        }

        var first = await DrainAsync(source, Now, ct, batchCap: 5, stampsPerPass: 10);

        Assert.True(first.Due);
        Assert.False(first.Failed);
        Assert.Equal(10, first.Moved);
        Assert.True(first.StoppedOnCap);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.NotReady, first.Finish);
        Assert.Equal(12L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal(10L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE content_day IS NOT NULL", ct));

        var second = await DrainAsync(source, Now, ct, batchCap: 5, stampsPerPass: 10);

        Assert.Equal(2, second.Moved);
        Assert.False(second.StoppedOnCap);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, second.Finish);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
        var read = await ReadAsync(connection, 12, ct);
        for (var n = 1; n <= 12; n++)
        {
            Assert.Equal("legacy-" + n.ToString(CultureInfo.InvariantCulture), read[n]);
        }
    }

    [Fact]
    public async Task TheRetentionPass_WithTheDedicatedHorizonOff_DuesTheMoveAtTheAgeOfTheDimensionCutoff()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);

        /* With the dedicated horizon off and no digest-carrying fact, the plan dimension's cutoff is the widest fact retention, the chunk
           interval and one day back: the legacy GC runs on it and the move is due that many days (and the grace) after the rung. */
        var cutoffAgeDays = DarlingRetention.WidestDimensionFactRetentionDays(null) + TimescaleSupport.ChunkIntervalDays + 1;
        Assert.True(cutoffAgeDays > 10 + PlanContentLegacyDrain.GraceDays + 1, "the cutoff must be older than the pass below");
        await SeedLegacyAsync(connection, 1, Now, ct);

        /* A pass 10 days after the rung: the raw horizon (0) would have it due after the grace days, the cutoff's age does not. */
        await SetAppliedAtAsync(connection, Now.AddDays(-10), ct);
        await DarlingRetention.PurgeWithPacerAsync(source, false, null, ct, planContentRetentionDays: 0, nowUtc: Now);

        Assert.Null(await StampDayAsync(connection, 1, ct));
        Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));

        /* Past the cutoff's age and the grace days the same pass moves the stamp and truncates the table. */
        await SetAppliedAtAsync(connection, Now.AddDays(-(cutoffAgeDays + PlanContentLegacyDrain.GraceDays + 1)), ct);
        await DarlingRetention.PurgeWithPacerAsync(source, false, null, ct, planContentRetentionDays: 0, nowUtc: Now);

        Assert.Equal(Today, await StampDayAsync(connection, 1, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal("legacy-1", (await ReadAsync(connection, 1, ct))[1]);
    }

    /// <summary>Waits until a statement on another session is waiting on a lock, then returns.</summary>
    private static async Task WaitForALockWaitAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var waiting = 0L;
        for (var attempt = 0; attempt < 600 && waiting == 0; attempt++)
        {
            waiting = await CountAsync(
                connection,
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND state = 'active'",
                ct);
            if (waiting == 0)
            {
                await Task.Delay(50, ct);
            }
        }

        Assert.True(waiting > 0, "the move batch never waited on the writer's open transaction");
    }

    [Fact]
    public async Task ALegacyGcDeleteOfAStampDuringAMoveBatch_LeavesNoStampRoutedToTodayWithoutContent()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var gcSession = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);
        for (var n = 1; n <= 3; n++)
        {
            await SeedLegacyAsync(connection, n, AppliedAt, ct);
        }

        /* The index exists before the GC's transaction opens: a concurrent index build would wait on that transaction instead of the move
           batch. */
        await PlanContentLegacyDrain.EnsureLegacyIndexAsync(connection, ct);

        /* The legacy GC's delete of digest 2 (row and stamp) is open and uncommitted while the move batch starts. */
        await using (var gc = await gcSession.BeginTransactionAsync(ct))
        {
            await ExecAsync(gcSession, "DELETE FROM collect.query_plan_dim WHERE digest = $1", ct, Bytea(Dg(2)));
            await ExecAsync(gcSession, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(2)));

            var drain = Task.Run(() => DrainAsync(source, Now, ct, batchCap: 10), ct);

            /* The move statement waits on the row the GC holds. Wait for that, then let the GC commit. */
            var waiting = 0L;
            for (var attempt = 0; attempt < 600 && waiting == 0; attempt++)
            {
                waiting = await CountAsync(
                    connection,
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND state = 'active'",
                    ct);
                if (waiting == 0)
                {
                    await Task.Delay(50, ct);
                }
            }

            Assert.True(waiting > 0, "the move batch never waited on the legacy GC's open delete");
            await gc.CommitAsync(ct);

            var result = await drain;
            Assert.False(result.Failed);
            Assert.Equal(2, result.Moved);
        }

        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(2))));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.plan_content WHERE digest = $1", ct, Bytea(Dg(2))));
        Assert.Equal(Today, await StampDayAsync(connection, 1, ct));
        Assert.Equal(Today, await StampDayAsync(connection, 3, ct));
    }

    /// <summary>
    /// A NULL-routed stamp whose digest today's day already holds content for (an earlier move put it there, the routed GC deleted its stamp,
    /// and a touch adopted the legacy row again): plan_content holds one row per (digest, day), so the move inserts no second row and routes
    /// the stamp to the row that is there.
    /// </summary>
    [Fact]
    public async Task TheMove_OfADigestTodaysDayAlreadyHolds_RoutesTheStampToTheRowThatIsThere_AndInsertsNoSecondRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);
        await SeedLegacyAsync(connection, 1, AppliedAt, ct);
        await SeedLegacyAsync(connection, 2, AppliedAt, ct);
        var today = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today };
        await ExecAsync(connection, "INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES ($1, 'drained-1', $2)", ct, Bytea(Dg(1)), today);

        var result = await DrainAsync(source, Now, ct);

        Assert.False(result.Failed);
        Assert.Equal(2, result.Moved);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, result.Finish);
        Assert.Equal(Today, await StampDayAsync(connection, 1, ct));
        Assert.Equal(Today, await StampDayAsync(connection, 2, ct));
        Assert.Equal(
            1L,
            await CountAsync(
                connection, "SELECT count(*) FROM collect.plan_content WHERE digest = $1 AND day = $2", ct,
                Bytea(Dg(1)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today }));
        Assert.Equal(0L, await RoutedWithoutContentAsync(connection, ct));
        var read = await ReadAsync(connection, 2, ct);
        Assert.Equal("drained-1", read[1]);
        Assert.Equal("legacy-2", read[2]);
    }

    [Fact]
    public async Task TheMove_IsNotDueBeforeTheAge_DueAfterIt_AndNotDueWhenTheRungsRowIsUnreadable()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(DateOnly.FromDateTime(DueAt)), ct);
        await SetAppliedAtAsync(connection, AppliedAt, ct);
        await SeedLegacyAsync(connection, 1, AppliedAt, ct);

        var early = await DrainAsync(source, DueAt.AddSeconds(-1), ct);
        Assert.False(early.Due);
        Assert.Equal(0, early.Moved);
        Assert.Null(await StampDayAsync(connection, 1, ct));

        var due = await DrainAsync(source, DueAt, ct);
        Assert.True(due.Due);
        Assert.Equal(1, due.Moved);
        Assert.Equal(DateOnly.FromDateTime(DueAt), await StampDayAsync(connection, 1, ct));

        /* No row for the rung: the age cannot be known, so nothing moves. */
        await SeedLegacyAsync(connection, 2, AppliedAt, ct);
        await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version = $1", ct, RungVersion());
        var unreadable = await DrainAsync(source, DueAt.AddDays(400), ct);
        Assert.False(unreadable.Due);
        Assert.Equal(0, unreadable.Moved);
        Assert.Null(await StampDayAsync(connection, 2, ct));
    }

    [Fact]
    public async Task TheFinish_ReturnsRetryLater_WhenASecondSessionHoldsALockOnTheLegacyTable_AndTruncatesOnceItLetsGo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var holder = await OpenAsync(scratch, ct);
        await using var finisher = await OpenAsync(scratch, ct);

        /* A legacy row whose stamp already routes to a day: nothing is NULL-routed, so the finish is ready. */
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await ExecAsync(
            connection, "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, 'legacy', $2) ON CONFLICT DO NOTHING", ct, Bytea(Dg(1)), Ts(Now));
        await ExecAsync(connection, "UPDATE collect.query_plan_dim_seen SET content_day = $1 WHERE digest = $2", ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today }, Bytea(Dg(1)));

        await using (var hold = await holder.BeginTransactionAsync(ct))
        {
            await ExecAsync(holder, "LOCK TABLE collect.query_plan_dim IN ACCESS SHARE MODE", ct);
            var blocked = await PlanContentLegacyDrain.FinishAsync(finisher, TimeSpan.FromMilliseconds(100), ct);
            Assert.Equal(PlanContentLegacyDrain.FinishOutcome.RetryLater, blocked);
            Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        }

        var finished = await PlanContentLegacyDrain.FinishAsync(finisher, TimeSpan.FromSeconds(5), ct);
        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, finished);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
    }

    /// <summary>
    /// A legacy row with no stamp is read from the legacy table (the routed read's LEFT JOIN gives it a NULL content_day), so the finish
    /// leaves the table alone (#11554). Once the row has a routed stamp the same finish truncates.
    /// </summary>
    [Fact]
    public async Task TheFinish_DoesNotTruncate_WhileALegacyRowHasNoStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var routed = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today };

        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);
        await ExecAsync(
            connection, "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, 'legacy', $2) ON CONFLICT DO NOTHING", ct, Bytea(Dg(1)), Ts(Now));
        await ExecAsync(
            connection, "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, 'unstamped', $2) ON CONFLICT DO NOTHING", ct, Bytea(Dg(2)), Ts(Now));
        await ExecAsync(connection, "UPDATE collect.query_plan_dim_seen SET content_day = $1 WHERE digest = $2", ct, routed, Bytea(Dg(1)));
        await ExecAsync(connection, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(2)));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = $1 OR content_day IS NULL", ct, Bytea(Dg(2))));

        var held = await PlanContentLegacyDrain.FinishAsync(connection, TimeSpan.FromSeconds(5), ct);

        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.NotReady, held);
        Assert.Equal(2L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));

        await ExecAsync(
            connection, "INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES ($1, $2, $3)", ct,
            Bytea(Dg(2)), Ts(Now), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });
        var finished = await PlanContentLegacyDrain.FinishAsync(connection, TimeSpan.FromSeconds(5), ct);

        Assert.Equal(PlanContentLegacyDrain.FinishOutcome.Truncated, finished);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
    }

    [Fact]
    public async Task TheLegacyIndex_IsBuiltWhenAbsent_AndAnInvalidLeftoverIsDroppedAndRebuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        const string stateSql =
            "SELECT i.indisvalid::text || ',' || i.indisunique::text FROM pg_index AS i WHERE i.indexrelid = to_regclass('collect.ix_query_plan_dim_seen_legacy')";

        await PlanContentLegacyDrain.EnsureLegacyIndexAsync(connection, ct);
        Assert.Equal("true,false", await ScalarAsync(connection, stateSql, ct));

        /* An interrupted build leaves an invalid index of the same name: a concurrent unique build that finds a duplicate does exactly that. */
        await ExecAsync(connection, "DROP INDEX collect.ix_query_plan_dim_seen_legacy", ct);
        await SeedNullStampAsync(connection, 1, AppliedAt, ct);
        await SeedNullStampAsync(connection, 2, AppliedAt, ct);
        await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(
            connection,
            "CREATE UNIQUE INDEX CONCURRENTLY ix_query_plan_dim_seen_legacy ON collect.query_plan_dim_seen ((digest IS NULL)) WHERE content_day IS NULL",
            ct));
        Assert.Equal("false,true", await ScalarAsync(connection, stateSql, ct));

        await PlanContentLegacyDrain.EnsureLegacyIndexAsync(connection, ct);
        Assert.Equal("true,false", await ScalarAsync(connection, stateSql, ct));
    }
}

/// <summary>
/// #11516: the plan dimension's size row counts the day partitions of <c>collect.plan_content</c> under the one <c>query_plan_dim</c> name,
/// and <c>--recompress-plan-dim</c> reads and converts the legacy table alone.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentSelfMetricsAndRecompressionLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.";

    private static readonly DateTime Now = new(2026, 5, 4, 10, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateOnly Today = new(2026, 5, 4);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static byte[] Dg(int n) => Convert.FromHexString(n.ToString("x64", CultureInfo.InvariantCulture));

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(long Total, long? Rows, long? Toast)> PlanRowAsync(NpgsqlConnection connection, DateTime metricTime, CancellationToken ct)
    {
        var stamp = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = metricTime };
        await using (var insert = new NpgsqlCommand(StoreSelfMetrics.DimensionInsertSql, connection))
        {
            insert.Parameters.Add(stamp);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using (var update = new NpgsqlCommand(StoreSelfMetrics.PlanContentSizeUpdateSql, connection))
        {
            update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = metricTime });
            await update.ExecuteNonQueryAsync(ct);
        }

        await using var read = new NpgsqlCommand(
            "SELECT total_bytes, row_count, toast_bytes FROM collect.store_metrics WHERE object_kind = 'dimension' AND object_name = 'query_plan_dim' AND metric_time = $1", connection);
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = metricTime });
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var row = (reader.GetInt64(0), reader.IsDBNull(1) ? (long?)null : reader.GetInt64(1), reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2));
        Assert.False(await reader.ReadAsync(ct));
        return row;
    }

    [Fact]
    public async Task ThePlanDimensionSizeRow_GrowsWhenADayPartitionGainsContent_AndKeepsOneRowAndName()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);

        var empty = await PlanRowAsync(connection, Now, ct);

        /* A partition's content: a large value, so the partition's relation (heap, TOAST and index) is measurably bigger. */
        await ExecAsync(
            connection,
            "INSERT INTO collect.plan_content (digest, query_plan_gz, day) SELECT decode(lpad(to_hex(g), 64, '0'), 'hex'), decode(repeat('ab', 20000), 'hex'), $1 FROM generate_series(1, 50) AS g",
            ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });
        await ExecAsync(connection, "ANALYZE collect.plan_content", ct);

        var full = await PlanRowAsync(connection, Now.AddHours(1), ct);

        Assert.True(full.Total > empty.Total, $"the size row did not grow: {empty.Total} then {full.Total}");
        Assert.Equal(50L, (full.Rows ?? 0) - (empty.Rows ?? 0));
    }

    [Fact]
    public async Task TheRecompressionVerb_SurveysAndConvertsTheLegacyRowsOnly_NeverPlanContent()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);

        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, '<legacy-1/>', $3), ($2, '<legacy-2/>', $3)",
            ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = Dg(1) }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = Dg(2) },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Now });
        /* Content in the partition: text rows, which the verb would convert if it looked at them. */
        await ExecAsync(
            connection,
            "INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES ($1, '<routed/>', $2)",
            ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = Dg(3) }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });

        var survey = await PlanDimRecompression.SurveyAsync(connection, ct);
        Assert.Equal(2L, survey.Total);
        Assert.Equal(2L, survey.Pending);

        var result = await PlanDimRecompression.ConvertAsync(connection, null, ct);
        Assert.Equal(2L, result.Rows);
        Assert.Equal(0L, result.VerifyFailures);

        var after = await PlanDimRecompression.SurveyAsync(connection, ct);
        Assert.Equal(0L, after.Pending);
        Assert.Equal(2L, after.Converted);
        await using var routed = new NpgsqlCommand("SELECT query_plan_xml FROM collect.plan_content WHERE digest = $1", connection);
        routed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = Dg(3) });
        Assert.Equal("<routed/>", (string?)await routed.ExecuteScalarAsync(ct));
    }
}
