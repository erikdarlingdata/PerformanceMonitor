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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the plan content partition lifecycle on a store at V362: create-ahead with the DEFAULT drain, the gated expiry (the copy-forward and
/// the DROP), and the dangling-stamp sweep. Every test passes its own clock, so none reads one.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
/* #11554: the collection runs alone. The class asserts PlanContentLifecycleReadings, process-wide statics every retention pass in the
   assembly writes, so no other class may run a pass while it reads them. */
[Collection(PlanContentLifecycleReadingsCollection.Name)]
public sealed class PlanContentPartitionLifecycleLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.";
    private const int RetentionDays = 7;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateOnly D(int month, int day) => new(2026, month, day);

    private static DateTime At(DateOnly day) => day.ToDateTime(new TimeOnly(10, 0), DateTimeKind.Unspecified);

    private static byte[] Dg(int n) => Convert.FromHexString(n.ToString("x64", CultureInfo.InvariantCulture));

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static NpgsqlParameter Ts(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    private static NpgsqlParameter Day(DateOnly value) => new() { NpgsqlDbType = NpgsqlDbType.Date, Value = value };

    private static NpgsqlParameter Text(string value) => new() { NpgsqlDbType = NpgsqlDbType.Text, Value = value };

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters) =>
        Convert.ToInt64(await ScalarAsync(connection, sql, ct, parameters), CultureInfo.InvariantCulture);

    /// <summary>A stamp routed to <paramref name="day"/> and, when <paramref name="content"/>, one content row for it (it lands in the day's partition, or DEFAULT when there is none).</summary>
    private static async Task SeedAsync(
        NpgsqlConnection connection, byte[] digest, string xml, DateOnly day, DateTime lastSeen, CancellationToken ct, bool content = true)
    {
        await ExecAsync(
            connection, "INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES ($1, $2, $3)", ct,
            Bytea(digest), Ts(lastSeen), Day(day));
        if (content)
        {
            await ExecAsync(
                connection, "INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES ($1, $2, $3)", ct,
                Bytea(digest), Text(xml), Day(day));
        }
    }

    private static Task<string?> PartitionOfAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct) =>
        ScalarAsync(connection, "SELECT c.relname::text FROM collect.plan_content p JOIN pg_class c ON c.oid = p.tableoid WHERE p.digest = $1", ct, Bytea(digest))
            .ContinueWith(t => (string?)t.Result, ct, TaskContinuationOptions.None, TaskScheduler.Default);

    private static async Task<DateOnly?> StampDayAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT content_day FROM collect.query_plan_dim_seen WHERE digest = $1", connection);
        command.Parameters.Add(Bytea(digest));
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return reader.IsDBNull(0) ? null : reader.GetFieldValue<DateOnly>(0);
    }

    private static async Task<bool> PartitionExistsAsync(NpgsqlConnection connection, DateOnly day, CancellationToken ct) =>
        (bool)(await ScalarAsync(connection, "SELECT to_regclass($1) IS NOT NULL", ct, Text("collect." + PlanContentPartitions.PartitionName(day))))!;

    /// <summary>The routed read of <paramref name="digests"/>: each digest's content text, or null when it reads no plan.</summary>
    private static async Task<Dictionary<string, string?>> RoutedReadAsync(NpgsqlConnection connection, byte[][] digests, CancellationToken ct)
    {
        var sql =
            "SELECT u.digest, c.query_plan_xml, c.query_plan_gz FROM unnest($1::bytea[]) AS u(digest)"
            + PayloadDimensions.RoutedPlanContentLateral("s", "u.digest");
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = digests });
        var found = new Dictionary<string, string?>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            found[Convert.ToHexString(reader.GetFieldValue<byte[]>(0))] = PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2));
        }

        return found;
    }

    /// <summary>Stamps that route to a day with no content row for them (the invariant's anti-join).</summary>
    private static Task<long> StampsWithoutContentAsync(NpgsqlConnection connection, CancellationToken ct) =>
        CountAsync(
            connection,
            "SELECT count(*) FROM collect.query_plan_dim_seen s WHERE s.content_day IS NOT NULL "
            + "AND NOT EXISTS (SELECT 1 FROM collect.plan_content pc WHERE pc.digest = s.digest AND pc.day = s.content_day)",
            ct);

    private static async Task<PlanContentPartitions.ExpiryResult> ExpireAsync(
        NpgsqlConnection connection, DateOnly clockDay, int retentionDays, bool gcFinished, CancellationToken ct,
        TimeSpan? dropLockTimeout = null, Func<DateOnly, Task>? beforeDrop = null) =>
        await PlanContentPartitions.ExpireAsync(
            connection, At(clockDay), retentionDays, gcFinished, NullLogger.Instance, ct, dropLockTimeout, beforeDrop);

    private static Task<PlanContentPartitions.CreateAheadResult> CreateAheadAsync(NpgsqlConnection connection, DateOnly clockDay, CancellationToken ct) =>
        PlanContentPartitions.RunCreateAheadAsync(connection, At(clockDay), NullLogger.Instance, ct);

    /// <summary>
    /// The invariant: a stamp that routes to an expired day is re-routed whatever its age, so the DROP leaves no stamp routing to a
    /// missing day. A stale stamp (A) and a fresh one (B) both read their content after the DROP, even though a second session refreshes A's
    /// stamp between the copy-forward and the DROP.
    /// </summary>
    [Fact]
    public async Task TheExpiry_CopiesEveryStampOfTheDay_WhateverItsAge_AndBothReadAfterTheDrop()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var expiring = D(4, 20);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(expiring), ct);
        byte[] a = Dg(1), b = Dg(2);
        await SeedAsync(connection, a, "<A/>", expiring, At(D(4, 1)), ct);
        await SeedAsync(connection, b, "<B/>", expiring, At(D(5, 3)), ct);

        var result = await ExpireAsync(
            connection, clock, RetentionDays, gcFinished: true, ct,
            beforeDrop: async _ =>
            {
                await using var other = await OpenAsync(scratch, ct);
                await ExecAsync(other, "UPDATE collect.query_plan_dim_seen SET last_seen = $2 WHERE digest = $1", ct, Bytea(a), Ts(At(clock)));
            });

        Assert.Equal(1, result.Dropped);
        Assert.Equal(2, result.CopiedRows);
        Assert.False(await PartitionExistsAsync(connection, expiring, ct));
        Assert.Equal(clock, await StampDayAsync(connection, a, ct));
        Assert.Equal(clock, await StampDayAsync(connection, b, ct));
        var read = await RoutedReadAsync(connection, [a, b], ct);
        Assert.Equal("<A/>", read[Convert.ToHexString(a)]);
        Assert.Equal("<B/>", read[Convert.ToHexString(b)]);
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
    }

    /// <summary>
    /// The target day already holds A's content (a row a re-sighting wrote after the GC deleted A's stamp, or an earlier copy-forward left):
    /// plan_content holds one row per (digest, day), so the copy-forward inserts no second row for A, re-routes A's stamp to the row that is
    /// there, copies B as before, and the DROP leaves no stamp routing to a missing day.
    /// </summary>
    [Fact]
    public async Task TheCopyForward_IntoADayThatAlreadyHoldsTheDigest_ReRoutesTheStampToTheRowThatIsThere()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var expiring = D(4, 20);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(expiring), ct);
        byte[] a = Dg(1), b = Dg(2);
        await SeedAsync(connection, a, "<A/>", expiring, At(D(4, 1)), ct);
        await SeedAsync(connection, b, "<B/>", expiring, At(D(4, 2)), ct);
        await ExecAsync(
            connection, "INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES ($1, '<A-target/>', $2)", ct, Bytea(a), Day(clock));

        var result = await ExpireAsync(connection, clock, RetentionDays, gcFinished: true, ct);

        Assert.Equal(1, result.Dropped);
        Assert.Equal(2, result.CopiedRows);
        Assert.False(await PartitionExistsAsync(connection, expiring, ct));
        Assert.Equal(clock, await StampDayAsync(connection, a, ct));
        Assert.Equal(clock, await StampDayAsync(connection, b, ct));
        Assert.Equal(
            1L, await CountAsync(connection, "SELECT count(*) FROM collect.plan_content WHERE digest = $1 AND day = $2", ct, Bytea(a), Day(clock)));
        var read = await RoutedReadAsync(connection, [a, b], ct);
        Assert.Equal("<A-target/>", read[Convert.ToHexString(a)]);
        Assert.Equal("<B/>", read[Convert.ToHexString(b)]);
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));

        /* A second pass has nothing left to move. */
        Assert.Equal(0, (await ExpireAsync(connection, clock, RetentionDays, gcFinished: true, ct)).CopiedRows);
    }

    /// <summary>A second session holds A's stamp row lock while the copy-forward runs: the re-route waits, then still re-routes A, and a second run moves 0.</summary>
    [Fact]
    public async Task AStampRowLockedByASecondSession_IsStillReRouted_WhenTheLockIsReleased()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var expiring = D(4, 20);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(expiring), ct);
        byte[] a = Dg(1), b = Dg(2);
        await SeedAsync(connection, a, "<A/>", expiring, At(D(4, 1)), ct);
        await SeedAsync(connection, b, "<B/>", expiring, At(D(4, 2)), ct);

        await using var holder = await OpenAsync(scratch, ct);
        await using var holderTransaction = await holder.BeginTransactionAsync(ct);
        await using (var lockRow = new NpgsqlCommand("SELECT 1 FROM collect.query_plan_dim_seen WHERE digest = $1 FOR UPDATE", holder, holderTransaction))
        {
            lockRow.Parameters.Add(Bytea(a));
            await lockRow.ExecuteScalarAsync(ct);
        }

        long secondRun = -1;
        var expiry = ExpireAsync(
            connection, clock, RetentionDays, gcFinished: true, ct,
            beforeDrop: async _ => secondRun = await PlanContentPartitions.CopyForwardAsync(
                connection, "collect." + PlanContentPartitions.PartitionName(expiring), expiring, clock, ct));
        await using var watch = await OpenAsync(scratch, ct);

        /* Wait until the copy-forward is blocked on the held row (a lock wait on another backend), then release it. */
        var blocked = false;
        for (var attempt = 0; attempt < 400 && !blocked; attempt++)
        {
            blocked = await CountAsync(
                watch,
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()",
                ct) > 0;
            if (!blocked)
            {
                await Task.Delay(25, ct);
            }
        }

        Assert.True(blocked, "the copy-forward never waited on the held stamp row");
        await ExecAsync(holder, "UPDATE collect.query_plan_dim_seen SET last_seen = $2 WHERE digest = $1", ct, Bytea(a), Ts(At(clock)));
        await holderTransaction.CommitAsync(ct);

        var result = await expiry;
        Assert.Equal(1, result.Dropped);
        Assert.Equal(2, result.CopiedRows);
        Assert.Equal(clock, await StampDayAsync(connection, a, ct));
        Assert.Equal(clock, await StampDayAsync(connection, b, ct));
        Assert.Equal(0L, secondRun);
        var read = await RoutedReadAsync(connection, [a, b], ct);
        Assert.Equal("<A/>", read[Convert.ToHexString(a)]);
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
    }

    /// <summary>
    /// The clock moves 5 days: every expired day is copied forward, oldest first. A second session holding ACCESS SHARE on the parent
    /// makes the first DROP time out: the pass reports retry-later, only the oldest day was copied, and the next pass finishes.
    /// </summary>
    [Fact]
    public async Task AClockFiveDaysOn_ExpiresEveryDayOldestFirst_AndALockedDropIsRetriedWithTheCopyCommitted()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var days = new[] { D(4, 25), D(4, 26), D(4, 27), D(4, 28) };
        var digests = new List<byte[]>();
        foreach (var day in days)
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
            var digest = Dg(100 + digests.Count);
            digests.Add(digest);
            await SeedAsync(connection, digest, "<P" + digests.Count + "/>", day, At(day), ct);
        }

        var first = D(5, 4);
        await CreateAheadAsync(connection, first, ct);
        var early = await ExpireAsync(connection, first, RetentionDays, gcFinished: true, ct);
        Assert.Equal(0, early.Dropped);

        var later = D(5, 9);
        await CreateAheadAsync(connection, later, ct);
        await using (var holder = await OpenAsync(scratch, ct))
        {
            await using var holderTransaction = await holder.BeginTransactionAsync(ct);
            await ExecAsync(holder, "LOCK TABLE collect.plan_content IN ACCESS SHARE MODE", ct);
            var blocked = await ExpireAsync(connection, later, RetentionDays, gcFinished: true, ct, dropLockTimeout: TimeSpan.FromMilliseconds(200));
            Assert.True(blocked.RetryLater);
            Assert.Equal(0, blocked.Dropped);
            Assert.Equal(1, blocked.CopiedRows);
            Assert.Equal(later, await StampDayAsync(connection, digests[0], ct));
            Assert.Equal(days[1], await StampDayAsync(connection, digests[1], ct));
            Assert.True(await PartitionExistsAsync(connection, days[0], ct));
            await holderTransaction.RollbackAsync(ct);
        }

        var done = await ExpireAsync(connection, later, RetentionDays, gcFinished: true, ct);
        Assert.False(done.RetryLater);
        Assert.Equal(4, done.Dropped);
        foreach (var day in days)
        {
            Assert.False(await PartitionExistsAsync(connection, day, ct));
        }

        var read = await RoutedReadAsync(connection, digests.ToArray(), ct);
        Assert.All(read.Values, content => Assert.NotNull(content));
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
    }

    /// <summary>Shrinking then growing <c>plan_content_retention_days</c> between passes never leaves a stamp routing to a missing partition.</summary>
    [Fact]
    public async Task ShrinkingThenGrowingTheRetentionDays_LeavesNoStampRoutedToAMissingPartition()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var days = new[] { D(4, 20), D(4, 25), D(5, 1) };
        var digests = new List<byte[]>();
        foreach (var day in days)
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
            var digest = Dg(200 + digests.Count);
            digests.Add(digest);
            await SeedAsync(connection, digest, "<P" + digests.Count + "/>", day, At(day), ct);
        }

        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var wide = await ExpireAsync(connection, clock, 30, gcFinished: true, ct);
        Assert.Equal(0, wide.Dropped);

        var narrow = await ExpireAsync(connection, clock, RetentionDays, gcFinished: true, ct);
        Assert.Equal(1, narrow.Dropped);
        Assert.False(await PartitionExistsAsync(connection, days[0], ct));
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));

        var wideAgain = await ExpireAsync(connection, clock, 60, gcFinished: true, ct);
        Assert.Equal(0, wideAgain.Dropped);

        var laterClock = D(5, 12);
        await CreateAheadAsync(connection, laterClock, ct);
        var narrowAgain = await ExpireAsync(connection, laterClock, RetentionDays, gcFinished: true, ct);
        Assert.Equal(2, narrowAgain.Dropped);
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
        var read = await RoutedReadAsync(connection, digests.ToArray(), ct);
        Assert.All(read.Values, content => Assert.NotNull(content));
    }

    /// <summary>
    /// The gate: a stamp GC that did not finish keeps a partition past its edge, and the held count is reported. The same store with the edge
    /// two days further on expires it anyway, so no day is held past two passes (read from the store, so a restart does not reset it).
    /// </summary>
    [Fact]
    public async Task AnUnfinishedStampGc_KeepsAPartition_UntilItIsTwoDaysBehindItsEdge()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var day = D(4, 23);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        var digest = Dg(300);
        await SeedAsync(connection, digest, "<G/>", day, At(day), ct);

        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var held = await ExpireAsync(connection, clock, RetentionDays, gcFinished: false, ct);
        Assert.Equal(1, held.Held);
        Assert.Equal(0, held.Dropped);
        Assert.True(await PartitionExistsAsync(connection, day, ct));
        Assert.Equal(day, await StampDayAsync(connection, digest, ct));

        var twoDaysOn = D(5, 6);
        await CreateAheadAsync(connection, twoDaysOn, ct);
        var forced = await ExpireAsync(connection, twoDaysOn, RetentionDays, gcFinished: false, ct);
        Assert.Equal(0, forced.Held);
        Assert.Equal(1, forced.Dropped);
        Assert.False(await PartitionExistsAsync(connection, day, ct));
        Assert.Equal("<G/>", (await RoutedReadAsync(connection, [digest], ct))[Convert.ToHexString(digest)]);
    }

    /// <summary>A finished stamp GC expires the same partition at its edge.</summary>
    [Fact]
    public async Task AFinishedStampGc_ExpiresThePartitionAtItsEdge()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var day = D(4, 23);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        var digest = Dg(301);
        await SeedAsync(connection, digest, "<G/>", day, At(day), ct);

        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var result = await ExpireAsync(connection, clock, RetentionDays, gcFinished: true, ct);
        Assert.Equal(0, result.Held);
        Assert.Equal(1, result.Dropped);
        Assert.False(await PartitionExistsAsync(connection, day, ct));
        Assert.Equal("<G/>", (await RoutedReadAsync(connection, [digest], ct))[Convert.ToHexString(digest)]);
    }

    /// <summary>
    /// A row for a day with no partition lands in DEFAULT. The next create-ahead step creates the day (a day in the window and a backdated
    /// day older than the window), moves the row, leaves DEFAULT empty, leaves the stamp's day alone, and the routed read returns the content.
    /// </summary>
    [Fact]
    public async Task ARowInDefault_IsMovedIntoItsOwnDay_AndItsStampStillReadsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        var inWindow = D(5, 6);
        var backdated = D(3, 1);
        byte[] a = Dg(400), b = Dg(401);
        await SeedAsync(connection, a, "<W/>", inWindow, At(clock), ct);
        await SeedAsync(connection, b, "<O/>", backdated, At(clock), ct);
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, a, ct));
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, b, ct));
        Assert.True(await PlanContentPartitions.DefaultHoldsRowsAsync(connection, ct));

        var result = await CreateAheadAsync(connection, clock, ct);

        Assert.Null(result.Failure);
        Assert.False(result.DefaultHoldsRows);
        Assert.Equal(PlanContentPartitions.PartitionName(inWindow), await PartitionOfAsync(connection, a, ct));
        Assert.Equal(PlanContentPartitions.PartitionName(backdated), await PartitionOfAsync(connection, b, ct));
        Assert.Equal(inWindow, await StampDayAsync(connection, a, ct));
        Assert.Equal(backdated, await StampDayAsync(connection, b, ct));
        var read = await RoutedReadAsync(connection, [a, b], ct);
        Assert.Equal("<W/>", read[Convert.ToHexString(a)]);
        Assert.Equal("<O/>", read[Convert.ToHexString(b)]);
        Assert.False(await PlanContentPartitions.DefaultHoldsRowsAsync(connection, ct));
    }

    /// <summary>
    /// A writer commits a row for a window day into DEFAULT after the walk's DEFAULT scan and before that day's plain CREATE (#11554). The
    /// CREATE fails with 23514, and the same pass builds the day again through the move path, so the day ends the pass with its own
    /// partition holding the row, no failure is reported and DEFAULT is empty.
    /// </summary>
    [Fact]
    public async Task ARowThatReachesDefaultAfterTheScan_IsMovedIntoItsDay_InTheSamePass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var writer = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        var inWindow = D(5, 6);
        var a = Dg(450);
        Assert.False(await PlanContentPartitions.DefaultHoldsRowsAsync(connection, ct));

        var walk = await PlanContentPartitions.CreateAheadAsync(
            connection, At(clock), NullLogger.Instance, ct, afterDefaultScan: () => SeedAsync(writer, a, "<L/>", inWindow, At(clock), ct));

        Assert.Null(walk.Failure);
        Assert.Equal(PlanContentPartitions.PartitionName(inWindow), await PartitionOfAsync(connection, a, ct));
        Assert.Equal(inWindow, await StampDayAsync(connection, a, ct));
        Assert.False(await PlanContentPartitions.DefaultHoldsRowsAsync(connection, ct));
        var read = await RoutedReadAsync(connection, [a], ct);
        Assert.Equal("<L/>", read[Convert.ToHexString(a)]);
    }

    /// <summary>
    /// The sweep deletes a stamp that routes to a dropped day (and counts it), keeps a stamp whose row is in DEFAULT, keeps a stamp that routes
    /// to an attached day even when its row is missing (the catalog-only rule), and keeps a stamp with no day. Batches of 2 walk by digest.
    /// </summary>
    [Fact]
    public async Task TheSweep_DeletesStampsOfDroppedDays_AndKeepsTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var dropped = D(4, 1);
        for (var i = 0; i < 5; i++)
        {
            await SeedAsync(connection, Dg(500 + i), "<D/>", dropped, At(clock), ct, content: false);
        }

        var inDefault = Dg(510);
        await SeedAsync(connection, inDefault, "<F/>", D(4, 2), At(clock), ct);
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, inDefault, ct));
        var attachedNoRow = Dg(511);
        await SeedAsync(connection, attachedNoRow, "<N/>", clock, At(clock), ct, content: false);
        var noDay = Dg(512);
        await ExecAsync(connection, "INSERT INTO collect.query_plan_dim_seen (digest, last_seen) VALUES ($1, $2)", ct, Bytea(noDay), Ts(At(clock)));

        var deleted = await PlanContentPartitions.SweepDanglingStampsAsync(connection, NullLogger.Instance, ct, batchRows: 2);

        Assert.Equal(5, deleted);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE content_day = $1", ct, Day(dropped)));
        Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = ANY($1)", ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = new[] { inDefault } }));
        Assert.Equal(clock, await StampDayAsync(connection, attachedNoRow, ct));
        Assert.Null(await StampDayAsync(connection, noDay, ct));
        Assert.Equal(0, await PlanContentPartitions.SweepDanglingStampsAsync(connection, NullLogger.Instance, ct));
    }

    /// <summary>
    /// The retention seam hands its readings on: a stamp GC that did not finish holds the partition and reports it, and the sweep runs once a day
    /// on its own gate (the second pass inside the day does not sweep, the one after 24 hours does).
    /// </summary>
    [Fact]
    public async Task TheRetentionPass_ReportsWhatItHeld_AndSweepsOncePerDay()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var day = D(4, 23);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        await SeedAsync(connection, Dg(600), "<H/>", day, At(day), ct);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        await SeedAsync(connection, Dg(601), "<X/>", D(4, 1), At(clock), ct, content: false);

        var now = At(clock);
        var gate = new PlanContentPartitions.DanglingStampSweepGate(() => now);
        PlanContentLifecycleReadings.Reset();

        var unfinished = new DarlingRetention.RoutedStampGcResult(0, false, false);
        var first = await DarlingRetention.RunPlanContentLifecycleAsync(postgres, now, RetentionDays, unfinished, NullLogger.Instance, ct, gate);
        Assert.False(first.Failed);
        Assert.Equal(1, first.Expiry.Held);
        Assert.Equal(1, PlanContentLifecycleReadings.ExpiryHeld);
        Assert.Equal(1, first.DanglingDeleted);
        Assert.Equal(1, PlanContentLifecycleReadings.DanglingDeleted);
        PlanContentLifecycleReadings.ConsumeDanglingDeleted(1);

        var second = await DarlingRetention.RunPlanContentLifecycleAsync(postgres, now.AddHours(1), RetentionDays, unfinished, NullLogger.Instance, ct, gate);
        Assert.Null(second.DanglingDeleted);

        now = now.AddHours(25);
        var finished = new DarlingRetention.RoutedStampGcResult(0, true, false);
        var third = await DarlingRetention.RunPlanContentLifecycleAsync(postgres, now, RetentionDays, finished, NullLogger.Instance, ct, gate);
        Assert.Equal(0, third.Expiry.Held);
        Assert.Equal(0, PlanContentLifecycleReadings.ExpiryHeld);
        Assert.Equal(0, third.DanglingDeleted);
        PlanContentLifecycleReadings.Reset();
    }

    /// <summary>
    /// The routed stamp GC did not finish. The oldest expired day is two days behind its edge, so it is expired anyway, and a second session
    /// holds a lock on the parent so its DROP times out. A day the gate holds comes after it, so the pass stops before it counts that day. The
    /// pass publishes no held count: the previous reading stands, so the alert that reads it does not clear while a day is held. A pass that
    /// walks every day replaces the reading with the count of days it held.
    /// </summary>
    [Fact]
    public async Task APassThatStopsOnADropLockTimeout_DoesNotPublishItsPartialHeldCount()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var clock = D(5, 4);
        await CreateAheadAsync(connection, clock, ct);
        var forcedDay = D(4, 20);
        var heldDay = D(4, 23);
        foreach (var day in new[] { forcedDay, heldDay })
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
            await SeedAsync(connection, Dg(700 + day.Day), "<P/>", day, At(day), ct);
        }

        var now = At(clock);
        var gate = new PlanContentPartitions.DanglingStampSweepGate(() => now);
        var unfinished = new DarlingRetention.RoutedStampGcResult(0, false, false);
        PlanContentLifecycleReadings.Reset();
        try
        {
            /* The reading of an earlier pass that held two days. */
            PlanContentLifecycleReadings.NoteExpiryHeld(2);

            await using (var holder = await OpenAsync(scratch, ct))
            {
                await using var holderTransaction = await holder.BeginTransactionAsync(ct);
                await ExecAsync(holder, "LOCK TABLE collect.plan_content IN ACCESS SHARE MODE", ct);
                var stopped = await DarlingRetention.RunPlanContentLifecycleAsync(
                    postgres, now, RetentionDays, unfinished, NullLogger.Instance, ct, gate, dropLockTimeout: TimeSpan.FromMilliseconds(200));
                Assert.False(stopped.Failed);
                Assert.True(stopped.Expiry.RetryLater);
                Assert.Equal(0, stopped.Expiry.Dropped);
                Assert.True(await PartitionExistsAsync(connection, forcedDay, ct));
                Assert.True(await PartitionExistsAsync(connection, heldDay, ct));
                Assert.Equal(2, PlanContentLifecycleReadings.ExpiryHeld);
                await holderTransaction.RollbackAsync(ct);
            }

            var walked = await DarlingRetention.RunPlanContentLifecycleAsync(postgres, now, RetentionDays, unfinished, NullLogger.Instance, ct, gate);
            Assert.False(walked.Expiry.RetryLater);
            Assert.Equal(1, walked.Expiry.Dropped);
            Assert.Equal(1, walked.Expiry.Held);
            Assert.Equal(1, PlanContentLifecycleReadings.ExpiryHeld);
            Assert.False(await PartitionExistsAsync(connection, forcedDay, ct));
            Assert.True(await PartitionExistsAsync(connection, heldDay, ct));
        }
        finally
        {
            PlanContentLifecycleReadings.Reset();
        }
    }

    /// <summary>
    /// DEFAULT holds rows for more old days than one pass drains and for today, and today has no partition (#11516). One pass creates
    /// today's partition holding today's row (a day of the window that DEFAULT holds rows for is drained, never built with the plain CREATE
    /// that PostgreSQL refuses with 23514), creates the other days of the window, and drains the oldest <see cref="PlanContentPartitions.DrainDaysPerPass"/>
    /// days. The next pass drains the rest and DEFAULT is empty, with every stamp still reading its content.
    /// </summary>
    [Fact]
    public async Task ADefaultHoldingMoreOldDaysThanOnePassDrains_StillGetsTodaysPartition_AndTheNextPassFinishesTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        var drainPerPass = PlanContentPartitions.DrainDaysPerPass;
        var oldDays = Enumerable.Range(0, drainPerPass + 9).Select(i => D(3, 1).AddDays(i)).ToArray();
        var digests = new List<byte[]>();
        for (var i = 0; i < oldDays.Length; i++)
        {
            var digest = Dg(700 + i);
            digests.Add(digest);
            await SeedAsync(connection, digest, "<O" + i.ToString(CultureInfo.InvariantCulture) + "/>", oldDays[i], At(clock), ct);
        }

        var todayDigest = Dg(790);
        digests.Add(todayDigest);
        await SeedAsync(connection, todayDigest, "<T/>", clock, At(clock), ct);
        Assert.False(await PartitionExistsAsync(connection, clock, ct));
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, todayDigest, ct));

        var first = await CreateAheadAsync(connection, clock, ct);

        Assert.Null(first.Failure);
        Assert.True(first.DefaultHoldsRows);
        Assert.Equal(PlanContentPartitions.RungDaysBack + PlanContentPartitions.RungDaysAhead + 1 + drainPerPass, first.Step.Count);
        Assert.Equal(PlanContentPartitions.PartitionName(clock), await PartitionOfAsync(connection, todayDigest, ct));
        for (var offset = -PlanContentPartitions.RungDaysBack; offset <= PlanContentPartitions.RungDaysAhead; offset++)
        {
            Assert.True(await PartitionExistsAsync(connection, clock.AddDays(offset), ct), "the window day " + offset.ToString(CultureInfo.InvariantCulture));
        }

        for (var i = 0; i < oldDays.Length; i++)
        {
            var drained = i < drainPerPass;
            Assert.Equal(drained, await PartitionExistsAsync(connection, oldDays[i], ct));
            Assert.Equal(
                drained ? PlanContentPartitions.PartitionName(oldDays[i]) : PlanContentPartitions.DefaultPartitionName,
                await PartitionOfAsync(connection, digests[i], ct));
        }

        var second = await CreateAheadAsync(connection, clock, ct);

        Assert.Null(second.Failure);
        Assert.False(second.DefaultHoldsRows);
        Assert.Equal(oldDays.Length - drainPerPass, second.Step.Count);
        Assert.False(await PlanContentPartitions.DefaultHoldsRowsAsync(connection, ct));
        for (var i = 0; i < oldDays.Length; i++)
        {
            Assert.Equal(PlanContentPartitions.PartitionName(oldDays[i]), await PartitionOfAsync(connection, digests[i], ct));
            Assert.Equal(oldDays[i], await StampDayAsync(connection, digests[i], ct));
        }

        var read = await RoutedReadAsync(connection, digests.ToArray(), ct);
        Assert.All(digests, digest => Assert.NotNull(read[Convert.ToHexString(digest)]));
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
    }

    /// <summary>
    /// A drain day whose move fails on every pass (a plain table already holds the day's partition name, so the drain's CREATE TABLE is
    /// refused with 42P07 and the catalog read does not list it as a partition) does not keep the window days from being created or the
    /// other drain days from being moved: the pass logs the failure, goes on, and returns the first failure with the days it created.
    /// </summary>
    [Fact]
    public async Task ADrainDayThatFailsEveryPass_DoesNotKeepTheDaysAheadFromBeingCreated_AndThePassReportsTheFailure()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var clock = D(5, 4);
        var blocked = D(3, 1);
        var movable = D(3, 2);
        byte[] a = Dg(800), b = Dg(801);
        await SeedAsync(connection, a, "<A/>", blocked, At(clock), ct);
        await SeedAsync(connection, b, "<B/>", movable, At(clock), ct);
        await ExecAsync(connection, "CREATE TABLE collect." + PlanContentPartitions.PartitionName(blocked) + " (LIKE collect.plan_content INCLUDING DEFAULTS)", ct);

        var first = await CreateAheadAsync(connection, clock, ct);

        var failure = Assert.IsType<PostgresException>(first.Failure);
        Assert.Equal(PostgresErrorCodes.DuplicateTable, failure.SqlState);
        for (var offset = -PlanContentPartitions.RungDaysBack; offset <= PlanContentPartitions.RungDaysAhead; offset++)
        {
            Assert.True(await PartitionExistsAsync(connection, clock.AddDays(offset), ct), "the window day " + offset.ToString(CultureInfo.InvariantCulture));
        }

        Assert.Equal(PlanContentPartitions.RungDaysBack + PlanContentPartitions.RungDaysAhead + 1 + 1, first.Step.Count);
        Assert.Equal(PlanContentPartitions.PartitionName(movable), await PartitionOfAsync(connection, b, ct));
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, a, ct));
        Assert.True(first.DefaultHoldsRows);

        var second = await CreateAheadAsync(connection, clock, ct);

        Assert.IsType<PostgresException>(second.Failure);
        Assert.Equal(0, second.Step.Count);
        Assert.Equal(PlanContentPartitions.DefaultPartitionName, await PartitionOfAsync(connection, a, ct));
        Assert.Equal(0L, await StampsWithoutContentAsync(connection, ct));
    }
}
