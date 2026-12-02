/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V331 (#10222): the per-hour fleet row count on the compose hours table (<c>fleet_rows</c> and <c>fleet_rows_seq</c>) and the reader that takes it
/// (<see cref="QueryStoreWideReadGuard.FleetServingAsync"/>). A stored count is a number the reader trusts without counting, so each fact here pins one way
/// it could be wrong: an hour counted before the rung, a count whose write failed, a fleet rewrite by a build that does not write the count, and each writer of
/// fleet rows (the full build, the fleet-only build, the drop of a day, the retention cleanup). The facts are state facts: each one sets the store to the
/// state the case names, calls the product, and compares the reader's answer with the rows. A fact that proves a guard also runs the reader's SQL with that
/// guard taken out and asserts the answer is then wrong, so the fact fails when the guard stops mattering.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreComposeFleetRowsLiveTests
{
    private const string NoGuardTarget = "AND h.fleet_rows_seq = fit.seq";

    private const string NoGuardReplacement = "AND h.fleet_rows_seq IS NOT NULL";

    private const string NoRangeEndTarget = "AND fit.hour + interval '1 hour' <= $2::timestamp";

    private const string NoRangeEndReplacement = "AND TRUE";

    private static string Hour(DateTime h) => ComposeStampLiveSupport.At(h);

    private static string LiveRowsSql(DateTime from, DateTime to) =>
        $"SELECT count(*) FROM collect.query_store_compose_fleet WHERE collection_time >= TIMESTAMP '{Hour(from)}' AND collection_time < TIMESTAMP '{Hour(to)}'";

    /* The guard value of an hour, written out here and not taken from the product's expression. */
    private static string SeqOfHourSql(DateTime hour) =>
        $"SELECT COALESCE(sum(COALESCE(fleet_built_seq, -1)), 0)::bigint + count(*) FROM collect.query_store_compose_stamp_built WHERE hour = TIMESTAMP '{Hour(hour)}'";

    private static string HourRowSql(DateTime hour) => $"hour = TIMESTAMP '{Hour(hour)}'";

    private static async Task<(long? Rows, long? Seq)> StoredAsync(NpgsqlConnection connection, DateTime hour, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT fleet_rows, fleet_rows_seq FROM collect.query_store_compose_stamp_hours WHERE {HourRowSql(hour)}", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the hours row exists");
        return (reader.IsDBNull(0) ? null : reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetInt64(1));
    }

    private static Task SetStoredAsync(NpgsqlConnection connection, DateTime hour, string rows, string seq, CancellationToken ct) =>
        ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_hours SET fleet_rows = {rows}, fleet_rows_seq = {seq} WHERE {HourRowSql(hour)}", ct);

    private static async Task<QueryStoreWideReadGuard.FleetServing> ServingAsync(NpgsqlDataSource source, DateTime start, DateTime through, CancellationToken ct)
    {
        var served = await QueryStoreWideReadGuard.FleetServingAsync(source, start, through, null, 30, ct);
        Assert.NotNull(served);
        return served.Value;
    }

    /* The reader's own statement, run as written or with a guard taken out. */
    private static async Task<(int Hours, long Rows)> RunServingSqlAsync(NpgsqlConnection connection, string sql, DateTime start, DateTime through, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(through, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt32(0), reader.GetInt64(1));
    }

    private static string WithoutTheSeqGuard()
    {
        var sql = QueryStoreWideReadGuard.FleetServingSql.Replace(NoGuardTarget, NoGuardReplacement, StringComparison.Ordinal);
        Assert.NotEqual(QueryStoreWideReadGuard.FleetServingSql, sql);
        return sql;
    }

    private static string WithoutTheRangeEndGuard()
    {
        var sql = QueryStoreWideReadGuard.FleetServingSql.Replace(NoRangeEndTarget, NoRangeEndReplacement, StringComparison.Ordinal);
        Assert.NotEqual(QueryStoreWideReadGuard.FleetServingSql, sql);
        return sql;
    }

    [Fact]
    public async Task TheBuildRecordsEachHoursFleetRowCountAtTheGuardValue_AndTheReaderTakesTheStoredCountOfAWholeHour()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-10).AddMinutes(17);
            var through = hourNow.AddHours(-2);

            /* Every built hour holds the count of its fleet rows and the guard value of its pairs: the compose upsert is a writer that keeps the count. */
            for (var hour = hourNow.AddHours(-10); hour < through; hour = hour.AddHours(1))
            {
                var (rows, seq) = await StoredAsync(connection, hour, ct);
                Assert.NotNull(rows);
                Assert.NotNull(seq);
                Assert.True(rows!.Value > 0);
                Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hour, hour.AddHours(1)), ct), rows.Value);
                Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, SeqOfHourSql(hour), ct), seq!.Value);
            }

            var baseline = await ServingAsync(source, start, through, ct);
            Assert.Equal(8, baseline.Hours);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(start, through), ct), baseline.Rows);

            /* The stored count is what the reader takes for an hour wholly inside the range: a count that disagrees with the rows moves the answer by exactly the difference.
               The first hour is cut by the range start, so its stored count is never taken and the same difference there moves nothing. */
            var whole = hourNow.AddHours(-5);
            var cut = hourNow.AddHours(-10);
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_hours SET fleet_rows = fleet_rows + 1000 WHERE {HourRowSql(whole)}", ct);
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_hours SET fleet_rows = fleet_rows + 5000 WHERE {HourRowSql(cut)}", ct);
            var sentinel = await ServingAsync(source, start, through, ct);
            Assert.Equal(baseline.Hours, sentinel.Hours);
            Assert.Equal(baseline.Rows + 1000, sentinel.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task AnHourTheRangeCutsAtItsEnd_IsCountedLive_NotFromItsStoredWholeHourCount()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            /* The range holds one whole hour and ends twenty minutes into the next, the hour whose stored count is then moved off its rows. */
            var start = hourNow.AddHours(-4);
            var through = hourNow.AddHours(-3).AddMinutes(20);
            var cutHour = hourNow.AddHours(-3);
            var live = await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(start, through), ct);
            Assert.True(live > 0);
            var unmoved = await ServingAsync(source, start, through, ct);
            Assert.Equal(2, unmoved.Hours);
            Assert.Equal(live, unmoved.Rows);

            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_hours SET fleet_rows = fleet_rows + 7000 WHERE {HourRowSql(cutHour)}", ct);
            var moved = await ServingAsync(source, start, through, ct);
            Assert.Equal(2, moved.Hours);
            Assert.Equal(live, moved.Rows);

            /* The same state with the end of the range taken out of the stored count's test takes the count of the whole hour, so it is that test that keeps the cut hour live. */
            var withoutEnd = await RunServingSqlAsync(connection, WithoutTheRangeEndGuard(), start, through, ct);
            Assert.NotEqual(live, withoutEnd.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task HoursComposedBeforeTheRung_HaveNoCount_AndAreCountedLive_AndACountWithoutItsSeqIsNotTaken()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-10).AddMinutes(17);
            var through = hourNow.AddHours(-2);
            var baseline = await ServingAsync(source, start, through, ct);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(start, through), ct), baseline.Rows);

            /* The store as it was before the rung: the columns are dropped, the version row is removed, and the ladder runs the rung again over rows that were built without them. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, QueryStoreComposeFleetRows.Version - 1, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + QueryStoreComposeFleetRows.Version.ToString(CultureInfo.InvariantCulture), ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_hours WHERE fleet_rows IS NOT NULL OR fleet_rows_seq IS NOT NULL", ct));
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_hours", ct) > 8);

            var uncounted = await ServingAsync(source, start, through, ct);
            Assert.Equal(baseline.Hours, uncounted.Hours);
            Assert.Equal(baseline.Rows, uncounted.Rows);

            /* A count written at another guard value is not taken, and neither is a count with no seq. */
            var counted = hourNow.AddHours(-5);
            var liveOfCounted = await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(counted, counted.AddHours(1)), ct);
            var otherSeq = await ComposeStampLiveSupport.CountAsync(connection, SeqOfHourSql(counted), ct) + 12345;
            await SetStoredAsync(connection, counted, "1000000", otherSeq.ToString(CultureInfo.InvariantCulture), ct);
            await SetStoredAsync(connection, counted.AddHours(1), "1000000", "NULL", ct);
            var halfWritten = await ServingAsync(source, start, through, ct);
            Assert.Equal(baseline.Rows, halfWritten.Rows);

            /* The same state with the seq guard taken out takes the count written at the other guard value, so it is the guard that keeps the hour live. */
            var withoutGuard = await RunServingSqlAsync(connection, WithoutTheSeqGuard(), start, through, ct);
            Assert.Equal(baseline.Rows - liveOfCounted + 1_000_000, withoutGuard.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task AFailedCountWrite_LeavesTheHourUncounted_TheHourStillBuilds_AndTheReaderCountsItLive()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-10).AddMinutes(17);
            var through = hourNow.AddHours(-2);
            var hour = hourNow.AddHours(-5);
            var before = await StoredAsync(connection, hour, ct);
            Assert.NotNull(before.Rows);

            /* A late row makes the hour stale, and the store refuses every non-NULL count, so the count write of the rebuild fails inside its savepoint. */
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, hour.AddMinutes(55), 9_100_001, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, "ALTER TABLE collect.query_store_compose_stamp_hours ADD CONSTRAINT ck_test_no_fleet_rows CHECK (fleet_rows IS NULL) NOT VALID", ct);
            Assert.True(await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow)) >= 1);

            /* The hour built: its pairs are level with their late writes and its fleet rows hold the late row. The count of the build before it is gone and none was written. */
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection,
                $"SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE {HourRowSql(hour)} AND (built_seq IS DISTINCT FROM late_seq OR fleet_built_seq IS DISTINCT FROM late_seq)", ct));
            var after = await StoredAsync(connection, hour, ct);
            Assert.Null(after.Rows);
            Assert.Null(after.Seq);
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hour, hour.AddHours(1)), ct) > before.Rows!.Value);

            var served = await ServingAsync(source, start, through, ct);
            Assert.Equal(8, served.Hours);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(start, through), ct), served.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task AFleetRewriteByABuildThatNeverWritesTheCount_LeavesAStaleCount_TheReaderDoesNotTake()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-10).AddMinutes(17);
            var through = hourNow.AddHours(-2);
            var hour = hourNow.AddHours(-5);
            var before = await StoredAsync(connection, hour, ct);
            Assert.NotNull(before.Rows);
            Assert.NotNull(before.Seq);

            /* A late row, and the hour is rebuilt: its fleet rows gain the late row and its pairs' fleet_built_seq moves up with the late write. */
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, hour.AddMinutes(55), 9_100_002, ct);
            Assert.True(await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow)) >= 1);
            var rebuilt = await StoredAsync(connection, hour, ct);
            Assert.NotEqual(before.Rows, rebuilt.Rows);
            Assert.NotEqual(before.Seq, rebuilt.Seq);

            /* An older build rewrites the hour's fleet rows and its pairs the same way, and never touches the two columns: they hold what the build before it left. */
            await SetStoredAsync(connection, hour, before.Rows!.Value.ToString(CultureInfo.InvariantCulture), before.Seq!.Value.ToString(CultureInfo.InvariantCulture), ct);

            var served = await ServingAsync(source, start, through, ct);
            Assert.Equal(8, served.Hours);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(start, through), ct), served.Rows);

            /* Read without the seq guard, the same state takes the stale count and is wrong by the rows the rewrite added. */
            var withoutGuard = await RunServingSqlAsync(connection, WithoutTheSeqGuard(), start, through, ct);
            Assert.NotEqual(served.Rows, withoutGuard.Rows);
            Assert.Equal(served.Rows + (before.Rows.Value - rebuilt.Rows!.Value), withoutGuard.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheFleetOnlyBuild_ClearsTheHoursCountBeforeItWritesTheNewOne_SoAFailedWriteLeavesNoCount()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-6);
            var next = hour.AddHours(1);

            /* The shape the upgrade to V239 leaves: the pairs of the hour have a stamp build and no fleet build. A count sits in the hours row at the guard value the hour
               will have once the fleet-only build has marked its pairs, so the count would be taken the moment the pairs are level. */
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_built SET fleet_built_seq = NULL WHERE {HourRowSql(hour)}", ct);
            var levelSeq = await ComposeStampLiveSupport.TextAsync(connection, $"SELECT COALESCE(sum(built_seq), 0)::bigint + count(*) FROM collect.query_store_compose_stamp_built WHERE {HourRowSql(hour)}", ct);
            await SetStoredAsync(connection, hour, "777777", levelSeq, ct);

            /* Without a clear, that count is read as soon as the mark runs: the pairs are level and the guard equals the stored seq. */
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_built SET fleet_built_seq = built_seq WHERE {HourRowSql(hour)}", ct);
            var planted = await ServingAsync(source, hour, next, ct);
            Assert.Equal(1, planted.Hours);
            Assert.Equal(777777, planted.Rows);
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_built SET fleet_built_seq = NULL WHERE {HourRowSql(hour)}", ct);

            /* The fleet-only build runs with a store that refuses every count but that one: its write of the new count fails and the planted one must already be gone. */
            await ComposeStampLiveSupport.ExecAsync(connection, "ALTER TABLE collect.query_store_compose_stamp_hours ADD CONSTRAINT ck_test_only_planted CHECK (fleet_rows IS NULL OR fleet_rows = 777777) NOT VALID", ct);
            Assert.NotNull(await QueryStoreComposeStamp.BuildFleetHourAsync(connection, hour, ct));
            var failed = await StoredAsync(connection, hour, ct);
            Assert.Null(failed.Rows);
            Assert.Null(failed.Seq);
            var live = await ServingAsync(source, hour, next, ct);
            Assert.Equal(1, live.Hours);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hour, next), ct), live.Rows);

            /* With the store accepting the count again, the next fleet-only build writes the count of its own rows at the guard value of the marked pairs. */
            await ComposeStampLiveSupport.ExecAsync(connection, "ALTER TABLE collect.query_store_compose_stamp_hours DROP CONSTRAINT ck_test_only_planted", ct);
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_built SET fleet_built_seq = NULL WHERE {HourRowSql(hour)}", ct);
            Assert.NotNull(await QueryStoreComposeStamp.BuildFleetHourAsync(connection, hour, ct));
            var written = await StoredAsync(connection, hour, ct);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hour, next), ct), written.Rows!.Value);
            Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, SeqOfHourSql(hour), ct), written.Seq!.Value);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheRetentionCleanup_RemovesTheHoursRowsAndTheFleetRowsBelowTheFloorTogether_AndKeepsTheCountsAboveIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            /* A clock that puts the retention floor 15 hours before the seed's newest hour. */
            var floor = hourNow.AddHours(-15);
            var now = floor.AddDays(ComposeStampLiveSupport.RetentionDays) - QueryStoreIntervalWide.PurgeEdgeMargin;
            Assert.Equal(floor, QueryStoreComposeStamp.FloorHour(now, ComposeStampLiveSupport.RetentionDays));
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hourNow.AddHours(-30), floor), ct) > 0);

            Assert.True(await QueryStoreComposeStamp.GcAsync(connection, now, ComposeStampLiveSupport.RetentionDays, ct) > 0);

            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_hours WHERE hour < TIMESTAMP '{Hour(floor)}'", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hourNow.AddHours(-30), floor), ct));
            for (var hour = floor; hour < hourNow.AddHours(-1); hour = hour.AddHours(1))
            {
                var (rows, seq) = await StoredAsync(connection, hour, ct);
                Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(hour, hour.AddHours(1)), ct), rows!.Value);
                Assert.Equal(await ComposeStampLiveSupport.CountAsync(connection, SeqOfHourSql(hour), ct), seq!.Value);
            }

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheDropOfADayPartition_ClearsTheCountsOfItsHours_InTheSameTransaction_AndKeepsTheKeptDaysCounts()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var t0 = new DateTime(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);
        var scratch = await ScratchPostgres.CreateAsync(ComposeStampLiveSupport.BaseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            var table = QueryStoreRollupPartitions.Fleet;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, t0, validate: true, NullLogger.Instance, ct)).Outcome);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, t0.AddDays(3), 3, NullLogger.Instance, ct)).Outcome);

            /* The oldest day partition is the one the drop takes: the floor sits two hours into the day after it, so that next day straddles the floor and is kept. */
            var oldest = (await ComposeStampLiveSupport.TextAsync(connection,
                "SELECT min(c.relname) FROM pg_inherits AS i JOIN pg_class AS c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass('collect.query_store_compose_fleet') AND c.relname ~ '_p[0-9]{8}$'", ct));
            var day = DateTime.ParseExact(oldest[^8..], "yyyyMMdd", CultureInfo.InvariantCulture);
            var droppedHour = day.AddHours(5);
            var keptHour = day.AddDays(1).AddHours(12);
            var floor = day.AddDays(1).AddHours(2);

            /* Each hour has its pair, its hours row with a count at the guard value, and (for the dropped day) a fleet row in the day's partition. */
            foreach (var hour in new[] { droppedHour, keptHour })
            {
                await ComposeStampLiveSupport.ExecAsync(connection,
                    $"INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq) VALUES (1, TIMESTAMP '{Hour(hour)}', 0, 0, 0, 0, 0)", ct);
                await ComposeStampLiveSupport.ExecAsync(connection,
                    $"INSERT INTO collect.query_store_compose_stamp_hours (hour, built_at, fleet_rows, fleet_rows_seq) VALUES (TIMESTAMP '{Hour(hour)}', TIMESTAMP '{Hour(hour)}', 1, 1)", ct);
            }

            await ComposeStampLiveSupport.ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, droppedHour), ct);
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(droppedHour, droppedHour.AddHours(1)), ct));
            var counted = await ServingAsync(source, droppedHour, droppedHour.AddHours(1), ct);
            Assert.Equal(1, counted.Hours);
            Assert.Equal(1, counted.Rows);

            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, floor, NullLogger.Instance, ct)).Outcome);
            Assert.Equal(string.Empty, await ComposeStampLiveSupport.TextAsync(connection, $"SELECT COALESCE(to_regclass('{table.DayPartition(day)}')::text, '')", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, LiveRowsSql(droppedHour, droppedHour.AddHours(1)), ct));

            /* The dropped day's hours are uncounted, so the reader counts them live (no rows); the kept day's hour keeps its count. */
            var dropped = await StoredAsync(connection, droppedHour, ct);
            Assert.Null(dropped.Rows);
            Assert.Null(dropped.Seq);
            var kept = await StoredAsync(connection, keptHour, ct);
            Assert.Equal(1L, kept.Rows);
            Assert.Equal(1L, kept.Seq);
            var afterDrop = await ServingAsync(source, droppedHour, droppedHour.AddHours(1), ct);
            Assert.Equal(1, afterDrop.Hours);
            Assert.Equal(0, afterDrop.Rows);

            /* No ledger pair moved when the partition dropped, so the guard cannot see the rows go: with the count left in place, the reader takes the number of rows that are gone. */
            await SetStoredAsync(connection, droppedHour, "1", "1", ct);
            var left = await ServingAsync(source, droppedHour, droppedHour.AddHours(1), ct);
            Assert.Equal(1, left.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await source.DisposeAsync();
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task AnAddedPairMovesTheGuard_EvenWhenEveryLateSeqIsZero()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-10).AddMinutes(17);
            var through = hourNow.AddHours(-2);
            var hour = hourNow.AddHours(-5);
            var baseline = await ServingAsync(source, start, through, ct);

            /* A count that disagrees with the rows is taken while the hour's guard value is the one it was written at. */
            await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.query_store_compose_stamp_hours SET fleet_rows = fleet_rows + 1000 WHERE {HourRowSql(hour)}", ct);
            Assert.Equal(baseline.Rows + 1000, (await ServingAsync(source, start, through, ct)).Rows);

            /* A pair is added level with its (zero) late write, as a build's upsert leaves it: the sum of the sequences does not move and the pair count does, so the
               stored count stops matching and the hour is counted live again. */
            await ComposeStampLiveSupport.ExecAsync(connection,
                $"INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq) VALUES (990001, TIMESTAMP '{Hour(hour)}', 0, 0, 0, 0, 0)", ct);
            var after = await ServingAsync(source, start, through, ct);
            Assert.Equal(baseline.Hours, after.Hours);
            Assert.Equal(baseline.Rows, after.Rows);

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
