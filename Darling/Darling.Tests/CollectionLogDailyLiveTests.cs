/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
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
/// #11247: the per-day collection log counts (<c>collect.collection_log_daily</c>) the Daily Summary's <c>coll</c> family reads. The writer's rows
/// equal a plain raw <c>GROUP BY date_trunc('day', ...)</c> with the raw arm's filter, a day with no run stores a zero row, a pass is idempotent and the
/// trim drops the days whose raw rows may be gone. The statement, run the way production runs it (run read first, one REPEATABLE READ READ ONLY
/// transaction), returns the same rows as the raw count in every state of the table: full, a closed day not stored, empty, a gap, an unaligned window,
/// a historic window, the open hour and an unrolled closed hour.
/// </summary>
/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class CollectionLogDailyLiveTests
{
    private const int Busy = 11247;
    private const int Quiet = 11248;
    private const int SpanDays = 12;
    private const int QuietDaysAgo = 6;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// The writer's counts equal the raw count for every stored day: days inside the hourly table, days older than it (read raw) and a day with an
    /// unrolled hour. A server with no run on a day holds a zero row for it, and a second pass stores nothing.
    /// </summary>
    [Fact]
    public async Task TheWriter_StoresCountsEqualToTheRawCount_ZeroRowsForEmptyDays_AndIsIdempotent()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, today) = await SeedAsync(connection, ct);

        var first = await CollectionLogDaily.RollUpAsync(connection, now, null, ct);

        Assert.True(first.RowsStored > 0, "the first pass stores the closed days");
        var stored = await StoredAsync(connection, ct);
        var expectedFirst = CollectionLogDaily.FirstStorableDay(await OldestRawAsync(connection, ct), now);
        var expectedEnd = CollectionLogDaily.ClosedDaysEnd(now);
        Assert.All(stored.Keys, key => Assert.True(key.Day >= expectedFirst && key.Day < expectedEnd, $"day {key.Day:u} is outside [{expectedFirst:u}, {expectedEnd:u})"));
        Assert.Equal((int)(expectedEnd - expectedFirst).TotalDays * 2, stored.Count);

        var raw = await RawAsync(connection, null, expectedFirst, expectedEnd, ct);
        Assert.Contains(stored, pair => pair.Key.Day < today.AddDays(-6) && pair.Value.Runs > 0);
        foreach (var (key, value) in stored)
        {
            var expected = raw.TryGetValue(key, out var counted) ? counted : (0L, 0L);
            Assert.Equal(expected, value);
        }

        var quietDay = today.AddDays(-QuietDaysAgo);
        Assert.Equal((0L, 0L), stored[(Quiet, quietDay)]);
        Assert.False(raw.ContainsKey((Quiet, quietDay)), "the quiet server has no raw row on its empty day");

        var second = await CollectionLogDaily.RollUpAsync(connection, now, null, ct);
        Assert.Equal(new CollectionLogDaily.RollUpResult(0, 0, 0), second);
        Assert.Equal(stored, await StoredAsync(connection, ct));
    }

    /// <summary>The trim: once the raw rows of the oldest days are gone, a pass removes the stored days at and before the oldest raw row's day and keeps the rest, and every day kept still equals its raw count.</summary>
    [Fact]
    public async Task TheTrim_RemovesStoredDaysWhoseRawRowsMayBeGone_AndKeepsTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, today) = await SeedAsync(connection, ct);
        await CollectionLogDaily.RollUpAsync(connection, now, null, ct);
        var before = await StoredAsync(connection, ct);

        /* The raw rows before 5 days ago go, as the retention purge removes them. */
        var cut = today.AddDays(-5).AddHours(7);
        await ExecAsync(connection, $"DELETE FROM collect.collection_log WHERE collection_time < '{Ts(cut)}'::timestamp", ct);
        var pass = await CollectionLogDaily.RollUpAsync(connection, now, null, ct);

        var after = await StoredAsync(connection, ct);
        var firstDay = CollectionLogDaily.FirstStorableDay(await OldestRawAsync(connection, ct), now);
        Assert.True(pass.RowsTrimmed > 0 && after.Count < before.Count, "the pass trims the older days");
        Assert.All(after.Keys, key => Assert.True(key.Day >= firstDay, $"day {key.Day:u} is older than {firstDay:u}"));
        Assert.True(firstDay > cut, "a stored day lies wholly inside the raw rows that remain");
        var raw = await RawAsync(connection, null, firstDay, CollectionLogDaily.ClosedDaysEnd(now), ct);
        foreach (var (key, value) in after)
        {
            Assert.Equal(raw.TryGetValue(key, out var counted) ? counted : (0L, 0L), value);
        }
    }

    /// <summary>
    /// A pass canceled after its first stored day keeps that day (each day is its own autocommit statement), leaves the connection usable, and the next pass stores
    /// the rest, so the table ends equal to the raw count. The cancel comes from the pass's own hook after the first day, never from a timer.
    /// </summary>
    [Fact]
    public async Task APassCanceledAfterItsFirstDay_KeepsThatDay_AndTheNextPassStoresTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, _) = await SeedAsync(connection, ct);

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => CollectionLogDaily.RollUpAsync(connection, now, null, cancel.Token, afterDayStored: days => { if (days == 1) { cancel.Cancel(); } }));

        /* Newest first: the one kept day is the newest closed day, with a row for each of the two servers. */
        var newest = CollectionLogDaily.ClosedDaysEnd(now).AddDays(-1);
        var kept = await StoredAsync(connection, ct);
        Assert.Equal(new[] { (Busy, newest), (Quiet, newest) }, kept.Keys.OrderBy(key => key.Server).ToArray());
        Assert.Equal(ConnectionState.Open, connection.State);

        var next = await CollectionLogDaily.RollUpAsync(connection, now, null, ct);
        Assert.True(next.DaysStored > 0);
        var first = CollectionLogDaily.FirstStorableDay(await OldestRawAsync(connection, ct), now);
        var end = CollectionLogDaily.ClosedDaysEnd(now);
        var stored = await StoredAsync(connection, ct);
        Assert.Equal((int)(end - first).TotalDays * 2, stored.Count);
        var raw = await RawAsync(connection, null, first, end, ct);
        foreach (var (key, value) in stored)
        {
            Assert.Equal(raw.TryGetValue(key, out var counted) ? counted : (0L, 0L), value);
        }
    }

    /// <summary>
    /// The sweep's daily step (<c>DarlingWorker.RunCollectionLogDailyStepAsync</c>) is a step of its own. A slice that runs out while the pass is held
    /// on a table lock records the step failed as cut short, logs the daily warning and no hourly one, and neither throws nor cancels the sweep's budget. With
    /// a whole slice it records the rows stored. The sweep's own budget being canceled is not swallowed.
    /// </summary>
    [Fact]
    public async Task TheDailyStep_RecordsItsOwnRow_AndASliceThatRunsOutNeitherThrowsNorCancelsTheSweep()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, _) = await SeedAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var recorder = new StorePassSteps.Recorder(source, NullLogger.Instance, () => now);
        var logger = new CapturingTestLogger();
        using var sweep = new CancellationTokenSource();

        /* The slice runs out while the pass waits on the table's lock, held by a second session: the only way out of the wait is the slice. */
        await using (var holder = new NpgsqlConnection(scratch.ConnectionString))
        {
            await holder.OpenAsync(ct);
            await ExecAsync(holder, "BEGIN; LOCK TABLE collect.collection_log_daily IN ACCESS EXCLUSIVE MODE;", ct);
            try
            {
                await DarlingWorker.RunCollectionLogDailyStepAsync(recorder, connection, TimeSpan.FromSeconds(1), now, logger, sweep.Token);
            }
            finally
            {
                await ExecAsync(holder, "ROLLBACK", ct);
            }
        }

        /* A canceled slice can leave the connection closed, and the sweep reopens it before its next step. */
        if (connection.State != ConnectionState.Open)
        {
            await connection.CloseAsync();
            await connection.OpenAsync(ct);
        }

        Assert.False(sweep.IsCancellationRequested);
        var cut = Assert.Single((await StorePassSteps.ReadAsync(source, now.AddDays(-1), now.AddDays(1), null, null, 10, ct)).Rows);
        Assert.Equal("collection_log_daily", cut.Step);
        Assert.Equal(StorePassSteps.StoreSelfMetricsPass, cut.Pass);
        Assert.Equal(StorePassSteps.OutcomeFailed, cut.Outcome);
        Assert.Equal(StorePassSteps.Recorder.CutShortDetail, cut.Detail);
        Assert.Single(logger.Lines, line => line.Contains("Collection log daily rollup failed", StringComparison.Ordinal));
        Assert.DoesNotContain(logger.Lines, line => line.Contains("hourly", StringComparison.OrdinalIgnoreCase));
        Assert.Empty(await StoredAsync(connection, ct));

        await DarlingWorker.RunCollectionLogDailyStepAsync(recorder, connection, CollectionLogDaily.PassSliceBudget, now, logger, sweep.Token);
        var stored = await StoredAsync(connection, ct);
        Assert.NotEmpty(stored);
        var done = (await StorePassSteps.ReadAsync(source, now.AddDays(-1), now.AddDays(1), null, "collection_log_daily", 10, ct)).Rows.First();
        Assert.Equal(StorePassSteps.OutcomeOk, done.Outcome);
        Assert.Equal((long?)stored.Count, done.Built);
        Assert.Equal((long?)0L, done.Removed);

        sweep.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => DarlingWorker.RunCollectionLogDailyStepAsync(recorder, connection, CollectionLogDaily.PassSliceBudget, now, logger, sweep.Token));
    }

    /// <summary>
    /// The statement's rows equal the raw count in the full state, with one closed day not stored (a writer one day late), with an empty table, with a gap in the
    /// middle of the stored run (the run ends at the gap), and for a quiet day stored as zero (no row in the answer).
    /// </summary>
    [Fact]
    public async Task TheStatement_ReturnsTheRawRows_InEveryStateOfTheTable()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, today) = await SeedAsync(connection, ct);
        var start = today.AddDays(-(SpanDays - 1));
        var end = today.AddDays(1);

        /* Empty table: the whole window reads raw and hourly. */
        await AssertSameAsRawAsync(connection, Busy, start, end, now, ct);
        var empty = await CollectionLogDaily.ReadRunAsync(connection, null, Busy, start, end, now, ct);
        Assert.Equal((start, start), (empty.Lo, empty.Hi));

        await CollectionLogDaily.RollUpAsync(connection, now, null, ct);
        var lastClosed = CollectionLogDaily.ClosedDaysEnd(now).AddDays(-1);

        /* Full state, both servers; the quiet server's zero day is not in its answer. */
        await AssertSameAsRawAsync(connection, Busy, start, end, now, ct);
        var quietRows = await AssertSameAsRawAsync(connection, Quiet, start, end, now, ct);
        Assert.DoesNotContain(today.AddDays(-QuietDaysAgo), quietRows.Keys);
        var full = await CollectionLogDaily.ReadRunAsync(connection, null, Busy, start, end, now, ct);
        Assert.Equal(lastClosed.AddDays(1), full.Hi);
        Assert.True(full.Lo >= start && full.Lo < full.Hi);

        /* A closed day not stored: the writer is one day late. */
        await ExecAsync(connection, $"DELETE FROM collect.collection_log_daily WHERE day = '{Ts(lastClosed)}'::timestamp", ct);
        await AssertSameAsRawAsync(connection, Busy, start, end, now, ct);
        await AssertSameAsRawAsync(connection, Quiet, start, end, now, ct);

        /* A gap in the middle of the stored run: the run ends at it, and everything after reads hourly and raw. */
        var gap = today.AddDays(-4);
        await ExecAsync(connection, $"DELETE FROM collect.collection_log_daily WHERE day = '{Ts(gap)}'::timestamp", ct);
        var run = await CollectionLogDaily.ReadRunAsync(connection, null, Busy, start, end, now, ct);
        Assert.Equal(gap, run.Hi);
        await AssertSameAsRawAsync(connection, Busy, start, end, now, ct);
        await AssertSameAsRawAsync(connection, Quiet, start, end, now, ct);
    }

    /// <summary>
    /// Windows that do not line up with the stored days: a start and an end inside a day (the end inside the open hour), a historic window that ends inside a stored
    /// day, and a closed hour the hourly rollup has not reached, on a day that is stored and on today.
    /// </summary>
    [Fact]
    public async Task TheStatement_ReturnsTheRawRows_ForUnalignedHistoricAndUnrolledWindows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the collection log daily live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var (now, today) = await SeedAsync(connection, ct);
        await CollectionLogDaily.RollUpAsync(connection, now, null, ct);
        var currentHour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);

        /* An unrolled closed hour on a stored day (its hourly rows are gone) and one on today. */
        await ExecAsync(connection, $"DELETE FROM collect.collection_log_hourly WHERE hour_start = '{Ts(today.AddDays(-2).AddHours(9))}'::timestamp", ct);
        if (currentHour > today.AddHours(2))
        {
            await ExecAsync(connection, $"DELETE FROM collect.collection_log_hourly WHERE hour_start = '{Ts(currentHour.AddHours(-2))}'::timestamp", ct);
        }

        var start = today.AddDays(-(SpanDays - 1));
        await AssertSameAsRawAsync(connection, Busy, start.AddHours(5).AddMinutes(30), now, now, ct);
        await AssertSameAsRawAsync(connection, Busy, start.AddDays(2).AddHours(3), today.AddDays(1), now, ct);
        await AssertSameAsRawAsync(connection, Busy, start, today.AddDays(-5).AddHours(5), now, ct);
        await AssertSameAsRawAsync(connection, Busy, today.AddDays(-9), today.AddDays(-3), now, ct);
        await AssertSameAsRawAsync(connection, Quiet, start, today.AddDays(1), now, ct);
    }

    /// <summary>
    /// Seeds two monitored servers and a raw log of <see cref="SpanDays"/> days of runs (two collectors and the cycle row every ten minutes, errors on a pattern), with the
    /// second server silent on one day, then rolls the hourly table up and removes its rows older than three days, so the older days read raw.
    /// </summary>
    private static async Task<(DateTime Now, DateTime Today)> SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var now = LiveClock.Now();
        var today = DateTime.SpecifyKind(now.Date, DateTimeKind.Unspecified);
        var start = today.AddDays(-SpanDays);
        await ExecAsync(connection, $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({Busy}, 'busy', 'host-a'), ({Quiet}, 'quiet', 'host-b')", ct);
        var quietDay = today.AddDays(-QuietDaysAgo);
        await ExecAsync(connection, $"""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
            SELECT row_number() OVER (ORDER BY s.sid, g.ts, c.name) + s.sid::bigint * 1000000, s.sid, 'srv', c.name, g.ts, 100,
                   CASE WHEN c.name = 'wait_stats' AND extract(minute FROM g.ts)::int % 20 = 0 THEN 'ERROR' ELSE 'SUCCESS' END, NULL, 5
            FROM generate_series('{Ts(start)}'::timestamp, '{Ts(now.AddMinutes(-1))}'::timestamp, interval '10 minutes') AS g(ts)
            CROSS JOIN (VALUES ({Busy}), ({Quiet})) AS s(sid)
            CROSS JOIN (VALUES ('wait_stats'), ('query_stats'), ('collection_cycle'), ('analysis_pass')) AS c(name)
            WHERE NOT (s.sid = {Quiet} AND g.ts >= '{Ts(quietDay)}'::timestamp AND g.ts < '{Ts(quietDay.AddDays(1))}'::timestamp)
            """, ct);
        for (var pass = 0; pass < 20; pass++)
        {
            if ((await CollectionLogHourly.RollUpAsync(connection, now, null, ct)).Written == 0)
            {
                break;
            }
        }

        await ExecAsync(connection, $"DELETE FROM collect.collection_log_hourly WHERE hour_start < '{Ts(today.AddDays(-3))}'::timestamp", ct);
        return (now, today);
    }

    /// <summary>Runs the statement as production does for the window and compares its collection rows (days with runs) with the raw count. Returns them.</summary>
    private static async Task<Dictionary<DateTime, (long Runs, long Errors)>> AssertSameAsRawAsync(NpgsqlConnection connection, int serverId, DateTime start, DateTime end, DateTime now, CancellationToken ct)
    {
        var expected = (await RawAsync(connection, serverId, start, end, ct)).ToDictionary(pair => pair.Key.Day, pair => pair.Value);
        Assert.NotEmpty(expected);
        var actual = new Dictionary<DateTime, (long, long)>();
        await using (var transaction = await CollectionLogDaily.BeginReadAsync(connection, ct))
        {
            var run = await CollectionLogDaily.ReadRunAsync(connection, transaction, serverId, start, end, now, ct);
            await using var command = new NpgsqlCommand(DailySummarySql.RangeSql, connection, transaction);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = EventWindowFloor.For(start) });
            CollectionLogDaily.BindRun(command.Parameters, run, listBound: false);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var day = reader.GetOrdinal("day");
            var runs = reader.GetOrdinal("collection_runs");
            var errors = reader.GetOrdinal("collection_errors");
            while (await reader.ReadAsync(ct))
            {
                if (reader.GetInt64(runs) > 0)
                {
                    actual[reader.GetDateTime(day)] = (reader.GetInt64(runs), reader.GetInt64(errors));
                }
            }
        }

        Assert.Equal(expected.OrderBy(pair => pair.Key).ToList(), actual.OrderBy(pair => pair.Key).ToList());
        return actual;
    }

    /// <summary>The plain raw count per (server, day) over <c>[start, end)</c> with the raw arm's filter, for one server or (null) both.</summary>
    private static async Task<Dictionary<(int Server, DateTime Day), (long Runs, long Errors)>> RawAsync(NpgsqlConnection connection, int? serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var rows = new Dictionary<(int, DateTime), (long, long)>();
        await using var command = new NpgsqlCommand(
            "SELECT server_id, date_trunc('day', collection_time), COUNT(*), COUNT(*) FILTER (WHERE status = 'ERROR') FROM collect.collection_log "
            + "WHERE collection_time >= $1 AND collection_time < $2 AND ($3::integer IS NULL OR server_id = $3) AND collector_name NOT IN ('collection_cycle', 'analysis_pass') GROUP BY 1, 2", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId.HasValue ? serverId.Value : DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[(reader.GetInt32(0), reader.GetDateTime(1))] = (reader.GetInt64(2), reader.GetInt64(3));
        }

        return rows;
    }

    private static async Task<Dictionary<(int Server, DateTime Day), (long Runs, long Errors)>> StoredAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var rows = new Dictionary<(int, DateTime), (long, long)>();
        await using var command = new NpgsqlCommand("SELECT server_id, day, runs, errs FROM collect.collection_log_daily", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[(reader.GetInt32(0), reader.GetDateTime(1))] = (reader.GetInt64(2), reader.GetInt64(3));
        }

        return rows;
    }

    private static async Task<DateTime?> OldestRawAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT MIN(collection_time) FROM collect.collection_log", connection);
        return await command.ExecuteScalarAsync(ct) is DateTime moment ? moment : null;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
}
