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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11408: the PLAN_REGRESSION daily read's live floor walks the built days from the later of the window floor and the day of the server's
/// oldest row in the latest interval table. The latest table keeps 15 days, so on a 168 hour window the window floor is older than every row
/// it holds. A walk that started there stopped on the first unbuilt (empty) day and bound a floor below every latest partition.
///
/// <para>The store has built days from T-12 through T-3, latest rows from T-12 on, a server whose captures report sixty-minute intervals, and a
/// read anchored at the end of the day before T, so T-2 is the first unbuilt day. The window floor is 22 days back, ten days before the
/// first built day.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres and then works entirely inside it. */
public sealed class PlanRegressionLiveFloorOldestRowLiveTests
{
    private const int ServerA = -11408201;
    private const int ServerB = -11408202;
    private const int ServerEmpty = -11408203;
    private const int QueriesPerDay = 40;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 live tests.";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task WhenTheBuiltDaysStartAfterTheWindowFloor_TheLiveFloorIsOneIntervalBelowTheFirstUnbuiltDay()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await RigAsync(BaseConnectionString!, olderUnbuiltRow: false, ct);

        var resolved = await PgFactCollector.ResolvePlanRegressionLiveFloorAsync(
            rig.Connection, null, ServerA, rig.WindowFloor, rig.BuiltDays, rig.End, rig.Now, 60, ct);
        Assert.True(resolved > rig.WindowFloor,
            $"the live floor {resolved:O} sits at or below the window floor {rig.WindowFloor:O}: the latest table holds no row that old, so the read admits every latest partition");
        Assert.Equal(rig.FirstUnbuilt.AddHours(-1), resolved);

        /* The probe is an ordered index probe (a limit over the partitions' index scans), not a scan of the table. */
        await using var explain = new NpgsqlCommand("EXPLAIN (COSTS OFF) " + PgFactCollector.OldestLatestRowSql, rig.Connection);
        explain.Parameters.AddWithValue(ServerA);
        var plan = new List<string>();
        await using (var reader = await explain.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                plan.Add(reader.GetString(0).Trim());
            }
        }

        var planText = string.Join(" / ", plan);
        Assert.StartsWith("Limit", planText, StringComparison.Ordinal);
        Assert.Contains("Index", planText, StringComparison.Ordinal);
        Assert.DoesNotContain("Seq Scan", planText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WhenTheBuiltDaysStartAfterTheWindowFloor_TheDailyReadReturnsTheRowsOfTheWholeDayFloor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await RigAsync(BaseConnectionString!, olderUnbuiltRow: false, ct);

        var resolved = await PgFactCollector.ResolvePlanRegressionLiveFloorAsync(
            rig.Connection, null, ServerA, rig.WindowFloor, rig.BuiltDays, rig.End, rig.Now, 60, ct);
        var wholeDay = PgFactCollector.PlanRegressionLiveFloorWithWatermarks(rig.WindowFloor, rig.BuiltDays);
        Assert.True(resolved > wholeDay, $"the resolved floor {resolved:O} is not above the whole-day floor {wholeDay:O}");

        var narrow = await ReadAsync(rig, rig.BuiltDays, resolved, ct);
        var wide = await ReadAsync(rig, rig.BuiltDays, wholeDay, ct);
        Assert.NotEmpty(narrow);
        Assert.Contains(narrow, r => r.StartsWith("900001|", StringComparison.Ordinal));
        Assert.Equal(wide, narrow);
    }

    [Fact]
    public async Task ALatestRowOlderThanTheFirstBuiltDay_StartsTheWalkAtItsDay_AndIsInTheAnswer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await RigAsync(BaseConnectionString!, olderUnbuiltRow: true, ct);

        var firstBuilt = rig.BuiltDays.Min(b => b.Day).ToDateTime(TimeOnly.MinValue);
        var oldDay = rig.OlderRowFirstExecution.Date;
        Assert.True(oldDay < firstBuilt, "the seeded row must sit on an unbuilt day below the first built day");

        var resolved = await PgFactCollector.ResolvePlanRegressionLiveFloorAsync(
            rig.Connection, null, ServerA, rig.WindowFloor, rig.BuiltDays, rig.End, rig.Now, 60, ct);
        Assert.True(resolved <= rig.OlderRowFirstExecution,
            $"the live floor {resolved:O} is above the first execution {rig.OlderRowFirstExecution:O} of a row on an unbuilt day: the read drops it");
        Assert.Equal(oldDay.AddDays(-1), resolved);
        Assert.True(resolved > rig.WindowFloor);

        var narrow = await ReadAsync(rig, rig.BuiltDays, resolved, ct);
        var wide = await ReadAsync(rig, rig.BuiltDays, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(rig.WindowFloor, rig.BuiltDays), ct);
        Assert.Contains(narrow, r => r.StartsWith("900003|", StringComparison.Ordinal));
        Assert.Equal(wide, narrow);
    }

    [Fact]
    public async Task AServerWithNoLatestRow_KeepsTheWholeDayFloorBelowTheWindowFloor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await RigAsync(BaseConnectionString!, olderUnbuiltRow: false, ct);

        var wholeDay = PgFactCollector.PlanRegressionLiveFloorWithWatermarks(rig.WindowFloor, rig.BuiltDays);
        Assert.Equal(rig.WindowFloor.AddDays(-1), wholeDay);
        var resolved = await PgFactCollector.ResolvePlanRegressionLiveFloorAsync(
            rig.Connection, null, ServerEmpty, rig.WindowFloor, rig.BuiltDays, rig.End, rig.Now, 60, ct);
        Assert.Equal(wholeDay, resolved);
    }

    [Fact]
    public async Task APartialFirstBuiltDay_SetsTheFloorAtItsWatermark_NotBelowTheWindowFloor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await RigAsync(BaseConnectionString!, olderUnbuiltRow: false, ct);

        var first = rig.BuiltDays.Min(b => b.Day);
        var watermark = first.ToDateTime(TimeOnly.MinValue).AddHours(6);
        var partial = rig.BuiltDays.Select(b => b.Day == first ? new PlanRegressionDaily.BuiltDay(b.Day, watermark) : b).ToList();
        var resolved = await PgFactCollector.ResolvePlanRegressionLiveFloorAsync(
            rig.Connection, null, ServerA, rig.WindowFloor, partial, rig.End, rig.Now, 60, ct);
        Assert.Equal(watermark, resolved);
    }

    /* ---------------------------------------------------------------------------------------------------------- */

    private sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required DateTime End { get; init; }
        public required DateTime Now { get; init; }
        public required DateTime WindowFloor { get; init; }
        public required List<PlanRegressionDaily.BuiltDay> BuiltDays { get; init; }
        public DateTime OlderRowFirstExecution { get; init; }
        public DateTime FirstUnbuilt => End.Date.AddDays(-1);

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task<Rig> RigAsync(string baseCs, bool olderUnbuiltRow, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseCs, ct, emptyStore: true);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, QueryStoreBackgroundIndexes.LatestServerFirstExec, NullLogger.Instance, ct);

            /* One anchor owns both ends: the day after the pass's end day is "today", so no midnight between two clock reads can split them. */
            var end = LiveClock.AnchoredEndNotAfterNow();
            var today = end.Date.AddDays(1);
            var now = today;
            /* A 168 hour pass: the comparison window is 14 days back from its start, seven days before the end. */
            var windowFloor = PgFactCollector.PlanRegressionWindowFloor(end.AddDays(-7).AddDays(-PgFactCollector.PlanRegressionWindowDays));
            var firstBuilt = today.AddDays(-12);

            await Exec(connection, "ALTER TABLE collect.query_store_interval_latest DISABLE TRIGGER trg_plan_regression_daily_late", ct);
            foreach (var server in new[] { ServerA, ServerB })
            {
                await using var seed = new NpgsqlCommand(@"
    INSERT INTO collect.query_store_interval_latest
    (
        server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
        collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
        last_execution_time, is_forced_plan, force_failure_count
    )
    SELECT
        @s, 'oldestdb', q, q * 10 + p, NULL, (q % 22) + 1,
        d.d + (q % 22) * interval '1 hour',
        d.d + (q % 22) * interval '1 hour' + interval '35 minutes',
        'hash' || (q * 10 + p), 'qh' || q, 100, 1000, 3000,
        d.d + (q % 22) * interval '1 hour' + interval '30 minutes', false, 0
    FROM generate_series(@f::timestamp, @t::timestamp, interval '1 day') AS d (d)
    CROSS JOIN generate_series(1, @q) AS q
    CROSS JOIN generate_series(1, 2) AS p", connection) { CommandTimeout = 120 };
                seed.Parameters.AddWithValue("s", server);
                seed.Parameters.AddWithValue("f", NpgsqlDbType.Timestamp, firstBuilt);
                seed.Parameters.AddWithValue("t", NpgsqlDbType.Timestamp, today);
                seed.Parameters.AddWithValue("q", QueriesPerDay);
                await seed.ExecuteNonQueryAsync(ct);

                await using var coverage = new NpgsqlCommand(
                    "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f) ON CONFLICT (server_id) DO UPDATE SET filled_since = EXCLUDED.filled_since",
                    connection);
                coverage.Parameters.AddWithValue("s", server);
                /* Filled since before the 168 hour pass's collection bound, so the pass reads the interval table. */
                coverage.Parameters.AddWithValue("f", NpgsqlDbType.Timestamp, today.AddDays(-40));
                await coverage.ExecuteNonQueryAsync(ct);
            }

            /* Another server holds a row older than every row of the first: the probe reads the first server's own oldest row. */
            await InsertAsync(connection, ServerB, 900009, 9000091, "0xOTHER", 10_000, today.AddDays(-14).AddHours(3), ct);

            var firstUnbuilt = end.Date.AddDays(-1);
            await InsertAsync(connection, ServerA, 900001, 9000011, "0xCHEAP", 10_000, end.Date.AddDays(-10).AddHours(10), ct);
            await InsertAsync(connection, ServerA, 900001, 9000012, "0xCOSTLY", 500_000, firstUnbuilt.AddMinutes(-20), ct);
            var older = today.AddDays(-14).AddHours(10);
            if (olderUnbuiltRow)
            {
                /* The query's cheap plan ran on an unbuilt day below the first built day: only the live half of the read sees it. */
                await InsertAsync(connection, ServerA, 900003, 9000031, "0xOLDCHEAP", 10_000, older, ct);
                await InsertAsync(connection, ServerA, 900003, 9000032, "0xOLDCOSTLY", 500_000, firstUnbuilt.AddMinutes(-20), ct);
            }

            await Exec(connection, "ALTER TABLE collect.query_store_interval_latest ENABLE TRIGGER trg_plan_regression_daily_late", ct);

            await using (var health = new NpgsqlCommand(@"
    INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
    SELECT row_number() OVER (), c.c, @s, 'oldest-row', 'oldestdb', 60
    FROM generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(c)", connection))
            {
                health.Parameters.AddWithValue("s", ServerA);
                health.Parameters.AddWithValue("from", NpgsqlDbType.Timestamp, today.AddDays(-25));
                health.Parameters.AddWithValue("to", NpgsqlDbType.Timestamp, today.AddHours(1));
                await health.ExecuteNonQueryAsync(ct);
            }

            /* Days T-12 through T-3 built whole for both servers. */
            for (var day = firstBuilt; day <= today.AddDays(-3); day = day.AddDays(1))
            {
                foreach (var server in new[] { ServerA, ServerB })
                {
                    await PlanRegressionDaily.BuildDayAsync(connection, server, DateOnly.FromDateTime(day), now, ct);
                }
            }

            await Exec(connection, "ANALYZE collect.query_store_interval_latest", ct);
            await Exec(connection, "ANALYZE collect.plan_regression_daily", ct);
            await Exec(connection, "ANALYZE collect.plan_regression_daily_built", ct);

            var built = await QueryStoreIntervalLatest.ReadBuiltDaysAsync(connection, null, ServerA, windowFloor, 60, null, _ => false, ct);
            var wholeBy = end.AddDays(-PgFactCollector.PlanRegressionSkewMarginDays);
            built = built.Where(b => b.ThroughOrDayEnd <= wholeBy).ToList();
            Assert.Equal(10, built.Count);
            Assert.Equal(DateOnly.FromDateTime(firstBuilt), built.Min(b => b.Day));
            Assert.True(firstBuilt > windowFloor.AddDays(1), "the first built day must be after the window floor");
            return new Rig { Scratch = scratch, Connection = connection, End = end, Now = now, WindowFloor = windowFloor, BuiltDays = built, OlderRowFirstExecution = older };
        }
        catch
        {
            /* The helper never returns a store it failed to finish, so the caller never owns one to drop. */
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task InsertAsync(NpgsqlConnection connection, int serverId, long queryId, long planId, string hash, long cpuUs, DateTime firstExec, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(@"
INSERT INTO collect.query_store_interval_latest
(
    server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
    collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
    last_execution_time, is_forced_plan, force_failure_count
)
VALUES (@s, 'oldestdb', @q, @p, NULL, @p, @first, @col, @h, @qh, 100, @cpu, @dur, @last, false, 0)", connection);
        cmd.Parameters.AddWithValue("s", serverId);
        cmd.Parameters.AddWithValue("q", queryId);
        cmd.Parameters.AddWithValue("p", planId);
        cmd.Parameters.AddWithValue("first", NpgsqlDbType.Timestamp, firstExec);
        cmd.Parameters.AddWithValue("col", NpgsqlDbType.Timestamp, firstExec.AddMinutes(55));
        cmd.Parameters.AddWithValue("h", hash);
        cmd.Parameters.AddWithValue("qh", "qh" + queryId);
        cmd.Parameters.AddWithValue("cpu", cpuUs);
        cmd.Parameters.AddWithValue("dur", cpuUs * 3);
        cmd.Parameters.AddWithValue("last", NpgsqlDbType.Timestamp, firstExec.AddMinutes(30));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The anchored daily statement bound the way the collector binds it with <paramref name="liveFloor"/>: the rows it returns.</summary>
    private static async Task<List<string>> ReadAsync(Rig rig, List<PlanRegressionDaily.BuiltDay> builtDays, DateTime liveFloor, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var run = new NpgsqlCommand(PgFactCollector.PlanRegressionDailyAsOfSql, rig.Connection);
        run.Parameters.AddWithValue(ServerA);
        run.Parameters.AddWithValue(NpgsqlDbType.Timestamp, rig.WindowFloor);
        run.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = builtDays.Select(b => b.Day).ToArray() });
        run.Parameters.AddWithValue(NpgsqlDbType.Timestamp, liveFloor);
        run.Parameters.AddWithValue(NpgsqlDbType.Timestamp, rig.WindowFloor.AddDays(-1));
        run.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = builtDays.Select(b => b.ThroughOrDayEnd).ToArray() });
        run.Parameters.AddWithValue(NpgsqlDbType.Timestamp, rig.End);
        await using var reader = await run.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i =>
                reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return rows;
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
