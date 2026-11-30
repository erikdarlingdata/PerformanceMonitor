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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098: the Daily Summary's wait part reads raw <c>wait_stats</c> for every day the wait rollups do not hold. A window longer than
/// the store's data (a year over a store that keeps a few months) has hundreds of such days with no rows at all, and a probe for each
/// made the first read of the longest window the slowest statement of the tool. The days that read raw are cut into islands of
/// consecutive days and each island is one probe grouped by day.
///
/// <para>The oracle is the statement as it was before the change (kept below as text): over a seeded store whose daily rollup reaches
/// further back than raw, with holes in both, an hourly rollup under two days, and an open day, the two statements return the same rows
/// for a window of a year and of a month, with the daily rollup alone and with the hourly one, from midnight and from mid-day. The red proof
/// is a count: the ranges the statement probes, which follow the holes and not the days.</para>
///
/// <para>Settings the fix depends on, and the pairs the tests cover: window length (366 days, 30 days) with the days past the
/// data's horizon in it or not (the year has them, the month does not), rollup coverage (daily only, daily and hourly, none: a plain
/// store reads the raw statement and has no island), window edge (midnight, mid-day), and the reply budget (a cut reply and a whole
/// one, whose counts add up).</para>
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/> and
/// drops it whole.</para>
/// </summary>
public sealed class DailySummaryWaitIslandsLiveTests
{
    private const int ServerId = 10098;
    private const string ServerName = "wait-islands";
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 tests.";
    private const int RawDays = 35;
    private const int RollupDays = 100;
    private const int ReplyDays = 150;
    private const int PastRawHoleDaysBack = 60;
    private const int HeldHoursOnYesterday = 12;

    /// <summary>The daily-only wait statement before the island form: one lateral probe per open day.</summary>
    private const string OldDailyOnly = """
        WITH wait_covered AS (
            SELECT bucket AS d
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            GROUP BY bucket
        ),
        wait_per_spelling AS (
            SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            UNION ALL
            SELECT x.d, r.wait_type, r.ms
            FROM (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                WHERE NOT EXISTS (SELECT 1 FROM wait_covered AS c WHERE c.d = g.d)
                OFFSET 0
            ) AS x
            CROSS JOIN LATERAL (
                SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms
                FROM v_wait_stats AS w
                WHERE w.server_id = $1
                AND   w.collection_time >= GREATEST(x.d, $2)
                AND   w.collection_time < LEAST(x.d + INTERVAL '1 day', $3)
                AND   w.delta_wait_time_ms > 0
                GROUP BY w.wait_type
            ) AS r
        ),
        """;

    /// <summary>The daily and hourly wait statement before the island form: one lateral probe per open day with no held hour.</summary>
    private const string OldWithHourly = """
        WITH wait_covered AS (
            SELECT bucket AS d
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            GROUP BY bucket
        ),
        wait_open_days AS (
            SELECT g.d
            FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
            WHERE NOT EXISTS (SELECT 1 FROM wait_covered AS c WHERE c.d = g.d)
            OFFSET 0
        ),
        wait_hourly AS (
            SELECT h.bucket AS hr, h.wait_type, h.delta_wait_time_ms AS ms
            FROM collect.wait_stats_hourly AS h
            WHERE h.server_id = $1 AND h.bucket >= $2 AND h.bucket + INTERVAL '1 hour' <= $3
            AND   date_trunc('day', h.bucket) IN (SELECT o.d FROM wait_open_days AS o)
        ),
        wait_hour_held AS (
            SELECT DISTINCT hr FROM wait_hourly
        ),
        wait_raw_ranges AS (
            SELECT o.d, o.d AS lo, o.d + INTERVAL '1 day' AS hi
            FROM wait_open_days AS o
            WHERE NOT EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE date_trunc('day', k.hr) = o.d)
            UNION ALL
            SELECT o.d, s.hr AS lo, s.hr + INTERVAL '1 hour' AS hi
            FROM wait_open_days AS o
            CROSS JOIN LATERAL generate_series(o.d, o.d + INTERVAL '23 hours', INTERVAL '1 hour') AS s(hr)
            WHERE EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE date_trunc('day', k.hr) = o.d)
            AND   s.hr < $3
            AND   s.hr + INTERVAL '1 hour' > $2
            AND   NOT EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE k.hr = s.hr)
        ),
        wait_per_spelling AS (
            SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            UNION ALL
            SELECT date_trunc('day', hr) AS d, wait_type, ms
            FROM wait_hourly
            UNION ALL
            SELECT x.d, r.wait_type, r.ms
            FROM (
                SELECT q.d, q.lo, q.hi
                FROM wait_raw_ranges AS q
                OFFSET 0
            ) AS x
            CROSS JOIN LATERAL (
                SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms
                FROM v_wait_stats AS w
                WHERE w.server_id = $1
                AND   w.collection_time >= GREATEST(x.lo, $2)
                AND   w.collection_time < LEAST(x.hi, $3)
                AND   w.delta_wait_time_ms > 0
                GROUP BY w.wait_type
            ) AS r
        ),
        """;

    private static readonly RollupAvailability DailyOnly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true);
    private static readonly RollupAvailability DailyAndHourly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true, WaitStatsHourly: true);

    [Fact]
    public async Task TheIslandStatement_ReturnsTheRowsOfTheStatementBeforeIt_ForEveryWindowCoverageAndEdge()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);
        var today = await SeedAsync(connection, ct);

        foreach (var withHourly in new[] { false, true })
        {
            foreach (var windowDays in new[] { 366, 30 })
            {
                foreach (var midDay in new[] { false, true })
                {
                    var start = today.AddDays(-(windowDays - 1)).AddHours(midDay ? 14.5 : 0);
                    var end = midDay ? today.AddHours(9).AddMinutes(10) : today.AddDays(1);
                    var rows = await AssertSameRowsAsync(connection, start, end, withHourly, ct);
                    Assert.True(rows >= (midDay ? 25 : 30), $"hourly {withHourly}, {windowDays} days, mid-day {midDay}: the window holds waits on a row per day, got {rows}");
                    if (windowDays == 366 && !midDay)
                    {
                        Assert.True(rows < windowDays - 100, $"a year over {RollupDays} days of data keeps the days past the horizon out of the rows, got {rows}");
                    }
                }
            }
        }
    }

    [Fact]
    public async Task TheStatement_ProbesOneRangePerIsland_NotOnePerDay()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);
        var today = await SeedAsync(connection, ct);

        foreach (var withHourly in new[] { false, true })
        {
            foreach (var windowDays in new[] { 366, 30 })
            {
                var start = today.AddDays(-(windowDays - 1));
                var end = today.AddDays(1);

                /* The days neither rollup answers whole, read from the store: the days the statement has to read raw. */
                var openDays = await OpenDaysAsync(connection, start, end, withHourly, ct);
                var islands = Islands(openDays);
                var ranges = await ProbedRangesAsync(connection, start, end, withHourly, ct);
                Assert.True(ranges > 0, "the seeded store has days the rollups do not hold");
                var hourRanges = withHourly ? HeldHoursOnYesterday : 0;
                Assert.True(
                    ranges >= islands && ranges <= islands + hourRanges,
                    $"hourly {withHourly}, {windowDays} days: {openDays.Count} days read raw in {islands} islands (and at most {hourRanges} single hours), and the statement probes {ranges} ranges");
                if (windowDays == 366)
                {
                    Assert.True(openDays.Count > 200, $"a year over {RollupDays} days of rollup has days past the horizon, got {openDays.Count} open days");
                }
            }
        }
    }

    [Fact]
    public async Task TheReply_AddsUp_WhetherTheBudgetCutsItOrNot_AndKeepsTheWaitsOfEveryDayItLists()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);
        var today = await SeedAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* One collector run on each of the last ReplyDays days: every one of them is a day of the reply, with or without waits. */
        for (var back = 0; back < ReplyDays; back++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                CollectionIdGenerator.Next(), ServerId, ServerName, "wait_stats",
                DarlingMcpTestData.Naive(today.AddDays(-back).AddHours(1)), 100, "SUCCESS", null, 10, 80, 20);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        DarlingHealthReader.ResetRangeCacheForTests();
        try
        {
            var month = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(dataSource, ServerName, 30)).RootElement;
            Assert.False(month.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(30, month.GetProperty("day_count").GetInt32());
            Assert.All(month.GetProperty("days").EnumerateArray(), day => Assert.True(day.GetProperty("total_wait_time_sec").GetDouble() > 0, day.GetProperty("summary_date").GetString()));

            var year = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(dataSource, ServerName, 366)).RootElement;
            var days = year.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(days.Count, year.GetProperty("day_count").GetInt32());
            Assert.True(year.GetProperty("budget_truncated").GetBoolean());
            Assert.Contains($"{ReplyDays} days were read; only {days.Count} fit", year.GetProperty("budget_note").GetString(), StringComparison.Ordinal);

            /* The days the reply keeps are the newest ones, whole, and every one that has waits in the store carries them. */
            for (var i = 0; i < days.Count; i++)
            {
                var expected = today.AddDays(i - (days.Count - 1)).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
                Assert.Equal(expected, days[i].GetProperty("summary_date").GetString());
                var back = (today - DateTime.ParseExact(expected, "yyyy-MM-dd", CultureInfo.InvariantCulture)).Days;
                var hasWaits = back <= RollupDays && back != PastRawHoleDaysBack;
                Assert.Equal(hasWaits, days[i].GetProperty("total_wait_time_sec").GetDouble() > 0);
            }
        }
        finally
        {
            DarlingHealthReader.ResetRangeCacheForTests();
        }
    }

    private static string Statement(DateTime start, bool withHourly, bool before)
    {
        var availability = withHourly ? DailyAndHourly : DailyOnly;
        var coverage = new RollupCoverage(new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);
        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start);
        if (!before)
        {
            return sql;
        }

        var block = withHourly ? DailySummarySql.WaitPerSpellingFromRollupWithHourly : DailySummarySql.WaitPerSpellingFromRollup;
        var old = sql.Replace(block, withHourly ? OldWithHourly : OldDailyOnly, StringComparison.Ordinal);
        Assert.NotEqual(sql, old);
        return old;
    }

    /// <summary>The ranges the statement hands the raw probe: <c>wait_raw_ranges</c>, counted by cutting the statement's own wait CTEs at the CTE that
    /// reads them. Minus one when the statement has no such CTE, which is the statement before the island form for the daily rollup alone.</summary>
    private static async Task<long> ProbedRangesAsync(NpgsqlConnection connection, DateTime start, DateTime end, bool withHourly, CancellationToken ct)
    {
        var block = withHourly ? DailySummarySql.WaitPerSpellingFromRollupWithHourly : DailySummarySql.WaitPerSpellingFromRollup;
        var cut = block.IndexOf("wait_per_spelling AS (", StringComparison.Ordinal);
        if (cut < 0 || !block.Contains("wait_raw_ranges AS (", StringComparison.Ordinal))
        {
            return -1;
        }

        var sql = block[..cut].TrimEnd().TrimEnd(',') + "\nSELECT count(*) FROM wait_raw_ranges";
        return await ScalarAsync<long>(connection, sql.Replace("$1", ServerId.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal).Replace("$2", $"'{Ts(start)}'::timestamp", StringComparison.Ordinal).Replace("$3", $"'{Ts(end)}'::timestamp", StringComparison.Ordinal), ct);
    }

    /// <summary>The days in [start, end) that neither rollup holds whole: for the hourly form, the ones with no held hour too (the ones the statement reads raw as a whole day).</summary>
    private static async Task<List<DateTime>> OpenDaysAsync(NpgsqlConnection connection, DateTime start, DateTime end, bool withHourly, CancellationToken ct)
    {
        var held = withHourly
            ? $"AND NOT EXISTS (SELECT 1 FROM collect.wait_stats_hourly AS h WHERE h.server_id = {ServerId} AND h.bucket >= g.d AND h.bucket < g.d + interval '1 day' AND h.bucket >= '{Ts(start)}' AND h.bucket + interval '1 hour' <= '{Ts(end)}')"
            : string.Empty;
        var sql = $@"
SELECT g.d FROM generate_series(date_trunc('day', '{Ts(start)}'::timestamp), '{Ts(end)}'::timestamp - interval '1 microsecond', interval '1 day') AS g(d)
WHERE NOT EXISTS (SELECT 1 FROM collect.wait_stats_daily AS w WHERE w.server_id = {ServerId} AND w.bucket = g.d AND w.bucket >= '{Ts(start)}' AND w.bucket + interval '1 day' <= '{Ts(end)}')
{held}
ORDER BY g.d";
        var days = new List<DateTime>();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    private static int Islands(List<DateTime> days)
    {
        var count = 0;
        for (var i = 0; i < days.Count; i++)
        {
            if (i == 0 || days[i] != days[i - 1].AddDays(1))
            {
                count++;
            }
        }

        return count;
    }

    private static async Task<long> AssertSameRowsAsync(NpgsqlConnection connection, DateTime start, DateTime end, bool withHourly, CancellationToken ct)
    {
        const string types = "int, timestamp, timestamp, timestamp";
        var args = $"{ServerId}, '{Ts(start)}', '{Ts(end)}', '{Ts(EventWindowFloor.For(start))}'";
        await ExecuteAsync(connection, "DROP TABLE IF EXISTS pg_temp.ws_before; DROP TABLE IF EXISTS pg_temp.ws_after; DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, $"PREPARE ws_before_q({types}) AS {Statement(start, withHourly, before: true)}", ct);
        await ExecuteAsync(connection, $"PREPARE ws_after_q({types}) AS {Statement(start, withHourly, before: false)}", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE ws_before AS EXECUTE ws_before_q({args})", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE ws_after AS EXECUTE ws_after_q({args})", ct);

        var rows = await ScalarAsync<long>(connection, "SELECT count(*) FROM ws_before", ct);
        Assert.Equal(rows, await ScalarAsync<long>(connection, "SELECT count(*) FROM ws_after", ct));
        Assert.Equal(0L, await ScalarAsync<long>(connection, "SELECT count(*) FROM (SELECT * FROM ws_before EXCEPT SELECT * FROM ws_after) AS x", ct));
        Assert.Equal(0L, await ScalarAsync<long>(connection, "SELECT count(*) FROM (SELECT * FROM ws_after EXCEPT SELECT * FROM ws_before) AS x", ct));
        return rows;
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task<NpgsqlConnection> BuildTimescaleStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10098 tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return connection;
    }

    /// <summary>
    /// A store shaped like one whose data is shorter than the longest window: raw waits for <see cref="RawDays"/> days, an hourly sample
    /// every hour for five wait types, and a daily rollup that reaches <see cref="RollupDays"/> days back (the rollup outlives raw). Holes: a
    /// day of the rollup inside raw (read raw), one of its days past raw (nothing to read), and two recent days the daily rollup lacks, of
    /// which the hourly rollup holds the first whole and the second in part. Returns the UTC day the clock is on.
    /// </summary>
    private static async Task<DateTime> SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var now = LiveClock.Now();
        var today = now.Date;
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1009800000 + row_number() OVER (), t, {ServerId}, '{ServerName}', w.wait_type, 5,
       ((extract(epoch FROM t)::bigint / 60 * w.k * 37 + w.k * 101) % 997) + 1,
       60
FROM generate_series(date_trunc('day', $1::timestamp) - interval '{RawDays - 1} days', $1::timestamp, interval '1 hour') AS t
CROSS JOIN (VALUES ('SOS_SCHEDULER_YIELD', 1), ('PAGEIOLATCH_SH ', 2), ('PAGEIOLATCH_SH', 3), ('CXCONSUMER', 4), ('WRITELOG', 5)) AS w(wait_type, k)", connection) { CommandTimeout = 300 })
        {
            seed.Parameters.AddWithValue(now);
            await seed.ExecuteNonQueryAsync(ct);
        }

        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        await using (var compress = new NpgsqlCommand(
            "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('collect.wait_stats', older_than => $1::timestamp - interval '2 days') AS c", connection) { CommandTimeout = 300 })
        {
            compress.Parameters.AddWithValue(now);
            await compress.ExecuteNonQueryAsync(ct);
        }

        Assert.True(await TimescaleSupport.BackfillWaitStatsDailyAsync(connection, null, now, ct), "the backfill fills the closed days raw holds");

        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        Assert.NotNull(materialization);
        var table = $"\"{materialization!.Value.Schema}\".\"{materialization.Value.Name}\"";

        /* The rollup outlives raw: days past the raw window, back to RollupDays. */
        await ExecuteAsync(connection, $@"
INSERT INTO {table} (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, d, w.wait_type, 100 * w.k + extract(day FROM d)::int
FROM generate_series('{Ts(today.AddDays(-RollupDays))}'::timestamp, '{Ts(today.AddDays(-RawDays))}'::timestamp, interval '1 day') AS d
CROSS JOIN (VALUES ('SOS_SCHEDULER_YIELD', 1), ('PAGEIOLATCH_SH', 2), ('WRITELOG', 3)) AS w(wait_type, k)", ct);

        /* Holes: one inside raw (the day reads raw), one past it (nothing holds it), and the two recent days the daily rollup has not reached. */
        foreach (var back in new[] { 10, PastRawHoleDaysBack, 2, 1 })
        {
            await ExecuteAsync(connection, $"DELETE FROM {table} WHERE server_id = {ServerId} AND bucket = '{Ts(today.AddDays(-back))}'", ct);
        }

        /* The hourly rollup holds the whole of two days back and the first half of yesterday. */
        await ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.WaitStatsHourlyView}'::regclass, '{Ts(today.AddDays(-2))}'::timestamp, '{Ts(today.AddDays(-1).AddHours(12))}'::timestamp)", ct);
        await ExecuteAsync(connection, "ANALYZE", ct);
        return today;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }
}
