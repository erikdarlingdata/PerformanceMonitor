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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11247: the Daily Summary's wait part read <c>collect.wait_stats_daily</c> twice, once grouped by day to find the days the rollup holds and
/// once for the rows themselves. It now reads the rows once and takes the held days from them. The statement must return the same rows as the
/// text before the change (kept below, taken from commit 70c54e36b, the base of PR #11247's branch) at 366, 90 and 30 days, in a window that
/// opens and closes inside a day, on a day only the hourly rollup holds, on days the daily rollup has not reached, and across a day with no wait
/// rows at all. Both the daily-only and the daily-and-hourly shapes are compared.
///
/// <para>The seed is a year of daily rollup rows (inserted into the materialization the way the refresh would leave them), five days of hourly
/// rollup rows, three days of raw waits, a day only the hourly rollup holds, and a day nothing holds. Delete this class after the next release.</para>
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/>.</para>
/// </summary>
public sealed class DailySummaryWaitDailyReadOnceLiveTests
{
    private const int ServerId = 11247;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11247 test.";

    private static readonly RollupAvailability DailyOnly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true);
    private static readonly RollupAvailability DailyAndHourly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true, WaitStatsHourly: true);

    /* The wait part as it was at commit 70c54e36b (the daily-only shape). */
    private const string OldDailyOnlyChain = """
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

    /* The wait part as it was at commit 70c54e36b (the daily-and-hourly shape). */
    private const string OldHourlyChain = """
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

    [Fact]
    public async Task TheStatement_ReturnsTheRowsOfTheTextBeforeTheChange_AtEveryRange_AndEveryKindOfDay()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11247 test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var now = LiveClock.Now();
        var today = now.Date;
        var hourlyOnlyDay = today.AddDays(-20);
        var emptyDay = today.AddDays(-200);
        await SeedAsync(connection, now, hourlyOnlyDay, emptyDay, ct);

        var windows = new (string Name, DateTime From, DateTime To)[]
        {
            ("366 days", today.AddDays(-365), today.AddDays(1)),
            ("90 days", today.AddDays(-89), today.AddDays(1)),
            ("30 days", today.AddDays(-29), today.AddDays(1)),
            ("opens and closes inside a day", today.AddDays(-30).AddHours(7).AddMinutes(30), new DateTime(now.Year, now.Month, now.Day, now.Hour, 10, 0)),
            ("the hourly-only day", hourlyOnlyDay, hourlyOnlyDay.AddDays(1)),
            ("the empty day", emptyDay.AddDays(-1), emptyDay.AddDays(2)),
        };

        foreach (var (availability, oldChain, newChain, label) in new[]
        {
            (DailyOnly, OldDailyOnlyChain, DailySummarySql.WaitPerSpellingFromRollup, "daily only"),
            (DailyAndHourly, OldHourlyChain, DailySummarySql.WaitPerSpellingFromRollupWithHourly, "daily and hourly"),
        })
        {
            foreach (var window in windows)
            {
                var newSql = DailySummarySql.RangeSqlFor(RetentionTier.Daily, Coverage(availability), window.From);
                var oldSql = newSql.Replace(newChain, oldChain, StringComparison.Ordinal);
                Assert.NotEqual(newSql, oldSql);

                var bind = await DailySummaryRunBinder.CommandBinderAsync(connection, ServerId, window.From, window.To, ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(
                    connection, oldSql, bind, newSql, bind,
                    null, ct);
                /* The daily-only shape reads the hourly-only day from raw, which holds no row of it: no rows there is the right answer. */
                if (!(label == "daily only" && window.Name == "the hourly-only day"))
                {
                    Assert.True(rows > 0, $"{label}, {window.Name}: the seed gives the statement rows to compare");
                }
            }
        }
    }

    private static RollupCoverage Coverage(RollupAvailability availability)
        => new(new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    /// <summary>Raw waits for the last three days, daily rollup rows for a year but the last two days, a day and a hole the daily rollup lacks,
    /// hourly rollup rows for five days and for the hourly-only day, for two servers and seven wait types (two of them one wait type under two spellings).</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime now, DateTime hourlyOnlyDay, DateTime emptyDay, CancellationToken ct)
    {
        var today = now.Date;
        var daily = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        var hourly = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsHourlyView, ct);
        Assert.NotNull(daily);
        Assert.NotNull(hourly);
        const string types = "(VALUES ('SOS_SCHEDULER_YIELD', 1), ('PAGEIOLATCH_SH ', 2), ('PAGEIOLATCH_SH', 3), ('CXCONSUMER', 4), ('WRITELOG', 5), ('LCK_M_X', 6), ('ASYNC_NETWORK_IO', 7)) AS w(wait_type, k)";
        const string servers = "(VALUES (11247), (11248)) AS s(server_id)";

        await ExecuteAsync(connection, $@"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1124700000000 + row_number() OVER (), t, s.server_id, 'wait-read-once', w.wait_type, 5,
       CASE WHEN (extract(epoch FROM t)::bigint / 60 + w.k) % 11 = 0 THEN 0 ELSE ((extract(epoch FROM t)::bigint / 60 * w.k * 37 + w.k * 101 + s.server_id) % 997) + 1 END,
       300
FROM generate_series('{Ts(today.AddDays(-2))}'::timestamp, '{Ts(now)}'::timestamp, interval '5 minutes') AS t
CROSS JOIN {servers}
CROSS JOIN {types}", ct);

        await ExecuteAsync(connection, $@"
INSERT INTO ""{daily!.Value.Schema}"".""{daily.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT s.server_id, d, w.wait_type, (d::date - date '2000-01-01') * w.k % 90000 + w.k
FROM generate_series('{Ts(today.AddDays(-365))}'::timestamp, '{Ts(today.AddDays(-3))}'::timestamp, interval '1 day') AS d
CROSS JOIN {servers}
CROSS JOIN {types}
WHERE d NOT IN ('{Ts(hourlyOnlyDay)}'::timestamp, '{Ts(emptyDay)}'::timestamp)", ct);

        await ExecuteAsync(connection, $@"
INSERT INTO ""{hourly!.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT s.server_id, h, w.wait_type, (extract(epoch FROM h)::bigint / 3600 * w.k) % 9000 + w.k
FROM generate_series('{Ts(hourlyOnlyDay)}'::timestamp, '{Ts(hourlyOnlyDay.AddHours(23))}'::timestamp, interval '1 hour') AS h
CROSS JOIN {servers}
CROSS JOIN {types}", ct);

        await ExecuteAsync(connection, $@"
INSERT INTO ""{hourly.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT s.server_id, h, w.wait_type, (extract(epoch FROM h)::bigint / 3600 * w.k) % 9000 + w.k
FROM generate_series('{Ts(today.AddDays(-4))}'::timestamp, '{Ts(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0).AddHours(-2))}'::timestamp, interval '1 hour') AS h
CROSS JOIN {servers}
CROSS JOIN {types}", ct);

        await ExecuteAsync(connection, "ANALYZE", ct);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
