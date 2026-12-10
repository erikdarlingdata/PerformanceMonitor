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
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Temporary lab for #11247 (removed before the PR). Gated on DARLING_LAB_11247.</summary>
public sealed class Lab11247LiveTests
{
    private const int ServerId = 11247;
    private const string ServerName = "lab-11247";
    private const int WaitTypes = 300;

    [Fact]
    public async Task Lab()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs) || Environment.GetEnvironmentVariable("DARLING_LAB_11247") is null, "lab only");
        var ct = TestContext.Current.CancellationToken;
        var outFile = "C:/runner/tmp/lab11247.txt";
        Directory.CreateDirectory("C:/runner/tmp");
        var sb = new StringBuilder();

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var now = LiveClock.Now();
        var today = now.Date;

        /* raw waits: the last 3 days, every 5 minutes */
        await Exec(connection, $@"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1124700000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, 5,
       ((extract(epoch FROM t)::bigint / 60 * w * 37 + w * 101) % 997) + 1, 300
FROM generate_series('{Ts(today.AddDays(-2))}'::timestamp, '{Ts(now)}'::timestamp, interval '5 minutes') AS t
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);

        /* daily rollup: a year, minus the last two days and two holes; hourly rollup: the last 5 days minus the newest hours */
        var daily = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        var hourly = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsHourlyView, ct);
        Assert.NotNull(daily);
        Assert.NotNull(hourly);
        await Exec(connection, $@"
INSERT INTO ""{daily!.Value.Schema}"".""{daily.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, d, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (d::date - date '2000-01-01') * w % 90000 + w
FROM generate_series('{Ts(today.AddDays(-365))}'::timestamp, '{Ts(today.AddDays(-3))}'::timestamp, interval '1 day') AS d
CROSS JOIN generate_series(1, {WaitTypes}) AS w
WHERE d NOT IN ('{Ts(today.AddDays(-20))}'::timestamp, '{Ts(today.AddDays(-200))}'::timestamp)", ct);
        await Exec(connection, $@"
INSERT INTO ""{hourly!.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, h, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (extract(epoch FROM h)::bigint / 3600 * w) % 9000 + w
FROM generate_series('{Ts(today.AddDays(-20))}'::timestamp, '{Ts(today.AddDays(-20).AddHours(23))}'::timestamp, interval '1 hour') AS h
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);
        await Exec(connection, $@"
INSERT INTO ""{hourly.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, h, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (extract(epoch FROM h)::bigint / 3600 * w) % 9000 + w
FROM generate_series('{Ts(today.AddDays(-4))}'::timestamp, '{Ts(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0).AddHours(-2))}'::timestamp, interval '1 hour') AS h
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);


        /* compress the materializations the way the store does, when the build allows it */
        foreach (var view in new[] { TimescaleSupport.WaitStatsDailyView, TimescaleSupport.WaitStatsHourlyView })
        {
            try
            {
                await Exec(connection, $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress = true)", ct);
            }
            catch (Exception ex)
            {
                sb.AppendLine("alter " + view + " compress failed: " + ex.Message);
            }

            try
            {
                await Exec(connection, $"SELECT compress_chunk(c, true) FROM show_chunks('collect.{view}', older_than => interval '2 days') c", ct);
            }
            catch (Exception ex)
            {
                sb.AppendLine("compress " + view + " failed: " + ex.Message);
            }
        }

        await Exec(connection, "ANALYZE", ct);
        await Exec(connection, "SET work_mem = '64MB'", ct);
        sb.AppendLine("compressed chunks: " + await Scalar(connection, "SELECT count(*) FROM timescaledb_information.chunks WHERE is_compressed AND hypertable_name LIKE '_materialized%'", ct));

        const string openDays = """
            wait_open_days AS (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                WHERE NOT EXISTS (SELECT 1 FROM wait_covered AS c WHERE c.d = g.d)
                OFFSET 0
            ),
            """;
        const string coveredOld = """
            wait_covered AS (
                SELECT bucket AS d
                FROM collect.wait_stats_daily
                WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
                GROUP BY bucket
            ),
            """;
        const string coveredExists = """
            wait_covered AS (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 day', INTERVAL '1 day') AS g(d)
                WHERE g.d >= $2
                AND   EXISTS (SELECT 1 FROM collect.wait_stats_daily AS w WHERE w.server_id = $1 AND w.bucket = g.d)
            ),
            """;
        const string dailyCte = """
            wait_daily AS MATERIALIZED (
                SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
                FROM collect.wait_stats_daily
                WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            ),
            wait_covered AS (
                SELECT d FROM wait_daily GROUP BY d
            ),
            """;
        const string hourlyOld = """
            wait_hourly AS (
                SELECT h.bucket AS hr, h.wait_type, h.delta_wait_time_ms AS ms
                FROM collect.wait_stats_hourly AS h
                WHERE h.server_id = $1 AND h.bucket >= $2 AND h.bucket + INTERVAL '1 hour' <= $3
                AND   date_trunc('day', h.bucket) IN (SELECT o.d FROM wait_open_days AS o)
            ),
            """;
        const string hourlyNew = """
            wait_hourly AS (
                SELECT h.bucket AS hr, h.wait_type, h.delta_wait_time_ms AS ms
                FROM wait_open_days AS o
                CROSS JOIN LATERAL (
                    SELECT x.bucket, x.wait_type, x.delta_wait_time_ms
                    FROM collect.wait_stats_hourly AS x
                    WHERE x.server_id = $1 AND x.bucket >= GREATEST(o.d, $2) AND x.bucket < o.d + INTERVAL '1 day'
                    AND   x.bucket + INTERVAL '1 hour' <= $3
                ) AS h
            ),
            """;
        const string held = """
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
            """;
        const string spellDirect = """
            wait_per_spelling AS (
                SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
                FROM collect.wait_stats_daily
                WHERE server_id = $1 AND bucket >= $2 AND bucket + INTERVAL '1 day' <= $3
            """;
        const string spellFromCte = """
            wait_per_spelling AS (
                SELECT d, wait_type, ms FROM wait_daily
            """;
        const string spellTail = """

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
            )
            SELECT d, wait_type, ms FROM wait_per_spelling
            """;
        var shapes = new (string Name, string Sql)[]
        {
            ("old", "WITH " + coveredOld + openDays + hourlyOld + held + spellDirect + spellTail),
            ("B_existsCovered", "WITH " + coveredExists + openDays + hourlyOld + held + spellDirect + spellTail),
            ("F_dailyOnce", "WITH " + dailyCte + openDays + hourlyOld + held + spellFromCte + spellTail),
            ("G_dailyOnce_hourlyLateral", "WITH " + dailyCte + openDays + hourlyNew + held + spellFromCte + spellTail),
            ("H_exists_hourlyLateral", "WITH " + coveredExists + openDays + hourlyNew + held + spellDirect + spellTail),
        };

        var windows = new (string Name, DateTime From, DateTime To)[]
        {
            ("366", today.AddDays(-365), today.AddDays(1)),
            ("90", today.AddDays(-89), today.AddDays(1)),
            ("30", today.AddDays(-29), today.AddDays(1)),
            ("edge", today.AddDays(-30).AddHours(7).AddMinutes(30), today.AddHours(now.Hour).AddMinutes(10)),
            ("hourlyOnly", today.AddDays(-20), today.AddDays(-19)),
            ("noWaitDay", today.AddDays(-201), today.AddDays(-199)),
        };

        foreach (var shape in shapes)
        {
            await Exec(connection, $"PREPARE lab_{shape.Name}(int, timestamp, timestamp) AS {shape.Sql}", ct);
        }

        foreach (var w in windows)
        {
            var args = $"{ServerId}, '{Ts(w.From)}', '{Ts(w.To)}'";
            await Exec(connection, "DROP TABLE IF EXISTS pg_temp.lab_old", ct);
            await Exec(connection, $"CREATE TEMP TABLE lab_old AS EXECUTE lab_old({args})", ct);
            sb.AppendLine($"R window={w.Name} oldRows={await Scalar(connection, "SELECT count(*) FROM lab_old", ct)}");
            foreach (var shape in shapes)
            {
                await Exec(connection, "DROP TABLE IF EXISTS pg_temp.lab_new", ct);
                await Exec(connection, $"CREATE TEMP TABLE lab_new AS EXECUTE lab_{shape.Name}({args})", ct);
                var diff = await Scalar(connection, "SELECT (SELECT count(*) FROM (SELECT * FROM lab_old EXCEPT ALL SELECT * FROM lab_new) a) + (SELECT count(*) FROM (SELECT * FROM lab_new EXCEPT ALL SELECT * FROM lab_old) b)", ct);
                sb.AppendLine($"R window={w.Name} shape={shape.Name} diffRows={diff}");
                if (w.Name is not ("366" or "90" or "30"))
                {
                    continue;
                }

                for (var run = 0; run < 3; run++)
                {
                    var lines = new List<string>();
                    await using var explain = new NpgsqlCommand($"EXPLAIN (ANALYZE, BUFFERS) EXECUTE lab_{shape.Name}({args})", connection) { CommandTimeout = 600 };
                    await using var reader = await explain.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                    {
                        lines.Add(reader.GetString(0));
                    }

                    var buf = lines.FirstOrDefault(l => l.TrimStart().StartsWith("Buffers:", StringComparison.Ordinal))?.Trim();
                    var exec = lines.First(l => l.StartsWith("Execution Time", StringComparison.Ordinal));
                    var plan = lines.First(l => l.StartsWith("Planning Time", StringComparison.Ordinal));
                    sb.AppendLine($"R window={w.Name} shape={shape.Name} run={run} {exec} | {plan} | {buf}");
                }
            }
        }

        File.WriteAllText(outFile, sb.ToString());
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 900 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> Scalar(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 900 };
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? "";
    }
}
