/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// The V367 counters served by get_pg_database_stats (#12053) and get_pg_table_bloat (#12051): cumulative values
/// differenced over the window, a counter that goes down (a statistics reset) counted as zero for that interval
/// rather than a negative, and a column no sample carried served as null and never as zero.
/// </summary>
public sealed class PgStatCountersReadLiveTests
{
    private const int ServerId = -120531;
    private const string ServerName = "pg-stat-counters-read";

    private static string? Pg => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task DatabaseCounters_AreDifferenced_ResetClamped_AndNullStaysNull()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));

            var now = DateTime.UtcNow;
            var resetAt = now.AddHours(-2);

            /* appdb: the second interval spans a statistics reset, so every counter goes DOWN across it. */
            await SeedDatabaseAsync(store, ct, now.AddHours(-4), "appdb", 100, null, tupReturned: 100, sessions: 10, sessionMs: 1_000, idleMs: 100);
            await SeedDatabaseAsync(store, ct, now.AddHours(-3), "appdb", 200, null, tupReturned: 300, sessions: 12, sessionMs: 3_000, idleMs: 300);
            await SeedDatabaseAsync(store, ct, now.AddHours(-2), "appdb", 210, resetAt, tupReturned: 50, sessions: 3, sessionMs: 500, idleMs: 50);
            await SeedDatabaseAsync(store, ct, now.AddHours(-1), "appdb", 300, resetAt, tupReturned: 150, sessions: 5, sessionMs: 1_500, idleMs: 150);

            /* legacy: rows stored before V367, every new column NULL. */
            await SeedDatabaseAsync(store, ct, now.AddHours(-3), "legacy", 10, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, now.AddHours(-1), "legacy", 50, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);

            /* pre14: tuple counters present, the session group NULL because the server has no such columns. */
            await SeedDatabaseAsync(store, ct, now.AddHours(-3), "pre14", 10, null, tupReturned: 7, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, now.AddHours(-1), "pre14", 50, null, tupReturned: 27, sessions: null, sessionMs: null, idleMs: null);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgDatabaseTools.GetPgDatabaseStats(dataSource, ServerName, 24, 20, null, null, ct));
            var databases = json.RootElement.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);

            var app = databases["appdb"];
            Assert.Equal(300L, app.GetProperty("tup_returned").GetInt64());           // 200 + 0 (the reset interval) + 100
            Assert.Equal(4L, app.GetProperty("sessions").GetInt64());                 // 2 + 0 + 2
            Assert.Equal(3_000d, app.GetProperty("session_time_ms").GetDouble());     // 2000 + 0 + 1000
            Assert.Equal(10d, app.GetProperty("idle_in_transaction_pct").GetDouble());
            Assert.True(json.RootElement.GetProperty("statistics_were_reset_in_window").GetBoolean());

            var legacy = databases["legacy"];
            Assert.Equal(JsonValueKind.Null, legacy.GetProperty("tup_returned").ValueKind);
            Assert.Equal(JsonValueKind.Null, legacy.GetProperty("sessions").ValueKind);
            Assert.Equal(JsonValueKind.Null, legacy.GetProperty("idle_in_transaction_pct").ValueKind);

            var pre14 = databases["pre14"];
            Assert.Equal(20L, pre14.GetProperty("tup_returned").GetInt64());
            Assert.Equal(JsonValueKind.Null, pre14.GetProperty("sessions").ValueKind);
            Assert.Equal(JsonValueKind.Null, pre14.GetProperty("session_time_ms").ValueKind);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TableCounters_AreDifferenced_ResetClamped_AndNullStaysNull()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);

            var now = DateTime.UtcNow;
            /* hot: the third sample is after a reset, every counter lower than the one before. */
            await SeedTableAsync(store, ct, now.AddHours(-3), "hot", seq: 10, seqRead: 1_000, idx: 5, upd: 100, hotUpd: 40);
            await SeedTableAsync(store, ct, now.AddHours(-2), "hot", seq: 30, seqRead: 5_000, idx: 15, upd: 200, hotUpd: 120);
            await SeedTableAsync(store, ct, now.AddHours(-1), "hot", seq: 5, seqRead: 100, idx: 2, upd: 10, hotUpd: 8);
            /* old: stored before V367. */
            await SeedTableAsync(store, ct, now.AddHours(-3), "old", seq: null, seqRead: null, idx: null, upd: null, hotUpd: null);
            await SeedTableAsync(store, ct, now.AddHours(-1), "old", seq: null, seqRead: null, idx: null, upd: null, hotUpd: null);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgTableBloatTools.GetPgTableBloat(dataSource, ServerName, 24, 25, null, null, ct));
            var tables = json.RootElement.GetProperty("tables").EnumerateArray().ToDictionary(t => t.GetProperty("table").GetString()!);

            var hot = tables["hot"];
            Assert.Equal(20L, hot.GetProperty("seq_scan").GetInt64());                // 20 + 0 (the reset interval)
            Assert.Equal(4_000L, hot.GetProperty("seq_tup_read").GetInt64());
            Assert.Equal(10L, hot.GetProperty("idx_scan").GetInt64());
            Assert.Equal(200L, hot.GetProperty("avg_rows_per_seq_scan").GetInt64());
            Assert.Equal(66.67d, hot.GetProperty("seq_scan_pct_of_scans").GetDouble());
            Assert.Equal(100L, hot.GetProperty("rows_updated").GetInt64());
            Assert.Equal(80L, hot.GetProperty("hot_updates").GetInt64());
            Assert.Equal(80d, hot.GetProperty("hot_update_pct").GetDouble());

            var old = tables["old"];
            Assert.Equal(JsonValueKind.Null, old.GetProperty("seq_scan").ValueKind);
            Assert.Equal(JsonValueKind.Null, old.GetProperty("seq_scan_pct_of_scans").ValueKind);
            Assert.Equal(JsonValueKind.Null, old.GetProperty("hot_update_pct").ValueKind);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// get_pg_database_trend serves the session counters per bucket (#12053) on that read's own reset rule: a counter
    /// below its predecessor is a reset and the interval takes the new value whole, so the bucket holding the reset
    /// carries what ran since it rather than a quiet zero. A column no interval carried (a row stored before V367, a
    /// server below 14) is null on every point and on the window, and the interval that crosses the upgrade, whose
    /// earlier end has no value, adds nothing instead of the whole cumulative figure.
    /// </summary>
    [Fact]
    public async Task DatabaseTrend_ServesSessionCounters_PerBucket_ResetTakenWhole_AndNullStaysNull()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);

            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            var resetAt = t0.AddHours(1).AddMinutes(45);

            /* appdb: (time, stats_reset, sessions, session ms, active ms, idle ms, abandoned, fatal, killed). The 12:00 row is
               after a statistics reset, so every counter is below the 11:30 row. */
            var app = new (DateTime T, DateTime? Reset, long Sessions, double SessionMs, double ActiveMs, double IdleMs, long Abandoned, long Fatal, long Killed)[]
            {
                (t0,                       null,    10, 1_000, 800,   100, 1, 0, 0),
                (t0.AddMinutes(30),        null,    14, 3_000, 2_000, 300, 2, 1, 0),
                (t0.AddMinutes(90),        null,    20, 5_000, 3_000, 500, 2, 1, 2),
                (t0.AddMinutes(120),       resetAt,  3,   500,   400,  50, 0, 0, 1),
                (t0.AddMinutes(150),       resetAt,  5, 1_500, 1_000, 150, 1, 0, 1),
            };
            foreach (var r in app)
            {
                await SeedTrendRowAsync(store, ct, r.T, "appdb", r.Reset, r.Sessions, r.SessionMs, r.ActiveMs, r.IdleMs, r.Abandoned, r.Fatal, r.Killed);
            }

            /* pre14: no session columns at all. */
            foreach (var minutes in new[] { 0, 30, 90, 120, 150 })
            {
                await SeedTrendRowAsync(store, ct, t0.AddMinutes(minutes), "pre14", null, null, null, null, null, null, null, null);
            }

            /* upgraded: stored before V367 up to 10:30, values from 11:30 on. The 11:30 interval has no start to difference from. */
            await SeedTrendRowAsync(store, ct, t0, "upgraded", null, null, null, null, null, null, null, null, filled: false);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(30), "upgraded", null, null, null, null, null, null, null, null, filled: false);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(90), "upgraded", null, 100, 9_000, 5_000, 900, 4, 3, 2);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(120), "upgraded", null, 110, 9_500, 5_400, 950, 4, 3, 2);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            const string asOf = "2026-03-04T13:00:00Z";

            using var appJson = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(dataSource, ServerName, "appdb", 3, asOf, bucket_minutes: 60, include_sessions: true, cancellationToken: ct));
            var points = appJson.RootElement.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(3, points.Length);

            Assert.Equal(4L, points[0].GetProperty("sessions").GetInt64());
            Assert.Equal(2_000d, points[0].GetProperty("session_time_ms").GetDouble());
            Assert.Equal(1_200d, points[0].GetProperty("active_time_ms").GetDouble());
            Assert.Equal(10d, points[0].GetProperty("idle_in_transaction_pct").GetDouble());
            Assert.Equal(1L, points[0].GetProperty("sessions_abandoned").GetInt64());
            Assert.Equal(1L, points[0].GetProperty("sessions_fatal").GetInt64());
            Assert.Equal(0L, points[0].GetProperty("sessions_killed").GetInt64());

            Assert.Equal(6L, points[1].GetProperty("sessions").GetInt64());
            Assert.Equal(2L, points[1].GetProperty("sessions_killed").GetInt64());

            /* The reset bucket: 3 whole for the 12:00 interval and 2 for the 12:30 one, not the 2 a clamp to zero gives. */
            Assert.True(points[2].GetProperty("counter_reset").GetBoolean());
            Assert.Equal(5L, points[2].GetProperty("sessions").GetInt64());
            Assert.Equal(1_500d, points[2].GetProperty("session_time_ms").GetDouble());
            Assert.Equal(1_000d, points[2].GetProperty("active_time_ms").GetDouble());
            Assert.Equal(150d, points[2].GetProperty("idle_in_transaction_time_ms").GetDouble());
            Assert.Equal(1L, points[2].GetProperty("sessions_abandoned").GetInt64());
            Assert.Equal(0L, points[2].GetProperty("sessions_fatal").GetInt64());
            Assert.Equal(1L, points[2].GetProperty("sessions_killed").GetInt64());

            Assert.Equal(15L, appJson.RootElement.GetProperty("total_sessions").GetInt64());
            Assert.Equal(5_500d, appJson.RootElement.GetProperty("total_session_time_ms").GetDouble());
            Assert.Equal(3L, appJson.RootElement.GetProperty("total_sessions_killed").GetInt64());
            Assert.Equal(10d, appJson.RootElement.GetProperty("idle_in_transaction_pct_window").GetDouble());

            using var pre14Json = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(dataSource, ServerName, "pre14", 3, asOf, bucket_minutes: 60, include_sessions: true, cancellationToken: ct));
            Assert.NotEmpty(pre14Json.RootElement.GetProperty("points").EnumerateArray());
            foreach (var point in pre14Json.RootElement.GetProperty("points").EnumerateArray())
            {
                foreach (var key in SessionKeys)
                {
                    Assert.Equal(JsonValueKind.Null, point.GetProperty(key).ValueKind);
                }
            }

            foreach (var key in new[] { "total_sessions", "total_session_time_ms", "total_idle_in_transaction_time_ms", "idle_in_transaction_pct_window", "total_sessions_killed" })
            {
                Assert.Equal(JsonValueKind.Null, pre14Json.RootElement.GetProperty(key).ValueKind);
            }

            using var upgradedJson = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(dataSource, ServerName, "upgraded", 3, asOf, bucket_minutes: 60, include_sessions: true, cancellationToken: ct));
            var upgraded = upgradedJson.RootElement.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(JsonValueKind.Null, upgraded[0].GetProperty("sessions").ValueKind);
            Assert.Equal(JsonValueKind.Null, upgraded[1].GetProperty("sessions").ValueKind);   // the interval that crosses the upgrade
            Assert.Equal(10L, upgraded[2].GetProperty("sessions").GetInt64());
            Assert.Equal(10L, upgradedJson.RootElement.GetProperty("total_sessions").GetInt64());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The collector fills the V367 counters on one capture in fifteen minutes and writes NULL on the rest (#12053). The
    /// window figures take the newest filled row less the oldest filled row, with the reset clamp per interval, and a window
    /// holding fewer than two filled rows has no figure at all. A difference taken over every row would be NULL almost
    /// everywhere.
    /// </summary>
    [Fact]
    public async Task DatabaseCounters_UseOnlyTheFilledRows_AndOneFilledRowIsNotEnough()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));

            var now = DateTime.UtcNow;
            var start = now.AddHours(-4);

            /* appdb: filled at 0, 15 and 30 minutes, NULL on the captures between them. */
            await SeedDatabaseAsync(store, ct, start, "appdb", 100, null, tupReturned: 100, sessions: 10, sessionMs: 1_000, idleMs: 100);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(5), "appdb", 110, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(10), "appdb", 120, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(15), "appdb", 130, null, tupReturned: 250, sessions: 14, sessionMs: 3_000, idleMs: 300);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(20), "appdb", 140, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(30), "appdb", 150, null, tupReturned: 400, sessions: 20, sessionMs: 7_000, idleMs: 700);

            /* thin: one filled row in the window. */
            await SeedDatabaseAsync(store, ct, start, "thin", 10, null, tupReturned: 500, sessions: 5, sessionMs: 100, idleMs: 10);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(5), "thin", 11, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);
            await SeedDatabaseAsync(store, ct, start.AddMinutes(10), "thin", 12, null, tupReturned: null, sessions: null, sessionMs: null, idleMs: null);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgDatabaseTools.GetPgDatabaseStats(dataSource, ServerName, 24, 20, null, null, ct));
            var databases = json.RootElement.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);

            var app = databases["appdb"];
            Assert.Equal(300L, app.GetProperty("tup_returned").GetInt64());          // 400 - 100
            Assert.Equal(10L, app.GetProperty("sessions").GetInt64());               // 20 - 10
            Assert.Equal(6_000d, app.GetProperty("session_time_ms").GetDouble());    // 7000 - 1000
            Assert.Equal(10d, app.GetProperty("idle_in_transaction_pct").GetDouble());

            var thin = databases["thin"];
            Assert.Equal(JsonValueKind.Null, thin.GetProperty("tup_returned").ValueKind);
            Assert.Equal(JsonValueKind.Null, thin.GetProperty("sessions").ValueKind);
            Assert.Equal(JsonValueKind.Null, thin.GetProperty("idle_in_transaction_pct").ValueKind);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// get_pg_database_trend keeps its resolution and its points (#12053). Without include_sessions a point is the point it
    /// was before the session fields existed, and the window totals of the session counters still print, taken between the
    /// filled rows the collector writes one capture in fifteen minutes. With include_sessions the points carry the fields.
    /// </summary>
    [Fact]
    public async Task DatabaseTrend_DefaultPointsCarryNoSessionFields_WhileTheWindowTotalsStillPrint()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);

            var t0 = new DateTime(2026, 3, 4, 10, 0, 0);
            /* Filled at 0, 15 and 30 minutes, NULL on the captures between. */
            await SeedTrendRowAsync(store, ct, t0, "sparse", null, 10, 1_000, 800, 100, 1, 0, 0);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(5), "sparse", null, null, null, null, null, null, null, null, filled: false);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(10), "sparse", null, null, null, null, null, null, null, null, filled: false);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(15), "sparse", null, 14, 3_000, 2_000, 300, 2, 1, 0);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(20), "sparse", null, null, null, null, null, null, null, null, filled: false);
            await SeedTrendRowAsync(store, ct, t0.AddMinutes(30), "sparse", null, 20, 5_000, 3_000, 500, 2, 1, 2);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            const string asOf = "2026-03-04T13:00:00Z";

            using var plain = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(dataSource, ServerName, "sparse", 3, asOf, bucket_minutes: 60, cancellationToken: ct));
            var plainPoints = plain.RootElement.GetProperty("points").EnumerateArray().ToArray();
            Assert.NotEmpty(plainPoints);
            foreach (var point in plainPoints)
            {
                Assert.True(point.TryGetProperty("cache_hit_pct", out _));
                foreach (var key in SessionKeys)
                {
                    Assert.False(point.TryGetProperty(key, out _), key + " is on a default point");
                }
            }

            Assert.Equal(10L, plain.RootElement.GetProperty("total_sessions").GetInt64());               // 20 - 10
            Assert.Equal(4_000d, plain.RootElement.GetProperty("total_session_time_ms").GetDouble());    // 5000 - 1000
            Assert.Equal(2L, plain.RootElement.GetProperty("total_sessions_killed").GetInt64());

            using var withSessions = JsonDocument.Parse(await DarlingMcpPgTrendTools.GetPgDatabaseTrend(dataSource, ServerName, "sparse", 3, asOf, bucket_minutes: 60, include_sessions: true, cancellationToken: ct));
            var detailed = withSessions.RootElement.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(10L, detailed.Sum(p => p.GetProperty("sessions").GetInt64()));
            Assert.Equal(10L, withSessions.RootElement.GetProperty("total_sessions").GetInt64());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static readonly string[] SessionKeys =
    [
        "session_time_ms", "active_time_ms", "idle_in_transaction_time_ms", "idle_in_transaction_pct",
        "sessions", "sessions_abandoned", "sessions_fatal", "sessions_killed",
    ];

    private static Task SeedTrendRowAsync(
        NpgsqlConnection store, CancellationToken ct, DateTime at, string database, DateTime? statsReset,
        long? sessions, double? sessionMs, double? activeMs, double? idleMs, long? abandoned, long? fatal, long? killed, bool filled = true) =>
        /* tup_returned is NULL on exactly the rows the collector did not fill (#12053), and set on every filled row. */
        DarlingMcpTestData.ExecAsync(store, ct, @"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset,
     sessions, session_time, active_time, idle_in_transaction_time, sessions_abandoned, sessions_fatal, sessions_killed, tup_returned)
VALUES ($1, $2, $3, $4, $5, 100, 0, 0, 0, 0, 0, 0, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database,
            statsReset, sessions, sessionMs, activeMs, idleMs, abandoned, fatal, killed, filled ? 1L : null);

    private static Task SeedDatabaseAsync(
        NpgsqlConnection store, CancellationToken ct, DateTime at, string database, long xactCommit, DateTime? statsReset,
        long? tupReturned, long? sessions, double? sessionMs, double? idleMs) =>
        DarlingMcpTestData.ExecAsync(store, ct, @"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset,
     tup_returned, sessions, session_time, idle_in_transaction_time)
VALUES ($1, $2, $3, $4, $5, $6, 0, 0, 0, 0, 0, 0, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(at)), ServerId, ServerName, database, xactCommit,
            statsReset is null ? null : DarlingMcpTestData.Naive(statsReset.Value), tupReturned, sessions, sessionMs, idleMs);

    private static Task SeedTableAsync(
        NpgsqlConnection store, CancellationToken ct, DateTime at, string table,
        long? seq, long? seqRead, long? idx, long? upd, long? hotUpd) =>
        DarlingMcpTestData.ExecAsync(store, ct, @"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available,
     seq_scan, seq_tup_read, idx_scan, n_tup_upd, n_tup_hot_upd)
VALUES ($1,$2,$3,$4,'postgres','public',$5, 1000000000,122070,0, 0, 1000,0,0, $2, 100,100, 100, 1000000, 50.00, false, 8, false,
        $6, $7, $8, $9, $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(at)), ServerId, ServerName, table,
            seq, seqRead, idx, upd, hotUpd);
}
