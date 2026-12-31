/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
/// #12276: <c>get_pg_wait_load_trend</c> answers the server's wait load by wait class, in buckets, from the engine's counters on
/// Aurora (measured) and from the sampler elsewhere (estimated). The fixtures are seeded on a fixed window so the bucket grid never
/// depends on the clock. The window ends at 10:10 with two hours and 30-minute buckets, so its start (08:10) is off the bucket grid:
/// the first point is stamped at the window's start and every later one on a 30-minute edge, the edges any other trend read with the same
/// width and as_of shares.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWaitLoadTrendLiveTests
{
    private const string ServerName = "pg-wait-load-trend";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private const string AsOfText = "2026-03-06T10:10:00Z";
    private const int Hours = 2;
    private const int BucketMinutes = 30;
    private static readonly DateTime WindowEnd = new(2026, 3, 6, 10, 10, 0);
    private static readonly DateTime WindowStart = WindowEnd.AddHours(-Hours);

    [Fact]
    public async Task OnAurora_TheEngineCountersGiveMeasuredLoadPerClass_ExtensionLeftOut_AndAPeakThatSurvivesTheBucket()
    {
        await RunAsync(MonitoredEngineKind.AuroraPostgres, async (connection, postgres, ct) =>
        {
            /* One rated collection a minute from 08:11:30: IO is two events (600 ms and 300 ms of wait over a 60 s interval, 15 ms/s),
               LWLock one (120 ms, 2 ms/s). The Extension wait background workers sleep in is huge and never counted. */
            await SeedEngineAsync(connection, "IO", "DataFileRead", deltaWaits: 10, deltaUs: 600_000, ct);
            await SeedEngineAsync(connection, "IO", "DataFileWrite", deltaWaits: 5, deltaUs: 300_000, ct);
            await SeedEngineAsync(connection, "LWLock", "WALWrite", deltaWaits: 2, deltaUs: 120_000, ct);
            await SeedEngineAsync(connection, "Extension", "Extension", deltaWaits: 1, deltaUs: 50_000_000, ct);
            /* One collection of the 08:30 bucket spikes the read event to 6 s: its rate is 105 ms/s for IO (6,000 + 300 over 60 s). */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_wait_stats SET delta_wait_time_us = 6000000 WHERE server_id = $1 AND wait_event = 'DataFileRead' AND collection_time = $2",
                ServerId, new DateTime(2026, 3, 6, 8, 40, 30));

            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));

            Assert.Equal("ok", root.GetProperty("status").GetString());
            Assert.Equal("measured", root.GetProperty("instrument").GetString());
            Assert.Equal(BucketMinutes, root.GetProperty("bucket_minutes").GetInt32());

            var points = root.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(
                new[] { "2026-03-06T08:10:00", "2026-03-06T08:30:00", "2026-03-06T09:00:00", "2026-03-06T09:30:00", "2026-03-06T10:00:00" },
                points.Select(p => Stamp(p.GetProperty("collection_time"))).ToArray());
            Assert.All(points, p => Assert.False(p.GetProperty("counter_reset").GetBoolean()));

            /* The 09:00 bucket holds 30 collections of 60 s: no spike, so the rates are the seeded ones and the peak equals the rate. */
            var quiet = Classes(points[2]);
            Assert.Equal(new[] { "IO", "LWLock" }, quiet.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
            Assert.Equal(15.0, quiet["IO"].GetProperty("wait_ms_per_second").GetDouble(), 3);
            Assert.Equal(15.0, quiet["IO"].GetProperty("peak_wait_ms_per_second").GetDouble(), 3);
            Assert.Equal(30 * 15, quiet["IO"].GetProperty("event_count").GetInt64());
            Assert.Equal(2.0, quiet["LWLock"].GetProperty("wait_ms_per_second").GetDouble(), 3);
            /* The classes share the bucket's denominator, so the total is their rates added up. */
            Assert.Equal(17.0, points[2].GetProperty("total_wait_ms_per_second").GetDouble(), 3);

            /* The spiked bucket: 29 quiet collections at 15 ms/s and one at 105 ms/s, over 30 x 60 s. */
            var spiked = Classes(points[1]);
            Assert.Equal((29 * 900.0 + 6300.0) / 1800.0, spiked["IO"].GetProperty("wait_ms_per_second").GetDouble(), 3);
            Assert.Equal(105.0, spiked["IO"].GetProperty("peak_wait_ms_per_second").GetDouble(), 3);
            ViewsListPollBehaviourTests.AssertReadyMadeLineKeysAreIn("get_pg_wait_load_trend", root);
        });
    }

    [Fact]
    public async Task OnTheSampler_TheProfileGivesEstimatedLoadPerClass_CpuLeftOut_AndAResetNeverGoesNegative()
    {
        await RunAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            /* A capture every 5 minutes from 08:11 (the first is the window's base). IO gains 100 samples a capture, LWLock 50, CPU a
               thousand (CPU is the backend not waiting and is never listed). The profile period is 10 ms, so IO is 100 x 10 ms over
               300 s = 3.333 ms/s. LWLock's tally drops to 20 at the capture on the 08:30 bucket's i = 10: the new value is taken whole. */
            for (var i = 0; i < 24; i++)
            {
                var at = new DateTime(2026, 3, 6, 8, 11, 0).AddMinutes(5 * i);
                await InsertSampleAsync(connection, at, "IO", "DataFileRead", 100L * i, ct);
                await InsertSampleAsync(connection, at, "LWLock", "WALWrite", i < 10 ? 50L * i : 20L + (50L * (i - 10)), ct);
                await InsertSampleAsync(connection, at, "CPU", "Running", 1000L * i, ct);
            }

            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));

            Assert.Equal("ok", root.GetProperty("status").GetString());
            Assert.Equal("estimated", root.GetProperty("instrument").GetString());

            var points = root.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(
                new[] { "2026-03-06T08:10:00", "2026-03-06T08:30:00", "2026-03-06T09:00:00", "2026-03-06T09:30:00", "2026-03-06T10:00:00" },
                points.Select(p => Stamp(p.GetProperty("collection_time"))).ToArray());

            /* Captures 08:16 to 08:26 (i = 1 to 3) and 08:31 to 08:56 (i = 4 to 9) belong to the first two buckets; 08:51 is i = 8... the
               reset is the capture at i = 10, 09:01, so the 09:00 bucket carries it and no other does. */
            Assert.Equal(new[] { false, false, true, false, false }, points.Select(p => p.GetProperty("counter_reset").GetBoolean()).ToArray());
            Assert.Equal(1, points[2].GetProperty("counter_resets").GetInt64());

            var steady = Classes(points[3]);
            Assert.Equal(new[] { "IO", "LWLock" }, steady.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
            Assert.Equal(100.0 * 10 / 300, steady["IO"].GetProperty("wait_ms_per_second").GetDouble(), 3);
            Assert.Equal(50.0 * 10 / 300, steady["LWLock"].GetProperty("wait_ms_per_second").GetDouble(), 3);

            /* The reset bucket: LWLock gained 50 at 09:06 to 09:26 (5 captures), and 20 whole at 09:01 (i = 10), then 50 for the six after:
               09:01 is i = 10 (reset, 20), 09:06 to 09:26 are i = 11 to 15 (5 x 50), so 270 samples; no figure is negative. */
            var reset = Classes(points[2]);
            Assert.Equal(20 + (5 * 50), reset["LWLock"].GetProperty("event_count").GetInt64());
            Assert.All(points.SelectMany(p => Classes(p).Values), c => Assert.True(c.GetProperty("wait_ms_per_second").GetDouble() >= 0));
        });
    }

    /// <summary>#13292: a series has a row only when its tally moved, so after a restart a quiet series falls below its old tally long
    /// after the busy one did.</summary>
    [Fact]
    public async Task OnTheSampler_OneRestart_IsOneReset_HoweverLateEachSeriesReappears()
    {
        await RunAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            /* Restarts before capture 10 (09:01) and before capture 22 (10:01). IO moves in every capture. */
            for (var i = 0; i < 24; i++)
            {
                await InsertSampleAsync(connection, CaptureAt(i), "IO", "DataFileRead", i < 10 ? 100L * (i + 1) : i < 22 ? 10L * (i - 9) : i - 21, ct);
            }

            foreach (var (i, count) in new[] { (0, 50L), (3, 60L), (14, 20L), (15, 30L) })
            {
                await InsertSampleAsync(connection, CaptureAt(i), "LWLock", "WALWrite", count, ct);
            }

            foreach (var (i, count) in new[] { (0, 40L), (1, 45L), (20, 3L) })
            {
                await InsertSampleAsync(connection, CaptureAt(i), "Lock", "relation", count, ct);
            }

            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));
            var points = root.GetProperty("points").EnumerateArray().ToArray();

            Assert.Equal(new long[] { 0, 0, 1, 0, 1 }, points.Select(p => p.GetProperty("counter_resets").GetInt64()).ToArray());
            /* The late series still count whole. */
            Assert.Equal(30, Classes(points[2])["LWLock"].GetProperty("event_count").GetInt64());
            Assert.Equal(3, Classes(points[3])["Lock"].GetProperty("event_count").GetInt64());
        });

        static DateTime CaptureAt(int i) => new DateTime(2026, 3, 6, 8, 11, 0).AddMinutes(5 * i);
    }

    /// <summary>#13292: a query that has not waited since before the first restart waits again before the others after the second one. Its
    /// late drop counts nothing, and it must not hide the restart the other series shows one capture later.</summary>
    [Fact]
    public async Task OnTheSampler_ASecondRestart_IsCounted_WhenALateSeriesDropsFirst()
    {
        await RunAsync(MonitoredEngineKind.Postgres, async (connection, postgres, ct) =>
        {
            /* Restarts before capture 2 (08:21) and before capture 5 (08:36). */
            foreach (var (i, busy, quiet) in new (int, long?, long?)[] { (0, 100, 100), (1, 100, 100), (2, 10, null), (3, 20, null), (4, 30, null), (5, null, 5), (6, 4, 6) })
            {
                var at = new DateTime(2026, 3, 6, 8, 11, 0).AddMinutes(5 * i);
                if (busy is { } b)
                {
                    await InsertSampleAsync(connection, at, "IO", "DataFileRead", b, ct);
                }

                if (quiet is { } q)
                {
                    await InsertSampleAsync(connection, at, "LWLock", "WALWrite", q, ct);
                }
            }

            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));

            Assert.Equal(new long[] { 1, 1 }, root.GetProperty("points").EnumerateArray().Select(p => p.GetProperty("counter_resets").GetInt64()).ToArray());
        });
    }

    [Fact]
    public async Task OnATargetWithNoWaitCollector_TheAnswerIsNotCollected_NamingTheEngine()
    {
        await RunAsync(MonitoredEngineKind.SqlServer, async (connection, postgres, ct) =>
        {
            var answer = await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct);
            var root = Root(answer);

            Assert.Equal("not_collected", root.GetProperty("status").GetString());
            Assert.Contains("SQL Server", root.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
            Assert.Contains("pg_wait_sampling", root.GetProperty("message").GetString(), StringComparison.Ordinal);
            await Task.CompletedTask;
        });
    }

    [Fact]
    public async Task OnAuroraWithNoRowsAndNoRunInTheWindow_TheAnswerIsUnavailable()
    {
        await RunAsync(MonitoredEngineKind.AuroraPostgres, async (connection, postgres, ct) =>
        {
            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            await Task.CompletedTask;
        });
    }

    [Fact]
    public async Task ABucketWhereNothingWaited_IsStillAPointWithNoClasses()
    {
        await RunAsync(MonitoredEngineKind.AuroraPostgres, async (connection, postgres, ct) =>
        {
            /* Collections that rated an interval and accrued no wait time: the server was up and did not wait. */
            await SeedEngineAsync(connection, "IO", "DataFileRead", deltaWaits: 0, deltaUs: 0, ct);

            var root = Root(await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(postgres, ServerName, Hours, AsOfText, BucketMinutes, cancellationToken: ct));
            Assert.Equal("ok", root.GetProperty("status").GetString());
            var points = root.GetProperty("points").EnumerateArray().ToArray();
            Assert.Equal(5, points.Length);
            Assert.All(points, p => Assert.Empty(p.GetProperty("classes").EnumerateArray()));
        });
    }

    private static System.Collections.Generic.Dictionary<string, JsonElement> Classes(JsonElement point) =>
        point.GetProperty("classes").EnumerateArray().ToDictionary(c => c.GetProperty("wait_class").GetString()!, c => c, StringComparer.Ordinal);

    /// <summary>One rated collection a minute from half a minute after the window's start, 120 of them, each over a 60-second interval.</summary>
    private static Task SeedEngineAsync(NpgsqlConnection connection, string waitType, string waitEvent, long deltaWaits, long deltaUs, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_wait_stats (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event, waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds) "
            + "SELECT $1 + g + $2 * 1000, $3 + g * INTERVAL '1 minute', $4, $5, 1, 101, $6, $7, 1000 + $8 * (g + 1), 50000000 + $9 * (g + 1), $8, $9, 60 "
            + "FROM generate_series(0, 119) AS g",
            CollectionIdGenerator.Next(), (long)Math.Abs(waitEvent.GetHashCode() % 1000), WindowStart.AddSeconds(30), ServerId, ServerName, waitType, waitEvent, deltaWaits, deltaUs);

    private static Task InsertSampleAsync(NpgsqlConnection connection, DateTime at, string eventType, string eventName, long count, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_wait_sampling (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms) "
            + "VALUES ($1, $2, $3, $4, $5, $6, 1, $7, 10, 1, NULL)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, eventType, eventName, count);

    private static async Task RunAsync(string engineKind, Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL wait load trend tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, engineKind);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "pg_wait_stats", "pg_wait_sampling", "collector_state", "servers" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }

    private static string Stamp(JsonElement value) => value.GetString()![..19];

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;
}
