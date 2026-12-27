/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13450, #13527: each point of the I/O trend follows <c>track_io_timing</c> at its own time, and each byte volume its own column.</summary>
[Collection("live-postgres")]
public sealed class PgIoTimingHistoryLiveTests
{
    private const int ServerId = -1345001;
    private const string ServerName = "pg-io-timing-history";
    private static readonly DateTime T0 = new(2026, 3, 5, 10, 0, 0);

    /// <summary>I/O snapshots every 10 minutes from 10:00 to 13:00, 100 reads and 10 writes each. <paramref name="timed"/> says which intervals took time
    /// (2 ms a read or write), <paramref name="walTimed"/> adds a WAL row of 30 writes each and says which took time (4 ms a write), <paramref name="settings"/> is the settings history, in minutes from 10:00.</summary>
    private static async Task<JsonElement> TrendAsync(
        Func<DateTime, bool> timed, (int Minute, string Value)[] settings, int bucketMinutes = 10, bool checkpointer = false, bool stats = false,
        Func<DateTime, bool>? walTimed = null, int[]? collectorsOwnAt = null, int? failoverMinute = null, Func<string, Task>? unread = null,
        Func<NpgsqlDataSource, Task>? beforeTheTool = null)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the I/O timing history tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath });
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        foreach (var (minute, value) in settings)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES (1, $1, $2, $3, 'track_io_timing', $4)",
                T0.AddMinutes(minute), ServerId, ServerName, value);
            if (collectorsOwnAt is not null)
            {
                /* An older snapshot held the collector's own value, and ALTER ROLE ALL as a second row. */
                var own = collectorsOwnAt.Contains(minute);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE pg_server_config SET source = $3, vartype = 'bool' WHERE server_id = $1 AND collection_time = $2",
                    ServerId, T0.AddMinutes(minute), own ? "user" : "global");
                if (own)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, source) VALUES (1, $1, $2, $3, 'track_io_timing', 'on', 'database')",
                        T0.AddMinutes(minute), ServerId, ServerName);
                }
            }

            /* One database's own value says nothing about the server's. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, database_name) VALUES (1, $1, $2, $3, 'track_io_timing', $4, 'other')",
                T0.AddMinutes(minute), ServerId, ServerName, value == "on" ? "off" : "on");
        }

        double time = 0, walTime = 0;
        for (var i = 0; i <= 18; i++)
        {
            var at = T0.AddMinutes(i * 10);
            time += i > 0 && timed(at) ? 200 : 0;
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context,
                    reads, read_time_ms, writes, write_time_ms, extends, extend_time_ms, hits, evictions, reuses, read_bytes, write_bytes)
                VALUES ($1, $2, $3, $4, $5, 'relation', 'normal', $6, $7, $8, $9, 0, 0, 0, 0, 0, $10, $11)
                """,
                (long)(i + 1), at, ServerId, ServerName, checkpointer ? "checkpointer" : "client backend",
                checkpointer ? DBNull.Value : 100L * i, checkpointer ? DBNull.Value : time, 10L * i, time / 10,
                checkpointer ? DBNull.Value : 819_200m * i, 81_920m * i);
            if (walTimed is null)
            {
                continue;
            }

            walTime += i > 0 && walTimed(at) ? 120 : 0;
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context,
                    reads, read_time_ms, writes, write_time_ms, extends, extend_time_ms, hits, evictions, reuses, write_bytes)
                VALUES ($1, $2, $3, $4, 'client backend', 'wal', 'normal', 0, 0, $5, $6, 0, 0, 0, 0, 0, $7)
                """,
                100L + i, at, ServerId, ServerName, 30L * i, walTime, 245_760m * i);
        }

        if (failoverMinute is { } failover)
        {
            /* Both nodes had their counters before the window, the new one for longer. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_io_stats SET stats_reset = CASE WHEN collection_time < $2 THEN $3 ELSE $4 END WHERE server_id = $1",
                ServerId, T0.AddMinutes(failover), T0.AddDays(-1), T0.AddDays(-5));
        }

        if (unread is not null)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE pg_server_config RENAME COLUMN vartype TO vartype_gone");
            await unread(scratch.ConnectionString);
        }

        if (beforeTheTool is not null)
        {
            await beforeTheTool(postgres);
        }

        var json = stats
            ? await DarlingMcpPgIoTools.GetPgIoStats(postgres, ServerName, 3, as_of: "2026-03-05T13:00:00Z", cancellationToken: ct)
            : await DarlingMcpPgTrendTools.GetPgIoTrend(postgres, ServerName, null, null, 3, "2026-03-05T13:00:00Z", bucketMinutes, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("timing_note", out _), json);
        return doc.RootElement.Clone();
    }

    /// <summary>The latency of the point stamped at each 10 minutes from 10:10 on.</summary>
    private static double?[] Latencies(JsonElement root, string field = "avg_read_ms") =>
        root.GetProperty("points").EnumerateArray().Select(p => p.GetProperty(field)).Select(v => v.ValueKind == JsonValueKind.Null ? (double?)null : v.GetDouble()).ToArray();

    private static string Note(JsonElement root) => root.GetProperty("timing_note").GetString()!;

    [Fact]
    public async Task SwitchedOnInTheMiddle_OnlyTheTimedPointsHaveALatency_AndTheNoteSaysWhen()
    {
        (int, string)[] settings = [(-60, "off"), (0, "off"), (60, "off"), (120, "on"), (180, "on")];
        var root = await TrendAsync(at => at > T0.AddMinutes(90), settings);

        Assert.Equal([.. Enumerable.Repeat<double?>(null, 12), .. Enumerable.Repeat<double?>(2.0, 6)], Latencies(root));
        Assert.Contains("switched on between 2026-03-05T11:00:00.0000000Z and 2026-03-05T12:00:00.0000000Z", Note(root), StringComparison.Ordinal);

        /* The hour from 12:00 opens with an interval nobody timed, and its reads do not water the latency down. */
        var hourly = await TrendAsync(at => at > T0.AddMinutes(120), settings, bucketMinutes: 60);
        Assert.Equal([null, null, 2.0, 2.0], Latencies(hourly));
        Assert.Equal([null, null, 2.0, 2.0], Latencies(hourly, "peak_read_ms"));

        var stats = await TrendAsync(at => at > T0.AddMinutes(90), settings, stats: true);
        Assert.Equal(JsonValueKind.Null, stats.GetProperty("combinations")[0].GetProperty("avg_read_ms").ValueKind);
        Assert.Contains("switched on between", Note(stats), StringComparison.Ordinal);
    }

    /// <summary>#13645: a change with a failover in it can be the difference between two nodes. One without is a switch.</summary>
    [Theory]
    [InlineData(90, false, true)]
    [InlineData(90, true, true)]
    [InlineData(150, false, false)]
    public async Task AChangeWithAStepToAnotherNodeInIt_SaysSo(int failoverMinute, bool stats, bool otherNode)
    {
        var root = await TrendAsync(at => at > T0.AddMinutes(90), [(0, "off"), (60, "off"), (120, "on"), (180, "on")], stats: stats, failoverMinute: failoverMinute);

        Assert.Equal(otherNode, Assert.Single(root.GetProperty("io_timing_changes").EnumerateArray()).GetProperty("other_node").GetBoolean());
        Assert.Equal(otherNode, Note(root).Contains("another node", StringComparison.Ordinal));
    }

    /// <summary>#13645: the read of the I/O samples only says whether a change was another node's. Its failure keeps the change and claims neither.</summary>
    [Fact]
    public async Task UnreadableSamplesOfAChange_KeepTheChange_AndTheNodeIsNotKnown()
    {
        await TrendAsync(_ => true, [(0, "off"), (60, "off"), (120, "on"), (180, "on")], stats: true, failoverMinute: 90, beforeTheTool: async postgres =>
        {
            var ct = TestContext.Current.CancellationToken;
            var failures = new List<Exception>();
            await using (var rename = postgres.CreateCommand("ALTER TABLE pg_io_stats RENAME COLUMN stats_reset TO stats_reset_gone"))
            {
                await rename.ExecuteNonQueryAsync(ct);
            }

            var timing = (await DarlingPgIoTiming.ReadOrUnreadAsync(postgres, ServerId, T0, T0.AddHours(3), failures.Add, ct)).Over(T0, T0.AddHours(3));

            Assert.IsType<PostgresException>(Assert.Single(failures));
            Assert.False(timing.ReadFailed);
            Assert.Null(Assert.Single(timing.Changes).OtherNode);
            var sentence = timing.ChangeSentence(t => t.ToString("HH:mm", System.Globalization.CultureInfo.InvariantCulture))!;
            Assert.Contains("not known", sentence, StringComparison.Ordinal);
            Assert.DoesNotContain("switched", sentence, StringComparison.Ordinal);

            await using var back = postgres.CreateCommand("ALTER TABLE pg_io_stats RENAME COLUMN stats_reset_gone TO stats_reset");
            await back.ExecuteNonQueryAsync(ct);
        });
    }

    /// <summary>#13660: the settings history only explains the latencies, so its failure leaves the rows and says "not known".</summary>
    [Fact]
    public async Task AnUnreadableSettingsHistory_KeepsTheRows_AndSaysTheSettingIsNotKnown()
    {
        (int, string)[] settings = [(-60, "on"), (180, "on")];
        async Task Viewer(string cs)
        {
            var ct = TestContext.Current.CancellationToken;
            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(cs);
            var grid = await viewer.GetPgIoTimingAsync(ServerId, T0, T0.AddHours(3), ct);
            Assert.True(grid.ReadFailed);
            Assert.Null(grid.OnThroughout);
            var trend = await viewer.GetPgIoTrendAsync(ServerId, T0, T0.AddHours(3), ct);
            Assert.NotEmpty(trend.Points);
            Assert.True(trend.Timing.ReadFailed);
        }

        var root = await TrendAsync(_ => true, settings, unread: Viewer);
        Assert.Equal("io_trend", root.GetProperty("status").GetString());
        Assert.Equal(18, root.GetProperty("points").GetArrayLength());
        Assert.True(root.GetProperty("io_timing_read_failed").GetBoolean());
        Assert.StartsWith("inferred", root.GetProperty("io_timing_source").GetString(), StringComparison.Ordinal);

        var stats = await TrendAsync(_ => true, settings, stats: true, unread: _ => Task.CompletedTask);
        Assert.Equal(1800, stats.GetProperty("total_reads").GetInt64());
        Assert.True(stats.GetProperty("io_timing_read_failed").GetBoolean());
        Assert.StartsWith("inferred", stats.GetProperty("io_timing_source").GetString(), StringComparison.Ordinal);

        /* A server without snapshots is "not collected", which is another answer. */
        Assert.False((await TrendAsync(_ => true, [], stats: true)).GetProperty("io_timing_read_failed").GetBoolean());
    }

    [Fact]
    public async Task SwitchedOffInTheMiddle_TheEarlierLatenciesStay()
    {
        var root = await TrendAsync(at => at <= T0.AddMinutes(60), [(0, "on"), (60, "on"), (120, "off"), (180, "off")]);

        Assert.Equal([.. Enumerable.Repeat<double?>(2.0, 6), .. Enumerable.Repeat<double?>(null, 12)], Latencies(root));
        Assert.True(root.GetProperty("io_timing_tracked").GetBoolean());
        Assert.Contains("switched off between", Note(root), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("on")]
    [InlineData("off")]
    public async Task NeverChanged_TheNoteNamesNoChange(string value)
    {
        var root = await TrendAsync(_ => value == "on", [(-30, value), (30, value), (90, value)]);

        Assert.All(Latencies(root), v => Assert.Equal(value == "on" ? 2.0 : null, v));
        Assert.DoesNotContain("switched", Note(root), StringComparison.Ordinal);
        Assert.DoesNotContain("not known", Note(root), StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("io_timing_changes").ValueKind);
    }

    [Fact]
    public async Task NotKnownBeforeTheFirstSettingsSnapshot_ARecordedTimeCounts_AndTheNoteSaysSo()
    {
        /* Untimed for the first half hour, which only the zero times can say. */
        var root = await TrendAsync(at => at > T0.AddMinutes(30), [(60, "on"), (120, "on")]);

        Assert.Equal([.. Enumerable.Repeat<double?>(null, 3), .. Enumerable.Repeat<double?>(2.0, 15)], Latencies(root));
        Assert.Contains("not known before 2026-03-05T11:00:00.0000000Z", Note(root), StringComparison.Ordinal);
        Assert.DoesNotContain("switched", Note(root), StringComparison.Ordinal);

        /* Past the newest snapshot, reads without any time mean that timing may be off by now. */
        var since = await TrendAsync(at => at <= T0.AddMinutes(120), [(0, "on"), (60, "on")]);
        Assert.Equal([.. Enumerable.Repeat<double?>(2.0, 12), .. Enumerable.Repeat<double?>(null, 6)], Latencies(since));

        /* The grid's rows sum both parts, so a setting that is off in the known part leaves them without a time. */
        var stats = await TrendAsync(at => at <= T0.AddMinutes(50), [(60, "off"), (120, "off")], stats: true);
        Assert.Equal(JsonValueKind.Null, stats.GetProperty("combinations")[0].GetProperty("avg_read_ms").ValueKind);
        Assert.True(stats.GetProperty("io_timing_part_only").GetBoolean());
        Assert.Contains("not known before 2026-03-05T11:00:00.0000000Z", Note(stats), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SettingNeverStored_TheRecordedTimesDecide_InTheTrendAndTheGrid(bool timed)
    {
        double? expected = timed ? 2.0 : null;
        var trend = await TrendAsync(_ => timed, []);
        Assert.All(Latencies(trend), v => Assert.Equal(expected, v));
        Assert.Equal(timed, trend.GetProperty("io_timing_tracked").GetBoolean());
        Assert.Contains("not known", Note(trend), StringComparison.Ordinal);

        var stats = await TrendAsync(_ => timed, [], stats: true);
        var avg = stats.GetProperty("combinations")[0].GetProperty("avg_read_ms");
        Assert.Equal(expected, avg.ValueKind == JsonValueKind.Null ? null : avg.GetDouble());
        Assert.Equal(timed, stats.GetProperty("io_timing_tracked").GetBoolean());
        Assert.Contains("not known", Note(stats), StringComparison.Ordinal);
    }

    /// <summary>PostgreSQL 18 times WAL I/O under <c>track_wal_io_timing</c>, so its rows are timed or not whatever the data files are.</summary>
    [Theory]
    [InlineData("on", false, 2.0)]
    [InlineData("off", true, 4.0)]
    [InlineData("on", true, 3.5)]
    [InlineData("off", false, null)]
    public async Task WalFollowsItsOwnSetting_AndUntimedWritesStayOutOfTheLatency(string setting, bool walTimed, double? expected)
    {
        (int, string)[] settings = [(-30, setting), (90, setting)];
        var trend = await TrendAsync(_ => setting == "on", settings, walTimed: _ => walTimed);
        Assert.All(Latencies(trend, "avg_write_ms"), v => Assert.Equal(expected, v));
        Assert.Equal(setting == "on", trend.GetProperty("io_timing_tracked").GetBoolean());

        var rows = (await TrendAsync(_ => setting == "on", settings, stats: true, walTimed: _ => walTimed)).GetProperty("combinations").EnumerateArray().ToArray();
        double? WriteTime(string type)
        {
            var value = rows.Single(r => r.GetProperty("object_type").GetString() == type).GetProperty("write_time_ms");
            return value.ValueKind == JsonValueKind.Null ? null : value.GetDouble();
        }

        Assert.Equal(setting == "on" ? 360 : null, WriteTime("relation"));
        Assert.Equal(walTimed ? 2_160 : null, WriteTime("wal"));
    }

    [Fact]
    public async Task OffAndOnAgainBetweenTwoSettingsSnapshots_TheUntimedPointsHaveNoLatency()
    {
        var root = await TrendAsync(at => at <= T0.AddMinutes(70) || at > T0.AddMinutes(90), [(0, "on"), (60, "on"), (120, "on"), (180, "on")]);

        Assert.Equal([.. Enumerable.Repeat<double?>(2.0, 7), null, null, .. Enumerable.Repeat<double?>(2.0, 9)], Latencies(root));
    }

    [Fact]
    public async Task WithAChange_TheRowWithTheMostReadsLeads_WhateverTookTime()
    {
        var ct = TestContext.Current.CancellationToken;
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the I/O timing history tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath });
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        for (var i = 0; i <= 1; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES (1, $1, $2, $3, 'track_io_timing', $4)",
                T0.AddMinutes(60 * i), ServerId, ServerName, i == 0 ? "on" : "off");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context,
                    reads, read_time_ms, writes, write_time_ms, extends, extend_time_ms, hits, evictions, reuses)
                SELECT $1, $2, $3, $4, b.name, 'relation', 'normal', b.reads * $5, b.time * $5, 0, 0, 0, 0, 0, 0, 0
                FROM (VALUES ('client backend', 900, 0.0), ('autovacuum worker', 10, 50.0)) AS b(name, reads, time)
                """, (long)(i + 1), T0.AddMinutes(60 * i), ServerId, ServerName, i);
        }

        using var doc = JsonDocument.Parse(await DarlingMcpPgIoTools.GetPgIoStats(postgres, ServerName, 2, limit: 1, as_of: "2026-03-05T11:30:00Z", cancellationToken: ct));
        Assert.Equal("reads_desc", doc.RootElement.GetProperty("order").GetString());
        Assert.Equal("client backend", doc.RootElement.GetProperty("combinations")[0].GetProperty("backend_type").GetString());
        Assert.Equal("client backend/relation/normal", doc.RootElement.GetProperty("busiest_by_read_time").GetString());
    }

    [Fact]
    public async Task ASwitchThatNoSnapshotShows_TheGridAveragesTheTimedReads_LikeTheTrend()
    {
        Func<DateTime, bool> timed = at => at > T0.AddMinutes(90);
        Assert.Equal([.. Enumerable.Repeat<double?>(null, 9), .. Enumerable.Repeat<double?>(2.0, 9)], Latencies(await TrendAsync(timed, [])));

        var stats = await TrendAsync(timed, [], stats: true);
        var row = stats.GetProperty("combinations")[0];
        Assert.Equal(2.0, row.GetProperty("avg_read_ms").GetDouble());
        Assert.Equal(900, row.GetProperty("timed_reads").GetInt64());
        Assert.Contains("timed_reads", Note(stats), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheCollectorsOwnValueInAnOlderSnapshot_IsNoSwitch()
    {
        var root = await TrendAsync(_ => true, [(0, "off"), (60, "off"), (120, "on"), (180, "on")], collectorsOwnAt: [0, 60]);

        Assert.All(Latencies(root), v => Assert.Equal(2.0, v));
        Assert.Equal(JsonValueKind.Null, root.GetProperty("io_timing_changes").ValueKind);
    }

    [Fact]
    public async Task ARowThatWritesAndNeverReads_KeepsItsWriteVolume()
    {
        var trend = await TrendAsync(_ => false, [(-30, "off")], checkpointer: true);
        Assert.Equal("measured", trend.GetProperty("bytes_source").GetString());
        Assert.Equal(1_474_560, trend.GetProperty("total_write_bytes").GetDecimal());
        Assert.Equal(JsonValueKind.Null, trend.GetProperty("total_read_bytes").ValueKind);

        var row = (await TrendAsync(_ => false, [(-30, "off")], checkpointer: true, stats: true)).GetProperty("combinations")[0];
        Assert.Equal(1_474_560, row.GetProperty("write_bytes").GetDecimal());
        Assert.Equal(JsonValueKind.Null, row.GetProperty("read_bytes").ValueKind);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("write_time_ms").ValueKind);
    }
}
