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
    /// (2 ms a read), <paramref name="settings"/> is the settings history, in minutes from 10:00.</summary>
    private static async Task<JsonElement> TrendAsync(
        Func<DateTime, bool> timed, (int Minute, string Value)[] settings, int bucketMinutes = 10, bool checkpointer = false, bool stats = false)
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
            /* One database's own value says nothing about the server's. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, database_name) VALUES (1, $1, $2, $3, 'track_io_timing', $4, 'other')",
                T0.AddMinutes(minute), ServerId, ServerName, value == "on" ? "off" : "on");
        }

        double time = 0;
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
    public async Task NotKnownBeforeTheFirstSettingsSnapshot_IsSaidAndNotGuessed()
    {
        var root = await TrendAsync(_ => true, [(60, "on"), (120, "on")]);

        Assert.Equal([.. Enumerable.Repeat<double?>(null, 6), .. Enumerable.Repeat<double?>(2.0, 12)], Latencies(root));
        Assert.Contains("not known before 2026-03-05T11:00:00.0000000Z", Note(root), StringComparison.Ordinal);
        Assert.DoesNotContain("switched", Note(root), StringComparison.Ordinal);

        /* Past the newest snapshot, reads without any time mean that timing may be off by now. */
        var since = await TrendAsync(at => at <= T0.AddMinutes(120), [(0, "on"), (60, "on")]);
        Assert.Equal([.. Enumerable.Repeat<double?>(2.0, 12), .. Enumerable.Repeat<double?>(null, 6)], Latencies(since));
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
