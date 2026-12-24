/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11466: <c>get_store_checkpoints</c> keeps its whole reply inside the response budget at every window it accepts. The rollup is part of every
/// reply, so it is counted before any checkpoint row is fitted, a window past 72 hours rolls up by UTC day so the rows keep their room, and a note
/// that finds no row fitting names no offset. The store holds three checkpoints an hour for a week, written straight into the table.
/// </summary>
[Collection("live-postgres")]
public sealed class StoreCheckpointsBudget11466LiveTests
{
    private const string AsOf = "2026-12-01T12:00:00Z";

    private const int WeekHours = 168;

    private const int PerHour = 3;

    /// <summary>The rows the 24 hour read keeps under the budget, and so the offset it names next. The seeded day holds 72 checkpoints, 24 hourly
    /// rollup entries leave room for 59 of them (each hour_start ends in Z since #11469, 24 bytes more than before, which pushes the 60th row out). A window of 72 hours and under keeps the hourly rollup.</summary>
    private const int DayWindowRowsKept = 59;

    private static Task SeedAsync(NpgsqlConnection connection, CancellationToken ct) => ExecAsync(connection, $@"
INSERT INTO collect.store_checkpoints
    (kind, started_at, ended_at, reason, flags, buffers_written, buffers_pct, slru_buffers_written, wal_files_added, wal_files_removed,
     wal_files_recycled, write_ms, sync_ms, total_ms, files_synced, longest_sync_ms, average_sync_ms, distance_kb, estimate_kb, lsn, redo_lsn, capture_time)
SELECT 'checkpoint',
       t,
       t + interval '30 seconds',
       CASE WHEN n % 3 = 0 THEN 'wal' ELSE 'time' END,
       'wal',
       1000 + n, 7.5, n % 10, n % 4, n % 3, n % 5,
       29000 + n, 900 + n, 30000 + n, 200 + (n % 50), 1500 + n, 400 + n, 48000 + n, 51000 + n,
       '0/5A3F' || to_hex(n), '0/5A3E' || to_hex(n),
       timestamp '2026-12-01 12:00:00'
FROM (SELECT n, timestamp '2026-12-01 12:00:00' - interval '1 minute' - (n * interval '20 minutes') AS t
      FROM generate_series(0, {WeekHours * PerHour - 1}) AS n) AS g", ct);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task<string> ReadTextAsync(NpgsqlDataSource postgres, int hours, int limit, int offset, int budget, CancellationToken ct) =>
        DarlingMcpStoreCheckpointTools.GetStoreCheckpoints(
            postgres, hours, limit, AsOf, offset, budget, ct, StoreCheckpoints9414LiveTests.LoggingOnEnglish);

    private static JsonElement Parse(string text) => JsonDocument.Parse(text).RootElement;

    private static int Bytes(string text) => Encoding.UTF8.GetByteCount(text);

    [Fact]
    public Task AWeekWithASmallLimit_ReturnsItsCheckpointRowsBesideADayRollup_UnderTheBudget() => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        var text = await ReadTextAsync(postgres, WeekHours, 5, 0, McpResponseBudget.DefaultBytes, ct);
        var json = Parse(text);

        Assert.True(Bytes(text) <= McpResponseBudget.DefaultBytes, $"the reply is {Bytes(text)} bytes");
        Assert.Equal(5, json.GetProperty("checkpoints").GetArrayLength());
        Assert.False(json.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal("day", json.GetProperty("rollup_bucket").GetString());
        var days = json.GetProperty("hours").EnumerateArray().ToList();
        Assert.Equal(8, days.Count);
        Assert.All(days, d => Assert.Equal(TimeSpan.Zero, d.GetProperty("hour_start").GetDateTime().TimeOfDay));
        Assert.Equal(json.GetProperty("checkpoints_in_window").GetInt64(), days.Sum(d => d.GetProperty("checkpoints").GetInt64()));
    });

    [Theory]
    [InlineData(100)]
    [InlineData(500)]
    public Task AWeekAtAWideLimit_StaysUnderTheBudget_AndNamesAnOffsetThatAdvances(int limit) => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        var text = await ReadTextAsync(postgres, WeekHours, limit, 0, McpResponseBudget.DefaultBytes, ct);
        var json = Parse(text);

        Assert.True(Bytes(text) <= McpResponseBudget.DefaultBytes, $"the reply is {Bytes(text)} bytes");
        var returned = json.GetProperty("checkpoints").GetArrayLength();
        Assert.InRange(returned, 5, limit - 1);
        Assert.True(json.GetProperty("budget_truncated").GetBoolean());
        Assert.Contains($"offset {returned},", json.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
    });

    [Fact]
    public Task ADayWindowKeepsItsHourlyRollup_ItsRowsAndTheOffsetItNamesNext() => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        var text = await ReadTextAsync(postgres, 24, 100, 0, McpResponseBudget.DefaultBytes, ct);
        var json = Parse(text);

        Assert.True(Bytes(text) <= McpResponseBudget.DefaultBytes, $"the reply is {Bytes(text)} bytes");
        Assert.Equal(24 * PerHour, json.GetProperty("checkpoints_in_window").GetInt64());
        Assert.Equal(DayWindowRowsKept, json.GetProperty("checkpoints_returned").GetInt32());
        Assert.True(json.GetProperty("budget_truncated").GetBoolean());
        Assert.Contains($"offset {DayWindowRowsKept},", json.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
        // The newest row first: the checkpoint 1 minute before as_of.
        Assert.Equal(new DateTime(2026, 12, 1, 11, 59, 0), json.GetProperty("checkpoints")[0].GetProperty("started_at").GetDateTime());

        // The next page starts where this one stopped.
        var next = Parse(await ReadTextAsync(postgres, 24, 100, DayWindowRowsKept, McpResponseBudget.DefaultBytes, ct));
        Assert.Equal(DayWindowRowsKept, next.GetProperty("checkpoints_skipped").GetInt32());
        Assert.Equal(new DateTime(2026, 12, 1, 11, 59, 0).AddMinutes(-20 * DayWindowRowsKept), next.GetProperty("checkpoints")[0].GetProperty("started_at").GetDateTime());
    });

    [Theory]
    [InlineData(24, "hour", 24)]
    [InlineData(72, "hour", 72)]
    [InlineData(73, "day", 4)]
    public Task TheRollupIsHourlyUpTo72HoursAndDailyPastIt_NamedInTheReply(int hours, string bucket, int entries) => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        var json = Parse(await ReadTextAsync(postgres, hours, 5, 0, McpResponseBudget.DefaultBytes, ct));

        Assert.Equal(bucket, json.GetProperty("rollup_bucket").GetString());
        var rollup = json.GetProperty("hours").EnumerateArray().ToList();
        Assert.Equal(entries, rollup.Count);
        Assert.All(rollup, e =>
        {
            var start = e.GetProperty("hour_start").GetDateTime();
            Assert.Equal(0, start.Minute);
            Assert.Equal(0, start.Second);
            if (bucket == "day")
            {
                Assert.Equal(0, start.Hour);
            }
        });
        Assert.Equal(json.GetProperty("checkpoints_in_window").GetInt64(), rollup.Sum(e => e.GetProperty("checkpoints").GetInt64()));
    });

    [Theory]
    [InlineData(24, 0)]
    [InlineData(24, 10)]
    [InlineData(WeekHours, 0)]
    [InlineData(WeekHours, 7)]
    public Task WhenNoRowFits_TheNoteNamesNoOffsetAndNamesANarrowerWindow(int hours, int offset) => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        // A budget no reply can meet: the rollup alone is over it, so no checkpoint row fits.
        var json = Parse(await ReadTextAsync(postgres, hours, 5, offset, 1, ct));

        Assert.Equal(0, json.GetProperty("checkpoints_returned").GetInt32());
        Assert.True(json.GetProperty("budget_truncated").GetBoolean());
        var note = json.GetProperty("budget_note").GetString()!;
        Assert.DoesNotMatch(new Regex(@"offset\s+\d", RegexOptions.IgnoreCase), note);
        Assert.Contains("hours_back", note, StringComparison.Ordinal);
    });

    [Fact]
    public Task ALimitOfZeroOnAWeek_IsRefusedUnderTheBudget() => StoreCheckpoints9414LiveTests.WithStoreAsync(false, async (connection, postgres, ct) =>
    {
        await SeedAsync(connection, ct);

        var text = await ReadTextAsync(postgres, WeekHours, 0, 0, McpResponseBudget.DefaultBytes, ct);

        Assert.True(Bytes(text) <= McpResponseBudget.DefaultBytes, $"the reply is {Bytes(text)} bytes");
        Assert.False(Parse(text).TryGetProperty("checkpoints", out _), "limit 0 is refused: a limit is a positive integer");
    });
}
