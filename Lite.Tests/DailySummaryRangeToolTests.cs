/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Lite's get_daily_summary_range (#2484), the twin of Darling's — the Performance Calendar's month grid,
/// which had no read on either SKU. <c>GetDailySummaryRangeAsync</c> already existed and nothing called it,
/// so get_daily_summary could only ever answer one day.
///
/// <para>What is worth pinning is not "the aggregate runs" — get_daily_summary proves that off the same SQL.
/// It is the three things only the RANGE form can get wrong: that a missing day means missing COLLECTION
/// rather than a quiet day, that the band is computed per day so two days in one result can disagree, and
/// that the anchor moves the range rather than widening it.</para>
/// </summary>
public sealed class DailySummaryRangeToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "CalendarSrv";

    /* Lite DERIVES its server id from the storage name; a hardcoded one would seed rows the tool looks
       straight past and pass the never-collected assertion for the wrong reason. */
    private readonly int _serverId;

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public DailySummaryRangeToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-calendar-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task TheCalendar_BandsEachDaySeparately_AndShowsCollectionGapsAsMissingDays()
    {
        var service = new LocalDataService(_duckDb);
        var utcNow = DateTime.UtcNow; // #5496: one reading -- "today" and today's seeded run must be the same calendar day
        var today = utcNow.Date;
        var twoDaysAgo = today.AddDays(-2);

        /* 1. nothing collected at all: an empty calendar is a collection fault, not a quiet fortnight. */
        var never = Root(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 3));
        Assert.Equal("unavailable", never.GetProperty("status").GetString());
        var neverText = never.GetProperty("message").GetString()!;
        Assert.Contains("nothing has been collected", neverText, StringComparison.Ordinal);
        Assert.Contains("EVER", neverText, StringComparison.Ordinal);

        /*
            2. two collected days with a hole between them. Today collected cleanly; two days ago collected
            AND recorded an ERROR run — one of two, a 50% error share past the 20% bar, which bands that day
            Warning (#3539 A2: the share's tier, never Critical). Yesterday is deliberately left alone:
            it is the gap, and the point of the read is that a gap is an ABSENT day rather than a quiet one.
        */
        await SeedRunAsync(Truncate(utcNow), "wait_stats", "SUCCESS", error: null);
        foreach (var watcher in new[] { "blocked_process_report", "deadlocks" }) // #13018: a Healthy day is one that was watched
        {
            await SeedRunAsync(today, watcher, "SUCCESS", error: null);
            await SeedRunAsync(Truncate(utcNow), watcher, "SUCCESS", error: null);
        }

        await SeedRunAsync(twoDaysAgo.AddHours(12), "wait_stats", "SUCCESS", error: null);
        await SeedRunAsync(twoDaysAgo.AddHours(13), "query_store", "ERROR", error: "seeded failure");

        var range = Root(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 3));

        Assert.Equal(ServerName, range.GetProperty("server").GetString());
        Assert.Equal(3, range.GetProperty("days_back").GetInt32());

        /* The bounds the read used, echoed back so a caller can tell which days they asked for from which
           days they got — the whole distinction this payload exists to make. */
        Assert.Equal(twoDaysAgo.ToString("yyyy-MM-dd"), range.GetProperty("from_date").GetString());
        Assert.Equal(today.ToString("yyyy-MM-dd"), range.GetProperty("to_date").GetString());

        var days = range.GetProperty("days").EnumerateArray().ToArray();

        /* Two collected days out of three asked for; day_count counts days WITH data, and the gap between
           it and days_back is the useful number. */
        Assert.Equal(2, days.Length);
        Assert.Equal(2, range.GetProperty("day_count").GetInt32());
        Assert.DoesNotContain(days, d => d.GetProperty("summary_date").GetString() == today.AddDays(-1).ToString("yyyy-MM-dd"));

        /* Oldest first, as the aggregate returns them — a calendar read backwards is a bug nobody would
           spot in a table. */
        Assert.Equal(twoDaysAgo.ToString("yyyy-MM-dd"), days[0].GetProperty("summary_date").GetString());
        Assert.Equal(today.ToString("yyyy-MM-dd"), days[1].GetProperty("summary_date").GetString());

        /* The two days disagree, which is what makes this a calendar rather than one verdict. */
        Assert.Equal("Warning", days[0].GetProperty("overall_health").GetString());
        Assert.Equal(1, days[0].GetProperty("collection_errors").GetInt64());
        /* #3539 A2/A3, additive: the share's denominator and the blocking rate ride the payload, so the
           band's figures are on the surface that bands — a finished day rates over 24 hours. */
        Assert.Equal(2, days[0].GetProperty("collection_runs").GetInt64());
        Assert.Equal(0.0, days[0].GetProperty("blocking_rate_per_hour").GetDouble());
        Assert.Equal("Healthy", days[1].GetProperty("overall_health").GetString());
        Assert.Equal(0, days[1].GetProperty("collection_errors").GetInt64());
    }

    /// <summary>
    /// The anchor moves the range, and a range outside this server's history is a different answer from a
    /// server that has never collected.
    /// </summary>
    [Fact]
    public async Task TheAnchor_MovesTheRange_AndAnEmptyRangeIsNotAnUncollectedServer()
    {
        var service = new LocalDataService(_duckDb);
        var utcNow = DateTime.UtcNow; // #5496: one reading for the day and the seeded run
        var today = utcNow.Date;
        var tenDaysAgo = today.AddDays(-10);

        await SeedRunAsync(Truncate(utcNow), "wait_stats", "SUCCESS", error: null);

        /* A range this server has no history for, on a server that HAS collected. Same zero rows as the
           never-collected branch, and it must not reach for the same word. */
        var beforeHistory = Root(await McpHealthTools.GetDailySummaryRange(
            service, _serverManager, ServerName, 1, tenDaysAgo.ToString("yyyy-MM-dd")));

        Assert.Equal("unavailable", beforeHistory.GetProperty("status").GetString());
        Assert.True(beforeHistory.GetProperty("hints").GetProperty("collected_elsewhere").GetBoolean());
        var beforeText = beforeHistory.GetProperty("message").GetString()!;
        Assert.Contains("A day with ANY collection appears here even when every signal was quiet", beforeText, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", beforeText, StringComparison.Ordinal);

        /* Now seed that day, and the SAME anchored call sees it — proof by content that the anchor reached
           the query rather than being validated and thrown away. */
        await SeedRunAsync(tenDaysAgo.AddHours(12), "wait_stats", "SUCCESS", error: null);

        var anchored = Root(await McpHealthTools.GetDailySummaryRange(
            service, _serverManager, ServerName, 1, tenDaysAgo.ToString("yyyy-MM-dd")));
        var anchoredDay = Assert.Single(anchored.GetProperty("days").EnumerateArray().ToArray());
        Assert.Equal(tenDaysAgo.ToString("yyyy-MM-dd"), anchoredDay.GetProperty("summary_date").GetString());
        /* #7504: a bare date rates that whole date. Rated from midnight to the anchor, the window was empty and this was null. */
        Assert.Equal(0d, anchoredDay.GetProperty("blocking_rate_per_hour").GetDouble());

        /* And the same one-day span unanchored answers about TODAY instead, so the anchor moved the range
           rather than widening it. */
        var unanchored = Root(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 1));
        var unanchoredDay = Assert.Single(unanchored.GetProperty("days").EnumerateArray().ToArray());
        Assert.Equal(today.ToString("yyyy-MM-dd"), unanchoredDay.GetProperty("summary_date").GetString());
    }

    [Fact]
    public async Task OutOfRangeKnobs_AreRefused_NotSilentlyClamped()
    {
        var service = new LocalDataService(_duckDb);

        Assert.StartsWith(
            "Invalid days_back value '0'",
            McpHelpers.ErrorMessageOf(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 0)),
            StringComparison.Ordinal);

        Assert.StartsWith(
            "Invalid days_back value '367'",
            McpHelpers.ErrorMessageOf(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 367)),
            StringComparison.Ordinal);

        /* An anchor we cannot use is refused, never silently treated as today. */
        Assert.StartsWith(
            "Invalid as_of",
            McpHelpers.ErrorMessageOf(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 30, "last tuesday")),
            StringComparison.Ordinal);
    }

    /// <summary>
    /// #8682: the span grew with days_back and passed the 32,768-byte response budget with no word of it. It now keeps the newest
    /// days that fit and says what it left out with the shared budget keys, as Darling's twin does. A 30-day answer is whole.
    /// </summary>
    [Fact]
    public async Task WideRange_FitsTheBudget_KeepsTheNewestDays_AndTheNoteReadsOnToTheRest_ButThirtyDaysAreWhole()
    {
        const int seeded = 150;
        var service = new LocalDataService(_duckDb);
        var today = DateTime.UtcNow.Date;
        for (var back = 0; back < seeded; back++)
        {
            /* Midnight, so today's run is never in the future when the test runs in the first hour of a UTC day. */
            await SeedRunAsync(today.AddDays(-back), "wait_stats", "SUCCESS", error: null);
        }

        static string Day(DateTime day) => day.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);

        var thirtyJson = await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 30);
        var thirty = Root(thirtyJson);
        Assert.True(System.Text.Encoding.UTF8.GetByteCount(thirtyJson) <= McpResponseBudget.DefaultBytes);
        Assert.Equal(30, thirty.GetProperty("day_count").GetInt32());
        Assert.Equal(30, thirty.GetProperty("days").GetArrayLength());
        Assert.False(thirty.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, thirty.GetProperty("budget_note").ValueKind);

        var wideJson = await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 366);
        var wide = Root(wideJson);
        var bytes = System.Text.Encoding.UTF8.GetByteCount(wideJson);
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"get_daily_summary_range 366 was {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");
        Assert.True(wide.GetProperty("budget_truncated").GetBoolean());
        var days = wide.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("summary_date").GetString()!).ToList();
        Assert.Equal(days.Count, wide.GetProperty("day_count").GetInt32());
        Assert.InRange(days.Count, 31, seeded - 1);
        Assert.Equal(Day(today), days[^1]);
        for (var i = 0; i < days.Count; i++)
        {
            Assert.Equal(Day(today.AddDays(i - (days.Count - 1))), days[i]);
        }

        var note = wide.GetProperty("budget_note").GetString()!;
        Assert.Contains("32,768-byte response budget", note, StringComparison.Ordinal);
        Assert.Contains($"{seeded} days were read; only {days.Count} fit", note, StringComparison.Ordinal);

        /* Following the note page by page holds every seeded day exactly once. */
        var seen = days.ToList();
        var pageNote = note;
        var pages = 1;
        while (pageNote is not null)
        {
            var next = System.Text.RegularExpressions.Regex.Match(pageNote, @"as_of (\d{4}-\d{2}-\d{2}) and days_back (\d+)");
            Assert.True(next.Success, pageNote);
            Assert.Equal(Day(DateTime.ParseExact(seen[0], "yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture).AddDays(-1)), next.Groups[1].Value);
            var olderJson = await McpHealthTools.GetDailySummaryRange(
                service, _serverManager, ServerName, int.Parse(next.Groups[2].Value, System.Globalization.CultureInfo.InvariantCulture), next.Groups[1].Value);
            Assert.True(System.Text.Encoding.UTF8.GetByteCount(olderJson) <= McpResponseBudget.DefaultBytes);
            var older = Root(olderJson);
            seen.InsertRange(0, older.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("summary_date").GetString()!));
            pageNote = older.GetProperty("budget_note").GetString();
            Assert.InRange(++pages, 2, 6);
        }

        Assert.Equal(seeded, seen.Count);
        Assert.Equal(seeded, seen.Distinct().Count());
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    private async Task SeedRunAsync(DateTime collectionTimeUtc, string collector, string status, string? error)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = 100 });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)error ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = 10 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 80 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 20 });
        await cmd.ExecuteNonQueryAsync();
    }
}
