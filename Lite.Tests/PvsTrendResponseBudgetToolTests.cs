/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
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
/// #10097 (Lite twin): <c>get_pvs_stats</c> holds its trend to the response budget. On a store with a full week of hourly points for five databases
/// the tool's reply is at most <see cref="McpResponseBudget.DefaultBytes"/> bytes and, when points were left off, says so in <c>budget_truncated</c>
/// and a <c>budget_note</c> whose counts add up. The settings the fix depends on: the trend window (a long one over the budget, a short one under
/// it), whether the budget is hit, and whether the trend is on (<c>trend_hours_back</c> above 0) or off.
/// </summary>
public sealed class PvsTrendResponseBudgetToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "PvsTrendBudgetSrv";
    private const int Databases = 5;
    private const int LongWindowHours = 168;
    private const int ShortWindowHours = 6;

    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;

    public PvsTrendResponseBudgetToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-pvs-trend-budget-" + Guid.NewGuid().ToString("N"));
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

    /// <summary>One PVS point per database per hour for <paramref name="hours"/> hours, the newest one minute old.</summary>
    private async Task SeedHourlyAsync(int hours)
    {
        var newest = DateTime.UtcNow.AddMinutes(-1);
        newest = new DateTime(newest.Year, newest.Month, newest.Day, newest.Hour, newest.Minute, 0, DateTimeKind.Unspecified);

        var values = new StringBuilder();
        for (var hour = 0; hour < hours; hour++)
        {
            for (var database = 1; database <= Databases; database++)
            {
                if (values.Length > 0)
                {
                    values.Append(',');
                }

                values.Append(CultureInfo.InvariantCulture,
                    $"({(hour * 10) + database}, '{newest.AddHours(-hour):yyyy-MM-dd HH:mm:ss}', {_serverId}, '{ServerName}', 'Db{database}', {database}, true, {10 + database}, 1000)");
            }
        }

        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO pvs_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id,
     is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES " + values;
        await cmd.ExecuteNonQueryAsync();
    }

    private static int PointCount(JsonElement root) =>
        root.GetProperty("trend").EnumerateArray().Sum(db => db.GetProperty("points").GetArrayLength());

    private static string[] CollectionTimes(JsonElement root) =>
        root.GetProperty("trend").EnumerateArray()
            .SelectMany(db => db.GetProperty("points").EnumerateArray().Select(p => p.GetProperty("collection_time").GetString()!))
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

    private static readonly Regex Counts = new(
        @"^TRUNCATED: (?<read>[\d,]+) points were read; only (?<kept>[\d,]+) fit the 32,768-byte response budget \(newest points kept, oldest first\), so (?<left>[\d,]+) (?:was|were) left out\.",
        RegexOptions.CultureInvariant);

    private static int Number(Match m, string group) => int.Parse(m.Groups[group].Value.Replace(",", "", StringComparison.Ordinal), CultureInfo.InvariantCulture);

    /// <summary>The note's three counts, checked against the reply: points read is what was seeded, points kept is what the reply holds, the two add up.</summary>
    private static void AssertNoteCountsAddUp(JsonElement root, int seeded)
    {
        var note = root.GetProperty("budget_note").GetString()!;
        var m = Counts.Match(note);
        Assert.True(m.Success, note);
        Assert.Equal(seeded, Number(m, "read"));
        Assert.Equal(PointCount(root), Number(m, "kept"));
        Assert.Equal(Number(m, "read") - Number(m, "kept"), Number(m, "left"));
        Assert.Contains("database_name", note, StringComparison.Ordinal);
        Assert.Contains("trend_hours_back", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ALongTrend_FitsTheBudgetOrSaysItWasCut_AndKeepsTheNewestPoints()
    {
        await SeedHourlyAsync(LongWindowHours);
        var seeded = LongWindowHours * Databases;

        /* The seed is over the budget when nothing holds it, which is what makes the next assertions a test. */
        var whole = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, LongWindowHours, null, responseByteBudget: null);
        Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes);
        using var wholeDoc = JsonDocument.Parse(whole);
        Assert.Equal(seeded, PointCount(wholeDoc.RootElement));
        Assert.False(wholeDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, wholeDoc.RootElement.GetProperty("budget_note").ValueKind);

        var json = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: LongWindowHours);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        var bytes = Encoding.UTF8.GetByteCount(json);
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"RED: the reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte response budget");
        Assert.True(root.TryGetProperty("budget_truncated", out var truncated) && truncated.GetBoolean(), "a reply that left points off must say so");
        AssertNoteCountsAddUp(root, seeded);

        /* The newest points are the ones kept: every database holds the same newest run of hours, oldest first, ending at the newest point. */
        var times = CollectionTimes(root);
        Assert.True(times.Length < LongWindowHours);
        foreach (var db in root.GetProperty("trend").EnumerateArray())
        {
            var dbTimes = db.GetProperty("points").EnumerateArray().Select(p => p.GetProperty("collection_time").GetString()!).ToArray();
            Assert.Equal(times, dbTimes);
        }

        var wholeTimes = CollectionTimes(wholeDoc.RootElement);
        Assert.Equal(wholeTimes[^1], times[^1]);
        Assert.Equal(wholeTimes[^times.Length], times[0]);
        Assert.Contains(times[0][..19], root.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheTrendHoursBackTheNoteNames_ReadsFromTheFirstPointTheNoteNamed()
    {
        await SeedHourlyAsync(LongWindowHours);

        var cutJson = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: LongWindowHours);
        using var cutDoc = JsonDocument.Parse(cutJson);
        Assert.True(cutDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var firstReturned = CollectionTimes(cutDoc.RootElement)[0];
        var note = cutDoc.RootElement.GetProperty("budget_note").GetString()!;
        Assert.Contains(firstReturned[..19], note, StringComparison.Ordinal);
        var named = int.Parse(Regex.Match(note, @"set trend_hours_back to (?<hours>\d+) to read").Groups["hours"].Value, CultureInfo.InvariantCulture);
        Assert.InRange(named, 1, LongWindowHours - 1);

        /* The window the note names starts at or before the first point the note named, so reading it with nothing held back returns that point. */
        var followed = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, named, null, responseByteBudget: null);
        using var followedDoc = JsonDocument.Parse(followed);
        Assert.Contains(firstReturned, CollectionTimes(followedDoc.RootElement));
    }

    [Fact]
    public async Task AShortTrend_FitsAndReturnsEveryPoint_WithNoBudgetFlag()
    {
        await SeedHourlyAsync(LongWindowHours);

        var json = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: ShortWindowHours);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
        Assert.Equal(ShortWindowHours * Databases, PointCount(root));
        Assert.False(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
    }

    [Fact]
    public async Task ATinyBudget_OverAShortTrend_KeepsTheNewestPoints_AndTheCountsAddUp()
    {
        await SeedHourlyAsync(LongWindowHours);
        var seeded = ShortWindowHours * Databases;

        var whole = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, ShortWindowHours, null, responseByteBudget: null);
        var wholeTimes = CollectionTimes(JsonDocument.Parse(whole).RootElement);

        /* A budget below any answer keeps the newest collection time only: a cut never returns nothing. */
        var tiny = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, ShortWindowHours, null, responseByteBudget: 1);
        using var tinyDoc = JsonDocument.Parse(tiny);
        Assert.True(tinyDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(new[] { wholeTimes[^1] }, CollectionTimes(tinyDoc.RootElement));
        Assert.Equal(Databases, PointCount(tinyDoc.RootElement));
        Assert.Equal(Databases, Number(Regex.Match(tinyDoc.RootElement.GetProperty("budget_note").GetString()!, @"only (?<kept>[\d,]+) fit"), "kept"));

        /* A budget a little under the whole reply drops the oldest times and keeps the rest, within the budget. */
        var budget = Encoding.UTF8.GetByteCount(whole) - 200;
        var cut = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, ShortWindowHours, null, responseByteBudget: budget);
        using var cutDoc = JsonDocument.Parse(cut);
        var cutTimes = CollectionTimes(cutDoc.RootElement);
        Assert.True(Encoding.UTF8.GetByteCount(cut) <= budget);
        Assert.True(cutDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.InRange(cutTimes.Length, 1, ShortWindowHours - 1);
        Assert.Equal(wholeTimes[^cutTimes.Length..], cutTimes);
        AssertNoteCountsAddUp(cutDoc.RootElement, seeded);
    }

    [Fact]
    public async Task AOneDatabaseTrend_OverTheLongWindow_FitsWhole_SoTheNoteRemedyReadsTheRest()
    {
        await SeedHourlyAsync(LongWindowHours);

        var json = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: LongWindowHours, database_name: "Db3");
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
        Assert.Equal(LongWindowHours, PointCount(root));
        Assert.Single(root.GetProperty("trend").EnumerateArray());
        Assert.False(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
    }

    [Fact]
    public async Task WithTheTrendOff_TheReplyCarriesNoBudgetKeys_EvenUnderATinyBudget()
    {
        await SeedHourlyAsync(ShortWindowHours);

        foreach (var json in new[]
        {
            await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName),
            await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, 0, null, responseByteBudget: 1),
        })
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.Equal(Databases, root.GetProperty("databases").GetArrayLength());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("trend").ValueKind);
            Assert.False(root.TryGetProperty("budget_truncated", out _));
            Assert.False(root.TryGetProperty("budget_note", out _));
        }
    }
}
