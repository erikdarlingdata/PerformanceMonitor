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
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres and seeds it, so it cannot race the shared store. */
/// <summary>
/// #10097: <c>get_pvs_stats</c> holds its trend to the response budget. On a store with a full week of hourly points for five databases the tool's
/// reply is at most <see cref="McpResponseBudget.DefaultBytes"/> bytes and, when points were left off, says so in <c>budget_truncated</c> and a
/// <c>budget_note</c> whose counts add up. The settings the fix depends on: the trend window (a long one over the budget, a short one under it), whether
/// the budget is hit, and whether the trend is on (<c>trend_hours_back</c> above 0) or off.
/// </summary>
public sealed class PvsTrendResponseBudgetLiveTests
{
    private const string BaseSkip = "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pvs_stats response budget tests.";
    private const int Databases = 5;
    private const int LongWindowHours = 168;
    private const int ShortWindowHours = 6;
    private static int ServerId => FinOpsRecommendationsGoldenLiveTests.ServerIdA;
    private static string ServerName => FinOpsRecommendationsGoldenLiveTests.ServerNameA;

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct);
        return (scratch, connection);
    }

    /// <summary>One PVS point per database per hour for <paramref name="hours"/> hours, the newest one minute old.</summary>
    private static Task SeedHourlyAsync(NpgsqlConnection connection, int hours, CancellationToken ct)
    {
        var newest = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
        return DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
SELECT (g * 10 + d)::bigint, $1::timestamp - make_interval(hours => g), $2::int, $3::text, 'Db' || d, d, TRUE, 10 + d, 1000
FROM generate_series(0, $4::int - 1) AS g, generate_series(1, $5::int) AS d",
            newest, ServerId, ServerName, hours, Databases);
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
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);
        var seeded = LongWindowHours * Databases;

        /* The seed is over the budget when nothing holds it (the web dashboard's read), which is what makes the next assertions a test. */
        var whole = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, LongWindowHours, DatabaseFilter.All, cancellationToken: ct);
        Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes);

        var json = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, LongWindowHours, null, cancellationToken: ct);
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

        var wholeTimes = CollectionTimes(JsonDocument.Parse(whole).RootElement);
        Assert.Equal(wholeTimes[^1], times[^1]);
        Assert.Equal(wholeTimes[^times.Length], times[0]);
        Assert.Contains(times[0][..19], root.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheTrendHoursBackTheNoteNames_ReadsFromTheFirstPointTheNoteNamed()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);

        var cutJson = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, LongWindowHours, null, cancellationToken: ct);
        using var cutDoc = JsonDocument.Parse(cutJson);
        Assert.True(cutDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var firstReturned = CollectionTimes(cutDoc.RootElement)[0];
        var note = cutDoc.RootElement.GetProperty("budget_note").GetString()!;
        Assert.Contains(firstReturned[..19], note, StringComparison.Ordinal);
        var named = int.Parse(Regex.Match(note, @"set trend_hours_back to (?<hours>\d+) to read").Groups["hours"].Value, CultureInfo.InvariantCulture);
        Assert.InRange(named, 1, LongWindowHours - 1);

        /* The window the note names starts at or before the first point the note named, so reading it with nothing held back returns that point. */
        var followed = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, named, DatabaseFilter.All, cancellationToken: ct);
        using var followedDoc = JsonDocument.Parse(followed);
        Assert.Contains(firstReturned, CollectionTimes(followedDoc.RootElement));
    }

    [Fact]
    public async Task TheWebDashboardRead_PassesNoBudget_AndKeepsEveryPoint()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);

        var json = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, LongWindowHours, DatabaseFilter.All, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);

        Assert.Equal(LongWindowHours * Databases, PointCount(doc.RootElement));
        Assert.False(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("budget_note").ValueKind);
    }

    [Fact]
    public async Task AShortTrend_FitsAndReturnsEveryPoint_WithNoBudgetFlag()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);

        var json = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, ShortWindowHours, null, cancellationToken: ct);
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
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);
        var seeded = ShortWindowHours * Databases;

        var whole = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, ShortWindowHours, DatabaseFilter.All, cancellationToken: ct);
        var wholeTimes = CollectionTimes(JsonDocument.Parse(whole).RootElement);

        /* A budget below any answer keeps the newest collection time only: a cut never returns nothing. */
        var tiny = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, ShortWindowHours, DatabaseFilter.All, responseByteBudget: 1, cancellationToken: ct);
        using var tinyDoc = JsonDocument.Parse(tiny);
        Assert.True(tinyDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(new[] { wholeTimes[^1] }, CollectionTimes(tinyDoc.RootElement));
        Assert.Equal(Databases, PointCount(tinyDoc.RootElement));
        Assert.Equal(Databases, Number(Regex.Match(tinyDoc.RootElement.GetProperty("budget_note").GetString()!, @"only (?<kept>[\d,]+) fit"), "kept"));

        /* A budget a little under the whole reply drops the oldest times and keeps the rest, within the budget. */
        var budget = Encoding.UTF8.GetByteCount(whole) - 200;
        var cut = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, ShortWindowHours, DatabaseFilter.All, responseByteBudget: budget, cancellationToken: ct);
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
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, LongWindowHours, ct);

        var json = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, LongWindowHours, "Db3", cancellationToken: ct);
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
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHourlyAsync(connection, ShortWindowHours, ct);

        foreach (var json in new[]
        {
            await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct),
            await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, DatabaseFilter.All, responseByteBudget: 1, cancellationToken: ct),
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
