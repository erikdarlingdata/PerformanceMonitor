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

/// <summary>
/// #10097: <c>get_store_query_history</c> holds its reply to the response budget, against a real server with the history planted directly in the
/// tables. With <c>query_id</c> the series keeps the newest hours that fit, and ranked it keeps the leading statements, each saying so in
/// <c>budget_truncated</c> and a <c>budget_note</c> whose counts add up. The settings the fix depends on: the window (a long one over the budget, a
/// short one under it), whether the budget is hit, and whether <c>query_id</c> is set (the series) or not (the ranking).
/// </summary>
[Collection("live-postgres")]
public sealed class StoreQueryHistoryResponseBudgetLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const long QueryId = 4242;
    private const int SeededHours = 300;
    private const int LongWindowHours = 336;
    private const int ShortWindowHours = 24;
    private const int SeededStatements = 300;

    private static readonly DateTime Now = DateTime.UtcNow;

    private static string Ts(double hoursAgo) =>
        "'" + DateTime.SpecifyKind(Now.AddHours(-hoursAgo), DateTimeKind.Unspecified).ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Source)> StartAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the statement history response budget pins (each mints its own scratch database).");
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        return (scratch, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One capture that read the extension, so the rung is answered, and one statement's hourly rows for the last <see cref="SeededHours"/> hours.</summary>
    private static async Task SeedSeriesAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await ExecAsync(source, $"INSERT INTO collect.store_statement_captures VALUES ({Ts(1.5)}, 3600, NULL, 0, 0, 3, 3, 0, 'ok')", ct);
        await ExecAsync(source,
            $"INSERT INTO collect.store_statement_history SELECT {Ts(0)}::timestamp - make_interval(hours => g), 3600, 'owner', {QueryId}, 10 + g, 100.5 + g, 1, 2, 3, 4, 9.5, false, false, false FROM generate_series(1, {SeededHours}) AS g",
            ct);
    }

    /// <summary>One hour of <see cref="SeededStatements"/> statements, the id the rank: a higher id spent more time.</summary>
    private static async Task SeedRankingAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await ExecAsync(source, $"INSERT INTO collect.store_statement_captures VALUES ({Ts(1.5)}, 3600, NULL, 0, 0, 3, 3, 0, 'ok')", ct);
        await ExecAsync(source,
            $"INSERT INTO collect.store_statement_history SELECT {Ts(1)}::timestamp, 3600, 'owner', g, 10, g * 10, 1, 2, 3, 4, 9.5, false, false, false FROM generate_series(1, {SeededStatements}) AS g",
            ct);
    }

    private static readonly Regex Counts = new(
        @"^TRUNCATED: (?<read>[\d,]+) (?<noun>points|statements) were read; only (?<kept>[\d,]+) fit the 32,768-byte response budget \((?<order>[^)]+)\), so (?<left>[\d,]+) (?:was|were) left out\.",
        RegexOptions.CultureInvariant);

    private static int Number(Match m, string group) => int.Parse(m.Groups[group].Value.Replace(",", "", StringComparison.Ordinal), CultureInfo.InvariantCulture);

    private static Match AssertNoteCountsAddUp(JsonElement root, string array, string noun, int seeded)
    {
        var note = root.GetProperty("budget_note").GetString()!;
        var m = Counts.Match(note);
        Assert.True(m.Success, note);
        Assert.Equal(noun, m.Groups["noun"].Value);
        Assert.Equal(seeded, Number(m, "read"));
        Assert.Equal(root.GetProperty(array).GetArrayLength(), Number(m, "kept"));
        Assert.Equal(Number(m, "read") - Number(m, "kept"), Number(m, "left"));
        return m;
    }

    [Fact]
    public async Task ALongSeries_FitsTheBudgetOrSaysItWasCut_AndKeepsTheNewestHours()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var scratchLease = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedSeriesAsync(source, ct);

            /* The seed is over the budget when nothing holds it (the web dashboard's read), which is what makes the next assertions a test. */
            var whole = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryUnbudgeted(source, QueryId.ToString(CultureInfo.InvariantCulture), null, LongWindowHours, 20, null, null, ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes);
            var wholeRoot = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(SeededHours, wholeRoot.GetProperty("series").GetArrayLength());
            Assert.False(wholeRoot.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, wholeRoot.GetProperty("budget_note").ValueKind);
            var wholeTimes = wholeRoot.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!).ToArray();

            var json = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistory(source, query_id: QueryId.ToString(CultureInfo.InvariantCulture), hours_back: LongWindowHours, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            var bytes = Encoding.UTF8.GetByteCount(json);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"RED: the reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte response budget");
            Assert.True(root.TryGetProperty("budget_truncated", out var truncated) && truncated.GetBoolean(), "a reply that left hours off must say so");
            var m = AssertNoteCountsAddUp(root, "series", "points", SeededHours);
            Assert.Equal(root.GetProperty("series").GetArrayLength(), root.GetProperty("hours_returned").GetInt32());
            Assert.Equal("newest points kept, oldest first", m.Groups["order"].Value);

            /* The newest hours are kept, still oldest first, and the note names the first one returned and the two calls that narrow the read. */
            var times = root.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!).ToArray();
            Assert.Equal(wholeTimes[^times.Length..], times);
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains(times[0][..19], note, StringComparison.Ordinal);
            /* One role ran the statement, so role lists the same hours. */
            Assert.DoesNotContain("role", note, StringComparison.Ordinal);
            Assert.Contains("hours_back", note, StringComparison.Ordinal);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheHoursBackTheNoteNames_ReadsFromTheFirstPointTheNoteNamed()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var scratchLease = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedSeriesAsync(source, ct);
            var id = QueryId.ToString(CultureInfo.InvariantCulture);

            var cutJson = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistory(source, query_id: id, hours_back: LongWindowHours, cancellationToken: ct);
            using var cutDoc = JsonDocument.Parse(cutJson);
            Assert.True(cutDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
            var firstReturned = cutDoc.RootElement.GetProperty("series")[0].GetProperty("capture_time").GetString()!;
            var note = cutDoc.RootElement.GetProperty("budget_note").GetString()!;
            Assert.Contains(firstReturned[..19], note, StringComparison.Ordinal);
            var named = int.Parse(Regex.Match(note, @"set hours_back to (?<hours>\d+) to read").Groups["hours"].Value, CultureInfo.InvariantCulture);
            Assert.InRange(named, 1, LongWindowHours - 1);

            /* The window the note names starts at or before the first point the note named, so reading it with nothing held back returns that point. */
            var followed = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryUnbudgeted(source, id, null, named, 20, null, null, ct);
            using var followedDoc = JsonDocument.Parse(followed);
            Assert.Contains(firstReturned, followedDoc.RootElement.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!));
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AShortSeries_FitsAndReturnsEveryHour_WithNoBudgetFlag()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedSeriesAsync(source, ct);

            var json = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistory(source, query_id: QueryId.ToString(CultureInfo.InvariantCulture), hours_back: ShortWindowHours, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
            Assert.Equal(ShortWindowHours - 1, root.GetProperty("series").GetArrayLength());
            Assert.Equal(ShortWindowHours - 1, root.GetProperty("hours_returned").GetInt32());
            Assert.False(root.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ATinyBudget_OverAShortSeries_KeepsTheNewestHours_AndTheCountsAddUp()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedSeriesAsync(source, ct);
            var id = QueryId.ToString(CultureInfo.InvariantCulture);
            var seeded = ShortWindowHours - 1;

            var whole = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryWithBudget(source, id, null, ShortWindowHours, 20, null, int.MaxValue, ct);
            var wholeRoot = JsonDocument.Parse(whole).RootElement;
            Assert.False(wholeRoot.GetProperty("budget_truncated").GetBoolean());
            var wholeTimes = wholeRoot.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!).ToArray();
            Assert.Equal(seeded, wholeTimes.Length);

            /* A budget below any answer keeps the newest hour only: a cut never returns nothing. */
            var tiny = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryWithBudget(source, id, null, ShortWindowHours, 20, null, 1, ct);
            using var tinyDoc = JsonDocument.Parse(tiny);
            Assert.True(tinyDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(new[] { wholeTimes[^1] }, tinyDoc.RootElement.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!).ToArray());
            Assert.Equal(1, tinyDoc.RootElement.GetProperty("hours_returned").GetInt32());
            AssertNoteCountsAddUp(tinyDoc.RootElement, "series", "points", seeded);

            /* A budget a little under the whole reply drops the oldest hours and keeps the rest, within the budget. */
            var budget = Encoding.UTF8.GetByteCount(whole) - 200;
            var cut = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryWithBudget(source, id, null, ShortWindowHours, 20, null, budget, ct);
            using var cutDoc = JsonDocument.Parse(cut);
            var cutTimes = cutDoc.RootElement.GetProperty("series").EnumerateArray().Select(r => r.GetProperty("capture_time").GetString()!).ToArray();
            Assert.True(Encoding.UTF8.GetByteCount(cut) <= budget);
            Assert.True(cutDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
            Assert.InRange(cutTimes.Length, 1, seeded - 1);
            Assert.Equal(wholeTimes[^cutTimes.Length..], cutTimes);
            AssertNoteCountsAddUp(cutDoc.RootElement, "series", "points", seeded);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRanking_AtItsMaximumTop_FitsTheBudgetOrSaysItWasCut_AndKeepsTheHeaviestStatements()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var scratchLease = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedRankingAsync(source, ct);

            /* The unbudgeted read (the web dashboard's, and the diagnostics bundle's) is over the budget at the maximum top and keeps every statement. */
            var whole = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryUnbudgeted(source, null, null, ShortWindowHours, 1000, null, null, ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes);
            var wholeRoot = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(SeededStatements, wholeRoot.GetProperty("statements").GetArrayLength());
            Assert.False(wholeRoot.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, wholeRoot.GetProperty("budget_note").ValueKind);
            var wholeIds = wholeRoot.GetProperty("statements").EnumerateArray().Select(r => r.GetProperty("query_id").GetString()!).ToArray();

            var json = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistory(source, top: 1000, hours_back: ShortWindowHours, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            var bytes = Encoding.UTF8.GetByteCount(json);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"RED: the reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte response budget");
            Assert.True(root.TryGetProperty("budget_truncated", out var truncated) && truncated.GetBoolean());
            AssertNoteCountsAddUp(root, "statements", "statements", SeededStatements);
            Assert.Equal(root.GetProperty("statements").GetArrayLength(), root.GetProperty("statements_returned").GetInt32());
            Assert.False(root.GetProperty("truncated").GetBoolean(), "truncated stays the page cut: fewer statements exist than top");

            /* The heaviest statements are the ones kept, in their ranked order. */
            var ids = root.GetProperty("statements").EnumerateArray().Select(r => r.GetProperty("query_id").GetString()!).ToArray();
            Assert.Equal(wholeIds[..ids.Length], ids);
            Assert.Equal(SeededStatements.ToString(CultureInfo.InvariantCulture), ids[0]);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRanking_AtItsDefaultTop_FitsWithNoBudgetFlag()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedRankingAsync(source, ct);

            var json = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistory(source, hours_back: ShortWindowHours, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
            Assert.Equal(DarlingMcpStoreQueryHistoryTools.DefaultTop, root.GetProperty("statements").GetArrayLength());
            Assert.Equal(DarlingMcpStoreQueryHistoryTools.DefaultTop, root.GetProperty("statements_returned").GetInt32());
            Assert.False(root.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
            Assert.True(root.GetProperty("truncated").GetBoolean(), "truncated is the page cut: more statements exist than top");
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ATinyBudget_OverTheRanking_KeepsTheLeadingStatements_AndTheCountsAddUp()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        var ok = false;
        try
        {
            await SeedRankingAsync(source, ct);

            var tiny = await DarlingMcpStoreQueryHistoryTools.GetStoreQueryHistoryWithBudget(source, null, null, ShortWindowHours, 50, null, 1, ct);
            using var doc = JsonDocument.Parse(tiny);
            var root = doc.RootElement;

            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(new[] { SeededStatements.ToString(CultureInfo.InvariantCulture) },
                root.GetProperty("statements").EnumerateArray().Select(r => r.GetProperty("query_id").GetString()!).ToArray());
            Assert.Equal(1, root.GetProperty("statements_returned").GetInt32());
            AssertNoteCountsAddUp(root, "statements", "statements", 50);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }
}
