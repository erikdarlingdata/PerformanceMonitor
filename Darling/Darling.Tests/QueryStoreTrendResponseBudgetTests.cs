/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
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
/// #11223: <c>get_query_store_duration_trend</c> over a week with no database filter answered every hourly point, a reply past the
/// 32,768-byte response budget with no <c>budget_truncated</c> and no <c>budget_note</c>. The MCP tool now keeps the newest whole points that
/// fit and says so, as <c>get_query_trend</c> does, and the web mirror (no budget) keeps every point its chart draws.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreTrendResponseBudgetLiveTests
{
    private const int ServerId = -112230;
    private const string ServerName = "qs-trend-response-budget";
    private const string Db = "AppDb";
    private const int WeekOfHours = 168;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AWeekOfHourlyPoints_IsHeldToTheBudget_KeepingTheNewestAndSayingSo_AndASmallWindowComesBackWhole()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live Query Store trend budget test.");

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

            /* One closed hourly interval per hour of the window, ending at the top of the previous hour. as_of at that hour pins the window. */
            var end = DateTime.UtcNow.AddHours(-1);
            end = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc);
            var asOf = end.ToString("o");
            for (var i = 0; i < WeekOfHours; i++)
            {
                var start = end.AddHours(-WeekOfHours + i);
                await SeedAsync(connection, ct, start.AddMinutes(30), 1000 + i, start, executions: 10_000 + (i * 137), avgDurationUs: 1_234 + (i * 7));
            }

            /* The premise: with no budget the week is one reply past the budget, which is what the web mirror (no budget) still returns whole. */
            var whole = await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
                postgres, ServerName, WeekOfHours, asOf, DatabaseFilter.All, ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes, "the seeded week must not fit the budget unbudgeted");
            var wholeDoc = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(WeekOfHours, wholeDoc.GetProperty("trend").GetArrayLength());
            Assert.False(wholeDoc.TryGetProperty("budget_truncated", out _));

            var reply = await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
                postgres, ServerName, WeekOfHours, asOf, database_name: null, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

            var root = JsonDocument.Parse(reply).RootElement;
            var trend = root.GetProperty("trend");
            var kept = trend.GetArrayLength();
            Assert.InRange(kept, 1, WeekOfHours - 1);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains($"{WeekOfHours} points were read", note, StringComparison.Ordinal);
            Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);

            /* The newest point is present, the oldest returned point's time is in the note, and the points still run oldest first. */
            var newestStart = end.AddHours(-1);
            var oldestKeptStart = end.AddHours(-kept);
            Assert.Equal(Stamp(newestStart), TimeOf(trend[kept - 1]));
            Assert.Equal(Stamp(oldestKeptStart), TimeOf(trend[0]));
            Assert.Contains(oldestKeptStart.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'"), note, StringComparison.Ordinal);

            /* A small window comes back whole, with the budget flag false. */
            var small = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
                postgres, ServerName, 6, asOf, database_name: null, cancellationToken: ct)).RootElement;
            Assert.Equal(6, small.GetProperty("trend").GetArrayLength());
            Assert.False(small.GetProperty("budget_truncated").ValueKind == JsonValueKind.True);
            Assert.True(!small.TryGetProperty("budget_note", out var smallNote) || smallNote.ValueKind == JsonValueKind.Null);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The points' time is the store's naive UTC, so it prints without a trailing Z. */
    private static string Stamp(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified).ToString("o");

    private static string TimeOf(JsonElement point) =>
        DateTime.Parse(point.GetProperty("time").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind)
            .ToString("o");

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, long intervalId,
        DateTime intervalStart, long executions, long avgDurationUs) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTime), ServerId, ServerName,
            Db, 7L, 9L, "Regular", executions, avgDurationUs, intervalId,
            DarlingMcpTestData.Naive(intervalStart), DarlingMcpTestData.Naive(intervalStart.AddHours(1)));

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_store_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}

/// <summary>
/// #11223: a Query Store rollup point carries <c>interval_end</c> and <c>peak_elapsed_ms_per_second</c> as null on every row, so the point
/// leaves both keys out. A raw point keeps both, because null there says the interval stored no end.
/// </summary>
public sealed class QueryStoreRollupPointShapeTests
{
    private static object Point(double? peak) => new
    {
        time = "2026-01-01T00:00:00.0000000",
        value = 1.5,
        elapsed_ms_per_second = 1.5,
        execution_count = 10L,
        executions_per_second = 0.5,
        peak_elapsed_ms_per_second = peak,
    };

    [Fact]
    public void ARollupPoint_LeavesOutTheTwoAlwaysNullKeys()
    {
        var node = DarlingMcpTrendTools.WithIntervalEnd(Point(null), intervalEnd: null, rollupPoint: true);

        Assert.False(node.ContainsKey("interval_end"));
        Assert.False(node.ContainsKey("peak_elapsed_ms_per_second"));
        Assert.True(node.ContainsKey("executions_per_second"));
    }

    [Fact]
    public void ARawPoint_KeepsBothKeys_EvenWhenNull()
    {
        var node = DarlingMcpTrendTools.WithIntervalEnd(Point(null), intervalEnd: null, rollupPoint: false);

        Assert.True(node.ContainsKey("interval_end"));
        Assert.Null(node["interval_end"]);
        Assert.True(node.ContainsKey("peak_elapsed_ms_per_second"));
    }

    [Fact]
    public void ARollupPointThatDoesCarryAPeak_KeepsIt()
    {
        var node = DarlingMcpTrendTools.WithIntervalEnd(Point(7.25), intervalEnd: null, rollupPoint: true);

        Assert.Equal(7.25, node["peak_elapsed_ms_per_second"]!.GetValue<double>());
    }
}
