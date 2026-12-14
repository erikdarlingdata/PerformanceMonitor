/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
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
/// #11243: <c>get_query_duration_trend</c> and <c>get_procedure_duration_trend</c> over a week answered every point, a reply past the
/// 32,768-byte response budget with no <c>budget_truncated</c> and no <c>budget_note</c>. The MCP tools now keep the newest whole points that
/// fit and say so, as <c>get_query_trend</c> does, and the web mirror (no budget) still keeps every point its chart draws.
/// </summary>
[Collection("live-postgres")]
public sealed class DurationTrendResponseBudgetLiveTests
{
    private const int ServerId = -112430;
    private const string ServerName = "duration-trend-response-budget";
    private const string Db = "AppDb";
    private const int WeekHours = 168;

    /// <summary>One collection every 10 minutes across the week: with the automatic 10-minute bucket, one point per collection.</summary>
    private const int Collections = 1000;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public Task QueryDurationTrend_AWeekOfPoints_IsHeldToTheBudget_KeepingTheNewest() =>
        RunAsync(
            SeedQueryAsync,
            (postgres, asOf, ct) => DarlingMcpTrendTools.GetQueryDurationTrend(postgres, ServerName, WeekHours, asOf, bucket_minutes: 10, cancellationToken: ct),
            (postgres, asOf, ct) => DarlingMcpTrendTools.GetQueryDurationTrend(
                postgres, ServerName, WeekHours, asOf, 10, DatabaseFilter.All, TrendBudget.Mcp(TrendBuckets.DurationMaxPoints), ct));

    [Fact]
    public Task ProcedureDurationTrend_AWeekOfPoints_IsHeldToTheBudget_KeepingTheNewest() =>
        RunAsync(
            SeedProcedureAsync,
            (postgres, asOf, ct) => DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, ServerName, WeekHours, asOf, bucket_minutes: 10, cancellationToken: ct),
            (postgres, asOf, ct) => DarlingMcpTrendTools.GetProcedureDurationTrend(
                postgres, ServerName, WeekHours, asOf, 10, DatabaseFilter.All, TrendBudget.Mcp(TrendBuckets.DurationMaxPoints), ct));

    private static async Task RunAsync(
        Func<NpgsqlConnection, CancellationToken, DateTime, int, Task> seed,
        Func<NpgsqlDataSource, string, CancellationToken, Task<string>> tool,
        Func<NpgsqlDataSource, string, CancellationToken, Task<string>> webMirror)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live duration trend budget test.");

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

            /* as_of at the top of the previous hour pins the window, and every collection sits on the 10-minute grid, so one point is one collection. */
            var end = DateTime.UtcNow.AddHours(-1);
            end = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc);
            var asOf = end.ToString("o");
            for (var i = 0; i < Collections; i++)
            {
                await seed(connection, ct, end.AddMinutes(-10 * (i + 1)), i);
            }

            /* The premise: the web mirror passes no response budget, and its week is one reply past it with every point. */
            var whole = await webMirror(postgres, asOf, ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes, "the seeded week must not fit the budget unbudgeted");
            var wholeDoc = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(Collections, wholeDoc.GetProperty("trend").GetArrayLength());
            Assert.False(wholeDoc.TryGetProperty("budget_truncated", out _));

            var reply = await tool(postgres, asOf, ct);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

            var root = JsonDocument.Parse(reply).RootElement;
            var trend = root.GetProperty("trend");
            var kept = trend.GetArrayLength();
            Assert.InRange(kept, 1, Collections - 1);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());

            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains($"{Collections:N0} points were read", note, StringComparison.Ordinal);
            Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);
            Assert.Contains("as_of", note, StringComparison.Ordinal);
            Assert.Matches("bucket_minutes|hours_back", note);

            /* The newest point is present, the oldest returned point's time is in the note, and the points still run oldest first. */
            Assert.Equal(end.AddMinutes(-10), TimeOf(trend[kept - 1]));
            var oldestKept = TimeOf(trend[0]);
            Assert.Equal(end.AddMinutes(-10 * kept), oldestKept);
            Assert.Contains(oldestKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), note, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static DateTime TimeOf(JsonElement point) =>
        DateTime.Parse(point.GetProperty("time").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    private static async Task SeedQueryAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, int i) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     delta_execution_count, delta_elapsed_time, delta_worker_time, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            Db, "0xBUDGET", 600L + i, 300_000L + (i * 7), 150_000L, 600);

    private static async Task SeedProcedureAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, int i) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
     delta_execution_count, delta_elapsed_time, delta_worker_time, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            Db, "dbo", "usp_Budget", 600L + i, 300_000L + (i * 7), 150_000L, 600);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM procedure_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
