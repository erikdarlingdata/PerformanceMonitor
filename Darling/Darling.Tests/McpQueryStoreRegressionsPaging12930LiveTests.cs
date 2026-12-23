/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12930: get_query_store_regressions is held to the response budget, and following its notes returns the page once, in order.</summary>
[Collection("live-postgres")]
public sealed class McpQueryStoreRegressionsPaging12930LiveTests
{
    private const string ServerName = "darling-mcp-qs-regressions-paging-12930";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "AppDb";

    private static async Task WithStoreAsync(int cost, int failures, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #12930 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var text = "SELECT /* " + new string('x', 4_000) + " */ 1;";
        long interval = 1;
        Task Seed(string database, long queryId, int hoursBack, long runs, long us, string type) =>
            DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddHours(-hoursBack)), ServerId, ServerName,
                database, queryId, 9L, type, runs, us, us, 100L, interval++, text, DarlingMcpTestData.Naive(now.AddHours(-hoursBack)));

        /* Cost rows: a slower recent run. Failure rows: aborted runs the baseline had none of. Both kinds tie in pairs. */
        for (var i = 0; i < cost; i++)
        {
            await Seed(Db, 1000 + i, 40, 50, 1000, "Regular");
            await Seed(Db, 1000 + i, 1, 500, 4000 + (i / 2), "Regular");
        }
        for (var i = 0; i < failures; i++)
            await Seed(Db, 2000 + i, 1, 5 + (i / 2), 1000, "Aborted");
        await Seed("OtherDb", 3000, 40, 50, 1000, "Regular");
        await Seed("OtherDb", 3000, 1, 5000, 90000, "Regular");

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private static string[] Keys(JsonElement root) => root.GetProperty("regressions").EnumerateArray()
        .Select(r => r.GetProperty("database_name").GetString() + "/" + r.GetProperty("query_id").GetInt64()).ToArray();

    private static async Task<JsonElement> CallAsync(NpgsqlDataSource postgres, int limit, int offset, string? asOf)
    {
        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            postgres, ServerName, database_name: Db, limit: limit, full_text: true, as_of: asOf, offset: offset);
        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
        return Root(json);
    }

    [Theory]
    [InlineData(40, 40, 50)]
    [InlineData(3, 30, 100)]
    [InlineData(30, 3, 100)]
    public async Task FollowingTheNotes_ReturnsEveryRowOfTheFirstPage_OnceInOrder(int cost, int failures, int limit)
    {
        await WithStoreAsync(cost, failures, async (postgres, ct) =>
        {
            var page = await CallAsync(postgres, limit, 0, null);
            var whole = Root(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
                postgres, ServerName, 24, DatabaseFilter.One(Db), limit, true, null, null, ct));
            var expected = Keys(whole);
            Assert.Equal(Math.Min(limit, cost + failures), expected.Length);
            Assert.True(page.GetProperty("budget_truncated").GetBoolean());

            var seen = Keys(page).ToList();
            while (page.TryGetProperty("budget_truncated", out var cut) && cut.GetBoolean())
            {
                Assert.True(page.GetProperty("truncated").GetBoolean());
                var note = page.GetProperty("budget_note").GetString()!;
                var next = Regex.Match(note, @"offset (\d+), limit (\d+), as_of (\S+Z)");
                Assert.True(next.Success, note);
                Assert.Equal(seen.Count, int.Parse(next.Groups[1].Value, CultureInfo.InvariantCulture));
                page = await CallAsync(postgres, int.Parse(next.Groups[2].Value, CultureInfo.InvariantCulture), seen.Count, next.Groups[3].Value);
                Assert.Equal(page.GetProperty("regressions").GetArrayLength(), page.GetProperty("returned_count").GetInt32());
                seen.AddRange(Keys(page));
            }

            Assert.Equal(expected, seen);
            Assert.Equal(cost + failures > limit, page.GetProperty("truncated").GetBoolean());
        });
    }

    [Fact]
    public async Task APageAtAnOffset_IsCutAgain_AndPastTheEndIsEmpty()
    {
        await WithStoreAsync(40, 0, async (postgres, ct) =>
        {
            var page = await CallAsync(postgres, 30, 5, null);
            Assert.True(page.GetProperty("budget_truncated").GetBoolean());
            var kept = page.GetProperty("returned_count").GetInt32();
            Assert.Contains($"offset {5 + kept}, limit {30 - kept}, as_of ", page.GetProperty("budget_note").GetString(), StringComparison.Ordinal);

            var past = await CallAsync(postgres, 10, 40, null);
            Assert.Equal("empty", past.GetProperty("status").GetString());
            Assert.Contains("past offset 40: the window holds 40", past.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }
}
