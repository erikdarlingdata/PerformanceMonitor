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
using Darling.Tests;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database through TopQueriesHostHourlyLiveTests.WithStoreAsync, which seeds one server and builds its rollup. */
/// <summary>
/// #11775: the host-hourly top-queries statement ranks on a narrow input and builds the wide aggregates only for the winners' keys. The oracle is
/// the same reader with the rollup's build rows deleted, which sends it to the raw statement: the page must be the same rows in the same order
/// whatever the winners are. The cases are the ones a winners filter can get wrong: winners with no hash, a winner that holds restart rows in
/// whole hours, a list of excluded databases, host-object grouping, a window with no whole hour and a page larger than the group count.
/// </summary>
public sealed class TopQueriesNarrowRankingLiveTests
{
    private const int ServerId = TopQueriesHostHourlyLiveTests.ServerId;

    private sealed record Page(string Json, bool ServedByHostHourly, string[] Hashes, string[] Databases);

    private static async Task<Page> ReadAsync(
        ScratchPostgres scratch, DateTime start, DateTime end, int top, TopRanking ranking, bool byHostObject, DatabaseFilter databases, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
            source, ServerId, start, end, top, databases, byHostObject, 0, ranking, ct);
        Assert.Equal(RetentionTier.Raw, result.Tier);
        return new Page(JsonSerializer.Serialize(result.Rows), result.ServedByHostHourly, result.Rows.Select(r => r.QueryHash).ToArray(),
            result.Rows.Select(r => r.DatabaseName).ToArray());
    }

    /// <summary>Reads the page through the rollup, then through raw (the build rows deleted), and checks the two are the same page.</summary>
    private static async Task<(Page Routed, Page Raw)> BothAsync(
        ScratchPostgres scratch, NpgsqlConnection connection, DateTime start, DateTime end, int top, TopRanking ranking, bool byHostObject,
        DatabaseFilter databases, CancellationToken ct)
    {
        var routed = await ReadAsync(scratch, start, end, top, ranking, byHostObject, databases, ct);
        Assert.True(routed.ServedByHostHourly, "the hourly rollup did not serve the page");

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built");
        var raw = await ReadAsync(scratch, start, end, top, ranking, byHostObject, databases, ct);
        Assert.False(raw.ServedByHostHourly);
        Assert.NotEqual("[]", raw.Json);
        Assert.Equal(raw.Json, routed.Json);
        return (routed, raw);
    }

    [Theory]
    [InlineData(TopRanking.Cpu, false)]
    [InlineData(TopRanking.Duration, false)]
    [InlineData(TopRanking.Reads, false)]
    [InlineData(TopRanking.Executions, false)]
    [InlineData(TopRanking.Cpu, true)]
    [InlineData(TopRanking.Reads, true)]
    public Task WinnersWithNoHash_AreRankedAndWidenedLikeRaw(TopRanking ranking, bool byHostObject) =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var (routed, _) = await BothAsync(scratch, connection, start, end, 3, ranking, byHostObject, DatabaseFilter.All, ct);

            /* Both statements with no hash lead every ranking: the ad hoc one and the proc-hosted one, two groups in either lens. */
            Assert.Equal(3, routed.Hashes.Length);
            Assert.Equal(2, routed.Databases.Count(d => d == "dbN"));
        }, TopQueriesHostHourlyLiveTests.Shape.NullWinners);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AWinnerWithRestartRowsInWholeHours_KeepsTheRawNewestExecutionAndText(bool byHostObject) =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            /* H038 holds restart rows (interval 0) in the middle of the window and ranks in the page: second in the hash lens, and in the
               first twelve of the host-object lens, whose four procedures each fold two hashes. */
            var (routed, _) = await BothAsync(scratch, connection, start, end, byHostObject ? 12 : 3, TopRanking.Cpu, byHostObject, DatabaseFilter.All, ct);
            Assert.Contains("H038", routed.Hashes);
        });

    [Fact]
    public Task TheExcludedDatabasesList_LeavesThoseDatabasesOutAndKeepsTheRowsWithNoDatabase() =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var all = await ReadAsync(scratch, start, end, 100, TopRanking.Cpu, false, DatabaseFilter.All, ct);
            Assert.Contains("db1", all.Databases);

            var excluding = DatabaseFilter.Excluding(["db1", "db2"]);
            var (routed, _) = await BothAsync(scratch, connection, start, end, 100, TopRanking.Cpu, false, excluding, ct);
            Assert.DoesNotContain("db1", routed.Databases);
            Assert.DoesNotContain("db2", routed.Databases);
            Assert.Contains("db0", routed.Databases);
            Assert.Contains("H007", routed.Hashes);
            Assert.True(routed.Hashes.Length < all.Hashes.Length);
        });

    [Fact]
    public Task APageLargerThanTheGroupCount_ReturnsEveryGroupOnce() =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var (routed, _) = await BothAsync(scratch, connection, start, end, 500, TopRanking.Cpu, false, DatabaseFilter.All, ct);
            Assert.True(routed.Hashes.Length > 30);
            Assert.True(routed.Hashes.Length < 500);
            Assert.Equal(routed.Hashes.Length, routed.Hashes.Select((h, i) => h + "|" + routed.Databases[i]).Distinct().Count());
        });

    [Fact]
    public Task AWindowWithNoWholeHour_ReadsRaw_AndRanksWhatPlainSqlRanks() =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var shortStart = end.AddMinutes(-50);
            var page = await ReadAsync(scratch, shortStart, end, 3, TopRanking.Cpu, false, DatabaseFilter.All, ct);
            Assert.False(page.ServedByHostHourly);

            var expected = new List<string>();
            await using (var command = new NpgsqlCommand($"""
                SELECT COALESCE(query_hash, '') FROM collect.query_stats
                WHERE server_id = {ServerId} AND collection_time > $1 AND collection_time <= $2 AND sample_interval_seconds IS DISTINCT FROM 0
                AND   query_hash IS DISTINCT FROM 'H011'
                GROUP BY database_name, query_hash, host_object_name
                HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
                ORDER BY SUM(delta_worker_time) DESC NULLS LAST, database_name, query_hash, host_object_name
                LIMIT 3
                """, connection))
            {
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, shortStart);
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    expected.Add(reader.GetString(0));
                }
            }

            Assert.Equal(3, expected.Count);
            Assert.Equal(expected, page.Hashes);
        });
}
