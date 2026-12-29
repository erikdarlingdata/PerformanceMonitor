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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ComposeRollupEdgesLiveTests.RunAsync. */

/// <summary>#13613: a ranked panel by database and query hash reads the stored top lists when they prove the answer, and gives the rows of the compiled
/// statement either way.</summary>
[Trait("Cost", "Slow")]
public sealed class ComposeTopListLiveTests
{
    private const string Panel =
        "\"source\":\"query_stats\",\"aggregate\":\"sum\",\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"],\"viz\":\"table\",\"measure\":";

    /// <summary>Each pair's executions, one row per time. 0xTAIL has rows only after the so-far list, 0xHEAD only before the first whole day, 0xGROWS is
    /// small on the lists and large after them, and 0xB is too small on 2 January for that day's list.</summary>
    private const string SeedSql = @"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    execution_count, total_worker_time, total_elapsed_time, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT 1, at::timestamp, 2, 'EdgeServer2', 'TopDb', hash, hash, 1, 1, 1, runs, 3 * runs + 1, 2 * runs + 7, 1200
FROM (VALUES
    ('0xA', '2026-01-01 10:05', 500000), ('0xA', '2026-01-01 20:50', 400000), ('0xA', '2026-01-01 22:05', 600000),
    ('0xA', '2026-01-02 10:05', 1000000), ('0xA', '2026-01-03 10:05', 1000000), ('0xA', '2026-01-04 10:05', 1000000),
    ('0xB', '2026-01-01 22:05', 900000), ('0xB', '2026-01-02 10:05', 10), ('0xB', '2026-01-03 10:05', 2000000), ('0xB', '2026-01-04 10:05', 2000000),
    ('0xC', '2026-01-01 22:05', 800000), ('0xC', '2026-01-02 10:05', 800000), ('0xC', '2026-01-03 10:05', 800000), ('0xC', '2026-01-04 10:05', 800000),
    ('0xD', '2026-01-01 22:05', 700000), ('0xD', '2026-01-02 10:05', 700000), ('0xD', '2026-01-03 10:05', 700000), ('0xD', '2026-01-04 10:05', 700000),
    ('0xE', '2026-01-01 22:05', 600000), ('0xE', '2026-01-02 10:05', 600000), ('0xE', '2026-01-03 10:05', 600000), ('0xE', '2026-01-04 10:05', 600000),
    ('0xGROWS', '2026-01-02 11:05', 500000), ('0xGROWS', '2026-01-05 10:05', 20000000),
    ('0xHEAD', '2026-01-01 22:05', 30000000),
    ('0xTAIL', '2026-01-05 10:05', 50000000)) AS s(hash, at, runs)";

    [Theory]
    [InlineData("\"query_executions\"")]
    [InlineData("\"query_worker_us\"")]
    [InlineData("\"query_elapsed_us\"")]
    [InlineData("\"query_worker_us\",\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\"}")]
    public async Task ARankedPanelOverDays_ReadsTheLists_AndEqualsTheCompiledStatement(string measure) =>
        await ComposeRollupEdgesLiveTests.RunAsync(async (source, ct) =>
        {
            await SeedAsync(source, ct);
            var panel = measure.Contains("overlay", StringComparison.Ordinal) ? Panel.Replace("table", "scatter", StringComparison.Ordinal) + measure : Panel + measure;
            var start = ComposeRollupEdgesLiveTests.FirstEvening;
            var expected = await AnswerAsync(source, panel, start, ct);
            await FillListsAsync(source, 5, ct);
            var actual = await AnswerAsync(source, panel, start, ct);

            Assert.False(ReadsTheLists(expected), (string)expected["sql"]!);
            Assert.True(ReadsTheLists(actual), (string)actual["sql"]!);
            Assert.Equal(["0xTAIL", "0xHEAD", "0xGROWS", "0xB", "0xA"], actual["rows"]!.AsArray().Select(r => (string)r!["query_hash"]!));
            Assert.Equal(expected["rows"]!.ToJsonString(), actual["rows"]!.ToJsonString());
        });

    /// <summary>The lists that <see cref="QueryStatsTopLists.RunTickAsync"/> builds from this store's rollups answer the panel.</summary>
    [Fact]
    public async Task TheListsTheServiceBuilds_AnswerThePanel_WithTheCompiledStatementsRows() =>
        await ComposeRollupEdgesLiveTests.RunAsync(async (source, ct) =>
        {
            const string Worker = Panel + "\"query_worker_us\"";
            await SeedAsync(source, ct);
            var expected = await AnswerAsync(source, Worker, ComposeRollupEdgesLiveTests.FirstEvening, ct);
            /* Two older days a tick, newest first: three ticks reach past the window's first day. */
            for (var i = 0; i < 3; i++)
            {
                var tick = await QueryStatsTopLists.RunTickAsync(source, ComposeRollupEdgesLiveTests.Anchor, full: true, null, ct);
                Assert.True(tick is { Built: >= QueryStatsTopLists.OlderDaysPerTick, Failed: 0, Skipped: false }, tick.ToString());
            }

            var actual = await AnswerAsync(source, Worker, ComposeRollupEdgesLiveTests.FirstEvening, ct);

            Assert.False(ReadsTheLists(expected), (string)expected["sql"]!);
            Assert.True(ReadsTheLists(actual), (string)actual["sql"]!);
            Assert.Equal(expected["rows"]!.ToJsonString(), actual["rows"]!.ToJsonString());
        });

    /// <summary>Each case breaks one condition of the proof. Without its check the lists would answer, for the last two cases with other rows.</summary>
    [Theory]
    [InlineData("a day has no list")]
    [InlineData("the so-far list is old")]
    [InlineData("a day's list is from before the last refresh")]
    [InlineData("the cuts prove nothing")]
    [InlineData("a NULL database is in the top")]
    [InlineData("the io daily does not hold the last day whole")]
    public async Task WithoutProof_TheCompiledStatementAnswers(string state) =>
        await ComposeRollupEdgesLiveTests.RunAsync(async (source, ct) =>
        {
            await SeedAsync(source, ct);
            var start = ComposeRollupEdgesLiveTests.FirstEvening;
            if (state == "a NULL database is in the top")
            {
                await ComposeRollupEdgesLiveTests.ExecAsync(source, SeedRow("NULL", "2026-01-05 10:05", 60000000), ct);
            }
            else if (state == "the io daily does not hold the last day whole")
            {
                start = new DateTime(2025, 12, 31, 12, 0, 0, DateTimeKind.Utc);
                await ComposeRollupEdgesLiveTests.ExecAsync(source, SeedRow("'TopDb'", "2026-01-03 23:05", 60000000), ct);
                await ComposeRollupEdgesLiveTests.ExecAsync(source, ComposeRollupEdgesLiveTests.RefreshSql(TimescaleSupport.QueryStatsIoHourlyView, "2026-01-03", "2026-01-04"), ct);
            }

            const string Executions = Panel + "\"query_executions\"";
            var expected = await AnswerAsync(source, Executions, start, ct);
            await FillListsAsync(source, 5, ct);
            var change = state switch
            {
                "a day has no list" => "DELETE FROM collect.query_stats_top_list WHERE bucket = TIMESTAMP '2026-01-03'",
                "the so-far list is old" => "UPDATE collect.query_stats_top_list SET built_at = TIMESTAMP '2026-01-05 10:37:20' WHERE so_far",
                "a day's list is from before the last refresh" => "UPDATE collect.query_stats_top_list SET built_at = TIMESTAMP '2026-01-05 01:40' WHERE bucket = TIMESTAMP '2026-01-03'",
                "the cuts prove nothing" => "UPDATE collect.query_stats_top_list SET execution_count_cut = 2000000",
                _ => null,
            };
            if (change is not null)
            {
                await ComposeRollupEdgesLiveTests.ExecAsync(source, change, ct);
            }

            var actual = await AnswerAsync(source, Executions, start, ct);

            Assert.False(ReadsTheLists(actual), (string)actual["sql"]!);
            Assert.Equal(expected["rows"]!.ToJsonString(), actual["rows"]!.ToJsonString());
        });

    /// <summary>The last two cases start more than a day before the first whole day, which one list does not bound, and in a day the io daily has to rebuild.</summary>
    [Theory]
    [InlineData("\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"]", null, 114, true)]
    [InlineData("\"topN\":5,\"groupBy\":[\"query_hash\",\"database_name\"]", null, 114, true)]
    [InlineData("\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"],\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"AppDb\"}]", null, 114, false)]
    [InlineData("\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"]", "EdgeServer", 114, false)]
    [InlineData("\"topN\":5,\"groupBy\":[\"query_hash\"]", null, 114, false)]
    [InlineData("\"topN\":500,\"groupBy\":[\"database_name\",\"query_hash\"]", null, 114, false)]
    [InlineData("\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"]", null, 168, false)]
    [InlineData("\"topN\":5,\"groupBy\":[\"database_name\",\"query_hash\"]", null, 114, false, true)]
    public void OnlyAPanelTheListsCanAnswer_CompilesWithTheListRead(string shape, string? server, int hours, bool reads, bool firstDayChanged = false)
    {
        var now = new DateTime(2026, 1, 20, 12, 0, 0, DateTimeKind.Utc);
        var (plan, error) = ComposeSpec.TryParsePanel(JsonNode.Parse(
            "{\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\",\"viz\":\"table\"," + shape + "}")!.AsObject(), []);
        Assert.True(plan is not null, error);
        var context = new ComposeRunContext(
            server is null ? null : [server], now.AddHours(-hours), now, new Dictionary<string, string?>(StringComparer.Ordinal),
            RollupAvailability.All, now, ComposeRollupEdgesLiveTests.StitchedCoverage("query_stats", now,
                firstDayChanged ? [(new DateTime(2026, 1, 15, 20, 0, 0), new DateTime(2026, 1, 15, 21, 0, 0))] : []));

        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);

        Assert.True(compiled is not null, compileError);
        Assert.Equal(reads, compiled!.TopList is not null);
    }

    private static bool ReadsTheLists(JsonObject answer) => ((string)answer["sql"]!).Contains(QueryStatsTopLists.PairTable, StringComparison.Ordinal);

    private static Task<JsonObject> AnswerAsync(NpgsqlDataSource source, string panel, DateTime start, CancellationToken ct) =>
        ComposeRollupEdgesLiveTests.SpecAsync(source, panel, start, ComposeRollupEdgesLiveTests.Anchor, ct);

    private static string SeedRow(string database, string at, int runs) => $@"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
    query_hash, sql_handle, execution_count, total_worker_time, total_elapsed_time, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
VALUES (1, TIMESTAMP '{at}', 2, 'EdgeServer2', {database}, '0xLATE', '0xLATE', 1, 1, 1, {runs}, {runs}, {runs}, 1200)";

    private static async Task SeedAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await ComposeRollupEdgesLiveTests.ExecAsync(source, SeedSql, ct);
        await ComposeRollupEdgesLiveTests.ExecAsync(source, ComposeRollupEdgesLiveTests.RefreshSql(TimescaleSupport.QueryStatsIoHourlyView, "2026-01-01", "2026-01-05 08:00"), ct);
        await ComposeRollupEdgesLiveTests.ExecAsync(source, ComposeRollupEdgesLiveTests.RefreshSql(TimescaleSupport.QueryStatsIoDailyView, "2026-01-01", "2026-01-04"), ct);
    }

    /// <summary>A list for each day from 31 December to 3 January and the so-far list from 4 January to the rollup's end. A list takes
    /// <paramref name="pairs"/> pairs per measure, and its cut is the next one's sum.</summary>
    private static Task FillListsAsync(NpgsqlDataSource source, int pairs, CancellationToken ct) => ComposeRollupEdgesLiveTests.ExecAsync(source, $@"
WITH s AS (
    SELECT false AS so_far, bucket, bucket + interval '1 day' AS through_at, database_name, query_hash,
        sum(worker_time_sum) AS w, sum(elapsed_time_sum) AS e, sum(execution_count_sum) AS x
    FROM collect.query_stats_io_daily WHERE bucket >= TIMESTAMP '2025-12-31' AND bucket < TIMESTAMP '2026-01-04' GROUP BY 1, 2, 3, 4, 5
    UNION ALL
    SELECT true, TIMESTAMP '2026-01-04', TIMESTAMP '2026-01-05 08:00', database_name, query_hash,
        sum(worker_time_sum), sum(elapsed_time_sum), sum(execution_count_sum)
    FROM collect.query_stats_io_hourly WHERE bucket >= TIMESTAMP '2026-01-04' AND bucket < TIMESTAMP '2026-01-05 08:00' GROUP BY 1, 2, 3, 4, 5
), n AS (
    SELECT *, row_number() OVER (PARTITION BY so_far, bucket ORDER BY w DESC) AS wn, row_number() OVER (PARTITION BY so_far, bucket ORDER BY e DESC) AS en,
        row_number() OVER (PARTITION BY so_far, bucket ORDER BY x DESC) AS xn
    FROM s
), p AS (
    INSERT INTO collect.query_stats_top_pair (so_far, bucket, database_name, query_hash, worker_time_sum, elapsed_time_sum, execution_count_sum)
    SELECT so_far, bucket, database_name, query_hash, w, e, x FROM n WHERE LEAST(wn, en, xn) <= {pairs} AND database_name IS NOT NULL AND query_hash IS NOT NULL
)
INSERT INTO collect.query_stats_top_list (so_far, bucket, through_at, worker_time_cut, elapsed_time_cut, execution_count_cut, pairs, built_at)
SELECT so_far, bucket, through_at, coalesce(max(w) FILTER (WHERE wn = {pairs + 1}), 0), coalesce(max(e) FILTER (WHERE en = {pairs + 1}), 0),
    coalesce(max(x) FILTER (WHERE xn = {pairs + 1}), 0), count(*) FILTER (WHERE LEAST(wn, en, xn) <= {pairs}), TIMESTAMP '2026-01-05 12:00'
FROM n GROUP BY so_far, bucket, through_at", ct);
}
