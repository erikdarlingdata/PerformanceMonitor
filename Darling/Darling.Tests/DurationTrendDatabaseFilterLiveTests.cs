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
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #5244, PR4 lane R1: the database filter on the three duration trends (get_query_duration_trend,
/// get_procedure_duration_trend, get_query_store_duration_trend). Each trend is one series summed over the databases it
/// reads, so the databases a call covered show in the VALUE: A, B and C each plant a different weight, and a call with
/// [A, B] must read exactly A's plus B's work, never C's. The internal overloads take a <see cref="DatabaseFilter"/>; the
/// public methods still pass <see cref="DatabaseFilter.All"/>, so there is no MCP schema, dispatch or tools/list change.
///
/// <para>This class is the shared-store half (the raw tier and Query Store's raw-only route);
/// <see cref="DurationTrendDatabaseFilterHourlyLiveTests"/> is the half that mints its own database for the hourly rollup
/// tier.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DurationTrendDatabaseFilterLiveTests
{
    internal const string A = "TrendFilterA";
    internal const string B = "TrendFilterB";
    internal const string C = "TrendFilterC";

    private static DatabaseFilter Of(params string[] names) => DatabaseFilter.Of(names);

    /// <summary>The rate of the series' last point (the elapsed rate, ms per second), or null when it has none.</summary>
    internal static double? LastRate(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("trend").EnumerateArray().Last().GetProperty("elapsed_ms_per_second") is { ValueKind: JsonValueKind.Number } n
            ? n.GetDouble()
            : null;

    internal static Task PlantQueryAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string db, string text, long weight) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_stats
                  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                   min_dop, max_dop, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 10, $12, $12, 100, 0, 0, 1, $12, 1, $12, 1, 1, 3600)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(at), serverId, serverName, db,
            "0xQ" + db, "0xP" + db, "0xS" + db, "0xL" + db, text, SHA256.HashData(Encoding.UTF8.GetBytes(text)), weight);

    internal static Task PlantProcedureAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string db, long weight) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO procedure_stats
                  (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                   delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, $5, 'dbo', $6, $7, 10, $8, $8, 100, 3600)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(at), serverId, serverName, db, "usp_" + db, "0xSQLH" + db, weight);

    internal static Task PlantQueryStoreAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string db, long durationUs) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
              VALUES ($1, $2, $3, $4, $5, $6, $6, $7, $8, $9, 10, $10, 800, $2)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(at), serverId, serverName, db, (long)(10 + db[^1]),
            "0xQ" + db, "0xP" + db, "SELECT qs " + db, durationUs);

    internal const string Cleanup =
        "DELETE FROM query_stats WHERE server_id = {0}; DELETE FROM procedure_stats WHERE server_id = {0}; " +
        "DELETE FROM query_store_stats WHERE server_id = {0}; DELETE FROM query_store_health WHERE server_id = {0}";

    [Fact]
    public Task TheRawTier_AListOfDatabases_ReadsOnlyThoseDatabasesWork_ForQueriesAndProcedures() =>
        WithSharedStoreAsync("trend-filter-raw-tier", async (connection, postgres, serverId, serverName, now, ct) =>
        {
            foreach (var (db, weight) in new[] { (A, 3_000L), (B, 2_000L), (C, 9_000L) })
            {
                await PlantQueryAsync(connection, ct, serverId, serverName, now.AddHours(-2), db, "SELECT " + db, weight);
                await PlantProcedureAsync(connection, ct, serverId, serverName, now.AddHours(-2), db, weight);
            }

            var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
            const double perSecond = 1.0 / 1000 / 3600;

            foreach (var procedures in new[] { false, true })
            {
                async Task<string> Read(DatabaseFilter databases) => procedures
                    ? await DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, serverName, 24, null, null, databases, budget, ct)
                    : await DarlingMcpTrendTools.GetQueryDurationTrend(postgres, serverName, 24, null, null, databases, budget, ct);

                var all = await Read(DatabaseFilter.All);
                Assert.Equal("raw", JsonDocument.Parse(all).RootElement.GetProperty("source").GetString());
                Assert.Equal(14_000 * perSecond, LastRate(all)!.Value, 6);
                Assert.Equal(5_000 * perSecond, LastRate(await Read(Of(A, B)))!.Value, 6);
                Assert.Equal(5_000 * perSecond, LastRate(await Read(Of(B, A)))!.Value, 6);
                Assert.Equal(2_000 * perSecond, LastRate(await Read(DatabaseFilter.One(B)))!.Value, 6);
                /* A repeated name and a blank one are one name, and the public method's answer is the All one. */
                Assert.Equal(2_000 * perSecond, LastRate(await Read(Of(B, B, " ")))!.Value, 6);
                Assert.Equal(LastRate(all), LastRate(procedures
                    ? await DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, serverName, 24, null, null, null, null, ct)
                    : await DarlingMcpTrendTools.GetQueryDurationTrend(postgres, serverName, 24, null, null, null, ct)));
            }

            /* The reader overloads: the same set, a bucket width at $5. */
            var start = now.AddHours(-24);
            var end = now.AddMinutes(5);
            var coverageRollups = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
            var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(start, coverageRollups.Item1, coverageRollups.Item2, windowEndUtc: end);
            Assert.Equal(RetentionTier.Raw, route.Tier);
            var twoDatabases = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, Of(A, B), ct);
            var everyDatabase = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, DatabaseFilter.All, ct);
            Assert.Equal(5_000 * perSecond, twoDatabases.Points.Last().Value!.Value, 6);
            Assert.Equal(14_000 * perSecond, everyDatabase.Points.Last().Value!.Value, 6);
        }, Cleanup);

    /// <summary>
    /// [#5414 M1] A quiet database's bucket is read over EVERY collection in it. The query-stats collector keeps only
    /// plans that ran in the last ten minutes, so a database that ran nothing recently has no row in most collections;
    /// dividing by only the collections it appeared in read its rate high (one 6 s query in a 60-minute bucket of four
    /// 15-minute collections read 6000 ms / 900 s, four times the true 6000 ms / 3600 s). A is busy in the first
    /// collection only, B in the third only, C (a small steady load) in all four, so [A] and [B] each miss three of the
    /// four collections. The MCP reader and the Darling viewer's chart read the one builder.
    /// </summary>
    [Fact]
    public Task TheRawTier_AFilteredBucket_IsReadOverEveryCollectionInIt_SoTheDatabasesAddUp() =>
        WithSharedStoreAsync("trend-filter-denominator", async (connection, postgres, serverId, serverName, now, ct) =>
        {
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3);
            for (var i = 0; i < 4; i++)
            {
                var at = hour.AddMinutes(15 * i);
                if (i == 0) { await PlantWithIntervalAsync(connection, ct, serverId, serverName, at, A, 6_000_000); }
                if (i == 2) { await PlantWithIntervalAsync(connection, ct, serverId, serverName, at, B, 3_000_000); }
                await PlantWithIntervalAsync(connection, ct, serverId, serverName, at, C, 1_000);
            }

            const double bucketSeconds = 4 * 900;
            var start = now.AddHours(-24);
            var end = now.AddMinutes(5);
            var rollups = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
            var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(start, rollups.Item1, rollups.Item2, windowEndUtc: end);
            Assert.Equal(RetentionTier.Raw, route.Tier);

            async Task<double> Mcp(DatabaseFilter databases)
            {
                var result = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, databases, ct);
                return result.Points.Single().Value!.Value;
            }

            var a = await Mcp(DatabaseFilter.One(A));
            var b = await Mcp(DatabaseFilter.One(B));
            var both = await Mcp(Of(A, B));
            Assert.Equal(6_000 / bucketSeconds, a, 6);
            Assert.Equal(3_000 / bucketSeconds, b, 6);
            Assert.Equal(a + b, both, 6);
            Assert.Equal((9_000 + 4) / bucketSeconds, await Mcp(DatabaseFilter.All), 6);
            Assert.Equal(4 / bucketSeconds, await Mcp(DatabaseFilter.One(C)), 6);

            /* The Darling viewer's chart reads the same builder. Its bucket width is the window's own, so the window is
               sized wide enough for a whole number of hours (the age rule is told it is an hour past the window's start, so
               the raw tier serves it): every collection planted lies in one bucket. */
            var viewerStart = now.AddDays(-90);
            Assert.Equal(0, TrendBuckets.AutoMinutes(
                (int)Math.Ceiling((end - viewerStart).TotalMinutes), 1, TrendBudget.Chart.AutoPoints) % 60);
            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!);
            async Task<double> Viewer(params string[] names) =>
                (await viewer.GetQueryDurationTrendAsync(serverId, viewerStart, end, names.Length == 0 ? null : names, nowUtc: viewerStart.AddHours(1), cancellationToken: ct)).Points.Single().Value;

            var viewerA = await Viewer(A);
            var viewerB = await Viewer(B);
            Assert.Equal(6_000 / bucketSeconds, viewerA, 6);
            Assert.Equal(3_000 / bucketSeconds, viewerB, 6);
            Assert.Equal(viewerA + viewerB, await Viewer(A, B), 6);
            Assert.Equal((9_000 + 4) / bucketSeconds, await Viewer(), 6);

            /* The viewer's execution-count chart has its own statement, with the same rule: ten executions per row. */
            async Task<double> ViewerExecutions(params string[] names) =>
                (await viewer.GetExecutionCountTrendAsync(serverId, viewerStart, end, names.Length == 0 ? null : names, nowUtc: viewerStart.AddHours(1), cancellationToken: ct)).Points.Single().Value;

            var executionsA = await ViewerExecutions(A);
            Assert.Equal(10 / bucketSeconds, executionsA, 6);
            Assert.Equal(executionsA + await ViewerExecutions(B), await ViewerExecutions(A, B), 6);
            Assert.Equal(60 / bucketSeconds, await ViewerExecutions(), 6);
        }, Cleanup);

    /// <summary>
    /// [#5414 round 2, per-bucket HAVING] A bucket the chosen databases had no rows in is a measured 0, not a missing
    /// bucket, and it is as much a bucket the store covered as any other. Collections every 15 minutes for four hours, C in
    /// every one, A in the third hour's first collection only. The window starts 15 minutes before the store's first
    /// collection, so that collection is inside it and not stamped on its start, and the first collection is two hours
    /// before A's first row: [A] returns every hour bucket (zero before and after its one busy hour), the
    /// answer does not claim the window was cut short, and effective_start is the store's own first collection. A
    /// database with no row anywhere in the window is still the empty answer. The viewer's duration and execution-count
    /// charts read the same rule.
    /// </summary>
    [Fact]
    public Task TheRawTier_AFilteredWindow_KeepsEveryBucketTheStoreCovered_AsZero_AndDoesNotClaimTruncation() =>
        WithSharedStoreAsync("trend-filter-zero-buckets", async (connection, postgres, serverId, serverName, now, ct) =>
        {
            var first = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-6);
            for (var i = 0; i < 16; i++)
            {
                var at = first.AddMinutes(15 * i);
                if (i == 8) { await PlantWithIntervalAsync(connection, ct, serverId, serverName, at, A, 6_000_000); }
                await PlantWithIntervalAsync(connection, ct, serverId, serverName, at, C, 1_000);
            }

            const double bucketSeconds = 4 * 900;
            var start = first.AddMinutes(-15);
            var end = now.AddMinutes(5);
            var rollups = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
            var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(start, rollups.Item1, rollups.Item2, windowEndUtc: end);
            Assert.Equal(RetentionTier.Raw, route.Tier);

            var a = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, DatabaseFilter.One(A), ct);
            Assert.Equal(4, a.Points.Count);
            var expected = new[] { 0.0, 0.0, 6_000 / bucketSeconds, 0.0 };
            for (var i = 0; i < expected.Length; i++) { Assert.Equal(expected[i], a.Points[i].Value!.Value, 6); }
            Assert.False(a.Truncated);
            Assert.Equal(first, a.EffectiveStartUtc);

            var all = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, DatabaseFilter.All, ct);
            Assert.Equal(4, all.Points.Count);
            Assert.False(all.Truncated);
            Assert.Equal(first, all.EffectiveStartUtc);

            var none = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, serverId, start, end, route, 60, DatabaseFilter.One("NoSuchDatabase"), ct);
            Assert.Empty(none.Points);

            /* The viewer's two charts: the window's bucket width is the viewer's own, so every collection is a point (a
               window of a few hours is under the chart's point budget at the finest width). */
            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!);
            foreach (var executions in new[] { false, true })
            {
                var series = executions
                    ? await viewer.GetExecutionCountTrendAsync(serverId, start, end, new[] { A }, nowUtc: first.AddHours(1), cancellationToken: ct)
                    : await viewer.GetQueryDurationTrendAsync(serverId, start, end, new[] { A }, nowUtc: first.AddHours(1), cancellationToken: ct);
                Assert.False(series.Truncated, executions ? "executions" : "duration");
                Assert.Equal(first, series.EffectiveStartUtc);
                Assert.Equal(first, series.Points.First().CollectionTime);
                Assert.Contains(series.Points, p => p.Value == 0.0 && p.CollectionTime < first.AddHours(2));
                var viewerNone = executions
                    ? await viewer.GetExecutionCountTrendAsync(serverId, start, end, new[] { "NoSuchDatabase" }, nowUtc: first.AddHours(1), cancellationToken: ct)
                    : await viewer.GetQueryDurationTrendAsync(serverId, start, end, new[] { "NoSuchDatabase" }, nowUtc: first.AddHours(1), cancellationToken: ct);
                Assert.Empty(viewerNone.Points);
            }
        }, Cleanup);

    /// <summary>One <c>query_stats</c> row with the collector's stored interval (the bucket-denominator tests need 900 s collections).</summary>
    private static Task PlantWithIntervalAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string db, long weight) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_stats
                  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                   min_dop, max_dop, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 10, $12, $12, 100, 0, 0, 1, $12, 1, $12, 1, 1, 900)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(at), serverId, serverName, db,
            "0xQ" + db, "0xP" + db, "0xS" + db, "0xL" + db, "SELECT " + db, SHA256.HashData(Encoding.UTF8.GetBytes("SELECT " + db)), weight);

    [Fact]
    public Task TheQueryStoreRawRoute_AListOfDatabases_ReadsOnlyThoseDatabasesWork() =>
        WithSharedStoreAsync("trend-filter-query-store", async (connection, postgres, serverId, serverName, now, ct) =>
        {
            /* Two collections per database, so the second is rated over the spacing to the first (3600 s). */
            foreach (var (db, durationUs) in new[] { (A, 3_000L), (B, 2_000L), (C, 9_000L) })
            {
                await PlantQueryStoreAsync(connection, ct, serverId, serverName, now.AddHours(-3), db, durationUs);
                await PlantQueryStoreAsync(connection, ct, serverId, serverName, now.AddHours(-2), db, durationUs);
            }

            var start = now.AddHours(-24);
            var end = now.AddMinutes(5);
            /* The raw-only route reads the $4 statement; every execution is 10 per row, so a point is 10 * Σ duration µs / 1000. */
            const double perSecond = 10.0 / 1000 / 3600;
            var rawOnly = QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly;

            var all = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, serverId, start, end, rawOnly, DatabaseFilter.All, ct);
            Assert.Equal(14_000 * perSecond, all.Last().Value!.Value, 6);
            Assert.Equal(5_000 * perSecond, (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, serverId, start, end, rawOnly, Of(A, B), ct)).Last().Value!.Value, 6);
            Assert.Equal(2_000 * perSecond, (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, serverId, start, end, rawOnly, DatabaseFilter.One(B), ct)).Last().Value!.Value, 6);
            Assert.Equal(all.Select(p => p.Value), (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, serverId, start, end, rawOnly, ct)).Select(p => p.Value));

            /* The tool, end to end (whichever route the store resolves, the filter is on every arm of it). */
            Assert.Equal(5_000 * perSecond, LastRate(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, serverName, 24, null, Of(A, B), ct))!.Value, 6);
            Assert.Equal(14_000 * perSecond, LastRate(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, serverName, 24, null, DatabaseFilter.All, ct))!.Value, 6);
        }, Cleanup);

    /// <summary>
    /// [M4] The one-name consumers on the empty path: with a filter, "quiet" is a statement about the chosen databases,
    /// not about the server, and it names them (one name by its name, two or more as "the chosen databases"). The status
    /// word stays the contract: the server has data, so it is "empty", and a never-sampled server is still "unavailable"
    /// on the bare server name because its probe is server-wide.
    /// </summary>
    [Fact]
    public Task TheEmptyAnswer_UnderAFilter_NamesTheChosenDatabases_AndKeepsItsStatusWord() =>
        WithSharedStoreAsync("trend-filter-empty", async (connection, postgres, serverId, serverName, now, ct) =>
        {
            await PlantQueryAsync(connection, ct, serverId, serverName, now.AddHours(-2), A, "SELECT " + A, 3_000);
            await PlantProcedureAsync(connection, ct, serverId, serverName, now.AddHours(-2), A, 3_000);
            await PlantQueryStoreAsync(connection, ct, serverId, serverName, now.AddHours(-2), A, 3_000);

            foreach (var collector in new[] { "query_stats", "procedure_stats", "query_store" })
            {
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, serverName, collector, now.AddHours(-50), DateTime.UtcNow, ct);
            }

            var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
            var none = Of("NoSuchDatabase");
            var several = Of("NoSuchDatabase", "NoSuchEither");

            foreach (var json in new[]
            {
                await DarlingMcpTrendTools.GetQueryDurationTrend(postgres, serverName, 24, null, null, none, budget, ct),
                await DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, serverName, 24, null, null, none, budget, ct),
                await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, serverName, 24, null, none, ct),
            })
            {
                Assert.Equal("empty", DarlingMcpTestData.StatusOf(json));
                Assert.Contains(" for the database NoSuchDatabase", JsonDocument.Parse(json).RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }

            foreach (var json in new[]
            {
                await DarlingMcpTrendTools.GetQueryDurationTrend(postgres, serverName, 24, null, null, several, budget, ct),
                await DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, serverName, 24, null, null, several, budget, ct),
                await DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, serverName, 24, null, several, ct),
            })
            {
                Assert.Equal("empty", DarlingMcpTestData.StatusOf(json));
                var message = JsonDocument.Parse(json).RootElement.GetProperty("message").GetString()!;
                Assert.Contains(DatabaseFilter.ManyDatabasesDescription, message, StringComparison.Ordinal);
                Assert.DoesNotContain("NoSuchDatabase", message, StringComparison.Ordinal);
            }

            /* Every database: the sentence is the one the tools always said (no scope text), over a window with no rows. */
            var quiet = await DarlingMcpTrendTools.GetQueryDurationTrend(postgres, serverName, 1, DateTime.UtcNow.AddDays(-2).ToString("o"), null, DatabaseFilter.All, budget, ct);
            Assert.Equal("empty", DarlingMcpTestData.StatusOf(quiet));
            Assert.DoesNotContain("database_name", JsonDocument.Parse(quiet).RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        }, Cleanup);

    [Fact]
    public void TheFilteredStatements_CarryTheListPredicate_OnEveryArm()
    {
        const string predicate4 = "($4::text[] IS NULL OR database_name = ANY($4))";
        const string predicate5 = "($5::text[] IS NULL OR database_name = ANY($5))";
        /* #5414 M1: the query-stats and procedure-stats trends carry the list predicate INSIDE their aggregates (three
           FILTERs: elapsed, executions, matched rows), never as a WHERE term, so the collection's seconds are read over
           every database. */
        const string filterPredicate4 = "FILTER (WHERE $4::text[] IS NULL OR database_name = ANY($4))";

        static int Count(string sql, string text) => System.Text.RegularExpressions.Regex.Matches(sql, System.Text.RegularExpressions.Regex.Escape(text)).Count;

        /* Raw: the per-collection CTE, the filter at $4 and the bucket width at $5. */
        Assert.Equal(3, Count(DarlingTrendReader.QueryDurationTrendFilteredSql, filterPredicate4));
        /* #5638: the procedure statement's stored CTE has two arms, the rows below the totals floor and the per-database totals from
           it, and each carries the three FILTERs (elapsed, executions, matched rows), so six. */
        Assert.Equal(6, Count(DarlingTrendReader.ProcedureDurationTrendFilteredSql, filterPredicate4));
        Assert.Equal(0, Count(DarlingTrendReader.QueryDurationTrendFilteredSql, predicate4));
        Assert.Equal(0, Count(DarlingTrendReader.ProcedureDurationTrendFilteredSql, predicate4));
        /* #5414 round 2: empty is decided once for the whole window, never per bucket (a per-bucket HAVING dropped the
           buckets the chosen databases were quiet in, so they read missing and the window read truncated). */
        Assert.DoesNotContain("HAVING", DarlingTrendReader.QueryDurationTrendFilteredSql, StringComparison.Ordinal);
        Assert.Contains("WHERE EXISTS (SELECT 1 FROM rated WHERE matched_rows > 0)", DarlingTrendReader.QueryDurationTrendFilteredSql, StringComparison.Ordinal);
        Assert.Contains("CAST($5 AS integer)", DarlingTrendReader.QueryDurationTrendFilteredSql, StringComparison.Ordinal);
        /* Hourly: the rollup CTE, same numbering. */
        var hourly = DurationTrendRouting.BuildBucketedHourlyTrendSql("collect.query_stats_interval_hourly AS h", withDatabaseFilter: true);
        Assert.Equal(3, Count(hourly, filterPredicate4));
        Assert.Equal(0, Count(hourly, predicate4));
        Assert.DoesNotContain("HAVING", hourly, StringComparison.Ordinal);
        Assert.Contains("WHERE EXISTS (SELECT 1 FROM hourly WHERE matched_rows > 0)", hourly, StringComparison.Ordinal);
        Assert.Contains("CAST($5 AS integer)", hourly, StringComparison.Ordinal);
        /* Unfiltered text is untouched: no predicate, the width at $4, so the pinned constants keep their text. */
        var unfiltered = DurationTrendRouting.BuildBucketedHourlyTrendSql("collect.query_stats_interval_hourly AS h");
        Assert.DoesNotContain("database_name", unfiltered, StringComparison.Ordinal);
        Assert.Contains("CAST($4 AS integer)", unfiltered, StringComparison.Ordinal);
        Assert.Equal(unfiltered, DurationTrendRouting.BuildBucketedHourlyTrendSql("collect.query_stats_interval_hourly AS h", withDatabaseFilter: false));
        /* Query Store: both arms of the raw-only statement. The routed one: the rollup, the identified intervals, the older rows of late intervals and the legacy rows. Both: the skipped ranges (#13927). */
        Assert.Equal(3, Count(DarlingTrendReader.QueryStoreDurationTrendFilteredSql, predicate4));
        Assert.Equal(5, Count(DarlingTrendReader.QueryStoreDurationTrendRollupFilteredSql, predicate5));
        Assert.Equal(QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter: true), DarlingTrendReader.QueryStoreDurationTrendRollupFilteredSql);
    }

    internal static async Task WithSharedStoreAsync(
        string serverName, Func<NpgsqlConnection, NpgsqlDataSource, int, string, DateTime, CancellationToken, Task> body, string cleanupSql)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the live duration trend database filter tests.");
        var ct = TestContext.Current.CancellationToken;
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
        var cleanup = string.Format(System.Globalization.CultureInfo.InvariantCulture, cleanupSql, serverId)
                      + string.Format(System.Globalization.CultureInfo.InvariantCulture, "; DELETE FROM collection_log WHERE server_id = {0}; DELETE FROM servers WHERE server_id = {0}", serverId);

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, cleanup);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var succeeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
            await body(connection, postgres, serverId, serverName, DarlingMcpTestData.Naive(DateTime.UtcNow), ct);
            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, succeeded, async (cleanupConnection, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanupConnection, cleanupCt, cleanup));
        }
    }
}

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's
   rows, so it is deliberately NOT [Collection("live-postgres")] (it also stops the scratch database's TimescaleDB
   background workers, which the shared store must never inherit). */

/// <summary>
/// #5244, PR4 lane R1: the hourly rollup tier of get_query_duration_trend and get_procedure_duration_trend (a TimescaleDB
/// scratch store; the raw rows of the window are purged after the rollup refreshes, so the route reads the interval
/// successor views, which carry <c>database_name</c>). The hourly statement carries the list predicate at $4 and the bucket
/// width at $5.
/// </summary>
public sealed class DurationTrendDatabaseFilterHourlyLiveTests
{
    private const int ServerId = -943853;
    private const string ServerName = "a5244-trend-filter-hourly";
    private const string A = "TrendFilterA";
    private const string B = "TrendFilterB";
    private const string C = "TrendFilterC";

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime SurvivorAt = WindowStart.AddHours(5);

    private static DatabaseFilter Of(params string[] names) => DatabaseFilter.Of(names);

    /// <summary>The series as time to elapsed rate.</summary>
    private static Dictionary<DateTime, double> Series(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("trend").EnumerateArray().ToDictionary(
            p => DateTime.Parse(p.GetProperty("time").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind),
            p => p.GetProperty("elapsed_ms_per_second").GetDouble());

    [Fact]
    public async Task TheHourlyTier_AListOfDatabases_ReadsOnlyThoseDatabasesWork_ForQueriesAndProcedures()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly duration trend filter test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live hourly duration trend filter test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            /* C is the hottest, so an unfiltered hourly read would show it. Hour 1 holds all three; hour 5 holds A alone. */
            var windowEnd = WindowStart.AddDays(1);
            var at = WindowStart.AddHours(1);
            foreach (var (db, weight) in new[] { (A, 3_000L), (B, 2_000L), (C, 9_000L) })
            {
                at = at.AddMinutes(10);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                          delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                      VALUES ($1, $2, $3, $4, $5, $6, $7, 10, $8, $8, 100, 1000, 3600)",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName, db, "0xQ" + db, "0xSQLH" + db, weight);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                          delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                      VALUES ($1, $2, $3, $4, $5, 'dbo', $6, $7, 10, $8, $8, 100, 1000, 3600)",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName, db, "usp_" + db, "0xSQLH" + db, weight);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                      delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, '0xQSURV', '0xSQLHSURV', 1, 1000, 1000, 7, 1000, 3600)",
                CollectionIdGenerator.Next(), SurvivorAt, ServerId, ServerName, A);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                      delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, 'dbo', 'usp_SURV', '0xSQLHSURV', 1, 1000, 1000, 7, 1000, 3600)",
                CollectionIdGenerator.Next(), SurvivorAt, ServerId, ServerName, A);

            /* #5414 M1: hour 2 holds B alone, so in the 240-minute bucket [00:00, 04:00) A is active in one of its two
               hours and B in both. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                      delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, '0xQHOUR2', '0xSQLHHOUR2', 10, 4000, 4000, 100, 1000, 3600)",
                CollectionIdGenerator.Next(), WindowStart.AddHours(2).AddMinutes(10), ServerId, ServerName, B);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                      delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
                  VALUES ($1, $2, $3, $4, $5, 'dbo', 'usp_HOUR2', '0xSQLHHOUR2', 10, 4000, 4000, 100, 1000, 3600)",
                CollectionIdGenerator.Next(), WindowStart.AddHours(2).AddMinutes(10), ServerId, ServerName, B);

            /* #5449: the procedure collector's runs. Each stored collection above is a busy run logged just after its rows; hour 3
               has one quiet run (nothing stored), which is what makes it a measured zero hour on the procedure rollup. */
            foreach (var (runAt, rows) in new[]
            {
                (WindowStart.AddHours(1).AddMinutes(10), 1), (WindowStart.AddHours(1).AddMinutes(20), 1), (WindowStart.AddHours(1).AddMinutes(30), 1),
                (WindowStart.AddHours(2).AddMinutes(10), 1), (WindowStart.AddHours(3).AddMinutes(10), 0), (SurvivorAt, 1),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                      VALUES ($1, $2, $3, 'procedure_stats', $4, 3000, 'SUCCESS', $5)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, runAt.AddSeconds(3), rows);
            }

            /* #7167: the reads below are anchored at the day's end (as_of), and the stats collectors above stop at hour 5, so the server
               would read as silent for the last 19 hours of the window and a list that matches nothing would answer unavailable (offline)
               instead of the true negative this test asserts. The server is collecting: a run of an unrelated collector lands just before
               the anchor and leaves both rollups untouched. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'wait_stats', $4, 3000, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, windowEnd.AddMinutes(-5));

            foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(WindowStart);
                refresh.Parameters.AddWithValue(windowEnd.AddHours(1));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            foreach (var table in new[] { "collect.query_stats", "collect.procedure_stats" })
            {
                await using var purge = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection);
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(WindowStart.AddHours(3));
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using var hourly = NpgsqlDataSource.Create(scratch.ConnectionString);
            var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc).ToString("o");
            const double perSecond = 1.0 / 1000 / 3600;
            var hourOne = WindowStart.AddHours(1);
            var hourFive = SurvivorAt;

            foreach (var procedures in new[] { false, true })
            {
                async Task<string> Read(DatabaseFilter databases) => procedures
                    ? await DarlingMcpTrendTools.GetProcedureDurationTrend(hourly, ServerName, 24, asOf, 60, databases, budget, ct)
                    : await DarlingMcpTrendTools.GetQueryDurationTrend(hourly, ServerName, 24, asOf, 60, databases, budget, ct);

                var label = procedures ? "procedures" : "queries";
                var all = await Read(DatabaseFilter.All);
                Assert.True(JsonDocument.Parse(all).RootElement.GetProperty("source").GetString() == "hourly", label + ": expected the hourly tier");
                var allSeries = Series(all);
                Assert.Equal(14_000 * perSecond, allSeries[hourOne], 6);
                Assert.Equal(1_000 * perSecond, allSeries[hourFive], 6);

                var two = Series(await Read(Of(A, B)));
                Assert.Equal(5_000 * perSecond, two[hourOne], 6);
                Assert.Equal(1_000 * perSecond, two[hourFive], 6);

                /* C alone: it has no row in hour 5, but the rollup holds that hour (A's survivor), so it is a measured zero
                   of C's and not a missing point (#5414 round 2: the filter is inside the sums, not a per-bucket HAVING). A's
                   survivor's work is not in it. */
                var onlyC = Series(await Read(DatabaseFilter.One(C)));
                Assert.Equal(9_000 * perSecond, onlyC[hourOne], 6);
                Assert.Equal(0.0, onlyC[hourFive], 6);

                var oneByName = Series(await Read(DatabaseFilter.One(B)));
                Assert.Equal(2_000 * perSecond, oneByName[hourOne], 6);
                Assert.Equal(0.0, oneByName[hourFive], 6);

                /* [#5414 M1] A 240-minute bucket is its hours' work over the hours the rollup HOLDS in it (hours 1 and 2,
                   so 2 * 3600 s), whichever databases were asked about: A, active in hour 1 only, is half its hour-1
                   work, not all of it, and [A] + [B] = [A, B] = the bucket's server rate less C. */
                async Task<double> Wide(DatabaseFilter databases)
                {
                    var json = procedures
                        ? await DarlingMcpTrendTools.GetProcedureDurationTrend(hourly, ServerName, 24, asOf, 240, databases, budget, ct)
                        : await DarlingMcpTrendTools.GetQueryDurationTrend(hourly, ServerName, 24, asOf, 240, databases, budget, ct);
                    return Series(json)[WindowStart];
                }

                /* #5449: the procedure rollup also counts an hour in which the collector ran and no procedure worked (a logged run, no
                   raw row: hour 3 here), as zero work, so its bucket holds three hours; the query rollup keeps its two. */
                var twoHours = perSecond / (procedures ? 3 : 2);
                var wideA = await Wide(DatabaseFilter.One(A));
                var wideB = await Wide(DatabaseFilter.One(B));
                Assert.Equal(3_000 * twoHours, wideA, 6);
                Assert.Equal(6_000 * twoHours, wideB, 6);
                /* #8572: each figure is rounded to six places, so a sum of two rounded figures and the rounded sum may differ
                   by a millionth or two. A list that dropped a database would be off by hundreds of times that. */
                Assert.Equal(wideA + wideB, await Wide(Of(A, B)), 2e-6);
                Assert.Equal(18_000 * twoHours, await Wide(DatabaseFilter.All), 6);

                /* [M4] A list that matches nothing in the rollup is "empty", and the message names the chosen databases. #13018: only over a
                   range the read's own collector watched, so its runs are logged here, after the reads that count logged hours. */
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                      SELECT $1 + row_number() OVER (), $2, $3, $4, t, 10, 'SUCCESS', 0 FROM generate_series($5::timestamp, $6::timestamp, INTERVAL '1 minute') AS t",
                    CollectionIdGenerator.Next(), ServerId, ServerName, procedures ? "procedure_stats" : "query_stats", WindowStart.AddMinutes(-5), windowEnd);
                var emptyJson = await Read(Of("NoSuchDatabase", "NoSuchEither"));
                Assert.Equal("empty", DarlingMcpTestData.StatusOf(emptyJson));
                Assert.Contains(DatabaseFilter.ManyDatabasesDescription, JsonDocument.Parse(emptyJson).RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt)));
            });
        }
    }
}
