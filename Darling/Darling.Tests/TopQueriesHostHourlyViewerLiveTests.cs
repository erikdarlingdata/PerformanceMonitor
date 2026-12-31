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
using PerformanceMonitor.Darling.Viewer;
using Darling.Tests;
using Xunit;
using static PerformanceMonitor.Darling.Tests.TopQueriesHostHourlyLiveTests;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database through TopQueriesHostHourlyLiveTests.WithStoreAsync (a ScratchPostgres), because it alters
   the rollup and deletes its ledger rows, which no other class sharing the store may see. */
/// <summary>
/// #9164 part B, live: the Viewer's Top Queries page over the seed and store of <see cref="TopQueriesHostHourlyLiveTests"/>. The page ranked
/// from the hourly host rollup is the raw page row for row, and a hole in the rollup sends the read to raw. The tests name the Viewer, which
/// the build without the Viewer leaves out (#9686), so they are a class of their own and the rest of that class runs on Linux.
/// </summary>
public sealed class TopQueriesHostHourlyViewerLiveTests
{
    [Fact]
    public Task TheViewersTopQueries_AreTheRawPageRowForRow_WhenRankedFromTheRollup() =>
        WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            /* A restart row (interval 0) in a whole hour, after the build: raw's ranking sums it, the rollup's sums leave it out, so the
               statement reads such rows from raw. It outweighs every other statement, so it must lead the page. */
            var at = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0).AddHours(12).AddMinutes(30);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count,
                                                 delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                VALUES (916430000001, $1, {ServerId}, '{ServerName}', 'dbV', 'V_RESTART', 1, 1, 9000000000, 0)
                """, at);

            var routed = await ViewerPageAsync(viewer, start, end, ct);
            Assert.Contains("V_RESTART", routed);
            Assert.Contains("H003", routed);

            /* The rollup must be what ranked it: twelve statements the rollup calls enormous crowd the real top five (H003 among them, ranked there by its restart rows) out of the candidates. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collect.query_stats_host_hourly SET total_elapsed_us = 1000000000000 WHERE query_hash >= 'H029'");
            Assert.DoesNotContain("H003", await ViewerPageAsync(viewer, start, end, ct));

            /* With the build rows gone the read is the raw statement, and its page is the page the rollup ranked before it was altered. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built");
            Assert.Equal(await ViewerPageAsync(viewer, start, end, ct), routed);
        });

    [Fact]
    public Task TheViewersTopQueries_WithAHoleInTheRollup_ReadRawWithTheRawAnswer() =>
        WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var whole = await ViewerPageAsync(viewer, start, end, ct);

            /* An hour with no build sends the read to raw: an altered rollup changes nothing, and the answer is the same page. */
            var hour = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0).AddHours(9);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built WHERE server_id = $1 AND bucket = $2", ServerId, hour);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collect.query_stats_host_hourly SET total_elapsed_us = 1000000000000 WHERE query_hash >= 'H029'");
            Assert.Equal(whole, await ViewerPageAsync(viewer, start, end, ct));
        });

    /// <summary>
    /// #10434: the wide row of every winner comes from the rollup's whole hours too, with raw read only for the edges and the
    /// zero-interval rows of the whole hours, and the plan flag from one probe per winner. Every group of the window is on the page, so
    /// every column of every group is compared with the raw page. The seed gives the probe a plan in each place one can sit: in the
    /// start edge, in an honest row of a whole hour, on a restart row of a whole hour and on the window's end, for the group with no
    /// hash among them, and plans just outside the window that must not count. Restart rows in a whole hour and in an edge carry
    /// extremes and the newest execution time, which the rollup's bounds leave out and the raw page keeps.
    /// </summary>
    [Fact]
    public Task TheViewersTopQueries_TakeEveryWinnersRowFromTheRollup_AndEqualTheRawPage_ForEveryGroup() =>
        WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var midStart = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0).AddHours(1);
            var midEnd = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0);

            /* One row of each group gets a plan, after the build (the rollup holds no plan column, so the build is unchanged by it). */
            async Task PlanOneRowAsync(string group, DateTime after, DateTime before, string set)
            {
                await using var plan = new NpgsqlCommand($"""
                    UPDATE collect.query_stats SET {set}
                    WHERE collection_id = (SELECT collection_id FROM collect.query_stats
                                           WHERE server_id = {ServerId} AND {group} AND collection_time >= $1 AND collection_time <= $2
                                           ORDER BY collection_time LIMIT 1)
                    """, connection);
                plan.Parameters.AddWithValue(after);
                plan.Parameters.AddWithValue(before);
                Assert.Equal(1, await plan.ExecuteNonQueryAsync(ct));
            }

            await PlanOneRowAsync("query_hash = 'H001'", start.AddSeconds(1), midStart.AddSeconds(-1), "query_plan_xml = '<ShowPlanXML/>'");
            await PlanOneRowAsync("query_hash = 'H002'", midStart.AddHours(3), midStart.AddHours(4), "query_plan_digest = sha256(convert_to('plan2', 'UTF8'))");
            await PlanOneRowAsync("query_hash IS NULL", midStart.AddHours(5), midStart.AddHours(6), "query_plan_xml_bytes = 123456");
            await PlanOneRowAsync("query_hash = 'H020' AND sample_interval_seconds = 0", midStart, midEnd.AddSeconds(-1), "query_plan_xml = '<ShowPlanXML/>'");
            await PlanOneRowAsync("query_hash = 'H010'", end, end, "query_plan_xml = '<ShowPlanXML/>'");
            await PlanOneRowAsync("query_hash = 'H006'", start, start, "query_plan_xml = '<ShowPlanXML/>'");
            await PlanOneRowAsync("query_hash = 'H009'", end.AddSeconds(1), end.AddHours(1), "query_plan_xml = '<ShowPlanXML/>'");

            /* Restart rows with extremes: one in a whole hour (H014) and one in the end edge (H016), each holding its group's lowest and
               highest bounds and its newest execution time. An honest row in the end edge holds H017's highest elapsed time. A restart row
               leaves the ledger's count alone, so the hours stay built. */
            await DarlingMcpTestData.ExecAsync(connection, ct, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash,
                                                 delta_execution_count, delta_worker_time, delta_elapsed_time, min_dop, max_dop, min_worker_time, max_worker_time,
                                                 min_elapsed_time, max_elapsed_time, max_grant_kb, max_used_threads, last_execution_time, sample_interval_seconds)
                VALUES (916440000001, $1, {ServerId}, '{ServerName}', 'db2', 'H014', 0, 0, 0, 0, 64, 0, 77777777, 0, 77777777, 7777777, 77, $2, 0),
                       (916440000002, $3, {ServerId}, '{ServerName}', 'db1', 'H016', 0, 0, 0, 0, 65, 0, 66666666, 0, 66666666, 6666666, 66, $4, 0),
                       (916440000003, $3, {ServerId}, '{ServerName}', 'db2', 'H017', 1, 1, 1, 1, 1, 1, 1, 1, 88888888, 1, 1, $4, 600)
                """, midStart.AddHours(7).AddMinutes(3), end.AddHours(5), midEnd.AddMinutes(3), end.AddHours(6));

            var routed = await viewer.GetTopQueriesByCpuAsync(ServerId, start, end, 60, null, null, ct);
            var routedJson = PageJson(routed);
            /* #13865: the group with no hash is several statements, so it offers no plan although one of its rows holds one. */
            Assert.Equal(39, routed.Count);
            foreach (var (hash, planned) in new[] { ("H001", true), ("H002", true), ("", false), ("H020", true), ("H010", true), ("H006", false), ("H009", false), ("H012", false) })
            {
                Assert.True(routed.Single(r => r.QueryHash == hash).HasQueryPlan == planned, $"{(hash.Length == 0 ? "the group with no hash" : hash)}: has_query_plan should be {planned}");
            }

            Assert.Equal(77777777L, routed.Single(r => r.QueryHash == "H014").MaxCpuUs);
            Assert.Equal(end.AddHours(5), routed.Single(r => r.QueryHash == "H014").LastExecutionTime);
            Assert.Equal(65, routed.Single(r => r.QueryHash == "H016").MaxDop);
            Assert.Equal(88888888L, routed.Single(r => r.QueryHash == "H017").MaxElapsedUs);

            /* The rollup must be what built the rows: a bound changed in it shows on the routed page, in that group only. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                $"UPDATE collect.query_stats_host_hourly SET max_worker_time = 55555555 WHERE server_id = {ServerId} AND query_hash = 'H012' AND bucket = $1", midStart.AddHours(2));
            var altered = await viewer.GetTopQueriesByCpuAsync(ServerId, start, end, 60, null, null, ct);
            Assert.Equal(55555555L, altered.Single(r => r.QueryHash == "H012").MaxCpuUs);
            Assert.Equal(PageJson(routed.Where(r => r.QueryHash != "H012")), PageJson(altered.Where(r => r.QueryHash != "H012")));

            /* With the build rows gone the read is the raw statement, and its page is the page the rollup built before it was altered. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built");
            Assert.Equal(routedJson, PageJson(await viewer.GetTopQueriesByCpuAsync(ServerId, start, end, 60, null, null, ct)));
        });

    /// <summary>
    /// #13956: "Show CPU by database" is the CPU of every query of a database, those the grid has no room for included, so a database's value is the
    /// same alone and beside the others. It comes from the rollup when the grid does, and from raw with the same figures.
    /// </summary>
    [Fact]
    public Task CpuByDatabase_IsTheSumOfAllItsQueries_WithAndWithoutTheDatabaseFilter() =>
        WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count,
                                                 delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                SELECT 916450000000 + n, CASE WHEN n % 3 = 0 THEN $2::timestamp ELSE $1::timestamp END, {ServerId}, '{ServerName}', 'db' || (n % 2), 'CHEAP' || n, 1, 700000 + n, 1,
                       CASE WHEN n % 3 = 0 THEN 0 ELSE 600 END
                FROM generate_series(1, 120) AS n
                """, start.AddMinutes(11), start.AddHours(12).AddMinutes(30));

            var all = new Dictionary<string, long>();
            await using (var sum = new NpgsqlCommand(
                "SELECT COALESCE(database_name, ''), CAST(SUM(delta_worker_time) AS bigint) FROM collect.query_stats WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 GROUP BY 1", connection))
            {
                sum.Parameters.AddWithValue(ServerId);
                sum.Parameters.AddWithValue(start);
                sum.Parameters.AddWithValue(end);
                await using var reader = await sum.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) all.Add(reader.GetString(0), reader.GetInt64(1));
            }

            async Task<Dictionary<string, long>> BarsAsync(params string[] databases) =>
                (await viewer.GetCpuByDatabaseAsync(ServerId, start, end, databases.Length == 0 ? null : databases, null, ct)).ToDictionary(d => d.DatabaseName, d => (long)Math.Round(d.CpuMs * 1000));

            var listed = await viewer.GetTopQueriesByCpuAsync(ServerId, start, end, cancellationToken: ct);
            Assert.Equal(ViewerDataService.TopQueriesPageSize, listed.Count);
            Assert.Equal(4, all.Count);
            Assert.Equal(all, await BarsAsync());
            Assert.Equal(all.Where(d => d.Key == "db1"), await BarsAsync("db1"));

            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_stats_host_hourly SET total_cpu_us = total_cpu_us + 1");
            Assert.NotEqual(all, await BarsAsync());
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built");
            Assert.Equal(all, await BarsAsync());
            Assert.Equal(all.Where(d => d.Key == "db1"), await BarsAsync("db1"));
        });

    /// <summary>The Viewer's Top Queries page as JSON, every column of every row, in page order.</summary>
    private static async Task<string> ViewerPageAsync(ViewerDataService viewer, DateTime start, DateTime end, CancellationToken ct) =>
        PageJson(await viewer.GetTopQueriesByCpuAsync(ServerId, start, end, 5, null, null, ct));

    /// <summary>Rows of the Viewer's Top Queries page as JSON, every plain column of every row (the row also carries a tag-label member that is not data).</summary>
    private static string PageJson(IEnumerable<ViewerQueryStatsRow> rows)
    {
        var columns = typeof(ViewerQueryStatsRow).GetProperties()
            .Where(p => (Nullable.GetUnderlyingType(p.PropertyType) ?? p.PropertyType) is { } t && (t.IsPrimitive || t == typeof(string) || t == typeof(DateTime) || t == typeof(decimal)))
            .ToArray();
        return JsonSerializer.Serialize(rows.Select(r => columns.ToDictionary(c => c.Name, c => c.GetValue(r))));
    }
}
