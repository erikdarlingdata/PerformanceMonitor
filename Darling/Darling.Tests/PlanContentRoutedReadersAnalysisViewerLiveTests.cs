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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the Analysis and Viewer plan content reads take the routed read (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>). Rows are
/// seeded in SQL, so each read is tested without any writer. Three digests cover the kinds of stamp a read meets: one whose stamp routes to the
/// current day while an older partition still holds a superseded copy (the read returns the current copy, one row per digest), one whose stamp is
/// NULL-routed (the read returns its <c>query_plan_dim</c> row), and one whose stamp routes to a day that holds no content (the read answers "no
/// plan", not an error).
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentRoutedReadersAnalysisViewerLiveTests
{
    private const int ServerId = 11516;
    private const string Database = "app";

    private static readonly DateOnly Superseded = new(2026, 3, 9);
    private static readonly DateOnly Current = new(2026, 3, 10);
    private static readonly DateOnly NoContentDay = new(2026, 3, 20);

    private static string D(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /* A digest literal from a number, so a test names its rows by it. */
    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    /// <summary>
    /// The store's content rows. Digest 1: stamp routed to <see cref="Current"/>, a superseded copy in the older partition and the current copy in the newer.
    /// Digest 2: NULL-routed, its legacy row. Digest 3: stamp routed to a day that has no content (a legacy copy exists and must not be read).
    /// Digest 4: a NULL-routed stamp whose legacy row is absent. Digest 5 has no stamp and no row.
    /// </summary>
    private static async Task SeedContentAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var day in new[] { Superseded, Current })
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        }

        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
                   ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
                   ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00');
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(NoContentDay)}' WHERE digest = {Dg(3)};
               INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
                   ({Dg(1)}, timestamp '2026-03-10 00:00:00', DATE '{D(Current)}'),
                   ({Dg(4)}, timestamp '2026-03-10 00:00:00', NULL);
               INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES
                   ({Dg(1)}, decode('0a0a', 'hex'), DATE '{D(Superseded)}'),
                   ({Dg(1)}, decode('0b0b', 'hex'), DATE '{D(Current)}');",
            ct);
    }

    private static string StatsInsert(long id, DateTime when, string hash, int digest, long cost) =>
        "INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle, "
        + "query_text, query_plan_xml, query_plan_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, "
        + "delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, min_dop, max_dop, sample_interval_seconds) "
        + $"VALUES ({id}, timestamp '{when:yyyy-MM-dd HH:mm:ss}', {ServerId}, 'Sales', '{Database}', '{hash}', '{hash}', '{hash}', '{hash}', "
        + $"NULL, NULL, {Dg(digest)}, 10, {cost}, 100, 100, 0, 0, 1, 100, 1, 100, 1, 1, 3600);";

    private static string Hex(object value) => value is DBNull ? "-" : Convert.ToHexString((byte[])value).ToLowerInvariant();

    private static string Text(object value) => value is DBNull ? "-" : (string)value;

    /// <summary>The two content columns of every row, as <c>xml|gzHex</c>, in the reader's order.</summary>
    private static async Task<List<string>> ContentRowsAsync(NpgsqlConnection connection, string sql, int xmlColumn, int gzColumn, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter);
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add($"{Text(reader.GetValue(xmlColumn))}|{Hex(reader.GetValue(gzColumn))}");
        }

        return rows;
    }

    private static NpgsqlParameter Int(int value) => new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = value };

    private static NpgsqlParameter Str(string value) => new() { NpgsqlDbType = NpgsqlDbType.Text, Value = value };

    private static NpgsqlParameter Big(long value) => new() { NpgsqlDbType = NpgsqlDbType.Bigint, Value = value };

    private static NpgsqlParameter Stamp(DateTime value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task SeedPlanMapAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES
                   ({ServerId}, '{Database}', 1, {Dg(1)}, '0x01', timestamp '2026-03-10 00:00:00'),
                   ({ServerId}, '{Database}', 2, {Dg(2)}, '0x02', timestamp '2026-03-10 00:00:00'),
                   ({ServerId}, '{Database}', 3, {Dg(3)}, '0x03', timestamp '2026-03-10 00:00:00');",
            ct);

    [Fact]
    public Task TheAnalysisPlanRegressionRead_ReadsTheRoutedCopy_OneRowPerPlan() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedContentAsync(connection, ct);
            await SeedPlanMapAsync(connection, ct);

            var rows = new List<string>();
            await using (var command = new NpgsqlCommand(PgFactCollector.PlanRegressionPlansSql, connection))
            {
                command.Parameters.Add(Int(ServerId));
                command.Parameters.Add(Str(Database));
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = new long[] { 1, 2, 3 } });
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    rows.Add($"{reader.GetInt64(0)}|{Text(reader.GetValue(1))}|{Hex(reader.GetValue(2))}");
                }
            }

            Assert.Equal(3, rows.Count);
            Assert.Equal(
                new[] { "1|-|0b0b", "2|legacy-2|-", "3|-|-" },
                rows.Order(StringComparer.Ordinal).ToArray());
        });

    [Fact]
    public Task TheViewerQueryStorePlanRead_ReadsTheRoutedCopy_AndKeepsAMapRowWithoutContent() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedContentAsync(connection, ct);
            await SeedPlanMapAsync(connection, ct);

            static NpgsqlParameter[] Key(long planId) => [Int(ServerId), Str(Database), Big(planId)];

            /* The superseded copy is never read: one row, the current copy. */
            Assert.Equal(new[] { "-|0b0b" }, await ContentRowsAsync(connection, ViewerDataService.QueryStorePlanViaMapSql, 0, 1, ct, Key(1)));
            Assert.Equal(new[] { "legacy-2|-" }, await ContentRowsAsync(connection, ViewerDataService.QueryStorePlanViaMapSql, 0, 1, ct, Key(2)));

            /* The map knows the plan and its stamp's day holds nothing: a row with no content, which the reader resolves to "no plan". */
            Assert.Equal(new[] { "-|-" }, await ContentRowsAsync(connection, ViewerDataService.QueryStorePlanViaMapSql, 0, 1, ct, Key(3)));

            /* A plan the map has never heard of is no row at all, so the caller falls back to the inline column. */
            Assert.Empty(await ContentRowsAsync(connection, ViewerDataService.QueryStorePlanViaMapSql, 0, 1, ct, Key(99)));
        });

    [Fact]
    public Task TheViewerProcedurePlanRead_ReadsTheRoutedCopy_AndAnswersNoPlanForAnEmptyDay() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedContentAsync(connection, ct);
            var inserts = string.Join(
                "\n",
                new[] { (1, "P1"), (2, "P2"), (3, "P3") }.Select(p =>
                    "INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, plan_handle, query_plan_digest) "
                    + $"VALUES ({p.Item1}, timestamp '2026-03-10 12:00:00', {ServerId}, 'Sales', '{Database}', 'dbo', '{p.Item2}', '0x0{p.Item1}', '0x0{p.Item1}', {Dg(p.Item1)});"));
            await ExecAsync(connection, inserts, ct);

            static NpgsqlParameter[] Key(string objectName) =>
                [Int(ServerId), Str(Database), Str("dbo"), Str(objectName), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }];

            Assert.Equal(new[] { "-|0b0b" }, await ContentRowsAsync(connection, ViewerDataService.ProcedureStatsPlanXmlSql, 0, 1, ct, Key("P1")));
            Assert.Equal(new[] { "legacy-2|-" }, await ContentRowsAsync(connection, ViewerDataService.ProcedureStatsPlanXmlSql, 0, 1, ct, Key("P2")));

            /* The stamp's day holds no content: the read's presence guard finds no plan and returns no row, not an error. */
            Assert.Empty(await ContentRowsAsync(connection, ViewerDataService.ProcedureStatsPlanXmlSql, 0, 1, ct, Key("P3")));
        });

    [Fact]
    public Task ThePlanAdvisoryFetch_ReadsTheRoutedCopy_AndOnlyRealContentCountsAsAPlan() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedContentAsync(connection, ct);
            var end = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);
            var start = end.AddHours(-4);

            /* Costs rank the digests 1 (routed, current copy), 3 (stamp routed to an empty day), 4 (NULL-routed stamp, no legacy row), 5 (no stamp, no row), 2 (legacy row):
               the plans with no content are probed and left out, and the two with content come back, the routed one once. */
            await ExecAsync(
                connection,
                StatsInsert(1, end.AddMinutes(-10), "h1", 1, 5000)
                + StatsInsert(2, end.AddMinutes(-10), "h2", 3, 4000)
                + StatsInsert(3, end.AddMinutes(-10), "h3", 4, 3000)
                + StatsInsert(4, end.AddMinutes(-10), "h4", 5, 2000)
                + StatsInsert(5, end.AddMinutes(-10), "h5", 2, 1000),
                ct);

            var rows = await ContentRowsAsync(connection, PgFactCollector.PlanAdvisorySql, 0, 1, ct, Int(ServerId), Stamp(start), Stamp(end));
            Assert.Equal(new[] { "-|0b0b", "legacy-2|-" }, rows);
        });

    [Fact]
    public Task ThePlanAdvisoryWalk_StopsAtTheTenthHit_OverRoutedPlans() =>
        WithStoreAsync(async (connection, ct) =>
        {
            foreach (var day in new[] { Superseded, Current })
            {
                await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
            }

            var end = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);
            var start = end.AddHours(-4);

            /* Forty routed plans, digest n costing n * 100: the ten costliest (31 to 40) are the hits. */
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), timestamp '2026-03-10 00:00:00', DATE '{D(Current)}' FROM generate_series(1, 40) AS n;
                   INSERT INTO collect.plan_content (digest, query_plan_gz, day)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), decode(lpad(to_hex(n), 4, '0'), 'hex'), DATE '{D(Current)}' FROM generate_series(1, 40) AS n;
                   INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                          query_plan_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
                          min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, min_dop, max_dop, sample_interval_seconds)
                       SELECT n, timestamp '{end:yyyy-MM-dd HH:mm:ss}' - interval '10 minutes', {ServerId}, 'Sales', '{Database}', 'h' || n, 'h' || n, 'h' || n, 'h' || n,
                          decode(lpad(to_hex(n), 32, '0'), 'hex'), 10, n * 100, 100, 100, 0, 0, 1, 100, 1, 100, 1, 1, 3600 FROM generate_series(1, 40) AS n;
                   ANALYZE collect.query_stats;
                   ANALYZE collect.query_plan_dim_seen;
                   ANALYZE collect.plan_content;",
                ct);

            var rows = await ContentRowsAsync(connection, PgFactCollector.PlanAdvisorySql, 0, 1, ct, Int(ServerId), Stamp(start), Stamp(end));
            Assert.Equal(
                Enumerable.Range(31, 10).Reverse().Select(n => $"-|{n:x4}").ToArray(),
                rows);

            /* The walk probes the plans in cost order and stops at the tenth hit: the ten hits and the ten winners' content read ten partitions each, not forty. */
            await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + PgFactCollector.PlanAdvisorySql, connection) { CommandTimeout = 60 };
            explain.Parameters.Add(Int(ServerId));
            explain.Parameters.Add(Stamp(start));
            explain.Parameters.Add(Stamp(end));
            var json = (string)(await explain.ExecuteScalarAsync(ct))!;
            using var document = JsonDocument.Parse(json);
            var partitionLoops = PartitionLoops(document.RootElement[0].GetProperty("Plan"));
            Assert.True(partitionLoops < 40, $"the plan fetch probed the content partitions {partitionLoops} times for 40 candidate plans");
        });

    /* The loops of every scan of a plan_content partition in a plan node and below it. */
    private static long PartitionLoops(JsonElement node)
    {
        long total = 0;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString()!.StartsWith("plan_content_", StringComparison.Ordinal))
        {
            total += node.GetProperty("Actual Loops").GetInt64();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                total += PartitionLoops(child);
            }
        }

        return total;
    }
}
