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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10416: a <c>get_query_store_top</c> call with a module reads the daily and the hourly edge statements' arms once, into the module's rows
/// (<see cref="QueryStoreTopModuleParts.Apply"/>), not once per rank step. Two facts. The rows, values and order are those of the statement
/// without it, for a module with a few keys, a module with more keys than the candidate limit, a module with no match, a key with a NULL
/// query hash, a window placed by <c>as_of</c>, and the tag filter and the monitor's own statements applied or not, on both forms. And the
/// summary tables are scanned once by the module statement, where the statement without it scans each twice. The statement without it is
/// built here from the product's own constants, as the reader builds it, and is the one a call with no module still runs.
/// </summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and then works
   entirely inside it, the same shape as QueryStoreTopDailyTwoStepRankLiveTests (whose seeded store it reuses). */
public sealed class QueryStoreTopModuleOneReadLiveTests
{
    private const int ServerId = QueryStoreTopDailyReadLiveTests.ServerId;
    private const string HotModule = "dbo.hot";
    private const int HotKeys = 700;

    /* The plain window of the two-step ranking's store, and the same window two days earlier (as_of). */
    private static readonly (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) Plain =
        (new(2026, 1, 7, 5, 30, 0, DateTimeKind.Unspecified), new(2026, 1, 14, 6, 30, 0, DateTimeKind.Unspecified), new(2026, 1, 8), new(2026, 1, 14));
    private static readonly (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) AsOf =
        (new(2026, 1, 5, 5, 30, 0, DateTimeKind.Unspecified), new(2026, 1, 12, 6, 30, 0, DateTimeKind.Unspecified), new DateOnly(2026, 1, 6), new DateOnly(2026, 1, 12));

    private static readonly QueryTagFilter Untagged = new(Array.Empty<int>(), true, false, "module-one-read");

    /// <summary>
    /// More keys on one module than the candidate limit (the daily rows only: the hot module is past the cut in the days arm), and the key
    /// shapes the module test meets: a query hash that is NULL, and a query id, plan id and query hash that are all NULL, each under the mid
    /// module in both summaries (an edge hour of each window and a whole day). The hourly rows are inserted after the hours were built, so
    /// the ledger holds their hours as valid.
    /// </summary>
    private const string ModuleFixtureSql = @"
INSERT INTO collect.query_store_top_daily
(server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, interval_rows,
 execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n,
 avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum,
 last_execution_time_max, query_plan_hash_max)
SELECT 1, DATE '2026-01-10', 'db1', 20000 + q, 20000 + q, 'hot' || q, 'Regular', NULL, 'dbo.hot', 1,
       3, 1, 1, 1, 1, 1, 1,
       (q % 97) * 1000000000::bigint + q, q, q * 2, q * 3, q * 4, q * 5, TIMESTAMP '2026-01-10 12:00:00', 'hot'
FROM generate_series(1, 700) AS q;

INSERT INTO collect.query_store_top_daily
(server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, interval_rows,
 execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n,
 avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum,
 last_execution_time_max, query_plan_hash_max)
VALUES
(1, DATE '2026-01-09', 'db1', 7777, 7777, NULL, 'Regular', NULL, 'dbo.m2', 1, 5, 1, 1, 1, 1, 1, 1, 300000000000, 5, 5, 5, 5, 5, TIMESTAMP '2026-01-09 12:00:00', 'nullhash'),
(1, DATE '2026-01-11', 'db1', NULL, NULL, NULL, 'Regular', NULL, 'dbo.m2', 1, 5, 1, 1, 1, 1, 1, 1, 200000000000, 5, 5, 5, 5, 5, TIMESTAMP '2026-01-11 12:00:00', 'allnull');

INSERT INTO collect.query_store_top_hourly
(hour, server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, wide_rows,
 execution_count_sum, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum,
 avg_physical_io_reads_wsum, avg_rowcount_wsum, last_execution_time_max, query_plan_hash_max)
SELECT h, 1, 'db1', 7777, 7777, NULL, 'Regular', NULL, 'dbo.m2', 1, 7, 400000000000, 7, 7, 7, 7, 7, h + interval '30 minutes', 'nullhash'
FROM (VALUES (TIMESTAMP '2026-01-05 10:00:00'), (TIMESTAMP '2026-01-07 10:00:00'), (TIMESTAMP '2026-01-12 02:00:00'), (TIMESTAMP '2026-01-14 02:00:00')) AS v(h);";

    private static IEnumerable<DateTime> Hours(DateTime from, DateTime to)
    {
        for (var h = from; h < to; h = h.AddHours(1))
        {
            yield return h;
        }
    }

    /// <summary>The edge plan of the window with every edge hour built, or null for the daily statement as it is.</summary>
    private static QueryStoreTopHourlyEdges.Plan? EdgePlan(bool hourly, (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) window) =>
        hourly
            ? QueryStoreTopHourlyEdges.Segment(window.Start, window.End, window.SpanStart, window.SpanEnd,
                Hours(QueryStoreTopHourlyEdges.CeilHour(window.Start), QueryStoreTopHourlyEdges.FloorHour(window.End)).ToList())
            : null;

    /// <summary>The statement a call with no module runs, built as the reader builds it: the form, the day arms, the tag filter, the key test.</summary>
    private static string Statement(QueryStoreTopHourlyEdges.Plan? plan, (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) window, bool filtered)
    {
        var sql = plan is null ? DarlingDataReader.QueryStoreTopDailyTableSql : QueryStoreTopHourlyEdges.BuildSql(plan);
        sql = DarlingDataReader.WithDayArms(sql, window.SpanEnd.DayNumber - window.SpanStart.DayNumber);
        return filtered ? QueryStoreSelfStatement.WithRankedKeyTest(QueryTagReadJoin.Apply(sql, ServerId, Untagged)) : sql;
    }

    private static NpgsqlCommand Bind(
        NpgsqlConnection connection, string sql, QueryStoreTopHourlyEdges.Plan? plan, (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) window,
        string? module, int top, int candidates)
    {
        var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = window.Start });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = window.End });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        command.Parameters.Add(DatabaseFilter.One(null).Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)module ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = window.SpanStart, NpgsqlDbType = NpgsqlDbType.Date });
        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = window.SpanEnd, NpgsqlDbType = NpgsqlDbType.Date });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = candidates });
        if (plan is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopHourlyEdges.HourValues(plan) });
            foreach (var bound in QueryStoreTopHourlyEdges.RangeValues(plan))
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = bound });
            }
        }

        return command;
    }

    /// <summary>Every row the statement returns, in its order, every column, a double as its bit pattern.</summary>
    private static async Task<List<string>> RowsAsync(
        NpgsqlConnection connection, string sql, QueryStoreTopHourlyEdges.Plan? plan, (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) window,
        string? module, int top, int candidates, CancellationToken ct)
    {
        await using var command = Bind(connection, sql, plan, window, module, top, candidates);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(string.Join('|', values.Select(QueryStoreTopDailyTwoStepRankLiveTests.Cell)));
        }

        return rows;
    }

    /// <summary>How many scan nodes of <paramref name="relation"/> the planner puts in the statement's plan, the CTE's definition and every other node alike.</summary>
    private static async Task<int> ScansAsync(
        NpgsqlConnection connection, string sql, QueryStoreTopHourlyEdges.Plan? plan, (DateTime Start, DateTime End, DateOnly SpanStart, DateOnly SpanEnd) window,
        string module, string relation, CancellationToken ct)
    {
        await using var command = Bind(connection, "EXPLAIN (FORMAT JSON) " + sql, plan, window, module, 500, TopFill.FirstCandidates(500));
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);

        static int Count(JsonElement node, string relation)
        {
            var n = node.TryGetProperty("Relation Name", out var name) && name.GetString() == relation ? 1 : 0;
            if (node.TryGetProperty("Plans", out var children))
            {
                n += children.EnumerateArray().Sum(c => Count(c, relation));
            }

            return n;
        }

        return Count(doc.RootElement[0].GetProperty("Plan"), relation);
    }

    /// <summary>
    /// The module statement returns the statement's rows, values and order, on the daily and the hourly edge form, for a window by the clock
    /// and one by <c>as_of</c>, with the tag filter and the key test applied or not, for a mid module, a module past the candidate limit, a
    /// module with no match and a key with a NULL query hash, at a top that keeps a few keys and at one that keeps the module's.
    /// </summary>
    [Fact]
    public async Task TheModuleStatement_ReturnsTheRowsOfTheStatementWithoutIt_OnBothFormsAndEveryWindow()
    {
        await QueryStoreTopDailyTwoStepRankLiveTests.RunLiveAsync(async (connection, _, ct) =>
        {
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, ModuleFixtureSql, ct);
            var cells = 0;
            var withRows = new HashSet<string>(StringComparer.Ordinal);
            foreach (var hourly in new[] { false, true })
            {
                foreach (var (windowName, window) in new[] { ("plain", Plain), ("as_of", AsOf) })
                {
                    var plan = EdgePlan(hourly, window);
                    Assert.Equal(hourly, plan is not null);
                    foreach (var filtered in new[] { false, true })
                    {
                        var today = Statement(plan, window, filtered);
                        var module = QueryStoreTopModuleParts.Apply(today);
                        Assert.NotEqual(today, module);
                        foreach (var name in new[] { "dbo.m2", "dbo.m1", HotModule, "dbo.no_such_module" })
                        {
                            foreach (var top in new[] { 3, 500 })
                            {
                                var candidates = TopFill.FirstCandidates(top);
                                var expected = await RowsAsync(connection, today, plan, window, name, top, candidates, ct);
                                var actual = await RowsAsync(connection, module, plan, window, name, top, candidates, ct);
                                var cell = $"{(hourly ? "hourly edges" : "daily")}, {windowName}, filtered {filtered}, module {name}, top {top}";
                                Assert.True(expected.SequenceEqual(actual, StringComparer.Ordinal),
                                    $"{cell}: {actual.Count} rows differ from the statement without the module step's {expected.Count}.\nexpected:\n{string.Join('\n', expected.Take(6))}\nactual:\n{string.Join('\n', actual.Take(6))}");
                                cells++;

                                /* The last two columns are page_ord and the candidate count: an answer with no page row is one row whose page_ord is NULL. */
                                if (expected[0].Split('|')[^2] != "<null>")
                                {
                                    withRows.Add($"{(hourly ? "hourly" : "daily")} {windowName} {name} top {top}");
                                }

                                if (name == HotModule && top == 500 && !filtered)
                                {
                                    /* The cut bites: the module holds more keys than the page and than the candidate limit. */
                                    Assert.Equal(500, expected.Count);
                                    Assert.True(HotKeys > candidates);
                                }

                                if (name == "dbo.m2" && top == 500 && !filtered)
                                {
                                    /* The keys with a NULL hash and with every key column NULL are in the answer, from the days arm and the edge hours alike. */
                                    Assert.Contains(expected, r => r.Contains("nullhash", StringComparison.Ordinal));
                                    Assert.Contains(expected, r => r.Contains("allnull", StringComparison.Ordinal));
                                }
                            }
                        }
                    }
                }
            }

            Assert.Equal(64, cells);
            /* Every module has an answer with rows on both forms and both windows, except the module with no match, which has none. */
            foreach (var hourly in new[] { "daily", "hourly" })
            {
                foreach (var window in new[] { "plain", "as_of" })
                {
                    Assert.Contains($"{hourly} {window} dbo.m2 top 500", withRows);
                    Assert.Contains($"{hourly} {window} dbo.m1 top 3", withRows);
                    Assert.Contains($"{hourly} {window} {HotModule} top 3", withRows);
                    Assert.DoesNotContain($"{hourly} {window} dbo.no_such_module top 3", withRows);
                }
            }
        });
    }

    /// <summary>
    /// The module statement scans each summary table once, and the statement without it scans each twice (the first rank step and the second
    /// each read every arm): the daily table on both forms, and the hourly table on the edge form.
    /// </summary>
    [Fact]
    public async Task TheModuleStatement_ScansEachSummaryTableOnce_WhereTheStatementWithoutItScansTwice()
    {
        await QueryStoreTopDailyTwoStepRankLiveTests.RunLiveAsync(async (connection, _, ct) =>
        {
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "ANALYZE collect.query_store_top_daily", ct);
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "ANALYZE collect.query_store_top_hourly", ct);
            foreach (var hourly in new[] { false, true })
            {
                var plan = EdgePlan(hourly, Plain);
                var today = Statement(plan, Plain, filtered: true);
                var module = QueryStoreTopModuleParts.Apply(today);
                var tables = hourly ? new[] { "query_store_top_daily", "query_store_top_hourly" } : new[] { "query_store_top_daily" };
                foreach (var table in tables)
                {
                    Assert.Equal(2, await ScansAsync(connection, today, plan, Plain, "dbo.m2", table, ct));
                    Assert.Equal(1, await ScansAsync(connection, module, plan, Plain, "dbo.m2", table, ct));
                }
            }
        });
    }
}
