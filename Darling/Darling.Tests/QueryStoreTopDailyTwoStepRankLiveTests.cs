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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10102: the daily Query Store statement list ranks its keys on the duration sum alone and computes the answer's other columns for
/// the candidate limit's keys only (<see cref="DarlingDataReader.QueryStoreTopDailyRankedSql"/>). <see cref="SingleAggregateRankedSql"/>
/// is the ranking as one aggregate over every key, kept here as the oracle: over a seeded week with both summaries built, a partial
/// first and last day and an unbuilt hour, the two statements return the same rows, values and order for every combination of the
/// settings the ranking depends on.
/// </summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and then works
   entirely inside it, the same shape as QueryStoreTopDailyReadLiveTests. */
public sealed class QueryStoreTopDailyTwoStepRankLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the two-step ranking's live pins (each mints its own scratch database).";
    private const int ServerId = QueryStoreTopDailyReadLiveTests.ServerId;

    /* A week and an hour: a partial first day (Jan 7 from 05:30), six whole days (Jan 8 to Jan 13) and a partial last day (Jan 14 to 06:30). */
    private static readonly DateTime Start = new(2026, 1, 7, 5, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = new(2026, 1, 14, 6, 30, 0, DateTimeKind.Unspecified);
    private static readonly (DateOnly Start, DateOnly End) Span = (new DateOnly(2026, 1, 8), new DateOnly(2026, 1, 14));
    private static readonly DateTime UnbuiltLeadHour = new(2026, 1, 7, 20, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime UnbuiltTrailHour = new(2026, 1, 14, 3, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The ranking as a single aggregate: every key's seven sums and three maxima, then the candidate limit.</summary>
    private const string SingleAggregateRankedSql = """
        ranked AS (
            SELECT
                database_name,
                query_id,
                plan_id,
                query_hash,
                execution_type_desc,
                MAX(module_name) AS module_name,
                replica_role,
                CAST(SUM(ec) AS bigint) AS total_executions,
                CAST(SUM(duration_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(reads_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_reads,
                CAST(SUM(writes_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_writes,
                CAST(SUM(physical_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_physical_reads,
                CAST(SUM(rowcount_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                MAX(query_plan_hash) AS query_plan_hash
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:parts*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            ORDER BY CAST(SUM(duration_wsum) AS double precision) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            LIMIT $10
        ),

        """;

    /// <summary><paramref name="sql"/> (the daily statement, or the hourly-edges statement built from it) with the single-aggregate ranking in
    /// place of the two-step one, and <c>parts</c> as an ordinary CTE read once.</summary>
    internal static string WithSingleAggregate(string sql)
    {
        var single = sql
            .Replace(DarlingDataReader.QueryStoreTopDailyRankedSql, SingleAggregateRankedSql, StringComparison.Ordinal)
            .Replace("WITH parts AS NOT MATERIALIZED (", "WITH parts AS (", StringComparison.Ordinal);
        Assert.NotEqual(sql, single);
        Assert.DoesNotContain("top_keys", single, StringComparison.Ordinal);
        return single;
    }

    private static IEnumerable<DateTime> Hours(DateTime from, DateTime to)
    {
        for (var h = from; h < to; h = h.AddHours(1))
        {
            yield return h;
        }
    }

    /// <summary>The edge plan for <paramref name="hours"/>: every edge hour valid, two of them not built, or no hourly summary at all (null,
    /// the daily statement as it is).</summary>
    private static QueryStoreTopHourlyEdges.Plan? EdgePlan(string hours)
    {
        var all = Hours(QueryStoreTopHourlyEdges.CeilHour(Start), QueryStoreTopHourlyEdges.FloorHour(End)).ToList();
        return hours switch
        {
            "all built" => QueryStoreTopHourlyEdges.Segment(Start, End, Span.Start, Span.End, all),
            "some unbuilt" => QueryStoreTopHourlyEdges.Segment(Start, End, Span.Start, Span.End, all.Where(h => h != UnbuiltLeadHour && h != UnbuiltTrailHour)),
            "none built" => null,
            _ => throw new ArgumentOutOfRangeException(nameof(hours)),
        };
    }

    private static string Statement(QueryStoreTopHourlyEdges.Plan? plan) =>
        plan is null ? DarlingDataReader.QueryStoreTopDailyTableSql : QueryStoreTopHourlyEdges.BuildSql(plan);

    private static NpgsqlCommand Bind(
        NpgsqlConnection connection, string sql, QueryStoreTopHourlyEdges.Plan? plan, string? db, string? outcome, string? module, int top, int candidates)
    {
        var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Start });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = End });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        command.Parameters.Add(DatabaseFilter.One(db).Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)outcome ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)module ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = Span.Start, NpgsqlDbType = NpgsqlDbType.Date });
        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = Span.End, NpgsqlDbType = NpgsqlDbType.Date });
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

    /// <summary>One value as text, a double as its bit pattern, so "equal" means bit-equal.</summary>
    internal static string Cell(object value) => value switch
    {
        DBNull => "<null>",
        double d => BitConverter.DoubleToInt64Bits(d).ToString("x", CultureInfo.InvariantCulture),
        DateTime t => QueryStoreTopDailyReadLiveTests.At(t),
        _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? "",
    };

    /// <summary>Every row the statement returns, in its order, every column: the page rows with their <c>page_ord</c> and the candidate count.</summary>
    private static async Task<List<string>> RowsAsync(
        NpgsqlConnection connection, string sql, QueryStoreTopHourlyEdges.Plan? plan, string? db, string? outcome, string? module, int top, int candidates, CancellationToken ct)
    {
        await using var command = Bind(connection, sql, plan, db, outcome, module, top, candidates);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(string.Join('|', values.Select(Cell)));
        }

        return rows;
    }

    /// <summary>A key whose query id, plan id and query hash are NULL, in both summaries, with a duration that ranks it first: an edge-hour
    /// row and a row of a whole day. Two NULLs are one group, so the two rows are one key.</summary>
    private const string NullKeySql = @"
INSERT INTO collect.query_store_top_hourly
(hour, server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, wide_rows,
 execution_count_sum, avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum,
 avg_physical_io_reads_wsum, avg_rowcount_wsum, last_execution_time_max, query_plan_hash_max)
VALUES (TIMESTAMP '2026-01-14 02:00:00', 1, 'db1', NULL, NULL, NULL, 'Regular', NULL, NULL, 1,
        7, 700000000000000, 70, 700, 7, 7, 7, TIMESTAMP '2026-01-14 02:30:00', 'nullkey');

INSERT INTO collect.query_store_top_daily
(server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, interval_rows,
 execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n,
 avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum,
 last_execution_time_max, query_plan_hash_max)
VALUES (1, DATE '2026-01-10', 'db1', NULL, NULL, NULL, 'Regular', NULL, NULL, 1,
        5, 1, 1, 1, 1, 1, 1,
        500000000000000, 50, 500, 5, 5, 5, TIMESTAMP '2026-01-10 12:00:00', 'nullkey');

/* Twelve keys with one duration sum, above every seeded key: a candidate limit under twelve cuts inside the tie, so the key columns decide. */
INSERT INTO collect.query_store_top_daily
(server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, interval_rows,
 execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n,
 avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum,
 last_execution_time_max, query_plan_hash_max)
SELECT 1, DATE '2026-01-11', 'db' || (q % 3), q, q, 'tie' || q, 'Regular', NULL, NULL, 1,
       3, 1, 1, 1, 1, 1, 1,
       400000000000000, q, q * 2, q * 3, q * 4, q * 5, TIMESTAMP '2026-01-11 12:00:00', 'tie'
FROM generate_series(9201, 9212) AS q;";

    /// <summary>Six of the seed's query hashes carry a tag, so the untagged filter removes them, and two of its statements are the monitor's own.</summary>
    private const string TagsAndSelfKeysSql = @"
INSERT INTO config.query_tags (name) VALUES ('two-step-rank');
INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source)
SELECT 1, 'hash', 'h' || q, t.id, 'rule'
FROM config.query_tags AS t
CROSS JOIN generate_series(1, 6) AS q
WHERE t.name = 'two-step-rank';
INSERT INTO collect.query_store_self_keys (server_id, database_name, query_id) VALUES (1, 'db1', 7), (1, 'db2', 8);";

    private static readonly QueryTagFilter Untagged = new(Array.Empty<int>(), true, false, "untagged");

    /// <summary>The seeded week with both summaries built. <paramref name="withFixtures"/> adds the NULL key, the tagged hashes and the
    /// monitor's own keys, which the statement-level facts read and the routed fact leaves out.</summary>
    internal static async Task RunLiveAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body, bool withFixtures = true)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await QueryStoreTopDailyReadLiveTests.SeedAsync(connection, ct);
            /* A row inside each partial hour, so the raw arms have rows to read. */
            await QueryStoreTopDailyReadLiveTests.InsertRowAsync(connection, Start.AddMinutes(15), 9101, ct);
            await QueryStoreTopDailyReadLiveTests.InsertRowAsync(connection, End.AddMinutes(-15), 9102, ct);
            var daily = await QueryStoreTopDaily.RunTickAsync(source, QueryStoreTopDailyReadLiveTests.BuildNow, QueryStoreTopDailyReadLiveTests.RetentionDays, NullLogger.Instance, ct);
            Assert.Equal(0, daily.Failed);
            await using (var build = new NpgsqlCommand(QueryStoreTopHourlyReadLiveTests.BuildHoursSql, connection))
            {
                build.Parameters.Add(new NpgsqlParameter("first", NpgsqlDbType.Timestamp) { Value = QueryStoreTopHourlyReadLiveTests.FirstHour });
                build.Parameters.Add(new NpgsqlParameter("last", NpgsqlDbType.Timestamp) { Value = QueryStoreTopHourlyReadLiveTests.LastHour });
                await build.ExecuteNonQueryAsync(ct);
            }

            if (withFixtures)
            {
                await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, NullKeySql, ct);
                await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, TagsAndSelfKeysSql, ct);
            }

            await body(connection, source, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>Every combination of the seven settings: 3 edge-hour states, and 2 values of each of the other six.</summary>
    private static IEnumerable<(string Hours, string? Db, string? Outcome, string? Module, bool Tag, bool SelfKeys, int Top)> Combinations()
    {
        foreach (var hours in new[] { "all built", "some unbuilt", "none built" })
        {
            for (var bits = 0; bits < 64; bits++)
            {
                yield return (
                    hours,
                    (bits & 1) != 0 ? "db1" : null,
                    (bits & 2) != 0 ? "Regular" : null,
                    /* Query ids divisible by 4 carry this module on even hours only, so the module test drops some rows of a key and keeps others. */
                    (bits & 4) != 0 ? "dbo.m1" : null,
                    (bits & 8) != 0,
                    (bits & 16) != 0,
                    (bits & 32) != 0 ? 500 : 3);
            }
        }
    }

    /// <summary>
    /// The oracle, over every combination of the settings the ranking depends on (so every pair of their values): the edge hours (all
    /// built, two unbuilt, none built, which is the daily statement itself), a database filter, an execution type filter and a module
    /// filter (each set or not), the tag filter and the monitor's own statements by key (each applied or not), and a top that keeps a few
    /// keys or every key of the window.
    /// </summary>
    [Fact]
    public async Task TheTwoStepRanking_ReturnsTheSingleAggregatesRowsValuesAndOrder_ForEveryCombinationOfItsSettings()
    {
        await RunLiveAsync(async (connection, _, ct) =>
        {
            var cells = 0;
            var withRows = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (hours, db, outcome, module, tag, selfKeys, top) in Combinations())
            {
                var plan = EdgePlan(hours);
                var twoStep = Statement(plan);
                var single = WithSingleAggregate(twoStep);
                if (tag)
                {
                    twoStep = QueryTagReadJoin.Apply(twoStep, ServerId, Untagged);
                    single = QueryTagReadJoin.Apply(single, ServerId, Untagged);
                }

                if (selfKeys)
                {
                    twoStep = QueryStoreSelfStatement.WithRankedKeyTest(twoStep);
                    single = QueryStoreSelfStatement.WithRankedKeyTest(single);
                }

                /* Top 3 at the first round's limit keeps fewer keys than the window holds, so the rank's order and its tie-break choose them.
                   Top 500 at the final limit keeps every key. */
                var candidates = top == 3 ? TopFill.FirstCandidates(top) : TopFill.FinalCandidates(top);
                var expected = await RowsAsync(connection, single, plan, db, outcome, module, top, candidates, ct);
                var actual = await RowsAsync(connection, twoStep, plan, db, outcome, module, top, candidates, ct);
                var cell = $"hours {hours}, database {db ?? "any"}, outcome {outcome ?? "any"}, module {module ?? "any"}, tag {tag}, self keys {selfKeys}, top {top}";
                Assert.True(expected.SequenceEqual(actual, StringComparer.Ordinal),
                    $"{cell}: the two-step ranking returned {actual.Count} rows that differ from the single aggregate's {expected.Count}.\nexpected:\n{string.Join('\n', expected.Take(6))}\nactual:\n{string.Join('\n', actual.Take(6))}");
                cells++;

                /* The last two columns are page_ord and the candidate count: an answer with no page row is one row whose page_ord is NULL. */
                if (expected[0].Split('|')[^2] != "<null>")
                {
                    withRows.UnionWith(new[]
                    {
                        "hours " + hours, "database " + (db ?? "any"), "outcome " + (outcome ?? "any"), "module " + (module ?? "any"),
                        "tag " + tag, "self keys " + selfKeys, "top " + top,
                    });
                }
            }

            Assert.Equal(192, cells);
            /* Every value of every setting is in at least one cell whose answer has rows, so no value is covered only by empty answers. */
            Assert.Equal(15, withRows.Count);
        });
    }

    /// <summary>The tag filter and the key test change the answer on this seed, so the cells that apply them are not the unfiltered cells again,
    /// and the NULL key is in the unfiltered answer.</summary>
    [Fact]
    public async Task TheSeed_HasRowsTheTagFilterAndTheKeyTestRemove_AndAKeyOfNulls()
    {
        await RunLiveAsync(async (connection, _, ct) =>
        {
            var plan = EdgePlan("some unbuilt");
            var sql = Statement(plan);
            var candidates = TopFill.FinalCandidates(500);
            var plain = await RowsAsync(connection, sql, plan, null, null, null, 500, candidates, ct);
            var tagged = await RowsAsync(connection, QueryTagReadJoin.Apply(sql, ServerId, Untagged), plan, null, null, null, 500, candidates, ct);
            var keyed = await RowsAsync(connection, QueryStoreSelfStatement.WithRankedKeyTest(sql), plan, null, null, null, 500, candidates, ct);

            Assert.True(tagged.Count < plain.Count, $"the untagged filter left {tagged.Count} of {plain.Count} rows");
            Assert.True(keyed.Count < plain.Count, $"the key test left {keyed.Count} of {plain.Count} rows");
            Assert.Contains(plain, row => row.StartsWith("db1|<null>|<null>|<null>|nullkey|", StringComparison.Ordinal));
        });
    }

    /// <summary>The first aggregate under the plan node <c>CTE ranked</c>, which is the one that computes the answer's columns: how many keys it produced.</summary>
    private static double? RankedAggregateRows(JsonElement node, bool insideRanked)
    {
        var inside = insideRanked
            || (node.TryGetProperty("Subplan Name", out var name) && name.GetString() == "CTE ranked");
        if (inside && node.GetProperty("Node Type").GetString() == "Aggregate")
        {
            return node.GetProperty("Actual Rows").GetDouble();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                if (RankedAggregateRows(child, inside) is { } rows)
                {
                    return rows;
                }
            }
        }

        return null;
    }

    /// <summary>
    /// The count the change is about: the keys for which the statement computes the answer's seven sums. The window holds more keys than
    /// the candidate limit, and the aggregate that computes those sums produces no more than the limit.
    /// </summary>
    [Theory]
    [InlineData("some unbuilt")]
    [InlineData("none built")]
    public async Task TheSevenSums_AreComputedForTheCandidateLimitsKeys_NotForEveryKeyOfTheWindow(string hours)
    {
        await RunLiveAsync(async (connection, _, ct) =>
        {
            const int top = 3;
            var candidates = TopFill.FirstCandidates(top);
            var plan = EdgePlan(hours);
            var sql = Statement(plan);

            /* The window's keys: the candidate count of a read whose limit is above them. */
            var everyKey = await RowsAsync(connection, sql, plan, null, null, null, top, 100_000, ct);
            var windowKeys = long.Parse(everyKey[0].Split('|')[^1], CultureInfo.InvariantCulture);
            Assert.True(windowKeys > candidates, $"the window holds {windowKeys} keys, which must be over the candidate limit {candidates}");

            string json;
            await using (var command = Bind(connection, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, plan, null, null, null, top, candidates))
            {
                json = Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
            }

            using var document = JsonDocument.Parse(json);
            var computed = RankedAggregateRows(document.RootElement[0].GetProperty("Plan"), insideRanked: false);
            Assert.NotNull(computed);
            Assert.True(computed > 0 && computed <= candidates,
                $"the statement computed the answer's seven sums for {computed} keys: the candidate limit is {candidates} and the window holds {windowKeys} keys");
        });
    }

    private static IEnumerable<string> ScansOf(JsonElement node, string table)
    {
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == table)
        {
            yield return node.GetProperty("Node Type").GetString()!;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var scan in children.EnumerateArray().SelectMany(child => ScansOf(child, table)))
            {
                yield return scan;
            }
        }
    }

    /// <summary>
    /// #14229: the edge hours are read by a bitmap scan, which fetches the heap pages ahead, where the planner's costs favour an index scan,
    /// which waits for one page after the other.
    /// </summary>
    [Fact]
    public async Task TheEdgeHours_AreReadByABitmapScan_WhereAnIndexScanIsCheaper()
    {
        await RunLiveAsync(async (connection, _, ct) =>
        {
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "SET enable_seqscan = off; SET seq_page_cost = 0.01; SET random_page_cost = 0.01;", ct);
            var plan = EdgePlan("some unbuilt");
            await using var command = Bind(connection, "EXPLAIN (FORMAT JSON) " + Statement(plan), plan, null, null, null, 3, 100);
            using var document = JsonDocument.Parse(Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!);

            var scans = ScansOf(document.RootElement[0].GetProperty("Plan"), "query_store_top_hourly").ToList();
            Assert.NotEmpty(scans);
            Assert.All(scans, scan => Assert.Equal("Bitmap Heap Scan", scan));
        });
    }

    public static IEnumerable<object?[]> Filters()
    {
        for (var bits = 0; bits < 8; bits++)
        {
            yield return new object?[] { (bits & 1) != 0 ? "db1" : null, (bits & 2) != 0 ? "Regular" : null, (bits & 4) != 0 ? "dbo.m1" : null };
        }
    }

    /// <summary>Raw Query Store rows inside the last 20 hours of the seeded week, in db1, Regular and module dbo.m1, so they pass each of
    /// the three filters. The raw table is what a read over every database reads when its window is under
    /// <see cref="DarlingDataReader.QueryStoreTopMinWindow"/>.</summary>
    private const string RawRowsUnderADaySql = @"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT 1, TIMESTAMP '2026-01-13 20:30:00' + (i * interval '1 hour'), 1, 'srv1', 'db1', 9300 + i, 9300 + i,
    'Regular', TIMESTAMP '2026-01-13 20:00:00' + (i * interval '1 hour'), 'dbo.m1', 'raw' || i, 10 + i, 500 + i, 300, 900, 700, NULL, 77 + i,
    TIMESTAMP '2026-01-13 20:00:00' + (i * interval '1 hour')
FROM generate_series(0, 5) AS i;";

    /// <summary>
    /// The window's length decides whether the daily statement runs at all: a window with whole built days inside it is answered by the
    /// daily statement (through its hourly edges), and its rows are the single aggregate's. A window under a day holds no whole day, so
    /// the read returns rows with no day taken from the summary and the ranking here is not in its statement. Each for every combination
    /// of the three filters.
    /// </summary>
    [Theory]
    [MemberData(nameof(Filters))]
    public async Task AWindowOfWholeDays_IsAnsweredByTheTwoStepRanking_AndAWindowUnderADay_TakesNoDayFromTheSummary(string? db, string? outcome, string? module)
    {
        await RunLiveAsync(async (connection, source, ct) =>
        {
            /* The ledger as the builder leaves it for an hour it has not built: no hours row. */
            foreach (var hour in new[] { UnbuiltLeadHour, UnbuiltTrailHour })
            {
                await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = TIMESTAMP '{QueryStoreTopDailyReadLiveTests.At(hour)}'", ct);
            }

            var week = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, Start, End, QueryStoreTopDailyReadLiveTests.Top, db, outcome, module, ct);
            Assert.NotNull(week.Table);
            Assert.Equal(Span, week.DailySpan);
            var readStart = week.Table!.Value.ReadStart;
            var valid = Hours(QueryStoreTopHourlyEdges.CeilHour(readStart), QueryStoreTopHourlyEdges.FloorHour(End)).Where(h => h != UnbuiltLeadHour && h != UnbuiltTrailHour);
            var plan = QueryStoreTopHourlyEdges.Segment(readStart, End, Span.Start, Span.End, valid);
            Assert.True(plan.UsesSummary);
            var expected = QueryStoreTopDailyReadLiveTests.Format((await QueryStoreTopDailyReadLiveTests.RunSqlAsync(
                connection, WithSingleAggregate(QueryStoreTopHourlyEdges.BuildSql(plan)), readStart, End, db, outcome, module, Span, ct, extra: plan)).Select(QueryStoreTopDailyReadLiveTests.ToRow));
            Assert.NotEmpty(expected);
            Assert.Equal(expected, QueryStoreTopDailyReadLiveTests.Format(week.Rows));

            /* An old window under a day is served by the interval table, for every database and for a named one: this store has no raw chunk
               floor, so the window has no minimum (#12998). The raw table gets rows of the window too, so the table is a choice and not all there is. */
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, RawRowsUnderADaySql, ct);
            var underADay = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, End.AddHours(-20), End, QueryStoreTopDailyReadLiveTests.Top, db, outcome, module, ct);
            Assert.NotEmpty(underADay.Rows);
            Assert.NotNull(underADay.Table);
            Assert.Null(underADay.DailySpan);
            Assert.Equal(0, underADay.DailyDaysUsed);
        }, withFixtures: false);
    }
}
