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
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13200: the web Compare grid asks its two reads for <c>by_query</c>, one row per database and query hash. A query's plans, outcomes,
/// replicas and host objects are summed before the list is ranked and cut, so its figures do not depend on which of them made the cut.
/// #13236: the grid asks a window once more for the keys its cut list lacks.
/// Called through the web read dispatch, as the page calls them.
/// </summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class WebTopCompareByQueryLiveTests
{
    private sealed record Row(string Database, string Hash, long Executions, double AvgDurationMs)
    {
        public double TotalMs => Executions * AvgDurationMs;
    }

    private sealed record Page(Row[] Rows, bool Truncated, string Json, ILookup<(string Database, string Hash), string?> Texts);

    /// <summary>One web read through a fresh data source (coverage and availability are cached per source).</summary>
    private static async Task<Page> ReadAsync(
        ScratchPostgres scratch, string read, string server, int hours, DateTime end, int top, bool byQuery, params (string Name, string Value)[] more)
    {
        var query = new Dictionary<string, string?>
        {
            ["server_name"] = server,
            ["hours_back"] = hours.ToString(CultureInfo.InvariantCulture),
            ["top"] = top.ToString(CultureInfo.InvariantCulture),
            ["as_of"] = end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture),
        };
        if (byQuery)
        {
            query["by_query"] = "true";
        }

        foreach (var (name, value) in more)
        {
            query[name] = value;
        }

        var context = new DefaultHttpContext();
        context.Request.QueryString = QueryString.Create(query);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var json = await DarlingWebEndpoints.BuildReadDispatch()[read](context, source, null!);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.TryGetProperty("queries", out var rows), json);
        var duration = read == "get_query_store_top" ? "avg_duration_ms" : "avg_elapsed_ms";
        return new Page(
            rows.EnumerateArray().Select(r => new Row(
                r.GetProperty("database_name").GetString() ?? "", r.GetProperty("query_hash").GetString() ?? "", r.GetProperty("execution_count").GetInt64(),
                r.GetProperty(duration).ValueKind == JsonValueKind.Number ? r.GetProperty(duration).GetDouble() : 0)).ToArray(),
            root.GetProperty("truncated").GetBoolean(), rows.GetRawText(),
            rows.EnumerateArray().ToLookup(
                r => (r.GetProperty("database_name").GetString() ?? "", r.GetProperty("query_hash").GetString() ?? ""),
                r => r.TryGetProperty("query_text", out var text) ? text.GetString() : null));
    }

    /// <summary>
    /// #13236: every second row of the whole list is asked for by its key, over the window end the first reply names. The answer is those rows with
    /// the whole list's figures. A pair of a database and a name that ran in another database only has no row, and is no error alone. A procedure's
    /// row names no figure the keyed read does not take, and a window the store holds nothing of is never said to be whole.
    /// </summary>
    internal static async Task AssertKeyedAsync(ScratchPostgres scratch, string read, string query, string label)
    {
        var procedures = read == "get_top_procedures_by_cpu";
        var duration = read == "get_query_store_top" ? "avg_duration_ms" : "avg_elapsed_ms";
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<(Row[] Rows, JsonElement Root)> AskAsync(string more)
        {
            var json = await TopRankingLiveTests.WebReadAsync(source, read, query + more);
            var root = JsonDocument.Parse(json).RootElement;
            Assert.True(root.TryGetProperty(procedures ? "procedures" : "queries", out var rows), label + ": " + json);
            return (rows.EnumerateArray().Select(r => new Row(
                r.GetProperty("database_name").GetString() ?? "", r.GetProperty(procedures ? "full_name" : "query_hash").GetString() ?? "",
                r.GetProperty("execution_count").GetInt64(), r.GetProperty(duration).GetDouble())).OrderBy(r => r.Database + "|" + r.Hash, StringComparer.Ordinal).ToArray(), root);
        }

        static string Keys(IEnumerable<(string Database, string Hash)> pairs) => "&keys=" + Uri.EscapeDataString(JsonSerializer.Serialize(
            pairs.GroupBy(p => p.Database).Select(g => new[] { g.Key.Length == 0 ? null : g.Key }.Concat(g.Select(p => p.Hash.Length == 0 ? null : p.Hash)))));

        var (all, first) = await AskAsync("&top=1000&with_window_end=true");
        var wanted = all.Where((r, i) => i % 2 == 0 || r.Database.Length == 0 || r.Hash.Length == 0).ToArray();
        Assert.True(wanted.Length < all.Length, label);
        var ran = all.Select(r => (r.Database, r.Hash)).ToHashSet();
        var elsewhere = all.Select(r => r.Database).Distinct().SelectMany(d => all.Select(r => (Database: d, r.Hash)).Distinct())
            .Where(p => !ran.Contains(p)).Take(10).Append(("no such database", all[0].Hash)).ToArray();

        var namesItsEnd = first.TryGetProperty("window_end", out var end);
        if (namesItsEnd)
        {
            query = string.Join("&", query.Split('&').Where(p => !p.StartsWith("as_of=", StringComparison.Ordinal))) + "&as_of=" + Uri.EscapeDataString(end.GetString()!);
        }

        var asked = query;
        query = string.Join("&", query.Split('&').Where(p => !p.StartsWith("as_of=", StringComparison.Ordinal))) + "&as_of=2020-01-02T00:00:00Z";
        var before = await AskAsync("&top=1000" + Keys(wanted.Select(r => (r.Database, r.Hash))));
        Assert.Empty(before.Rows);
        Assert.True(before.Root.GetProperty("window_truncated").GetBoolean(), label + ": nothing held");
        query = asked;

        var (rows, root) = await AskAsync("&top=1000" + Keys(wanted.Select(r => (r.Database, r.Hash)).Concat(elsewhere)));
        AssertSame(label, wanted, rows);
        Assert.Equal(Cpu(first).Where(c => wanted.Any(w => c.StartsWith(w.Database + "|" + w.Hash + "|", StringComparison.Ordinal))), Cpu(root));
        if (procedures)
        {
            Assert.All(root.GetProperty("procedures").EnumerateArray(), r => Assert.Equal(
                new[] { "avg_cpu_ms", "avg_elapsed_ms", "database_name", "execution_count", "full_name", "total_cpu_ms", "total_elapsed_ms" },
                r.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal)));
        }

        Assert.True(namesItsEnd, label);
        Assert.False(root.GetProperty("truncated").GetBoolean(), label);
        Assert.Empty((await AskAsync("&top=1000" + Keys(elsewhere))).Rows);

        string[] Cpu(JsonElement reply) => reply.GetProperty(procedures ? "procedures" : "queries").EnumerateArray()
            .Select(r => $"{r.GetProperty("database_name").GetString()}|{r.GetProperty(procedures ? "full_name" : "query_hash").GetString()}|{r.GetProperty("avg_cpu_ms").GetDouble():F6}")
            .Order(StringComparer.Ordinal).ToArray();
    }

    private static string Query(string server, int hours, DateTime end, params (string Name, string Value)[] more) =>
        $"?server={server}&hours={hours}&by_query=true&as_of={end:yyyy-MM-ddTHH:mm:ssZ}" + string.Concat(more.Select(m => $"&{m.Name}={Uri.EscapeDataString(m.Value)}"));

    /// <summary>#13236: keys that name no pair, or too many, are refused before the store is read, never answered with every row.</summary>
    [Fact]
    public async Task KeysThatNameNoRowOrTooMany_AreRefused()
    {
        var many = "[[\"d\"," + string.Join(",", Enumerable.Range(0, 101).Select(i => $"\"0x{i}\"")) + "]]";
        foreach (var read in new[] { "get_query_store_top", "get_top_queries_by_cpu", "get_top_procedures_by_cpu" })
        {
            foreach (var keys in new[] { "", "0x01", "[]", "[[\"d\"]]", "[null]", "{\"d\":1}", many })
            {
                var context = new DefaultHttpContext();
                context.Request.QueryString = QueryString.Create("keys", keys);
                var answer = await DarlingWebEndpoints.BuildReadDispatch()[read](context, null!, null!);
                Assert.Contains("\"status\":\"invalid\"", answer, StringComparison.Ordinal);
                Assert.Contains("keys", answer, StringComparison.Ordinal);
            }
        }
    }

    /// <summary>The whole plain list added up per query.</summary>
    private static Row[] AddUp(Page plain) =>
        plain.Rows.GroupBy(r => (r.Database, r.Hash)).Select(g =>
        {
            var executions = g.Sum(r => r.Executions);
            return new Row(g.Key.Database, g.Key.Hash, executions, executions == 0 ? 0 : g.Sum(r => r.TotalMs) / executions);
        }).ToArray();

    /// <summary>The same queries in the same order. The averages may differ by the rounding of the rows <see cref="AddUp"/> adds.</summary>
    private static void AssertSame(string label, IEnumerable<Row> expected, IEnumerable<Row> actual)
    {
        static string Text(Row r) => string.Create(CultureInfo.InvariantCulture, $"{r.Database}|{r.Hash}|{r.Executions}|{r.AvgDurationMs:F3}");
        var (want, got) = (expected.ToArray(), actual.ToArray());
        Assert.True(
            want.Length == got.Length && want.Zip(got).All(p =>
                p.First with { AvgDurationMs = 0 } == p.Second with { AvgDurationMs = 0 } && Math.Abs(p.First.AvgDurationMs - p.Second.AvgDurationMs) < 0.02),
            $"{label}: expected {string.Join(", ", want.Select(Text))} but the list holds {string.Join(", ", got.Select(Text))}");
    }

    /// <summary>
    /// 40 query ids in 15 pairs of database and hash, so a query has two or three plans with their own outcome and replica, one of them with no
    /// averages at all. Every statement get_query_store_top can choose answers the top 4 queries with all their plans in them, and names a
    /// query whose newest id has no stored text by the text of another id.
    /// </summary>
    [Fact]
    public async Task QueryStore_CutsWholeQueries_WhicheverStatementAnswers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13200 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await QueryStoreTopDailyReadLiveTests.SeedAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_interval_wide SET query_hash = 'h' || (query_id % 5), module_name = CASE WHEN query_id % 10 < 4 THEN 'dbo.m2' END");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.query_store_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
                     last_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
                     avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id)
                SELECT row_number() OVER (ORDER BY collection_time, query_id), collection_time, server_id, 'srv1', database_name, query_id, plan_id, execution_type_desc,
                       first_execution_time, last_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
                       avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id
                FROM collect.query_store_interval_wide
                """);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
                SELECT server_id, database_name, query_id, 'SELECT ' || query_id, max(collection_time)
                FROM collect.query_store_interval_wide AS w
                WHERE database_name = 'db0'
                OR    query_id < (SELECT max(o.query_id) FROM collect.query_store_interval_wide AS o WHERE o.database_name = w.database_name AND o.query_hash = w.query_hash)
                GROUP BY server_id, database_name, query_id
                """);

            async Task CheckAsync(string statement, int hours, DateTime end, params (string Name, string Value)[] more)
            {
                string? answered;
                Page grouped;
                using (var scope = ReadScope.Open(null))
                {
                    grouped = await ReadAsync(scratch, "get_query_store_top", "srv1", hours, end, 4, byQuery: true, more);
                    answered = scope.Scope.Source + ": " + scope.Scope.SourceReason;
                }

                Assert.Contains(statement, answered, StringComparison.Ordinal);
                var plain = await ReadAsync(scratch, "get_query_store_top", "srv1", hours, end, 100, byQuery: false, more);
                Assert.False(plain.Truncated);
                var whole = AddUp(plain);
                Assert.True(whole.Length > 4 && plain.Rows.Length > whole.Length, $"{statement}: {plain.Rows.Length} rows of {whole.Length} queries");
                AssertSame(statement, whole.OrderByDescending(r => r.TotalMs).Take(4), grouped.Rows);
                Assert.True(grouped.Truncated, statement);

                /* The cut counts queries: a list as long as the number of queries is whole. */
                var all = await ReadAsync(scratch, "get_query_store_top", "srv1", hours, end, whole.Length, byQuery: true, more);
                Assert.Equal(whole.Length, all.Rows.Length);
                Assert.False(all.Truncated, statement);
                Assert.Contains(plain.Texts, g => g.Any(string.IsNullOrEmpty) && !g.All(string.IsNullOrEmpty));
                Assert.All(plain.Texts.Where(g => !g.All(string.IsNullOrEmpty)), g => Assert.Contains(Assert.Single(all.Texts[g.Key]), g.Where(t => !string.IsNullOrEmpty(t))));

                using var keyedScope = ReadScope.Open(null);
                await AssertKeyedAsync(scratch, "get_query_store_top", Query("srv1", hours, end, more), statement);
                Assert.Equal(answered, keyedScope.Scope.Source + ": " + keyedScope.Scope.SourceReason);
            }

            var end = QueryStoreTopDailyReadLiveTests.End;
            await CheckAsync("whole window", 24, end);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_interval_wide_coverage SET server_id = 99");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.query_store_stats
                    (collection_id, collection_time, server_id, server_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
                     query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id)
                SELECT 900000000 + collection_id, collection_time, server_id, server_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
                       query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id
                FROM collect.query_store_stats
                WHERE query_id = 12
                """);
            await CheckAsync(ReadScope.SourceRaw + ": ", 24, end);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_interval_wide_coverage SET server_id = 1");

            foreach (var spec in QueryStoreBackgroundIndexes.All)
            {
                await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_interval_wide");
            await CheckAsync("split arms", 24, end);

            var daily = await QueryStoreTopDaily.RunTickAsync(source, QueryStoreTopDailyReadLiveTests.BuildNow, QueryStoreTopDailyReadLiveTests.RetentionDays, NullLogger.Instance, ct);
            Assert.Equal(0, daily.Failed);
            await CheckAsync("daily table, 2 days", 72, end);

            for (var built = 1; built > 0;)
            {
                var tick = await ComposeStampLiveSupport.TickAtAsync(source, QueryStoreTopDailyReadLiveTests.BuildNow, ct);
                Assert.Equal(0, tick.Failed);
                built = tick.Built;
            }

            await CheckAsync(ReadScope.SourceHourlyEdges + ": ", 72, end);
            await CheckAsync(ReadScope.SourceHourlySummary + ": ", 24, end);
            await CheckAsync(ReadScope.SourceHourlySummary + ": ", 24, end.AddMinutes(17));
            await CheckAsync(ReadScope.SourceHourlyEdges + ": ", 72, end, ("module_name", "dbo.m2"));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>
    /// A query run by two procedures equally often in both halves of a day. The second is cheap in the first half, below the cut there. The
    /// list has every execution of the query in both halves, from the hourly host rollup and from raw alike. A second query's newest text,
    /// from one procedure, is not stored yet: the list shows the text the other procedure's rows have.
    /// </summary>
    [Fact]
    public Task TopQueries_CountsEveryHostObject_WhenOneRanksBelowTheCutInOneWindow() =>
        TopQueriesHostHourlyLiveTests.WithStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            const string server = TopQueriesHostHourlyLiveTests.ServerName;
            var half = end.AddHours(-12);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, host_object_name, query_text,
                                                 delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, max_dop, sample_interval_seconds)
                SELECT 916420000000 + row_number() OVER (ORDER BY p, t), t, {TopQueriesHostHourlyLiveTests.ServerId}, '{server}', 'dbS', 'TWO_HOSTS', 'dbo.Host' || p,
                       'SELECT two_hosts', 10, CASE WHEN p = 2 AND t <= $3 THEN 10 ELSE 5000000 END, 5000000, t - interval '1 minute', 1, 600
                FROM generate_series(1, 2) AS p
                CROSS JOIN generate_series($1::timestamp, $2::timestamp, interval '10 minutes') AS t
                """, start.AddHours(-2), end.AddHours(1), half);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"""
                INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, host_object_name, query_text_digest,
                                                 delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, max_dop, sample_interval_seconds)
                SELECT 916430000000 + row_number() OVER (ORDER BY p, t), t - (2 - p) * interval '1 minute', {TopQueriesHostHourlyLiveTests.ServerId}, '{server}', 'dbS', 'LATE_TEXT',
                       'dbo.Host' || p, sha256(convert_to('SELECT late_text ' || p, 'UTF8')), 1, 10, 10, t - interval '2 minutes', 1, 600
                FROM generate_series(1, 2) AS p
                CROSS JOIN generate_series($1::timestamp, $2::timestamp, interval '10 minutes') AS t
                """, start.AddHours(-2), end.AddHours(1));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES (sha256(convert_to('SELECT late_text 1', 'UTF8')), 'SELECT late_text 1', $1)", end);
            await QueryStatsLedgerSeed.SeedAsync(connection, start.AddHours(-4), end.AddHours(3), ct);

            async Task<List<string>> CheckAsync(string source)
            {
                var pages = new List<string>();
                foreach (var windowEnd in new[] { half, end })
                {
                    var cut = await ReadAsync(scratch, "get_top_queries_by_cpu", server, 12, windowEnd, 2, byQuery: true);
                    var row = Assert.Single(cut.Rows, r => r.Hash == "TWO_HOSTS");
                    Assert.True(row.Executions == 2 * 72 * 10, $"{source}: {row.Executions} of 1440 executions in the 12 hours to {windowEnd:HH:mm}");
                    Assert.True(cut.Truncated);

                    /* Every query, ties and hash-less rows among them, against the whole plain list. */
                    var plain = await ReadAsync(scratch, "get_top_queries_by_cpu", server, 12, windowEnd, 100, byQuery: false);
                    var grouped = await ReadAsync(scratch, "get_top_queries_by_cpu", server, 12, windowEnd, 100, byQuery: true);
                    Assert.False(plain.Truncated);
                    AssertSame(source, AddUp(plain).OrderBy(r => r.Hash, StringComparer.Ordinal), grouped.Rows.OrderBy(r => r.Hash, StringComparer.Ordinal));
                    Assert.Equal("SELECT late_text 1", Assert.Single(grouped.Texts[("dbS", "LATE_TEXT")]));
                    pages.Add(grouped.Json);
                    await AssertKeyedAsync(scratch, "get_top_queries_by_cpu", Query(server, 12, windowEnd), source);
                }

                return pages;
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats_host_hourly_built");
            var raw = await CheckAsync("raw");

            await using (var source = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                var tick = await QueryStatsHostHourly.RunTickAsync(source, end.AddHours(3), 30, NullLogger.Instance, ct);
                Assert.Equal(0, tick.Failed);
                Assert.Equal(0, tick.Deferred);
                foreach (var windowEnd in new[] { half, end })
                {
                    var routed = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                        source, TopQueriesHostHourlyLiveTests.ServerId, windowEnd.AddHours(-12), windowEnd, 2, DatabaseFilter.All, cancellationToken: ct);
                    Assert.True(routed.ServedByHostHourly);
                }
            }

            Assert.Equal(raw, await CheckAsync("host hourly"));
        });

    /// <summary>
    /// #13342: the two halves of a Query Store comparison of a steady query hold the same executions, from raw and from the interval table, with the
    /// picked end inside an interval. A range that ends in the past on an interval border is the plain read's. A range without a finished interval says so.
    /// A database with one-day intervals beside it is named, for the page to leave out.
    /// </summary>
    [Theory]
    [InlineData(60, false)]
    [InlineData(15, false)]
    [InlineData(60, true)]
    public async Task ASteadyQuery_HasEqualHalves_OfFinishedIntervals(int intervalMinutes, bool dayLong)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13342 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseConnectionString!, intervalMinutes, ct, dayLong);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        async Task<JsonElement> HalfAsync(int hours, DateTime end, int? shiftDays)
        {
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var query = Query(SteadyQueryStoreSeed.ServerName, hours, end.AddDays(-(shiftDays ?? 0))) + "&with_window_end=true"
                + (shiftDays is { } days ? "&finished_shift_days=" + days.ToString(CultureInfo.InvariantCulture) : "");
            return JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top", query)).RootElement;
        }

        static long Executions(JsonElement reply) => reply.TryGetProperty("queries", out var rows) ? Assert.Single(rows.EnumerateArray(), r => r.GetProperty("database_name").GetString() == "d").GetProperty("execution_count").GetInt64() : 0;

        async Task CheckAsync(string source, int days)
        {
            foreach (var hours in SteadyQueryStoreSeed.Hours(intervalMinutes))
            {
                var now = await HalfAsync(hours, SteadyQueryStoreSeed.PickedEnd, 0);
                var before = await HalfAsync(hours, SteadyQueryStoreSeed.PickedEnd, days);
                var expected = SteadyQueryStoreSeed.Executions * hours * 60 / intervalMinutes;
                Assert.True(Executions(now) == expected && Executions(before) == expected, $"{source}, {days} days back, {hours} h: {Executions(now)} against {Executions(before)}, not {expected}");
                Assert.Equal(TimeSpan.FromDays(days), now.GetProperty("window_end").GetDateTime() - before.GetProperty("window_end").GetDateTime());
                foreach (var half in new[] { now, before })
                {
                    Assert.Equal(dayLong ? [SteadyQueryStoreSeed.DayLongDatabase] : [],
                        half.TryGetProperty("left_out_databases", out var names) ? names.EnumerateArray().Select(n => n.GetString()) : []);
                    Assert.Equal(dayLong, half.TryGetProperty("left_out_note", out _));
                }
            }
        }

        await CheckAsync("raw", 1);
        await CheckAsync("raw", 7);
        await SteadyQueryStoreSeed.DropRawOfLastWeekAsync(connection, ct);
        await CheckAsync("the baseline from the interval table", 7);

        if (dayLong)
        {
            return;
        }

        var border = SteadyQueryStoreSeed.OpenStart(intervalMinutes);
        Assert.Equal((await HalfAsync(4, border, null)).ToString(), (await HalfAsync(4, border, 0)).ToString());

        /* One database with intervals of a day: the only one that starts in the past hour is none. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.query_store_health SET interval_length_minutes = 1440");
        var none = await HalfAsync(1, SteadyQueryStoreSeed.PickedEnd, 0);
        Assert.Equal("empty", none.GetProperty("status").GetString());
        Assert.True(none.GetProperty("hints").GetProperty("no_finished_interval").GetBoolean());
        Assert.False(none.TryGetProperty("queries", out _));
    }

    /// <summary>
    /// #13931: both halves have a note while a database has a skipped range in either period. The database is not named as left out, which would remove its
    /// rows from the page, and its executions are as before.
    /// </summary>
    [Fact]
    public async Task ASkippedRange_IsNotedInBothHalves_AndItsDatabaseStaysCompared()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13931 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseConnectionString!, 60, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var end = SteadyQueryStoreSeed.PickedEnd;

        async Task AssertHalvesAsync(bool noted)
        {
            foreach (var days in new[] { 0, 1 })
            {
                await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
                var query = Query(SteadyQueryStoreSeed.ServerName, 4, end.AddDays(-days))
                    + "&with_window_end=true&compare_shift_days=1&finished_shift_days=" + days.ToString(CultureInfo.InvariantCulture);
                var half = JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top", query)).RootElement;
                var row = Assert.Single(half.GetProperty("queries").EnumerateArray());
                Assert.Equal(("d", 4L * SteadyQueryStoreSeed.Executions), (row.GetProperty("database_name").GetString(), row.GetProperty("execution_count").GetInt64()));
                Assert.Equal(noted, half.TryGetProperty("left_out_note", out _));
                Assert.False(half.TryGetProperty("left_out_databases", out var names) && names.GetArrayLength() > 0);
            }
        }

        await AssertHalvesAsync(noted: false);
        var skipped = SteadyQueryStoreSeed.OpenStart(60).AddHours(-2);
        foreach (var from in new[] { skipped, skipped.AddDays(-1) })
        {
            await SteadyQueryStoreSeed.SkipAsync(connection, "d", (from, from.AddMinutes(50)), ct);
            await AssertHalvesAsync(noted: true);
        }
    }

    /// <summary>
    /// #13437: the halves of a steady query stay equal when the interval length changed after the range or between the two periods, and when the newest
    /// run failed to read its database. When collection began inside the baseline, the reply names where the first counted interval starts.
    /// </summary>
    [Theory]
    [InlineData("changed after the range", 60, 16)]
    [InlineData("changed between the periods", 15, 16)]
    [InlineData("failed read", 60, 16)]
    [InlineData("failed since before the window", 60, 16)]
    [InlineData("failed ever since", 60, 16)]
    [InlineData("began in the baseline", 60, 16)]
    [InlineData("quiet start", 60, 16)]
    [InlineData("one-day intervals last week", 60, 0)]
    public async Task ASteadyQuery_HasEqualHalves_WhenTheIntervalLengthOrTheReadsChanged(string change, int intervalMinutes, int expectedEndHour)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13437 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseConnectionString!, intervalMinutes, ct, dayLong: change == "began in the baseline");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var end = SteadyQueryStoreSeed.PickedEnd;
        var yesterday = SteadyQueryStoreSeed.OpenStart(60).AddDays(-1);
        var (hours, shift) = (1, 1);
        switch (change)
        {
            case "changed after the range":
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes) VALUES (9999, $2, $1, 'steady', 'd', 'READ_WRITE', 1440)",
                    SteadyQueryStoreSeed.ServerId, end.AddHours(1));
                break;
            case "changed between the periods":
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "UPDATE collect.query_store_health SET interval_length_minutes = 60 WHERE server_id = $1 AND capture_time < $2", SteadyQueryStoreSeed.ServerId, end.AddHours(-20));
                break;
            case "failed read":
                /* The day before was watched, so a read of the other databases there is empty and not unavailable. */
                await SteadyQueryStoreSeed.LogRunsAsync(connection, yesterday.AddHours(-2), yesterday.AddHours(1), failed: false, ct);
                await SteadyQueryStoreSeed.FailTheLastReadAsync(connection, intervalMinutes, end.AddMinutes(-2), ct);
                break;
            case "failed since before the window":
                /* Its last read was at 15:03, and the other databases are idle: raw holds no row of 15:00 to 16:00, and the database is read over 14:00 to 15:00. */
                await SteadyQueryStoreSeed.ReadRawOnlyAsync(connection, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time > $2", SteadyQueryStoreSeed.ServerId, end.Date.AddHours(15));
                await SteadyQueryStoreSeed.LogRunsAsync(connection, yesterday.AddHours(-2), yesterday.AddHours(1), failed: false, ct);
                await SteadyQueryStoreSeed.LogRunsAsync(connection, end.Date.AddHours(15.05), end.Date.AddHours(15.05), failed: false, ct);
                await SteadyQueryStoreSeed.LogRunsAsync(connection, end.Date.AddHours(15.1), end.AddMinutes(-2), failed: true, ct);
                break;
            case "failed ever since":
                /* The run at 16:58 is the last that read it, more than two days of runs ago. */
                await SteadyQueryStoreSeed.LogRunsAsync(connection, end.AddMinutes(4), end.AddMinutes(4), failed: false, ct);
                await SteadyQueryStoreSeed.LogRunsAsync(connection, end.AddMinutes(9), end.AddDays(3), failed: true, ct);
                break;
            case "one-day intervals last week":
                (hours, shift) = (36, 7);
                await SteadyQueryStoreSeed.HadDayIntervalsBeforeAsync(connection, end.Date.AddDays(-5), ct);
                break;
            case "quiet start":
                /* Runs before the baseline, and the first row is from the second hour of it. */
                hours = 4;
                await SteadyQueryStoreSeed.LogRunsAsync(connection, yesterday.AddHours(-5), end, failed: false, ct);
                await SteadyQueryStoreSeed.BeginAtAsync(connection, yesterday.AddHours(-3).AddMinutes(24), ct);
                await SteadyQueryStoreSeed.ReadRawOnlyAsync(connection, ct);
                break;
            default:
                hours = 4;
                await SteadyQueryStoreSeed.BeginAtAsync(connection, yesterday.AddHours(-2).AddMinutes(3), ct);
                break;
        }

        async Task<(List<JsonElement> Halves, long[] Executions)> CompareAsync()
        {
            var read = new List<JsonElement>();
            foreach (var days in new[] { 0, shift })
            {
                await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
                var query = Query(SteadyQueryStoreSeed.ServerName, hours, end.AddDays(-days))
                    + "&with_window_end=true&compare_shift_days=" + shift.ToString(CultureInfo.InvariantCulture) + "&finished_shift_days=" + days.ToString(CultureInfo.InvariantCulture);
                read.Add(JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top", query)).RootElement);
            }

            Assert.All(read, half => Assert.True(half.TryGetProperty("queries", out _), half.ToString()));
            return (read, read.Select(half => Assert.Single(half.GetProperty("queries").EnumerateArray()).GetProperty("execution_count").GetInt64()).ToArray());
        }

        if (change == "began in the baseline")
        {
            /* Whichever source answers, the executions are those of the hours from the named start on. */
            var (either, counts) = await CompareAsync();
            var held = either[1].GetProperty("window_end").GetDateTime() - either[1].GetProperty("counted_from").GetDateTime();
            Assert.Equal(SteadyQueryStoreSeed.Executions * held.TotalHours, counts[1]);
            await SteadyQueryStoreSeed.ReadRawOnlyAsync(connection, ct);
        }

        var (halves, executions) = await CompareAsync();
        var expected = SteadyQueryStoreSeed.Executions * (shift == 7 ? 24 : hours) * 60L / intervalMinutes;
        var began = change == "began in the baseline";
        Assert.Equal([expected, began || change == "quiet start" ? expected * 3 / 4 : expected], executions);
        Assert.Equal(expectedEndHour, halves[0].GetProperty("window_end").GetDateTime().ToUniversalTime().TimeOfDay.TotalHours);
        Assert.Equal(change is "failed read" or "failed since before the window" || began, halves[0].TryGetProperty("left_out_note", out _));
        Assert.Equal(began, halves[1].TryGetProperty("counted_from", out var from));
        if (began)
        {
            Assert.Equal(yesterday.AddHours(-3), from.GetDateTime().ToUniversalTime());
        }

        Assert.All(halves, half => Assert.Equal(shift == 7 ? 24 : 0, half.TryGetProperty("compared_hours", out var compared) ? compared.GetInt32() : 0));
        if (change == "failed ever since")
        {
            /* The log no longer holds the run that read it. A row collected after the range still shows that the range was read. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log WHERE server_id = $1 AND collection_time < $2", SteadyQueryStoreSeed.ServerId, end.AddMinutes(9));
            await SteadyQueryStoreSeed.CopyAsync(connection, "d", yesterday.AddDays(1), yesterday.AddDays(1).AddHours(1), end.AddMinutes(9), SteadyQueryStoreSeed.Executions, ct);
            var (again, counts) = await CompareAsync();
            Assert.Equal([expected, expected], counts);
            Assert.False(again[0].TryGetProperty("left_out_note", out _));
        }
        else if (change == "failed since before the window")
        {
            /* The window without a row says nothing about the one that was read, and a read by keys answers the same facts. */
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var keyed = JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top",
                Query(SteadyQueryStoreSeed.ServerName, hours, end) + "&with_window_end=true&compare_shift_days=1&finished_shift_days=0&keys="
                + Uri.EscapeDataString("""[["d","0x0000000000000001"]]"""))).RootElement;
            foreach (var half in new[] { halves[0], keyed })
            {
                Assert.False(half.GetProperty("window_truncated").GetBoolean());
                Assert.Equal(halves[0].GetProperty("effective_start").GetString(), half.GetProperty("effective_start").GetString());
            }

            /* The data of the others starts inside their window, after the late one's: that one counts its whole hour. */
            var part = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTopOfFinishedIntervals(
                source, SteadyQueryStoreSeed.ServerName, hours, DatabaseFilter.Of(null), end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), 0, 1,
                (databases, _, _) => Task.FromResult(databases.Names is { Count: > 0 } ? """{"queries":[{"database_name":"d"}]}"""
                    : """{"queries":[{"database_name":"x"}],"history_source":"raw","window_truncated":true,"effective_start":"2026-09-20T15:30:00Z"}"""), null, null, ct)).RootElement;
            var late = part.GetProperty("queries").EnumerateArray().Single(row => row.GetProperty("database_name").GetString() == "d");
            Assert.Equal(1, late.GetProperty("compared_hours").GetDouble());
        }
        else if (change == "failed read")
        {
            /* A read of one of the two windows that fails is the half's answer, whichever it is. */
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            foreach (var lateFails in new[] { true, false })
            {
                var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTopOfFinishedIntervals(
                    source, SteadyQueryStoreSeed.ServerName, hours, DatabaseFilter.Of(null), end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), 0, 1,
                    (databases, _, _) => Task.FromResult((databases.Names is { Count: > 0 }) == lateFails
                        ? """{"status":"error","message":"timed out"}""" : """{"queries":[{"database_name":"x"}]}"""), null, null, ct)).RootElement;
                Assert.Equal("error", answer.GetProperty("status").GetString());
            }

            /* The databases without a name of their own have no data: the late one is still compared, and it is the only one. */
            foreach (var status in new[] { "precondition", "not_collected", "unavailable" })
            {
                var answer = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTopOfFinishedIntervals(
                    source, SteadyQueryStoreSeed.ServerName, hours, DatabaseFilter.Of(null), end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), 0, 1,
                    (databases, _, _) => Task.FromResult(databases.Names is { Count: > 0 }
                        ? """{"queries":[{"database_name":"d"}]}""" : $$"""{"status":"{{status}}","message":"nothing here"}"""), null, null, ct)).RootElement;
                Assert.Equal("d", Assert.Single(answer.GetProperty("queries").EnumerateArray()).GetProperty("database_name").GetString());
                Assert.Equal("d", Assert.Single(answer.GetProperty("compared_databases").EnumerateArray()).GetString());
            }

            /* The other databases have no rows and the late one has: the window's facts are the first read's, as a read by keys answers them. */
            async Task<JsonElement> FirstHalfAsync(string more) => JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top",
                Query(SteadyQueryStoreSeed.ServerName, hours, end) + "&with_window_end=true&compare_shift_days=1&finished_shift_days=0" + more)).RootElement;
            var listed = await FirstHalfAsync("");
            var keyed = await FirstHalfAsync("&keys=" + Uri.EscapeDataString("""[["d","0x0000000000000001"]]"""));
            Assert.Equal(keyed.GetProperty("effective_start").GetString(), listed.GetProperty("effective_start").GetString());

            /* Two lists of two are one list of two, ranked by total duration. */
            static string Listed(params (string Database, int Duration)[] rows) =>
                JsonSerializer.Serialize(new { queries = rows.Select(r => new { database_name = r.Database, execution_count = 1, avg_duration_ms = r.Duration }) });
            var cut = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTopOfFinishedIntervals(
                source, SteadyQueryStoreSeed.ServerName, hours, DatabaseFilter.Of(null), end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), 0, 1,
                (databases, _, _) => Task.FromResult(databases.Names is { Count: > 0 } ? Listed(("d", 30), ("d", 1)) : Listed(("x", 40), ("x", 20))), null, 2, ct)).RootElement;
            Assert.Equal([40, 30], cut.GetProperty("queries").EnumerateArray().Select(row => row.GetProperty("avg_duration_ms").GetInt32()));
            Assert.True(cut.GetProperty("truncated").GetBoolean());

            /* A second database whose Query Store went read-only, with nothing stored in the range, that the newest run did not read either. */
            await SteadyQueryStoreSeed.AddLateReadOnlyDatabaseAsync(connection, "full", ct);
            var (withFull, counts) = await CompareAsync();
            Assert.Equal([expected, expected], counts);
            Assert.All(withFull, half => Assert.Equal(["full"], half.GetProperty("left_out_databases").EnumerateArray().Select(name => name.GetString())));
            Assert.All(withFull, half => Assert.Contains("1 database has no Query Store data", half.GetProperty("no_data_note").GetString(), StringComparison.Ordinal));

            /* #13931: it has no figures, so its skipped range is not noted. */
            await SteadyQueryStoreSeed.SkipAsync(connection, "full", (end.AddDays(-3), end), ct);
            var (withSkip, _) = await CompareAsync();
            Assert.Equal(withFull.Select(half => half.GetProperty("left_out_note").GetString()), withSkip.Select(half => half.GetProperty("left_out_note").GetString()));
        }
    }

    /// <summary>
    /// #13633: each half of a Compare says how much of its window was watched: whole, ended early, with one short gap, with two gaps that only together
    /// pass the limit, and when the runs could not be read. A read by keys and a read that is no half of a Compare say nothing.
    /// </summary>
    [Theory]
    [InlineData("get_top_queries_by_cpu", "query_stats")]
    [InlineData("get_top_procedures_by_cpu", "procedure_stats")]
    public async Task AHalf_SaysHowMuchOfItsWindowWasWatched(string read, string collector)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13633 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        const int server = 13633;
        var end = new DateTime(2026, 9, 20, 16, 0, 0, DateTimeKind.Unspecified);
        await DarlingMcpTestData.RegisterServerAsync(connection, server, "watched", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", server, end.AddDays(-30));
        var named = collector == "query_stats" ? ("query_hash", "'0x01'") : ("schema_name, object_name, sql_handle", "'dbo', 'p', '0x01'");
        await DarlingMcpTestData.ExecAsync(connection, ct, $"""
            INSERT INTO collect.{collector} (collection_id, collection_time, server_id, server_name, database_name, {named.Item1}, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
            SELECT row_number() OVER (), t, $1, 'watched', 'd', {named.Item2}, 1, 1000, 1000, 60
            FROM generate_series($2::timestamp - interval '30 hours', $2::timestamp, interval '5 minutes') AS runs(t)
            """, server, end);

        async Task<JsonElement> ReadAsync(string more)
        {
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            return JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, read, Query("watched", 24, end) + more)).RootElement;
        }

        /* Runs every 5 minutes, but for the hours before the end that are given. */
        async Task<JsonElement> WatchAsync(params (double From, double To)[] pauses)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log WHERE server_id = $1", server);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT row_number() OVER (), $1, 'watched', $3, t, 1, 'SUCCESS', 1
                FROM generate_series($2::timestamp - interval '30 hours', $2::timestamp, interval '5 minutes') AS runs(t)
                """, server, end, collector);
            foreach (var (from, to) in pauses)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3", server, end.AddHours(-from), end.AddHours(-to));
            }

            return (await ReadAsync("&with_window_end=true")).GetProperty("compare_watch");
        }

        static (bool, string?) Said(JsonElement watch) => (watch.GetProperty("whole").GetBoolean(), watch.GetProperty("executions").GetString());

        var whole = await WatchAsync();
        Assert.Equal((true, "whole"), Said(whole));
        Assert.Equal(JsonValueKind.Null, whole.GetProperty("sentence").ValueKind);

        var early = await WatchAsync((8, 0));
        Assert.Equal((false, "per_hour"), Said(early));
        Assert.Equal(16, early.GetProperty("hours").GetDouble(), 1);
        Assert.Contains("2026-09-20 08:00:00", early.GetProperty("sentence").GetString(), StringComparison.Ordinal);

        Assert.Equal((false, "counts"), Said(await WatchAsync((12, 10))));
        Assert.Equal((false, "blank"), Said(await WatchAsync((18, 16), (12, 10))));

        Assert.False((await ReadAsync("")).TryGetProperty("compare_watch", out _));
        Assert.False((await ReadAsync("&with_window_end=true&keys=" + Uri.EscapeDataString("""[["d","0x01","dbo.p"]]"""))).TryGetProperty("compare_watch", out _));

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.config_collector_schedules RENAME TO schedules_gone");
        var unread = (await ReadAsync("&with_window_end=true")).GetProperty("compare_watch");
        Assert.Equal((false, "not_judged"), Said(unread));
        Assert.False(string.IsNullOrEmpty(unread.GetProperty("sentence").GetString()));
    }

    /// <summary>
    /// #13633: two databases of one group of finished intervals, one of them read-only from noon of this window on. Its half names it with that time,
    /// and the earlier half names nothing. A range that begins later has no row of it, and says that it stored nothing at all.
    /// </summary>
    [Fact]
    public async Task ADatabaseThatWentReadOnlyInOneHalf_IsNamedInThatHalfOnly()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #13633 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseConnectionString!, 60, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var end = SteadyQueryStoreSeed.PickedEnd;
        var noon = end.Date.AddHours(12);
        await SteadyQueryStoreSeed.LogRunsAsync(connection, end.AddDays(-3), end, failed: false, ct);
        await SteadyQueryStoreSeed.AddDatabaseReadOnlyFromAsync(connection, "full", noon, ct);

        async Task<JsonElement> HalfAsync(int hours, int days)
        {
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            return JsonDocument.Parse(await TopRankingLiveTests.WebReadAsync(source, "get_query_store_top", Query(SteadyQueryStoreSeed.ServerName, hours, end.AddDays(-days))
                + "&with_window_end=true&compare_shift_days=1&finished_shift_days=" + days.ToString(CultureInfo.InvariantCulture))).RootElement;
        }

        static string[] Databases(JsonElement half) => half.GetProperty("queries").EnumerateArray().Select(r => r.GetProperty("database_name").GetString()!).Order(StringComparer.Ordinal).ToArray();
        static JsonElement[] Stopped(JsonElement half) => half.GetProperty("compare_watch").GetProperty("stopped_databases").EnumerateArray().ToArray();

        foreach (var hours in new[] { 24, 1 })
        {
            var now = await HalfAsync(hours, 0);
            var before = await HalfAsync(hours, 1);
            Assert.Equal(["d", "full"], Databases(before));
            Assert.Equal(hours == 24 ? ["d", "full"] : ["d"], Databases(now));
            Assert.Empty(Stopped(before));
            Assert.True(before.GetProperty("compare_watch").GetProperty("whole").GetBoolean(), before.GetProperty("compare_watch").ToString());
            Assert.True(now.GetProperty("compare_watch").GetProperty("whole").GetBoolean(), now.GetProperty("compare_watch").ToString());

            var full = Assert.Single(Stopped(now));
            Assert.Equal("full", full.GetProperty("database_name").GetString());
            Assert.Equal("READ_ONLY", full.GetProperty("state").GetString());
            Assert.Equal(1, full.GetProperty("times").GetInt32());
            Assert.False(full.GetProperty("counts_compare").GetBoolean());
            Assert.Equal(hours == 24 ? noon : (DateTime?)null, full.GetProperty("from").ValueKind == JsonValueKind.Null ? (DateTime?)null : full.GetProperty("from").GetDateTime().ToUniversalTime());
            Assert.Equal(JsonValueKind.Null, full.GetProperty("until").ValueKind);
        }
    }
}
