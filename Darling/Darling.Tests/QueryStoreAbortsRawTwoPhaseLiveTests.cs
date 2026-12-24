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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11774: the raw tier of get_query_store_aborts ranks the failed groups first and numbers the rows of the candidate pairs only. The seed holds
/// raw <c>query_store_stats</c> rows and no interval-table coverage, so every read takes the raw tier. The reference statement numbers every
/// row of every failing pair, and the shipped statement must return its rows at each row cap, database list and tie.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The tests reach DARLING_TEST_PG only to CREATE and DROP their own
   database through ScratchPostgres and work entirely inside it, so they cannot race live collection. */
public sealed class QueryStoreAbortsRawTwoPhaseLiveTests
{
    private const string Stats = "collect.query_store_stats";
    private const int ServerId = 11774;

    private static long s_collectionId = 11_774_000;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>The raw read with one failing-pair pass and every row of those pairs numbered: the statement before the two phases.</summary>
    private static readonly string ReferenceSql = $$"""
        WITH failing AS MATERIALIZED (
            SELECT DISTINCT database_name AS failing_database_name, query_id AS failing_query_id
            FROM query_store_stats
            WHERE server_id = $1
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   collection_time >= $2 - {{QueryStoreIntervalWide.CollectionFloorSlackSql}}
            AND   collection_time <= $3 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   execution_type_desc IN ('Aborted', 'Exception')
        ),
        deduped AS (
            SELECT
                database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            JOIN failing
              ON COALESCE(failing_database_name, '') = COALESCE(database_name, '')
             AND COALESCE(failing_query_id, -1) = COALESCE(query_id, -1)
            WHERE server_id = $1
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   collection_time >= $2 - {{QueryStoreIntervalWide.CollectionFloorSlackSql}}
            AND   collection_time <= $3 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        ),
        """ + "\n" + DarlingQueryStoreAbortsReader.Tail;

    /// <summary>One raw snapshot. <c>Hour</c> is the interval's start in hours after the window start. Rows that share the pair, plan, hour and
    /// outcome are snapshots of one interval, and the one with the latest <c>Snap</c> (minutes after the interval's collection) is the one counted.</summary>
    private readonly record struct Seed(string? Db, long? Query, string? Hash, string Type, long Runs, int Hour = 2, int Snap = 0, int Plan = 1);

    private static string Lit(string? value) => value is null ? "NULL" : "'" + value + "'";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedRowsAsync(NpgsqlConnection connection, DateTime start, IEnumerable<Seed> seeds, CancellationToken ct)
    {
        var values = new List<string>();
        foreach (var seed in seeds)
        {
            var h = start.AddHours(seed.Hour);
            var query = seed.Query is { } id ? id.ToString(CultureInfo.InvariantCulture) : "NULL";
            values.Add(string.Create(CultureInfo.InvariantCulture,
                $"({++s_collectionId}, timestamp '{Ts(h.AddHours(1).AddMinutes(seed.Snap))}', {ServerId}, 'srv', {Lit(seed.Db)}, {query}, {Lit(seed.Hash)}, {seed.Plan}, '{seed.Type}', timestamp '{Ts(h.AddMinutes(10))}', timestamp '{Ts(h.AddMinutes(50))}', {seed.Runs}, 2000, {seed.Hour}, timestamp '{Ts(h)}')"));
        }

        await ExecAsync(connection, $@"
INSERT INTO {Stats}
    (collection_id, collection_time, server_id, server_name, database_name, query_id, query_hash, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES {string.Join(",\n", values)};", ct);
        await ExecAsync(connection, $"ANALYZE {Stats}", ct);
    }

    private static async Task RunStoreAsync(Func<NpgsqlConnection, string, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11774 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, scratch.ConnectionString, LiveClock.AnchoredEnd(), ct);
    }

    /// <summary>The statement's rows exactly as the product binds it, stringified in the statement's own order.</summary>
    private static async Task<List<string>> RunAbortsAsync(
        NpgsqlConnection connection, string sql, DateTime end, int limit, DatabaseFilter filter, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        DarlingMcpReadParameters.AddWindow(command, ServerId, end.AddHours(-24), end);
        DarlingMcpReadParameters.AddInt(command, limit);
        command.Parameters.Add(filter.Parameter());
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(string.Join("|", values.Select(v => v switch
            {
                DBNull => "NULL",
                DateTime stamp => stamp.ToString("O", CultureInfo.InvariantCulture),
                _ => Convert.ToString(v, CultureInfo.InvariantCulture),
            })));
        }

        return rows;
    }

    /// <summary>Reads the shipped statement and the reference at each limit and asserts every column of every row is equal.
    /// Returns the shipped rows at the first limit.</summary>
    private static async Task<List<string>> AssertSameRowsAsync(
        NpgsqlConnection connection, DateTime end, DatabaseFilter filter, CancellationToken ct, params int[] limits)
    {
        List<string>? first = null;
        foreach (var limit in limits)
        {
            var reference = await RunAbortsAsync(connection, ReferenceSql, end, limit, filter, ct);
            var shipped = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, limit, filter, ct);
            Assert.Equal(reference, shipped);
            first ??= shipped;
        }

        return first!;
    }

    private static List<string> QueryIds(List<string> rows) => rows.Select(r => r.Split('|')[1]).ToList();

    private static List<string> Keys(List<string> rows) => rows.Select(r => r.Split('|')[0] + "|" + r.Split('|')[1]).ToList();

    /// <summary>
    /// 14 pairs with 1 to 14 failed runs, more groups than the row cap. Each failed interval and each Regular interval was collected twice, the
    /// older snapshot with the larger count, so only the newest snapshot counts. A second plan adds Regular runs that move each share. The page
    /// equals the reference at caps below, at and above the number of groups, and the product's own read takes the raw tier.
    /// </summary>
    [Fact]
    public Task TheRawRead_ReturnsTheReferencesRows_AtEveryRowCap_WhenFailingGroupsExceedTheCap() => RunStoreAsync(async (connection, connectionString, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>();
        for (var q = 1; q <= 14; q++)
        {
            var type = q % 2 == 0 ? "Exception" : "Aborted";
            seeds.Add(new Seed("Sales", q, "0xH" + q, type, q + 20, 3, Snap: 0));
            seeds.Add(new Seed("Sales", q, "0xH" + q, type, q, 3, Snap: 5));
            seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 50 + (3 * q), 2, Snap: 0));
            seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 40 + (3 * q), 2, Snap: 9));
            seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 5, 4, Plan: 2));
        }

        await SeedRowsAsync(connection, start, seeds, ct);

        var rows = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 500, 1, 3, 13, 14, 15);
        Assert.Equal(14, rows.Count);
        var three = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 3, DatabaseFilter.All, ct);
        Assert.Equal(new[] { "14", "13", "12" }, QueryIds(three));
        /* Pair 14: the newer snapshots count (Exception 14, Regular 82 and the second plan's 5), so total 101. */
        Assert.Contains(three, row => row.StartsWith("Sales|14|0xH14|87|0|14|101|", StringComparison.Ordinal));

        await using var postgres = NpgsqlDataSource.Create(connectionString);
        var read = await DarlingQueryStoreAbortsReader.ReadAsync(postgres, ServerId, start, end, 4, DatabaseFilter.All, ct);
        Assert.Null(read.Table);
        Assert.False(read.TableFaulted);
        Assert.Equal(new long[] { 14, 13, 12, 11 }, read.Rows.Select(r => r.QueryId).ToArray());
    });

    /// <summary>
    /// Pairs tied on failed runs at the cut, with different shares (the Regular runs differ, one pair's failed interval was collected twice),
    /// beside a pair with many Regular rows and few aborts and a lower pair. Every group tied at the cut is kept, so the share order decides as
    /// in the reference.
    /// </summary>
    [Fact]
    public Task TheRawRead_KeepsEveryGroupTiedAtTheCut_AndTheShareOrderDecides() => RunStoreAsync(async (connection, _, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 10), new("Sales", 1, "0xA", "Regular", 10, 4),
            new("Sales", 2, "0xB", "Aborted", 10), new("Sales", 2, "0xB", "Regular", 1000, 4),
            new("Sales", 3, "0xC", "Exception", 99, Snap: 0), new("Sales", 3, "0xC", "Exception", 10, Snap: 7), new("Sales", 3, "0xC", "Regular", 100, 4),
            new("Sales", 4, "0xD", "Aborted", 5), new("Sales", 4, "0xD", "Regular", 5, 4),
            new("Sales", 5, "0xE", "Aborted", 2), new("Sales", 5, "0xE", "Regular", 100000, 4),
        };
        await SeedRowsAsync(connection, start, seeds, ct);

        /* Limit 2: the second largest failed_runs is 10, which three groups share. */
        var two = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 2, 1, 3, 500);
        Assert.Equal(new[] { "1", "3" }, QueryIds(two));
        var all = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 500, DatabaseFilter.All, ct);
        Assert.Contains(all, row => row.StartsWith("Sales|5|0xE|100000|2|0|100002|", StringComparison.Ordinal));
        Assert.Equal(new[] { "1", "3", "2", "4", "5" }, QueryIds(all));
    });

    /// <summary>The database list names some databases: both phases read only those, a pair id shared by two databases stays two pairs, and the
    /// page equals the reference.</summary>
    [Fact]
    public Task TheRawRead_HonorsTheDatabaseList_AndKeepsOneQueryIdInTwoDatabasesApart() => RunStoreAsync(async (connection, _, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 50), new("Sales", 1, "0xA", "Regular", 10, 4),
            new("Sales", 2, "0xB", "Aborted", 20), new("Sales", 2, "0xB", "Regular", 10, 4),
            new("Sales", 3, "0xC", "Aborted", 5), new("Sales", 3, "0xC", "Regular", 10, 4),
            new("Billing", 1, "0xX", "Aborted", 90), new("Billing", 1, "0xX", "Regular", 70, 4),
            new("Billing", 4, "0xY", "Exception", 30), new("Billing", 4, "0xY", "Regular", 10, 4),
            new("Archive", 9, "0xZ", "Aborted", 500), new("Archive", 9, "0xZ", "Regular", 10, 4),
        };
        await SeedRowsAsync(connection, start, seeds, ct);

        var both = DatabaseFilter.Of(new[] { "Sales", "Billing" });
        var two = await AssertSameRowsAsync(connection, end, both, ct, 2, 1, 3, 500);
        Assert.Equal(new[] { "Billing|1", "Sales|1" }, Keys(two));
        var listed = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 500, both, ct);
        Assert.Equal(5, listed.Count);
        Assert.DoesNotContain(listed, row => row.StartsWith("Archive|", StringComparison.Ordinal));
        /* Billing's query 1 keeps its own Regular runs (70), not Sales' (10). */
        Assert.Contains(listed, row => row.StartsWith("Billing|1|0xX|70|90|0|160|", StringComparison.Ordinal));

        var one = await AssertSameRowsAsync(connection, end, DatabaseFilter.One("Sales"), ct, 1, 2, 500);
        Assert.Equal(new[] { "Sales|1" }, Keys(one));
        var everything = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 1, 3, 500);
        Assert.Equal(new[] { "Archive|9" }, Keys(everything));
    });

    /// <summary>The monitor's own statement among the highest failed runs is left out before the threshold, so a lower pair takes its place.</summary>
    [Fact]
    public Task TheRawRead_LeavesOutTheMonitorsOwnStatement_BeforeTheThreshold() => RunStoreAsync(async (connection, _, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 99, "0xSELF", "Aborted", 1000), new("Sales", 99, "0xSELF", "Regular", 10, 4),
            new("Sales", 1, "0xA", "Aborted", 50), new("Sales", 1, "0xA", "Regular", 10, 4),
            new("Sales", 2, "0xB", "Aborted", 40), new("Sales", 2, "0xB", "Regular", 10, 4),
            new("Sales", 3, "0xC", "Aborted", 30), new("Sales", 3, "0xC", "Regular", 10, 4),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ({ServerId}, 'Sales', 99, 'select 1 /* {QueryStoreSelfStatement.Marker} */', now())"), ct);

        var two = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 2, 1, 3, 500);
        Assert.Equal(new[] { "1", "2" }, QueryIds(two));
        var three = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 3, DatabaseFilter.All, ct);
        Assert.Equal(new[] { "1", "2", "3" }, QueryIds(three));
    });

    /// <summary>A failing group with a NULL query id and one with a NULL database name beside groups with both keys: the page equals the reference at
    /// every cap, and a NULL-key group is on the page where it ranks. The NULL-key group's failed interval was collected twice.</summary>
    [Fact]
    public Task TheRawRead_KeepsGroupsWithANullKey_AsTheReferenceDoes() => RunStoreAsync(async (connection, _, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 20), new("Sales", 1, "0xA", "Regular", 10, 4),
            new("Sales", 2, "0xB", "Aborted", 9), new("Sales", 2, "0xB", "Regular", 10, 4),
            new("Sales", 3, "0xC", "Aborted", 3), new("Sales", 3, "0xC", "Regular", 10, 4),
            new("Sales", null, "0xN1", "Aborted", 40, Snap: 0), new("Sales", null, "0xN1", "Aborted", 15, Snap: 6), new("Sales", null, "0xN1", "Regular", 10, 4),
            new(null, 7, "0xN2", "Exception", 6), new(null, 7, "0xN2", "Regular", 10, 4),
        };
        await SeedRowsAsync(connection, start, seeds, ct);

        var two = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 2, 1, 3, 4, 500);
        Assert.Equal(new[] { "Sales|1", "Sales|NULL" }, Keys(two));
        var all = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 500, DatabaseFilter.All, ct);
        Assert.Equal(5, all.Count);
        Assert.Contains(all, row => row.StartsWith("Sales|NULL|0xN1|10|15|0|25|", StringComparison.Ordinal));
        Assert.Contains(all, row => row.StartsWith("NULL|7|0xN2|10|0|6|16|", StringComparison.Ordinal));
    });

    /// <summary>
    /// The rows the statement numbers: 30 pairs with ten Regular intervals and one failed interval each, and a page of 4. The reference numbers
    /// every row of every failing pair. The shipped statement numbers the failed rows once and then the rows of the 4 candidate pairs only, so it
    /// numbers fewer rows, and returns the reference's page.
    /// </summary>
    [Fact]
    public Task TheRawRead_NumbersFewerRows_ThanTheReference_ForThePagesCandidatePairsOnly() => RunStoreAsync(async (connection, _, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>();
        for (var q = 1; q <= 30; q++)
        {
            for (var hour = 1; hour <= 10; hour++)
            {
                seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 50, hour));
            }

            seeds.Add(new Seed("Sales", q, "0xH" + q, "Aborted", q, 11));
        }

        await SeedRowsAsync(connection, start, seeds, ct);
        await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 4);

        var shipped = await RowsNumberedAsync(connection, DarlingQueryStoreAbortsReader.RawSql, end, 4, ct);
        var reference = await RowsNumberedAsync(connection, ReferenceSql, end, 4, ct);
        Assert.True(shipped < reference, $"the raw read must number fewer rows than the reference: {shipped} against {reference}");
    });

    /// <summary>The rows the statement's window functions numbered: each <c>WindowAgg</c> node's rows times its loops, from
    /// <c>EXPLAIN (ANALYZE, FORMAT JSON)</c>.</summary>
    private static async Task<double> RowsNumberedAsync(NpgsqlConnection connection, string sql, DateTime end, int limit, CancellationToken ct)
    {
        await ExecAsync(connection, "SET plan_cache_mode = force_custom_plan", ct);
        await ExecAsync(connection, "PREPARE aborts_numbered(integer, timestamp, timestamp, integer, text[]) AS " + sql, ct);
        try
        {
            var arguments = string.Create(CultureInfo.InvariantCulture, $"{ServerId}, '{Ts(end.AddHours(-24))}', '{Ts(end)}', {limit}, NULL");
            await using var command = new NpgsqlCommand($"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE aborts_numbered({arguments})", connection) { CommandTimeout = 120 };
            var json = (string)(await command.ExecuteScalarAsync(ct))!;
            using var document = JsonDocument.Parse(json);
            double numbered = 0;
            void Walk(JsonElement node)
            {
                if (node.ValueKind == JsonValueKind.Object)
                {
                    if (node.TryGetProperty("Node Type", out var type) && type.GetString() == "WindowAgg")
                    {
                        numbered += node.GetProperty("Actual Rows").GetDouble() * node.GetProperty("Actual Loops").GetDouble();
                    }

                    foreach (var property in node.EnumerateObject())
                    {
                        Walk(property.Value);
                    }
                }
                else if (node.ValueKind == JsonValueKind.Array)
                {
                    foreach (var item in node.EnumerateArray())
                    {
                        Walk(item);
                    }
                }
            }

            Walk(document.RootElement);
            return numbered;
        }
        finally
        {
            await ExecAsync(connection, "DEALLOCATE aborts_numbered", ct);
        }
    }
}
