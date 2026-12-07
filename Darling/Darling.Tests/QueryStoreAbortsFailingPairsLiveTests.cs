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
/// #10565: the Query Store aborts split read (<c>DarlingQueryStoreAbortsReader.TableSplitSql</c>) fetches the rows of the (database, query id)
/// pairs with a failed run only, on a real store. 40 databases of 50 queries each run every hour of the window, one pair per database also
/// has Aborted runs (a different query id in each database, and a NULL-start run among them), and one more pair has Exception runs only, under
/// another plan than its Regular runs. So the window holds <c>40 * 50 * 23</c> Regular rows and the failing pairs about 1,200 rows, and a pairs
/// filter that matched the query id alone would fetch every database's rows of those 41 query ids.
/// The read must return the rows of the one-floor statement (<c>TableSql</c>, which reads every row of the window) and its scans of the wide
/// table must fetch under 5,000 rows, where reading every row of the window fetches over 46,000.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own
   database through ScratchPostgres and works entirely inside it, so it cannot race live collection. */
public sealed class QueryStoreAbortsFailingPairsLiveTests
{
    private const string Wide = "collect.query_store_interval_wide";
    private const int ServerId = 10565;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheAbortsSplitRead_FetchesOnlyTheFailingPairsRows_AndReturnsTheRowsOfItsOneFloorRead()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10565 live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT h + interval '1 hour', {ServerId}, 'db' || d, q, CASE WHEN t.typ = 'Exception' THEN 1000 + q ELSE q END, t.typ,
       h + interval '10 minutes', h + interval '50 minutes', repeat('x', 400), 10 + q, 1000 + q, hh, h
FROM generate_series(1, 40) AS d, generate_series(1, 50) AS q, generate_series(0, 22) AS hh
CROSS JOIN LATERAL (SELECT timestamp '{Ts(start)}' + hh * interval '1 hour' AS h) AS x
CROSS JOIN LATERAL (SELECT 'Regular' AS typ
                    UNION ALL SELECT 'Aborted' WHERE q = 51 - d AND hh % 4 = 0
                    UNION ALL SELECT 'Exception' WHERE d = 2 AND q = 10 AND hh % 6 = 0) AS t;

INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES (timestamp '{Ts(start)}' + interval '30 minutes', {ServerId}, 'db1', 50, 50, 'Aborted', timestamp '{Ts(start)}' - interval '5 hours',
        timestamp '{Ts(start)}' - interval '4 hours', 'select 1', 7, 5000, -1, NULL);"), ct);
        foreach (var spec in QueryStoreBackgroundIndexes.All)
        {
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        }

        await ExecAsync(connection, $"ANALYZE {Wide}", ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));

        var oneFloor = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSql, end, ct);
        var split = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.Equal(41, oneFloor.Count);
        /* db1's failing pair: 23 Regular runs of 60, six Aborted runs of 60 and the NULL-start Aborted row's 7, so the NULL-start arm is in the count. */
        Assert.Contains(oneFloor, row => row.StartsWith("db1|50|NULL|1380|367|", StringComparison.Ordinal));
        /* db2's Exception-only pair: its Exception rows carry another plan than its Regular rows, and the pair keeps both. */
        Assert.Contains(oneFloor, row => row.StartsWith("db2|10|NULL|460|0|80|540|", StringComparison.Ordinal));
        Assert.Equal(oneFloor, split);

        var fetched = await WideRowsFetchedAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.True(fetched < 5000, $"the aborts split read must fetch only the failing pairs' rows of the wide table; it fetched {fetched}");
    }

    /// <summary>
    /// The split read's pairs filter is an <c>IN</c>, which a NULL database name or query id never passes, so the NULL-key arm is what keeps
    /// those pairs. One pair with a NULL query id and one with a NULL database name, each with Regular and Aborted runs, must come back from the
    /// split read exactly as the one-floor statement returns them, beside a pair with both keys set.
    /// </summary>
    [Fact]
    public async Task TheAbortsSplitRead_KeepsThePairsWithANullDatabaseOrQueryId()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10565 live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT x.h + interval '1 hour', {ServerId}, k.db, k.q, 1, t.typ, x.h + interval '10 minutes', x.h + interval '50 minutes',
       'select 1', t.runs, 2000, 5, x.h
FROM (SELECT timestamp '{Ts(start)}' + interval '5 hours' AS h) AS x
CROSS JOIN (VALUES ('db1'::text, 1::bigint), ('db1'::text, NULL::bigint), (NULL::text, 2::bigint)) AS k(db, q)
CROSS JOIN (VALUES ('Regular', 20), ('Aborted', 3)) AS t(typ, runs);"), ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var oneFloor = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSql, end, ct);
        var split = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.Equal(3, oneFloor.Count);
        Assert.Contains(oneFloor, row => row.StartsWith("db1|1|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Contains(oneFloor, row => row.StartsWith("db1|NULL|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Contains(oneFloor, row => row.StartsWith("NULL|2|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Equal(oneFloor, split);
    }

    /// <summary>The statement's rows exactly as the product binds it, stringified in the statement's own order.</summary>
    private static async Task<List<string>> RunAbortsAsync(NpgsqlConnection connection, string sql, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        DarlingMcpReadParameters.AddWindow(command, ServerId, end.AddHours(-24), end);
        DarlingMcpReadParameters.AddInt(command, 500);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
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

    /// <summary>The rows the statement's scans of the wide table's leaves fetched: each scan's returned rows plus the rows its filter dropped,
    /// times its loops, from <c>EXPLAIN (ANALYZE, FORMAT JSON)</c> with sequential scans off (a store far larger than this one is read through
    /// its btrees, and the small seed would otherwise read a leaf whole).</summary>
    private static async Task<double> WideRowsFetchedAsync(NpgsqlConnection connection, string sql, DateTime end, CancellationToken ct)
    {
        await ExecAsync(connection, "SET plan_cache_mode = force_custom_plan", ct);
        await ExecAsync(connection, "SET enable_seqscan = off", ct);
        await ExecAsync(connection, "PREPARE aborts_probe(integer, timestamp, timestamp, integer, text[]) AS " + sql, ct);
        try
        {
            var arguments = string.Create(CultureInfo.InvariantCulture, $"{ServerId}, '{Ts(end.AddHours(-24))}', '{Ts(end)}', 500, NULL");
            await using var command = new NpgsqlCommand($"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE aborts_probe({arguments})", connection) { CommandTimeout = 120 };
            var json = (string)(await command.ExecuteScalarAsync(ct))!;
            using var document = JsonDocument.Parse(json);
            double fetched = 0;
            void Walk(JsonElement node)
            {
                if (node.ValueKind == JsonValueKind.Object)
                {
                    if (node.TryGetProperty("Relation Name", out var relation)
                        && relation.GetString()!.StartsWith("query_store_interval_wide", StringComparison.Ordinal))
                    {
                        var rows = node.GetProperty("Actual Rows").GetDouble();
                        var removed = node.TryGetProperty("Rows Removed by Filter", out var filter) ? filter.GetDouble() : 0;
                        var rechecked = node.TryGetProperty("Rows Removed by Index Recheck", out var recheck) ? recheck.GetDouble() : 0;
                        fetched += (rows + removed + rechecked) * node.GetProperty("Actual Loops").GetDouble();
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
            return fetched;
        }
        finally
        {
            await ExecAsync(connection, "DEALLOCATE aborts_probe", ct);
            await ExecAsync(connection, "RESET enable_seqscan", ct);
        }
    }
}
