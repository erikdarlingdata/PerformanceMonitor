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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10177: the detail statement of the Top Procedures grid's rollup route reads the 50 winners' raw rows and no others. Tenant databases
/// share procedure names, and the winners take a name in one database and not in the others. A statement that matched the winners'
/// databases and their names as two independent arrays reads each winner's name in every winner database (a cross product), so it reads rows
/// no winner owns. The test runs the statement under EXPLAIN ANALYZE and adds up the rows its table scans read (the rows they returned and
/// the rows a filter or recheck threw away): that must equal the winners' own raw rows in the window. A plan shape is never asserted, only the
/// rows read, so any plan that reads exactly the winners' rows passes.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcedureStatsRankedWinnersDetailLiveTests
{
    internal const int ServerId = -101772;
    internal const string ServerName = "proc-detail-shared-names";

    /// <summary>The window's end: a fixed point inside one chunk (#5608), so the plan's chunk layout does not move with the hour the test runs.</summary>
    internal static readonly DateTime Hour = DateTime.SpecifyKind(LiveClock.AnchoredEnd(), DateTimeKind.Unspecified);

    internal const int Databases = 4;
    internal const int Names = 60;
    internal const int Winners = 8;
    internal const int Hours = 12;

    [Fact]
    public Task DetailStatement_ReadsOnlyTheWinnersRows_WhenDatabasesShareProcedureNames() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedAsync(connection, Databases, Names, Hours, ct);

            var (databaseKeys, schemaKeys, objectKeys) = WinnerKeys(Winners, Databases);
            Assert.Contains(schemaKeys, schema => schema is null);
            Assert.Contains(schemaKeys, schema => schema is "");
            Assert.Contains(schemaKeys, schema => schema is "dbo");

            var (sql, parameters) = ViewerDataService.BuildRankedWinnersDetail(databaseKeys, schemaKeys, objectKeys);
            var read = await ReadDetailAsync(connection, sql, parameters, databaseKeys, schemaKeys, objectKeys, ct);

            Assert.Equal(Winners, read.Rows.Count);
            Assert.All(read.Rows, row => Assert.Equal((long)Hours * 12, row.TotalExecutions));
            Assert.Equal(read.WinnerRows, read.RowsRead);
        });

    /// <summary>#14024: over a compressed chunk the detail statement opens only the batches that can hold the winners.</summary>
    [Fact]
    public Task DetailStatement_OpensOnlyTheWinnersBatches_InACompressedChunk() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedAsync(connection, databases: 1, names: 300, Hours, ct);
            await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
            await using (var compress = new NpgsqlCommand("SELECT compress_chunk(c) FROM show_chunks('collect.procedure_stats') AS c", connection))
            {
                await compress.ExecuteNonQueryAsync(ct);
            }

            List<string?> databaseKeys = ["Db0"], schemaKeys = [SchemaOf(100)], objectKeys = ["usp_100"];
            var (sql, parameters) = ViewerDataService.BuildRankedWinnersDetail(databaseKeys, schemaKeys, objectKeys);
            var read = await ReadDetailAsync(connection, sql, parameters, databaseKeys, schemaKeys, objectKeys, ct);

            Assert.Equal((long)Hours * 12, Assert.Single(read.Rows).TotalExecutions);
            var scans = TopProceduresMidSeekNullKeyLiveTests.ColumnarScans(read.Plan).ToList();
            Assert.NotEmpty(scans);
            Assert.InRange(scans.Sum(s => s.Batches), 1, 4);
        });

    /// <summary>The winners: name n (1 to <paramref name="count"/>) won in database n % <paramref name="databases"/> only. Names 7, 14, ... have a NULL
    /// schema, names 1, 8, ... an empty one, and the rest "dbo" (see <see cref="SeedAsync"/>).</summary>
    internal static (List<string?> Databases, List<string?> Schemas, List<string?> Objects) WinnerKeys(int count, int databases)
    {
        var keys = Enumerable.Range(1, count).ToList();
        return ([.. keys.Select(n => "Db" + (n % databases))], [.. keys.Select(SchemaOf)], [.. keys.Select(n => "usp_" + n)]);
    }

    internal static string? SchemaOf(int n) => n % 7 == 0 ? null : n % 7 == 1 ? "" : "dbo";

    internal static DateTime WindowStart => Hour.AddHours(-Hours - 1);

    /// <summary>
    /// Runs <paramref name="sql"/> as the grid does (server and window first, then the statement's own parameters) once to read its rows, and once
    /// under EXPLAIN (ANALYZE, FORMAT JSON) to add up what its table scans read: every scan node that names a table, except a bitmap index scan
    /// (which reads index entries, not rows) and a custom scan (a hypertable's ChunkAppend, which passes up the rows its chunk scans read), counted as the rows it returned plus the rows it threw away, times its loops. The winners' own raw rows
    /// are counted separately, straight from the table.
    /// </summary>
    internal static async Task<(List<ViewerProcedureStatsRow> Rows, long RowsRead, long WinnerRows, JsonElement Plan)> ReadDetailAsync(
        NpgsqlConnection connection, string sql, List<NpgsqlParameter> parameters,
        List<string?> databaseKeys, List<string?> schemaKeys, List<string?> objectKeys, CancellationToken ct)
    {
        var rows = new List<ViewerProcedureStatsRow>();
        await using (var command = new NpgsqlCommand(sql, connection))
        {
            ViewerDataService.AddServerWindowParameters(command, ServerId, WindowStart, Hour);
            foreach (var parameter in parameters)
            {
                command.Parameters.Add(parameter);
            }

            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(ViewerDataService.RawProcedureRow(reader));
            }
        }

        /* A parameter object belongs to one command, so the EXPLAIN command takes copies. */
        string planJson;
        await using (var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection))
        {
            ViewerDataService.AddServerWindowParameters(explain, ServerId, WindowStart, Hour);
            foreach (var parameter in CloneParameters(parameters))
            {
                explain.Parameters.Add(parameter);
            }

            planJson = (string)(await explain.ExecuteScalarAsync(ct))!;
        }

        long winnerRows;
        await using (var count = new NpgsqlCommand(@"
SELECT COUNT(*)
FROM collect.procedure_stats AS p
JOIN unnest($4::text[], $5::text[], $6::text[]) AS w(d, s, o)
  ON p.database_name = w.d AND p.schema_name IS NOT DISTINCT FROM w.s AND p.object_name = w.o
WHERE p.server_id = $1 AND p.collection_time > $2 AND p.collection_time <= $3", connection))
        {
            ViewerDataService.AddServerWindowParameters(count, ServerId, WindowStart, Hour);
            count.Parameters.Add(TextArray(databaseKeys));
            count.Parameters.Add(TextArray(schemaKeys));
            count.Parameters.Add(TextArray(objectKeys));
            winnerRows = (long)(await count.ExecuteScalarAsync(ct))!;
        }

        var plan = JsonDocument.Parse(planJson).RootElement[0].GetProperty("Plan").Clone();
        return (rows, RowsReadByScans(plan), winnerRows, plan);
    }

    private static List<NpgsqlParameter> CloneParameters(List<NpgsqlParameter> parameters) =>
        [.. parameters.Select(p => new NpgsqlParameter { NpgsqlDbType = p.NpgsqlDbType, Value = p.Value })];

    private static NpgsqlParameter TextArray(List<string?> values) =>
        new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = values.ToArray() };

    /// <summary>The rows the table scans of <paramref name="node"/> and everything under it read.</summary>
    internal static long RowsReadByScans(JsonElement node)
    {
        double total = 0;
        if (node.TryGetProperty("Relation Name", out _) && node.GetProperty("Node Type").GetString() is not ("Bitmap Index Scan" or "Custom Scan"))
        {
            var loops = node.GetProperty("Actual Loops").GetDouble();
            var read = node.GetProperty("Actual Rows").GetDouble();
            foreach (var removed in new[] { "Rows Removed by Filter", "Rows Removed by Index Recheck" })
            {
                if (node.TryGetProperty(removed, out var value))
                {
                    read += value.GetDouble();
                }
            }

            total += read * loops;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                total += RowsReadByScans(child);
            }
        }

        return (long)Math.Round(total);
    }

    /// <summary>
    /// Databases Db0 to Db(n-1), each with the same <paramref name="names"/> procedures usp_1 to usp_n, sampled every five minutes for
    /// <paramref name="hours"/> hours before the window's end, in random order within a sample so a procedure's rows are scattered over the pages. Every row has one execution. A procedure's schema depends on its number: NULL for
    /// multiples of 7, empty for 1 more than a multiple, "dbo" otherwise.
    /// </summary>
    internal static async Task SeedAsync(NpgsqlConnection connection, int databases, int names, int hours, CancellationToken ct)
    {
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'Db' || d,
       CASE WHEN n % 7 = 0 THEN NULL WHEN n % 7 = 1 THEN '' ELSE 'dbo' END, 'usp_' || n, 'P ',
       '0x' || lpad(to_hex(n), 40, '0'), 1, 100, 1000 * n + d, 300
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t,
     generate_series(0, {databases - 1}) AS d, generate_series(1, {names}) AS n
ORDER BY t, random()", connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-hours));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddMinutes(-5));
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var analyze = new NpgsqlCommand("ANALYZE collect.procedure_stats", connection);
        await analyze.ExecuteNonQueryAsync(ct);
    }

    internal static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Procedures detail statement test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Procedures detail statement test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using (var index = new NpgsqlCommand(ProcedureStatsNameIndex.CreateSql, connection))
        {
            await index.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
