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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11775: the raw top-procedures statement ranks and builds the wide row in one pass. The seed is a small set of groups chosen for the
/// edges of that pass: a tie on the ranking decided by the group key, a tie on duration decided by CPU, a NULL schema and a NULL database, a group
/// kept by one HAVING arm and not the other, a group that holds only restart rows, two object types under one name, a database the excluded
/// list drops. The page is checked against the order the seed implies and against a second statement written another way (a window
/// function over the same rows), so a defect in either ordering or filtering shows as a difference.
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database.</para>
/// </summary>
public sealed class TopProceduresOnePassLiveTests
{
    private const int ServerId = -1177501;
    private const string ServerName = "a11775-top-procedures-one-pass";

    /// <summary>Each row is one honest collection of one group (a stored sample interval of 300) unless the interval is 0, a restart row.</summary>
    private sealed record Seed(string? Database, string? Schema, string Object, string Type, long Executions, long Cpu, long Elapsed, int Interval = 300);

    private static readonly Seed[] Rows =
    [
        new("Sales", "dbo", "usp_a", "P", 4, 250, 400),
        new("Sales", "dbo", "usp_a", "P", 6, 250, 500),
        new("Sales", "dbo", "usp_b", "P", 5, 500, 100),
        new("Sales", null, "usp_c", "P", 1, 500, 1),
        new(null, "dbo", "usp_d", "P", 1, 900, 1),
        new("App", "dbo", "usp_e", "P", 0, 400, 7),
        new("App", "dbo", "usp_f", "P", 3, 300, 0),
        new("App", "dbo", "usp_g", "P", 0, 9999, 0),
        new("App", "dbo", "usp_h", "P", 5, 9999, 5, 0),
        new("App", "dbo", "usp_i", "P", 2, 200, 50),
        new("App", "dbo", "usp_i", "FN", 2, 200, 50),
        new("Old", "dbo", "usp_z", "P", 1, 8000, 1),
    ];

    private static async Task<List<(string Object, string Type, long Cpu, long Executions, long Elapsed)>> ReadAsync(
        ScratchPostgres scratch, DateTime start, DateTime end, int top, TopRanking ranking, DatabaseFilter databases, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, top, databases, ranking, ct);
        Assert.Equal(RetentionTier.Raw, result.Tier);
        Assert.False(result.ServedByHourlyMid);
        return result.Rows.Select(r => (r.ObjectName, r.ObjectType, r.TotalCpuUs, r.TotalExecutions, r.TotalElapsedUs)).ToList();
    }

    /// <summary>The same page from a second statement: the groups numbered by a window function, the page cut by the number.</summary>
    private static async Task<List<(string Object, string Type, long Cpu, long Executions, long Elapsed)>> OracleAsync(
        NpgsqlConnection connection, DateTime start, DateTime end, int top, string rankColumn, string[] excluded, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"""
            SELECT object_name, object_type, cpu, execs, elapsed
            FROM (
                SELECT object_name, object_type, SUM(delta_worker_time)::bigint AS cpu, SUM(delta_execution_count)::bigint AS execs,
                       SUM(delta_elapsed_time)::bigint AS elapsed,
                       row_number() OVER (ORDER BY SUM({rankColumn}) DESC NULLS LAST, SUM(delta_worker_time) DESC NULLS LAST,
                                                   database_name, schema_name, object_name, object_type) AS rn
                FROM collect.procedure_stats
                WHERE server_id = {ServerId} AND collection_time > $1 AND collection_time <= $2 AND sample_interval_seconds IS DISTINCT FROM 0
                AND   (database_name IS NULL OR database_name <> ALL($3))
                GROUP BY database_name, schema_name, object_name, object_type
                HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
            ) AS g
            WHERE rn <= $4
            ORDER BY rn
            """, connection);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, excluded);
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, top);
        var page = new List<(string, string, long, long, long)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            page.Add((reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4)));
        }

        return page;
    }

    private static async Task WithSeededStoreAsync(Func<ScratchPostgres, NpgsqlConnection, DateTime, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live top procedures one-pass tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var end = LiveClock.AnchoredEndNotAfterNow();
        var start = end.AddHours(-6);
        for (var i = 0; i < Rows.Length; i++)
        {
            var row = Rows[i];
            await using var insert = new NpgsqlCommand($"""
                INSERT INTO collect.procedure_stats
                    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                     delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds)
                VALUES ({ServerId}::bigint * 1000 + $1, $2, {ServerId}, '{ServerName}', $3, $4, $5, $6, $7, $8, $9, $10, $2, $11)
                """, connection);
            insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, (long)i);
            insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end.AddHours(-1).AddMinutes(i));
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Database ?? DBNull.Value });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Schema ?? DBNull.Value });
            insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Object);
            insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Type);
            insert.Parameters.AddWithValue(NpgsqlDbType.Text, "0x" + row.Object);
            insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Executions);
            insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Cpu);
            insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Elapsed);
            insert.Parameters.AddWithValue(NpgsqlDbType.Integer, row.Interval);
            await insert.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, start, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task Cpu_OrdersTiesByTheGroupKey_NullsLast_AndDropsWhatHavingDrops() =>
        WithSeededStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var page = await ReadAsync(scratch, start, end, 50, TopRanking.Cpu, DatabaseFilter.All, ct);

            /* usp_z has the most CPU. The three groups at 500 order by database, schema and name, so the NULL schema is last of them. usp_g (no
               executions, no elapsed) and usp_h (restart rows only) are not groups. The two usp_i types tie and order by type. */
            Assert.Equal(
                ["usp_z", "usp_d", "usp_a", "usp_b", "usp_c", "usp_e", "usp_f", "usp_i", "usp_i"],
                page.Select(p => p.Object).ToArray());
            Assert.Equal(["FN", "P"], page.Where(p => p.Object == "usp_i").Select(p => p.Type.Trim()).ToArray());

            var a = page.Single(p => p.Object == "usp_a");
            Assert.Equal((500L, 10L, 900L), (a.Cpu, a.Executions, a.Elapsed));

            Assert.Equal(await OracleAsync(connection, start, end, 50, "delta_worker_time", [], ct), page);
        });

    [Fact]
    public Task Duration_BreaksATieOnCpu_AndTheExcludedListLeavesADatabaseOut() =>
        WithSeededStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var excluding = DatabaseFilter.Excluding(["Old"]);
            var page = await ReadAsync(scratch, start, end, 50, TopRanking.Duration, excluding, ct);

            /* usp_d and usp_c tie on one elapsed microsecond and the higher CPU goes first. The database with no name stays under an exclusion. */
            Assert.Equal(
                ["usp_a", "usp_b", "usp_i", "usp_i", "usp_e", "usp_d", "usp_c", "usp_f"],
                page.Select(p => p.Object).ToArray());
            Assert.DoesNotContain("usp_z", page.Select(p => p.Object));

            Assert.Equal(await OracleAsync(connection, start, end, 50, "delta_elapsed_time", ["Old"], ct), page);
        });

    [Fact]
    public Task Executions_AndAPageSmallerThanTheGroupCount_CutTheSameOrder() =>
        WithSeededStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var page = await ReadAsync(scratch, start, end, 3, TopRanking.Executions, DatabaseFilter.All, ct);
            Assert.Equal(["usp_a", "usp_b", "usp_f"], page.Select(p => p.Object).ToArray());
            Assert.Equal(await OracleAsync(connection, start, end, 3, "delta_execution_count", [], ct), page);
        });

    [Fact]
    public Task APageLargerThanTheGroupCount_ReturnsEachGroupOnce() =>
        WithSeededStoreAsync(async (scratch, connection, start, end, ct) =>
        {
            var page = await ReadAsync(scratch, start, end, 500, TopRanking.Cpu, DatabaseFilter.All, ct);
            Assert.Equal(9, page.Count);
            Assert.Equal(9, page.Select(p => p.Object + "|" + p.Type).Distinct().Count());
        });
}
