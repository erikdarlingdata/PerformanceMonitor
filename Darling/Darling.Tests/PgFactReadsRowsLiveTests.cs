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
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>The raw rows of two analysis reads, where a later step would hide a lost filter.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so the class is left
   out of [Collection("live-postgres")] deliberately. */
public sealed class PgFactReadsRowsLiveTests
{
    private const int ServerId = 14684;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A pair without a blocker, or with session 0 as its blocker, would become a chain's false root.</summary>
    [Fact]
    public async Task ThePairReads_SkipAMissingBlocker_AndKeepTheNewest5000Pairs() => await OnAStoreAsync(async (connection, ct) =>
    {
        foreach (var (table, id, sql) in new[]
        {
            ("blocked_process_reports", "blocked_report_id", PgFactCollector.BlockingChainSql),
            ("dmv_blocking_snapshots", "collection_id", PgBlockingPairRowQuery.DmvSnapshotNotMonitorOnlySql),
        })
        {
            /* Pair n is n seconds into the window. The two newest have no blocker. */
            await ExecAsync(connection, $"""
                INSERT INTO collect.{table} ({id}, collection_time, server_id, server_name, event_time, wait_time_ms, blocked_spid, blocking_spid, monitor_loop, contentious_object)
                SELECT 814673000 + g, $2 + g * interval '1 second', $1, 'pm14673', $2 + g * interval '1 second', 12000, 1000 + g,
                    CASE g WHEN 5003 THEN 0 WHEN 5004 THEN NULL ELSE 61 END, g, 'object ' || g
                FROM generate_series(1, 5004) AS g
                """, ct, ServerId, Start);

            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Start.AddHours(2));
            if (table == "blocked_process_reports")
            {
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Start);
            }

            var rows = new List<(int Blocked, int Loop, string Object)>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add((Convert.ToInt32(reader["blocked_spid"]), Convert.ToInt32(reader["monitor_loop"]), (string)reader["contentious_object"]));
            }

            Assert.Equal(Enumerable.Range(3, 5000).Reverse().Select(g => (1000 + g, g, "object " + g)), rows);
        }
    });

    /// <summary>The collection time bound lets TimescaleDB skip chunks. A real row never fails it alone, so query 2 is one no collector writes.</summary>
    [Fact]
    public async Task ThePlanRegressionRead_IsBoundedOnTheCollectionTime_AndOnTheLastRun() => await OnAStoreAsync(async (connection, ct) =>
    {
        /* Each query's cheap plan ran on day 8 of the comparison's 14, and its plan of ten times the cost on day 15, after them. Query 3's cheap plan ran before the window. */
        await ExecAsync(connection, """
            INSERT INTO collect.query_store_stats (collection_id, server_id, server_name, database_name, execution_type_desc, query_id, plan_id, query_plan_hash, runtime_stats_interval_id,
                first_execution_time, last_execution_time, collection_time, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount)
            SELECT 814673000 + q * 10 + p, $1, 'pm14673', 'appdb', 'Regular', q, q * 10 + p, 'H' || q || p, p,
                ran - interval '30 minutes', ran, CASE q WHEN 2 THEN $2 - interval '2 days' ELSE $2 + (7 * p + 1.5) * interval '1 day' END, 100000, 10000 * (9 * p - 8), 10000 * (9 * p - 8), 5
            FROM generate_series(1, 3) AS q
            CROSS JOIN generate_series(1, 2) AS p
            CROSS JOIN LATERAL (SELECT $2 + CASE WHEN q = 3 AND p = 1 THEN -5 ELSE 7 * p + 1.5 END * interval '1 day' AS ran) AS r
            """, ct, ServerId, Start);

        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Start.AddDays(-1));
        var queries = new List<long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            queries.Add(Convert.ToInt64(reader.GetValue(0)));
        }

        Assert.Equal(new[] { 1L }, queries);
    });

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live analysis reads.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await body(connection, ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, int serverId, DateTime at)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        await command.ExecuteNonQueryAsync(ct);
    }
}
