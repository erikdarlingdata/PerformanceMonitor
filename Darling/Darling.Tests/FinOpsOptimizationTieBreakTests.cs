/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// The Optimization tab's most-expensive-queries read takes a top N by total CPU. Statements that tie on the total must
/// not be cut by the engine's whim, so the order ends with every grouping key.
/// </summary>
public sealed class FinOpsOptimizationTieBreakTests
{
    private const string ServerName = "darling-finops-opt-tiebreak-a";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public void DarlingStatement_EndsItsOrderWithEveryGroupingKey()
    {
        var sql = DarlingFinOpsOptimizationReader.ExpensiveQueriesSql;
        /* #6803: the cut sits in the statement's top CTE, over the resolved text, and the final order repeats the keys. */
        Assert.Contains("GROUP BY\n        database_name,\n        sql_handle,\n        query_text\n    HAVING SUM(cpu) > 0\n    ORDER BY SUM(cpu) DESC, database_name, sql_handle, query_text\n    LIMIT $3",
            sql.ReplaceLineEndings("\n"), StringComparison.Ordinal);
        Assert.EndsWith("ORDER BY t.cpu DESC, t.database_name, t.sql_handle, t.query_text", sql.ReplaceLineEndings("\n"), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TiedStatements_AtTheCut_SurviveInKeyOrder()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live tie-break test.");
        var ct = TestContext.Current.CancellationToken;
        {
            await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            await using (var c = new NpgsqlConnection(scratch.ConnectionString))
            {
                await c.OpenAsync(ct);
                await PgMigrations.MigrateAsync(c, ct);
                await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);

                /* Fixed anchor, never the wall clock. Ten statements tie on total CPU; their key order (database, then
                   handle) differs from their insert order, so a heap-order cut cannot pass by luck. */
                var at = new DateTime(2026, 1, 15, 12, 0, 0, DateTimeKind.Unspecified);
                foreach (var (db, handle) in new[]
                         {
                             ("dbD", "0xH4"), ("dbC", "0xH3"), ("dbH", "0xH8"), ("dbB", "0xH2"),
                             ("dbG", "0xH7"), ("dbA", "0xH9"), ("dbF", "0xH6"), ("dbA", "0xH1"),
                             ("dbE", "0xH5"), ("dbB", "0xH1"),
                         })
                    await Query(c, ct, at, db, handle, "SELECT " + handle);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = new DateTime(2026, 1, 15, 0, 0, 0, DateTimeKind.Utc);
            var rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerId, cutoff, 2, 60, ct);

            Assert.Equal(
                new[] { ("dbA", "SELECT 0xH1"), ("dbA", "SELECT 0xH9") },
                rows.Select(r => (r.DatabaseName, r.FullQueryText)).ToArray());
        }
    }

    [Fact]
    public async Task ASampleWithNoCpu_KeepsItsExecutionsAndReads_AndAStatementWithNoCpuStaysOut()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live zero-CPU sample test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var at = new DateTime(2026, 1, 15, 12, 0, 0, DateTimeKind.Unspecified);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
            await Query(c, ct, at, "dbA", "0xH1", "SELECT 1");
            await Query(c, ct, at.AddMinutes(1), "dbA", "0xH1", "SELECT 1", cpuUs: 0);
            await Query(c, ct, at, "dbB", "0xH2", "SELECT 2", cpuUs: 0);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var row = Assert.Single(await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerId, at.AddHours(-12), 5, 60, ct));

        Assert.Equal(("dbA", 5000L, 8L, 200L, 625m), (row.DatabaseName, row.TotalCpuMs, row.Executions, row.TotalReads, row.AvgCpuMsPerExec));
    }

    private static Task Query(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, string handle, string text, long cpuUs = 5_000_000L) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                query_text, delta_worker_time, delta_execution_count, delta_logical_reads, sample_interval_seconds)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, "0xQ" + handle, handle, text, cpuUs, 4L, 100L, 60);
}
