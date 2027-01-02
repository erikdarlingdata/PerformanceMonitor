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
    public async Task TiedStatements_OfOneHandle_SurviveInTextOrder()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live tie-break test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var at = new DateTime(2026, 1, 15, 12, 0, 0, DateTimeKind.Unspecified);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
            foreach (var n in new[] { 7, 3, 9, 1, 5, 8, 2, 6, 4 })
            {
                await Query(c, ct, at, "dbA", "0xH1", "SELECT " + n);
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerId, at.AddHours(-12), 4, 60, ct);

        Assert.Equal(new[] { "SELECT 1", "SELECT 2", "SELECT 3", "SELECT 4" }, rows.Select(r => r.FullQueryText));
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

    /// <summary>
    /// #13812: WAITFOR shells take no place in the list, the next statements fill it, one with no text keeps its rank, and the shells' CPU stays in
    /// the window's. Read from raw rows first, then from the hourly rollup.
    /// </summary>
    [Fact]
    public Task WaitforShells_TakeNoPlace_AndTheirCpuStaysInTheWindow() =>
        QueryStatsComparisonRollupLiveTests.WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = LiveClock.NowNotAfterReal();
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            (string Handle, string? Text, long CpuUs)[] statements =
            [
                ("0xW1", "WaitFor Delay '00:00:01'", 9_000_000), ("0xW2", "WAITFOR DELAY '00:00:02'", 8_000_000), ("0xNOTEXT", null, 7_000_000),
                ("0xW3", "waitfor delay '00:00:03'", 6_000_000), ("0xA", "SELECT a", 5_000_000), ("0xB", "SELECT b", 4_000_000), ("0xC", "SELECT c", 3_000_000),
            ];
            for (var h = 1; h <= 7; h++)
            {
                foreach (var (handle, text, cpuUs) in statements)
                {
                    await Query(connection, ct, hour.AddHours(-h).AddMinutes(5), "dbA", handle, text, cpuUs);
                }
            }

            /* The rows of the last four whole hours are in the window. */
            var cutoff = hour.AddHours(-5).AddMinutes(10);
            async Task AssertFilledAsync(bool fromRollup)
            {
                await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
                Assert.Equal(fromRollup, await DarlingFinOpsOptimizationReader.ResolveExpensiveQueriesRouteAsync(dataSource, cutoff, 60, ct) is not null);
                var rows = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(dataSource, ServerId, cutoff, 3, 60, ct);
                Assert.Equal([("", 28_000L), ("SELECT a", 20_000L), ("SELECT b", 16_000L)], rows.Select(r => (r.FullQueryText, r.TotalCpuMs)));
                Assert.All(rows, r => Assert.Equal(168_000m, r.WindowCpuMs));
            }

            await AssertFilledAsync(fromRollup: false);
            await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE INDEX IF NOT EXISTS idx_query_stats_server_hash_time ON collect.query_stats (server_id, query_hash, collection_time DESC)");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", hour.AddHours(-10), hour);
            await AssertFilledAsync(fromRollup: true);
        });

    private static Task Query(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, string handle, string? text, long cpuUs = 5_000_000L) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                query_text, delta_worker_time, delta_execution_count, delta_logical_reads, sample_interval_seconds)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, "0xQ" + handle, handle, text, cpuUs, 4L, 100L, 60);
}
