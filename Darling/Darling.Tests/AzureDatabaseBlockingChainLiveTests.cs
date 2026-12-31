/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: on Azure SQL Database each database numbers its own sessions, so the pair rows of two databases with the same session ids at
/// the same time are separate chains. On every other engine a chain can cross databases.
/// </summary>
[Collection("live-postgres")]
public sealed class AzureDatabaseBlockingChainLiveTests
{
    private const string ServerName = "darling-azure-blocking-chain-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Theory]
    [InlineData(5, 2, 1)]
    [InlineData(3, 1, 2)]
    public async Task OneSessionIdInTwoDatabases_LinksAChainOnlyWhereSessionIdsAreServerWide(int engineEdition, int chainCount, int depth)
    {
        await RunAsync(engineEdition, async (connection, postgres, at, ct) =>
        {
            await InsertAsync(connection, ct, report: false, at, "SalesDb", 90, 82, 5_000);
            await InsertAsync(connection, ct, report: false, at, "StockDb", 95, 90, 4_000);

            var context = Context(ct);
            var fact = Assert.Single(await new PgFactCollector(postgres).CollectFactsAsync(context), f => f.Key == "BLOCKING_CHAIN");
            Assert.Equal(depth, (int)fact.Metadata["worst_chain_depth"]);

            var chains = await DrillDownAsync(postgres, context);
            Assert.Equal(chainCount, chains.Length);
            Assert.All(chains, c => Assert.Equal(depth, c.GetProperty("depth").GetInt32()));
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSamePairInTwoDatabases_KeepsEachDatabasesOwnChainAndText(bool report)
    {
        await RunAsync(5, async (connection, postgres, at, ct) =>
        {
            await InsertAsync(connection, ct, report, at, "SalesDb", 90, 82, 5_000);
            await InsertAsync(connection, ct, report, at, "StockDb", 90, 82, 4_000);

            var levels = (await DrillDownAsync(postgres, Context(ct)))
                .Select(c => Assert.Single(c.GetProperty("levels").EnumerateArray()))
                .Select(l => (l.GetProperty("wait_time_ms").GetInt64(), l.GetProperty("blocked_sql").GetString()!, l.GetProperty("blocking_sql").GetString()!))
                .OrderBy(l => l.Item1)
                .ToArray();
            Assert.Equal(new[] { (4_000L, "SELECT 'StockDb'", "UPDATE StockDb"), (5_000L, "SELECT 'SalesDb'", "UPDATE SalesDb") }, levels);

            Assert.Equal("SalesDb", await ClickedDatabaseAsync(postgres, at, "SalesDb"));
            Assert.Equal("StockDb", await ClickedDatabaseAsync(postgres, at, "StockDb"));
            Assert.NotNull(await ClickedDatabaseAsync(postgres, at, null));
        });
    }

    /// <summary>The database of the one blocked session in the chain the web's Block chain action opens for a row.</summary>
    private static async Task<string?> ClickedDatabaseAsync(NpgsqlDataSource postgres, DateTime at, string? database)
    {
        var context = new DefaultHttpContext();
        context.Request.QueryString = new QueryString(
            "?server=" + ServerName + "&event_time=" + Uri.EscapeDataString(at.ToString("o")) + "&blocked_spid=90&blocked_ecid=0"
            + (database is null ? "" : "&database=" + database));
        using var doc = JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_block_chain"](context, postgres, null!));
        var victim = Assert.Single(doc.RootElement.GetProperty("chain").GetProperty("children").EnumerateArray());
        return victim.GetProperty("database_name").GetString();
    }

    private static async Task<JsonElement[]> DrillDownAsync(NpgsqlDataSource postgres, AnalysisContext context)
    {
        var finding = new AnalysisFinding { RootFactKey = "BLOCKING_CHAIN", StoryPath = "BLOCKING_CHAIN", PathKeys = ["BLOCKING_CHAIN"], Severity = 1.0 };
        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);
        Assert.NotNull(finding.DrillDown);
        return JsonSerializer.SerializeToElement(finding.DrillDown!["reconstructed_blocking_chains"]).EnumerateArray().ToArray();
    }

    private static AnalysisContext Context(CancellationToken ct)
    {
        var end = DarlingMcpTestData.Naive(DateTime.UtcNow).AddMinutes(1);
        return new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
        };
    }

    private static Task InsertAsync(
        NpgsqlConnection connection, CancellationToken ct, bool report, DateTime at, string database, int blocked, int blocking, long waitMs) =>
        DarlingMcpTestData.ExecAsync(connection, ct, $@"
INSERT INTO {(report ? "blocked_process_reports" : "dmv_blocking_snapshots")}
    ({(report ? "blocked_report_id" : "collection_id")}, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid,
     wait_time_ms, blocking_status, blocked_sql_text, blocking_sql_text, blocked_ecid, blocking_ecid, monitor_loop)
VALUES ($1, $2, $3, $4, $2, $5, $6, $7, $8, 'running', $9, $10, 0, 0, -5)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database, blocked, blocking, waitMs, $"SELECT '{database}'", $"UPDATE {database}");

    private static async Task RunAsync(int engineEdition, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking chain tests.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", ServerId, engineEdition);
            await body(connection, postgres, DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-30)), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM blocked_process_reports WHERE server_id = {ServerId}; DELETE FROM dmv_blocking_snapshots WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
