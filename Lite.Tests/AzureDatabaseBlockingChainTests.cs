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
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13667: on Azure SQL Database each database numbers its own sessions, so the pair rows of two databases with the same session ids at
/// the same time are separate chains. On every other engine a chain can cross databases.
/// </summary>
public class AzureDatabaseBlockingChainTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = -13667_41;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = -1;

    public AzureDatabaseBlockingChainTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static DateTime Now => DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

    [Theory]
    [InlineData(5, 2, 1)]
    [InlineData(3, 1, 2)]
    public async Task OneSessionIdInTwoDatabases_LinksAChainOnlyWhereSessionIdsAreServerWide(int engineEdition, int chainCount, int depth)
    {
        await SeedEditionAsync(engineEdition);
        var at = Now.AddMinutes(-30);
        await InsertAsync(report: false, at, "SalesDb", 90, 82, 5_000);
        await InsertAsync(report: false, at, "StockDb", 95, 90, 4_000);

        var fact = Assert.Single(await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context()), f => f.Key == "BLOCKING_CHAIN");
        Assert.Equal(depth, (int)fact.Metadata["worst_chain_depth"]);

        var chains = await DrillDownAsync();
        Assert.Equal(chainCount, chains.Length);
        Assert.All(chains, c => Assert.Equal(depth, c.GetProperty("depth").GetInt32()));

        /* The Block Chain window's own read. */
        var rows = await new LocalDataService(_duckDb).GetBlockingPairRowsAsync(ServerId, at.AddMinutes(-5), at.AddMinutes(5));
        Assert.Equal(chainCount, BlockingChainReconstructor.Reconstruct(
            rows, maxDepth: 50, maxPairs: 5000, stepBudget: 100_000, scopeByMonitorLoop: true).Chains.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSamePairInTwoDatabases_KeepsEachDatabasesOwnText(bool report)
    {
        await SeedEditionAsync(5);
        var at = Now.AddMinutes(-30);
        await InsertAsync(report, at, "SalesDb", 90, 82, 5_000);
        await InsertAsync(report, at, "StockDb", 90, 82, 4_000);

        var levels = (await DrillDownAsync())
            .Select(c => Assert.Single(c.GetProperty("levels").EnumerateArray()))
            .Select(l => (l.GetProperty("wait_time_ms").GetInt64(), l.GetProperty("blocked_sql").GetString()!, l.GetProperty("blocking_sql").GetString()!))
            .OrderBy(l => l.Item1)
            .ToArray();
        Assert.Equal(new[] { (4_000L, "SELECT 'StockDb'", "UPDATE StockDb"), (5_000L, "SELECT 'SalesDb'", "UPDATE SalesDb") }, levels);
    }

    private async Task<JsonElement[]> DrillDownAsync()
    {
        var finding = new AnalysisFinding { RootFactKey = "BLOCKING_CHAIN", StoryPath = "BLOCKING_CHAIN", PathKeys = ["BLOCKING_CHAIN"], Severity = 1.0 };
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync([finding], Context());
        Assert.NotNull(finding.DrillDown);
        return JsonSerializer.SerializeToElement(finding.DrillDown!["reconstructed_blocking_chains"]).EnumerateArray().ToArray();
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = "TestServer",
        TimeRangeStart = Now.AddHours(-4),
        TimeRangeEnd = Now.AddMinutes(1),
    };

    private Task SeedEditionAsync(int engineEdition) => ExecAsync(@"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes)
VALUES ($1, $2, $3, 'TestServer', 'E', '16.0.1000.6', 'RTM', $4, 0)", _nextId--, Now.AddHours(-1), ServerId, engineEdition);

    private Task InsertAsync(bool report, DateTime at, string database, int blocked, int blocking, long waitMs) => ExecAsync($@"
INSERT INTO {(report ? "blocked_process_reports" : "dmv_blocking_snapshots")}
    ({(report ? "blocked_report_id" : "collection_id")}, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid,
     wait_time_ms, blocking_status, blocked_sql_text, blocking_sql_text, blocked_ecid, blocking_ecid, monitor_loop)
VALUES ($1, $2, $3, 'TestServer', $2, $4, $5, $6, $7, 'running', $8, $9, 0, 0, -5)",
        _nextId--, at, ServerId, database, blocked, blocking, waitMs, $"SELECT '{database}'", $"UPDATE {database}");

    private async Task ExecAsync(string sql, params object[] args)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var arg in args)
            cmd.Parameters.Add(new DuckDBParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }
}
