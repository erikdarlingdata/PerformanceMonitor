/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11919: analyze_query_store_plan reports the query hash the collected Query Store row holds, never the hash the plan XML carries.
/// One plan of the query has XML whose QueryHash is its own QueryPlanHash, and the other two carry the true query hash: all three
/// answer the collected one. A plan whose rows hold no hash answers null, whatever the XML says.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStorePlanQueryHashLiveTests
{
    private const string ServerName = "darling-qs-hash-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "HashPlanDb";
    private const string QueryHash = "0x00000000000000A1";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Plan(string queryHash, string planHash) =>
        "<?xml version=\"1.0\" encoding=\"utf-16\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        $"<StmtSimple StatementText=\"SELECT {planHash}\" StatementId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\" StatementEstRows=\"1\" QueryHash=\"{queryHash}\" QueryPlanHash=\"{planHash}\">" +
        "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Index Seek\" LogicalOp=\"Index Seek\" EstimateRows=\"1\" EstimateIO=\"0.1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"1\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList />" +
        "<IndexScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues />" +
        "<Object Database=\"[HashPlanDb]\" Schema=\"[dbo]\" Table=\"[t]\" Index=\"[PK_t]\" IndexKind=\"Clustered\" Storage=\"RowStore\" /></IndexScan></RelOp>" +
        "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    /* Query 1: three plans. Plan 11's XML carries its plan hash as its query hash, the fault. */
    private static readonly string Plan11 = Plan("0x00000000000000B1", "0x00000000000000B1");
    private static readonly string Plan12 = Plan(QueryHash, "0x00000000000000B2");
    private static readonly string Plan13 = Plan(QueryHash, "0x00000000000000B3");

    /* Query 2: its rows hold no hash. The XML carries a hash that differs from the plan hash, which must not be reported either. */
    private static readonly string Plan21 = Plan("0x00000000000000C9", "0x00000000000000C1");

    /* Queries 3 and 4: the read of the collected hash is time-bounded (#11919). Query 3's only hash sits beyond the bound, query 4's in the
       older tier of it. */
    private static readonly string Plan31 = Plan("0x00000000000000D9", "0x00000000000000D1");
    private static readonly string Plan41 = Plan("0x00000000000000E9", "0x00000000000000E1");

    /// <summary>The newest row of a plan is always inside the bound, so a test row's age is measured back from now.</summary>
    private static DateTime Ago(TimeSpan age) =>
        DateTime.SpecifyKind(DateTime.UtcNow - age, DateTimeKind.Unspecified);

    [Fact]
    public async Task EveryPlanOfOneQuery_ReportsTheCollectedQueryHash_AndARowWithNoneReportsNull_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live query-store query-hash test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            var t0 = Ago(TimeSpan.FromHours(1));
            await RegisterServerAsync(connection, ct);

            foreach (var (planId, plan) in new[] { (11L, Plan11), (12L, Plan12), (13L, Plan13) })
            {
                await InsertFactAsync(connection, t0, queryId: 1, planId, QueryHash, ct);
                await InsertDimAsync(connection, plan, ct);
                await InsertMapAsync(connection, planId, plan, ct);
            }

            await InsertFactAsync(connection, t0, queryId: 2, planId: 21, queryHash: null, ct);
            await InsertDimAsync(connection, Plan21, ct);
            await InsertMapAsync(connection, 21, Plan21, ct);

            var hashes = new string?[3];
            var planHashes = new string?[3];
            var ids = new long[] { 11, 12, 13 };
            for (var i = 0; i < ids.Length; i++)
            {
                using var doc = JsonDocument.Parse(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, 1, ServerName, ids[i], cancellationToken: ct));
                var statement = doc.RootElement.GetProperty("statements")[0];
                hashes[i] = statement.GetProperty("query_hash").GetString();
                planHashes[i] = statement.GetProperty("query_plan_hash").GetString();
            }

            Assert.All(hashes, h => Assert.Equal(QueryHash, h));
            Assert.Equal(3, new System.Collections.Generic.HashSet<string?>(planHashes).Count);

            using var noHash = JsonDocument.Parse(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, 2, ServerName, 21, cancellationToken: ct));
            var noHashStatement = noHash.RootElement.GetProperty("statements")[0];
            Assert.Equal(JsonValueKind.Null, noHashStatement.GetProperty("query_hash").ValueKind);
            Assert.Equal("0x00000000000000C1", noHashStatement.GetProperty("query_plan_hash").GetString());
        }
        finally
        {
            await DeleteAsync(connection, ct);
        }
    }

    [Fact]
    public async Task AHashOnlyBeyondTheBoundReadsNull_AHashInTheOlderTierIsFound_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live query-store query-hash test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            await RegisterServerAsync(connection, ct);
            var lookback = TimeSpan.FromDays(DarlingStoredPlanReader.UnpinnedLookbackDays);

            /* Query 3: a hash on a row older than the bound, and a newer row with none. The unbounded read would find the old hash. */
            await InsertFactAsync(connection, Ago(lookback + TimeSpan.FromDays(3)), queryId: 3, planId: 31, QueryHash, ct);
            await InsertFactAsync(connection, Ago(TimeSpan.FromHours(1)), queryId: 3, planId: 31, queryHash: null, ct);
            await InsertDimAsync(connection, Plan31, ct);
            await InsertMapAsync(connection, 31, Plan31, ct);

            /* Query 4: the hash is older than the newest slice and inside the lookback, with a newer row that has none. */
            await InsertFactAsync(connection, Ago(TimeSpan.FromDays(3)), queryId: 4, planId: 41, QueryHash, ct);
            await InsertFactAsync(connection, Ago(TimeSpan.FromHours(1)), queryId: 4, planId: 41, queryHash: null, ct);
            await InsertDimAsync(connection, Plan41, ct);
            await InsertMapAsync(connection, 41, Plan41, ct);

            Assert.Null(await DarlingStoredPlanReader.ReadQueryStoreQueryHashAsync(postgres, ServerId, Db, 3, 31, cancellationToken: ct));
            Assert.Equal(QueryHash, await DarlingStoredPlanReader.ReadQueryStoreQueryHashAsync(postgres, ServerId, Db, 4, 41, cancellationToken: ct));

            using var beyond = JsonDocument.Parse(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, 3, ServerName, 31, cancellationToken: ct));
            var beyondStatement = beyond.RootElement.GetProperty("statements")[0];
            Assert.Equal(JsonValueKind.Null, beyondStatement.GetProperty("query_hash").ValueKind);
            Assert.Equal("0x00000000000000D1", beyondStatement.GetProperty("query_plan_hash").GetString());
        }
        finally
        {
            await DeleteAsync(connection, ct);
        }
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using (var cleanup = new NpgsqlCommand(
            $"DELETE FROM query_store_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM collect.query_store_plan_map WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection))
        {
            await cleanup.ExecuteNonQueryAsync(ct);
        }

        foreach (var plan in new[] { Plan11, Plan12, Plan13, Plan21, Plan31, Plan41 })
        {
            using var dim = new NpgsqlCommand("WITH stamps AS (DELETE FROM query_plan_dim_seen WHERE digest = $1) DELETE FROM query_plan_dim WHERE digest = $1", connection);
            dim.Parameters.AddWithValue(PayloadDimensions.Digest(plan));
            await dim.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task RegisterServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, $3, $3)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertFactAsync(
        NpgsqlConnection connection, DateTime collectionTime, long queryId, long planId, string? queryHash, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_plan_text, query_text, query_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8, $9)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(collectionTime);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(planId);
        command.Parameters.AddWithValue($"SELECT /*q{queryId}*/");
        command.Parameters.AddWithValue((object?)queryHash ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertDimAsync(NpgsqlConnection connection, string plan, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", connection);
        command.Parameters.AddWithValue(PayloadDimensions.Digest(plan));
        command.Parameters.AddWithValue(plan);
        command.Parameters.AddWithValue(new DateTime(2026, 3, 1, 12, 0, 0, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertMapAsync(NpgsqlConnection connection, long planId, string plan, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)",
            connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(planId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = PayloadDimensions.Digest(plan) });
        command.Parameters.AddWithValue("0x11919");
        command.Parameters.AddWithValue(new DateTime(2026, 3, 1, 12, 0, 0, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>
/// #11919: the statement's reported query hash, without a store. Every other plan source reads the plan XML, where a hash equal to the
/// statement's own plan hash is the plan hash in the query hash's place and reads null.
/// </summary>
public sealed class PlanQueryHashReplyTests
{
    private static string Plan(string queryHash, string planHash) =>
        "<?xml version=\"1.0\" encoding=\"utf-16\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        $"<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\" StatementEstRows=\"1\" QueryHash=\"{queryHash}\" QueryPlanHash=\"{planHash}\">" +
        "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Index Seek\" LogicalOp=\"Index Seek\" EstimateRows=\"1\" EstimateIO=\"0.1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"1\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList />" +
        "<IndexScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues />" +
        "<Object Database=\"[d]\" Schema=\"[dbo]\" Table=\"[t]\" Index=\"[PK_t]\" IndexKind=\"Clustered\" Storage=\"RowStore\" /></IndexScan></RelOp>" +
        "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    private static JsonElement Statement(string xml, KnownQueryHash? known, out JsonDocument doc)
    {
        doc = JsonDocument.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(xml, "s", "xml", null, config: null, serverMetadata: null, known, CancellationToken.None));
        return doc.RootElement.GetProperty("statements")[0];
    }

    [Fact]
    public void AHashEqualToThePlanHash_ReadsNull_AndADistinctHashPasses()
    {
        var same = Statement(Plan("0x00000000000000AA", "0x00000000000000AA"), null, out var d1);
        using (d1)
        {
            Assert.Equal(JsonValueKind.Null, same.GetProperty("query_hash").ValueKind);
            Assert.Equal("0x00000000000000AA", same.GetProperty("query_plan_hash").GetString());
        }

        var distinct = Statement(Plan("0x00000000000000AB", "0x00000000000000AA"), null, out var d2);
        using (d2)
        {
            Assert.Equal("0x00000000000000AB", distinct.GetProperty("query_hash").GetString());
        }
    }

    [Fact]
    public void AKnownHashReplacesTheXmlHash_AndAKnownNothingReadsNull()
    {
        var replaced = Statement(Plan("0x00000000000000AA", "0x00000000000000AA"), new KnownQueryHash("0x00000000000000F1"), out var d1);
        using (d1)
        {
            Assert.Equal("0x00000000000000F1", replaced.GetProperty("query_hash").GetString());
        }

        var none = Statement(Plan("0x00000000000000AB", "0x00000000000000AA"), new KnownQueryHash(null), out var d2);
        using (d2)
        {
            Assert.Equal(JsonValueKind.Null, none.GetProperty("query_hash").ValueKind);
        }
    }
}

/// <summary>
/// #11924: the window-floor rule of get_query_store_regressions. A data start more than one hour past baseline_start is marked and the note
/// names the gap, for a 24 hour and a 168 hour read alike, and a start inside the hour or full data is not marked.
/// </summary>
public sealed class QueryStoreRegressionWindowFloorTests
{
    private static readonly DateTime End = new(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private static McpWindowNotice Notice(int hoursBack, TimeSpan? dataStartAfterBaseline)
    {
        var start = End.AddHours(-hoursBack);
        var baselineStart = start.AddDays(-7);
        DateTime? floor = dataStartAfterBaseline is { } gap ? baselineStart + gap : null;
        return DarlingMcpWindowNotice.Build(
            floor, baselineStart, "query_store_stats",
            tailFor: effectiveStart => QueryStoreRegressionRules.GapSentence(effectiveStart, baselineStart) + " " + QueryStoreRegressionRules.TailFor(effectiveStart, start),
            slack: QueryStoreRegressionRules.WindowFloorSlack);
    }

    [Theory]
    [InlineData(24)]
    [InlineData(168)]
    public void ADataStartPastTheSlack_IsMarked_AndTheNoteNamesTheGap(int hoursBack)
    {
        var notice = Notice(hoursBack, TimeSpan.FromMinutes(70));
        Assert.True(notice.WindowTruncated);
        Assert.Contains("70 minutes after baseline_start", notice.TruncationNote, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(24)]
    [InlineData(168)]
    public void ADataStartInsideTheSlack_AndFullData_AreNotMarked(int hoursBack)
    {
        var inside = Notice(hoursBack, TimeSpan.FromMinutes(40));
        Assert.False(inside.WindowTruncated);
        Assert.Null(inside.TruncationNote);

        var full = Notice(hoursBack, null);
        Assert.False(full.WindowTruncated);
        Assert.Null(full.TruncationNote);
    }

    [Fact]
    public void TheTableNotice_MarksTheSameGap_AndNamesIt()
    {
        var start = End.AddHours(-24);
        var baselineStart = start.AddDays(-7);
        var spans = new DarlingQueryStoreRegressionReader.RegressionSpans(
            baselineStart.AddMinutes(70), baselineStart.AddMinutes(70), BelowRawFloor: true, CostFromLatest: false, EdgeMargin: TimeSpan.Zero);
        var marked = DarlingMcpQueryStoreRegressionTools.TableNotice(spans, baselineStart, start);
        Assert.True(marked.WindowTruncated);
        Assert.Contains("70 minutes after baseline_start", marked.TruncationNote, StringComparison.Ordinal);

        var whole = DarlingMcpQueryStoreRegressionTools.TableNotice(spans with { CostStart = baselineStart.AddMinutes(30), FailureStart = baselineStart.AddMinutes(30) }, baselineStart, start);
        Assert.False(whole.WindowTruncated);
    }
}
