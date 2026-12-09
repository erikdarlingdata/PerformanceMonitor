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
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11115: a plan_risk query is ranked by its hash's CPU summed across databases, and its row names one database, the one with the most of
/// that CPU (ties to the name that sorts first by ordinal), whose newest plan is the one judged, whichever database ran the hash last.
/// other_databases counts the hash's other databases with CPU, and the sentence says the CPU and spills are summed across them.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskDatabaseLiveTests
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;

    /// <summary>Before the newer App sample at 11-28: the newest sample of 0xD01 at or before it is App's of 11-24.</summary>
    private static readonly DateTime EarlyAsOf = new(2026, 11, 26, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>After the newer App sample: the newest sample of 0xD01 is App's of 11-28.</summary>
    private static DateTime LateAsOf => HeadroomCeilingsReadLiveTests.AsOf;

    /// <summary>A plan that parses with a statement and holds no sort or hash: a Clustered Index Scan alone, no memory grant.</summary>
    private const string ScanOnlyPlanXml = """
        <?xml version="1.0" encoding="utf-8"?>
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.564" Build="16.0.4195.2"><BatchSequence><Batch><Statements><StmtSimple StatementText="SELECT a FROM dbo.T" StatementId="1" StatementCompId="1" StatementType="SELECT" StatementSubTreeCost="1.1" StatementEstRows="100000" QueryHash="0x01" QueryPlanHash="0x03"><QueryPlan DegreeOfParallelism="1" CachedPlanSize="16" CompileTime="1" CompileCPU="1" CompileMemory="80"><OptimizerHardwareDependentProperties EstimatedAvailableMemoryGrant="52428" EstimatedPagesCached="1000" EstimatedAvailableDegreeOfParallelism="4" MaxCompileMemory="100000"/><RelOp NodeId="0" PhysicalOp="Clustered Index Scan" LogicalOp="Clustered Index Scan" EstimateRows="100000" EstimatedRowsRead="100000" EstimateIO="1" EstimateCPU="0.1" AvgRowSize="11" EstimatedTotalSubtreeCost="1.1" TableCardinality="100000" Parallel="0" EstimateRebinds="0" EstimateRewinds="0" EstimatedExecutionMode="Row"><OutputList><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></OutputList><IndexScan Ordered="0" ForcedIndex="0" ForceScan="0" NoExpandHint="0" Storage="RowStore"><DefinedValues><DefinedValue><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></DefinedValue></DefinedValues><Object Database="[db]" Schema="[dbo]" Table="[T]" Index="[PK_T]" IndexKind="Clustered" Storage="RowStore"/></IndexScan></RelOp></QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>
        """;

    /// <summary>One query_stats row with the columns the rank, plan and spill reads take, collected at half past <paramref name="at"/>'s
    /// hour with a one-hour interval, so the whole row counts in that hour.</summary>
    private static Task RowAsync(
        NpgsqlConnection c, CancellationToken ct, long id, DateTime at, string database, string hash, long cpuMicroseconds, string planXml, long spills) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
VALUES ($3, $4, $1, $2, $5, $6, $6 || '_SQL', $6 || '_' || $5, 0, 400, $7, $7, 10, $9, 3600, $8, 2048)",
            BoxId, BoxServer, id, DarlingMcpTestData.Naive(at), database, hash, cpuMicroseconds, planXml, spills);

    /// <summary>
    /// The lookback's CPU, and two spilling hashes, each listed on the spills signal so its row shows the plan judged:
    /// <list type="bullet">
    /// <item>0xD01: Sales 50 s at 11-23 with the crossing plan (a Sort), App 5 s at 11-24 and 5 s at 11-28 with a scan-only plan. App ran it
    /// last at both as_of values, and Sales holds the most of its CPU at both.</item>
    /// <item>0xD02: 10 s each in Tenant02 at 11-23 and tenant01 at 11-24. "Tenant02" sorts first by ordinal ('T' is 0x54, 't' 0x74) and
    /// after "tenant01" in a linguistic collation, and tenant01 ran it last.</item>
    /// </list>
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await RowAsync(c, ct, 1, new DateTime(2026, 11, 23, 14, 30, 0, DateTimeKind.Utc), "Sales", "0xD01", 50_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 2, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), "App", "0xD01", 5_000_000, ScanOnlyPlanXml, 4);
        await RowAsync(c, ct, 3, new DateTime(2026, 11, 28, 14, 30, 0, DateTimeKind.Utc), "App", "0xD01", 5_000_000, ScanOnlyPlanXml, 4);
        await RowAsync(c, ct, 4, new DateTime(2026, 11, 23, 14, 30, 0, DateTimeKind.Utc), "Tenant02", "0xD02", 10_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 5, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), "tenant01", "0xD02", 10_000_000, ScanOnlyPlanXml, 4);
    }

    private static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, DateTime asOf, CancellationToken ct) =>
        JsonSerializer.SerializeToElement((await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
            postgres, BoxId, BoxServer, "get_headroom_projection", asOf, 21, 30, null, ct)).Node, McpHelpers.JsonOptions);

    private static JsonElement Query(JsonElement section, string hash)
    {
        var listed = section.GetProperty("queries").EnumerateArray().Where(q => q.GetProperty("query_hash").GetString() == hash).ToList();
        Assert.True(listed.Count == 1, section.GetRawText());
        return listed[0];
    }

    [Fact]
    public async Task AHashRunInTwoDatabases_NamesAndJudgesTheOneWithMoreCpu_AtAnAsOfBeforeAndAfterTheOtherRanItLast()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            foreach (var asOf in new[] { EarlyAsOf, LateAsOf })
            {
                var section = await SectionAsync(postgres, asOf, ct);
                var query = Query(section, "0xD01");
                Assert.True(query.GetProperty("database_name").GetString() == "Sales", section.GetRawText());
                Assert.Equal(1, query.GetProperty("other_databases").GetInt32());
                /* The judged plan is Sales's: its Sort is named. App's scan-only plan names no memory operator. */
                Assert.Contains(query.GetProperty("memory_operators").EnumerateArray(), o => o.GetString()!.Contains("Sort", StringComparison.Ordinal));
                Assert.EndsWith(" " + PlanRiskEngine.OtherDatabasesSentence(1) + " " + PlanRiskEngine.NotAForecastClause,
                    query.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task AHashWithEqualCpuInTwoDatabases_NamesTheOneThatSortsFirstByOrdinal()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD02");
            Assert.True(query.GetProperty("database_name").GetString() == "Tenant02", section.GetRawText());
            Assert.Equal(1, query.GetProperty("other_databases").GetInt32());
            Assert.Contains(query.GetProperty("memory_operators").EnumerateArray(), o => o.GetString()!.Contains("Sort", StringComparison.Ordinal));
        });
    }

    /// <summary>The lookback's CPU and 0xD03 alone, so the section's byte budget lists it whatever the other hashes' rows hold.</summary>
    private static async Task SeedOneDatabaseAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await RowAsync(c, ct, 6, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), "Sales", "0xD03", 15_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
    }

    [Fact]
    public async Task AHashRunInOneDatabase_CountsNoOtherDatabase_AndAddsNoSentence()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedOneDatabaseAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD03");
            Assert.Equal("Sales", query.GetProperty("database_name").GetString());
            Assert.Equal(0, query.GetProperty("other_databases").GetInt32());
            Assert.DoesNotContain("summed across", query.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>App's rows after Sales's: twice <see cref="DarlingHeadroomReader.PlanRiskWalkRows"/>, one a minute from 11-24, 1 ms each.</summary>
    private static int AppRows => 2 * DarlingHeadroomReader.PlanRiskWalkRows;

    /// <summary>
    /// 0xD04: Sales holds 5 samples on 11-23, one of them 500 s with the crossing plan, and spills. App holds <see cref="AppRows"/> newer
    /// samples of 1 ms each with no plan, so Sales has the most CPU and none of its samples is among the hash's newest
    /// <see cref="DarlingHeadroomReader.PlanRiskWalkRows"/>.
    /// </summary>
    private static async Task SeedFewInRankedDatabaseAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        for (int i = 0; i < 5; i++)
        {
            await RowAsync(c, ct, 10 + i, new DateTime(2026, 11, 23, 10 + i, 30, 0, DateTimeKind.Utc), "Sales", "0xD04",
                i == 0 ? 500_000_000 : 1_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT 1000 + i, $3::timestamp + i * interval '1 minute', $1, $2, 'App', '0xD04', '0xD04_SQL', '0xD04_App', 0, 400, 1000, 1000, 1, 0, 60, NULL, 1024
FROM generate_series(1, $4) AS i",
            BoxId, BoxServer, DarlingMcpTestData.Naive(new DateTime(2026, 11, 24, 0, 0, 0, DateTimeKind.Utc)), AppRows);
        await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
    }

    [Fact]
    public async Task ARankedDatabaseWithNoSampleAmongTheHashsNewestWalkRows_CountsInPlansMissing_AndKeepsItsName()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedFewInRankedDatabaseAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD04");
            Assert.True(query.GetProperty("database_name").GetString() == "Sales", section.GetRawText());
            Assert.Equal(1, query.GetProperty("other_databases").GetInt32());
            Assert.True(section.GetProperty("plans_missing").GetInt32() == 1, section.GetRawText());
            /* No plan was read, so Sales's Sort is not named. */
            Assert.Empty(query.GetProperty("memory_operators").EnumerateArray());
        });
    }

    [Fact]
    public async Task ThePlanRead_WalksAtMostWalkRowsOfAHash_WhoseRankedDatabaseHoldsFewSamples()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedFewInRankedDatabaseAsync, async (postgres, ct) =>
        {
            var asOf = DateTime.SpecifyKind(LateAsOf, DateTimeKind.Unspecified);
            await using var command = postgres.CreateCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingHeadroomReader.PlanRiskPlanReadSql);
            command.CommandTimeout = 120;
            command.Parameters.AddWithValue(BoxId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { "0xD04" });
            command.Parameters.AddWithValue(asOf);
            command.Parameters.AddWithValue(2_000_000L);
            command.Parameters.AddWithValue(asOf.AddDays(-21));
            command.Parameters.AddWithValue(DarlingHeadroomReader.PlanRiskRecentRows);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bytea, Array.Empty<byte[]>());
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new string?[] { "Sales" });
            command.Parameters.AddWithValue(DarlingHeadroomReader.PlanRiskWalkRows);
            var json = (string)(await command.ExecuteScalarAsync(ct))!;
            var plan = JsonDocument.Parse(json).RootElement[0].GetProperty("Plan");
            /* Every query_stats row a scan read, kept or removed by a filter, over all its loops: the table itself or a chunk of it, a
               compressed chunk counted at its decompressing node. Each such scan may read one row past the walk's last: the incremental
               sort on the tie keys reads the next collection_time's first row to close its group. */
            var (walked, scans) = Walked(plan);
            Assert.True(walked > 0, json);
            Assert.True(walked <= DarlingHeadroomReader.PlanRiskWalkRows + scans,
                $"the plan read walked {walked} query_stats rows in {scans} scans for one hash, over {DarlingHeadroomReader.PlanRiskWalkRows} + {scans}: {json}");
        });
    }

    /// <summary>The query_stats rows the plan's scans of it read over all their loops, and how many such scans ran.</summary>
    private static (long Rows, int Scans) Walked(JsonElement node)
    {
        long Get(string p) => node.TryGetProperty(p, out var v) && v.ValueKind == JsonValueKind.Number ? (long)v.GetDouble() : 0;
        bool hasChildren = node.TryGetProperty("Plans", out var plans);
        string relation = node.TryGetProperty("Relation Name", out var r) ? r.GetString() ?? "" : "";
        bool decompress = node.TryGetProperty("Custom Plan Provider", out var cp)
            && cp.GetString() is "DecompressChunk" or "ColumnarScan";
        bool stats = relation == "query_stats" || relation.StartsWith("_hyper_", StringComparison.Ordinal);
        if (decompress || (stats && !hasChildren))
        {
            long loops = Get("Actual Loops");
            return ((Get("Actual Rows") + Get("Rows Removed by Filter")) * loops, loops > 0 ? 1 : 0);
        }

        long rows = 0;
        int scans = 0;
        if (hasChildren)
        {
            foreach (var child in plans.EnumerateArray())
            {
                var (childRows, childScans) = Walked(child);
                rows += childRows;
                scans += childScans;
            }
        }

        return (rows, scans);
    }
}
