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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11115: a plan_risk query is ranked by its hash's CPU summed across databases, and its row names one database, the one with the most of
/// that CPU (ties to the name that sorts first by ordinal), whose newest plan is the one judged, whichever database ran the hash last.
/// other_databases counts the hash's other named databases with CPU, and the sentence says the CPU is summed across them.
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
        NpgsqlConnection c, CancellationToken ct, long id, DateTime at, string? database, string hash, long cpuMicroseconds, string planXml, long spills) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
VALUES ($3, $4, $1, $2, $5, $6, $6 || '_SQL', $6 || '_' || coalesce($5::text, ''), 0, 400, $7, $7, 10, $9, 3600, $8, 2048)",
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

    /// <summary>#13875: raw rows reach back about four days on a store with rollups, so a 21-day section names where its spills start. A
    /// store with no rollup keeps them all and names no time.</summary>
    [Fact]
    public async Task ASectionWhoseSpillsReachPartOfTheLookback_GivesTheTimeTheyAreKnownFrom()
    {
        var now = DateTime.UtcNow;
        var asOf = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc);
        var ran = asOf.AddHours(-24);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, ran);
            await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 1, ran.AddMinutes(30), "0xS01", 40_000_000, spills: 4);
        }, async (postgres, ct) =>
        {
            try
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = HeadroomPlanRiskTestData.Rollups(RollupAvailability.All);
                var limited = await SectionAsync(postgres, asOf, ct);
                Assert.True(limited.GetProperty("spills_read").GetBoolean(), limited.GetRawText());
                Assert.True(limited.GetProperty("spills_known_from_utc").GetDateTime() is var from && from > asOf.AddDays(-21) && from < ran, limited.GetRawText());

                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = HeadroomPlanRiskTestData.Rollups(RollupAvailability.None);
                var whole = await SectionAsync(postgres, asOf, ct);
                Assert.True(whole.GetProperty("spills_read").GetBoolean(), whole.GetRawText());
                Assert.Equal(JsonValueKind.Null, whole.GetProperty("spills_known_from_utc").ValueKind);
            }
            finally
            {
                HeadroomPlanRiskTestData.ClearSpillSeams();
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

    /// <summary>
    /// 0xD09: a tie between "a" and "B", 10 s each. "B" sorts first by ordinal ('B' is 0x42, 'a' 0x61) and "a" first in a linguistic collation.
    /// The column is given a linguistic collation, so a rank that orders names by the column's own collation picks "a" and only the
    /// rank's explicit ordinal collation picks "B" (#11116: the default collation of a store can already be byte order and then shows
    /// neither). The test skips when the cluster has no linguistic collation.
    /// </summary>
    private static async Task SeedLinguisticTieAsync(NpgsqlConnection c, CancellationToken ct)
    {
        string? linguistic = null;
        var candidates = new List<string>();
        await using (var names = new NpgsqlCommand(
            "SELECT collname FROM pg_collation WHERE collname NOT IN ('C', 'POSIX', 'ucs_basic', 'default') AND collencoding IN (-1, pg_char_to_encoding('UTF8')) ORDER BY collprovider DESC, collname", c))
        await using (var reader = await names.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                candidates.Add(reader.GetString(0));
            }
        }

        foreach (var name in candidates)
        {
            await using var probe = new NpgsqlCommand($"SELECT 'a' < 'B' COLLATE \"{name.Replace("\"", "\"\"", StringComparison.Ordinal)}\"", c);
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                linguistic = name;
                break;
            }
        }

        Assert.SkipWhen(linguistic is null, "This cluster has no linguistic collation to put on the column, so the tie order cannot be told from byte order.");
        /* A column's type cannot change under a view that reads it. The rank reads the table, so the views over the column are dropped. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"DO $$
DECLARE r record;
BEGIN
    FOR r IN
        SELECT v.oid::regclass::text AS name, v.relkind
        FROM pg_depend AS d
        JOIN pg_rewrite AS w ON w.oid = d.objid
        JOIN pg_class AS v ON v.oid = w.ev_class
        WHERE d.refobjid = 'collect.query_stats'::regclass
          AND d.refobjsubid = (SELECT attnum FROM pg_attribute WHERE attrelid = 'collect.query_stats'::regclass AND attname = 'database_name')
          AND v.oid <> d.refobjid
    LOOP
        EXECUTE format('DROP %s %s CASCADE', CASE r.relkind WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'VIEW' END, r.name);
    END LOOP;
END $$");
        await DarlingMcpTestData.ExecAsync(c, ct,
            $"ALTER TABLE collect.query_stats ALTER COLUMN database_name TYPE text COLLATE \"{linguistic!.Replace("\"", "\"\"", StringComparison.Ordinal)}\"");
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await RowAsync(c, ct, 40, new DateTime(2026, 11, 23, 14, 30, 0, DateTimeKind.Utc), "a", "0xD09", 10_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 41, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), "B", "0xD09", 10_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
    }

    [Fact]
    public async Task AHashWithEqualCpuInTwoDatabases_OnAColumnWithALinguisticCollation_StillNamesTheOneThatSortsFirstByOrdinal()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedLinguisticTieAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD09");
            Assert.True(query.GetProperty("database_name").GetString() == "B", section.GetRawText());
            Assert.Equal(1, query.GetProperty("other_databases").GetInt32());
        });
    }

    /// <summary>
    /// 0xD05: Sales 15 s and rows with no database name 15 s at other times. 0xD06: rows with no database name hold the most CPU (30 s),
    /// Sales and App 10 s each. Rows with no database name are not a database anyone can name (#11116).
    /// </summary>
    private static async Task SeedUnnamedRowsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await RowAsync(c, ct, 50, new DateTime(2026, 11, 23, 14, 30, 0, DateTimeKind.Utc), "Sales", "0xD05", 15_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 51, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), null, "0xD05", 15_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 52, new DateTime(2026, 11, 23, 14, 30, 0, DateTimeKind.Utc), null, "0xD06", 30_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 53, new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc), "Sales", "0xD06", 10_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        await RowAsync(c, ct, 54, new DateTime(2026, 11, 25, 14, 30, 0, DateTimeKind.Utc), "App", "0xD06", 10_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
    }

    [Fact]
    public async Task AHashInOneNamedDatabaseAndRowsWithNoName_CountsNoOtherDatabase_AndSaysItsCpuIncludesTheRows()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedUnnamedRowsAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD05");
            Assert.Equal("Sales", query.GetProperty("database_name").GetString());
            Assert.True(query.GetProperty("other_databases").GetInt32() == 0, section.GetRawText());
            /* #11150: the rows with no name are summed into cpu_ms, so the sentence says so though no other database ran it. */
            Assert.EndsWith(" Its CPU also includes rows with no database name. " + PlanRiskEngine.NotAForecastClause,
                query.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AHashWhoseMostCpuIsInRowsWithNoName_CountsTheNamedDatabasesWithCpu()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedUnnamedRowsAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD06");
            Assert.Equal(JsonValueKind.Null, query.GetProperty("database_name").ValueKind);
            Assert.True(query.GetProperty("other_databases").GetInt32() == 2, section.GetRawText());
            /* #11150: "this database" would be the unnamed rows, so the sentence names them. */
            Assert.EndsWith(" Its CPU is summed across rows with no database name and 2 other databases. " + PlanRiskEngine.NotAForecastClause,
                query.GetProperty("sentence").GetString(), StringComparison.Ordinal);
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

    /// <summary>0xD05: Sales has the most CPU and never spills. App spills. 0xD06: both spill, Sales with the most CPU.</summary>
    private static async Task SeedSpillsElsewhereAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        var at = new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc);
        await RowAsync(c, ct, 7, at, "Sales", "0xD05", 15_000_000, ScanOnlyPlanXml, 0);
        await RowAsync(c, ct, 8, at.AddHours(1), "App", "0xD05", 5_000_000, ScanOnlyPlanXml, 9);
        await RowAsync(c, ct, 9, at, "Sales", "0xD06", 15_000_000, ScanOnlyPlanXml, 4);
        await RowAsync(c, ct, 10, at.AddHours(1), "App", "0xD06", 5_000_000, ScanOnlyPlanXml, 9);
    }

    [Fact]
    public async Task AHashThatSpillsInAnotherDatabase_KeepsThoseSpillsOutOfTheJudgedDatabasesFigures()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedSpillsElsewhereAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var both = Query(section, "0xD06");
            Assert.Equal("Sales", both.GetProperty("database_name").GetString());
            Assert.Equal(4, both.GetProperty("spills").GetInt64());
            Assert.Contains(PlanRiskEngine.SpilledElsewhereSentence(1), both.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            /* Only App spills 0xD05, so Sales's plan has no spill to explain. The section still names the hash. */
            Assert.DoesNotContain(section.GetProperty("queries").EnumerateArray(), q => q.GetProperty("query_hash").GetString() == "0xD05");
            Assert.Contains("0xD05", section.GetProperty("sentence").GetString(), StringComparison.Ordinal);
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

    /// <summary>
    /// 0xD07: Sales holds 3 samples inside the lookback with no plan, 10 s each, and 3 older samples before the lookback start with the
    /// crossing plan. App does not run it. Sales is ranked on its samples inside the lookback.
    /// </summary>
    private static async Task SeedPlanBeforeTheLookbackAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        for (int i = 0; i < 3; i++)
        {
            await RowAsync(c, ct, 20 + i, HeadroomCeilingsReadLiveTests.From.AddDays(-3 + i).AddHours(14.5), "Sales", "0xD07", 10_000_000,
                HeadroomPlanRiskTestData.CrossingPlanXml, 4);
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT 30 + i, $3::timestamp + i * interval '1 day', $1, $2, 'Sales', '0xD07', '0xD07_SQL', '0xD07_Sales', 0, 400, 10000000, 10000000, 10, 4, 3600, NULL, 2048
FROM generate_series(0, 2) AS i",
            BoxId, BoxServer, DarlingMcpTestData.Naive(new DateTime(2026, 11, 24, 14, 30, 0, DateTimeKind.Utc)));
    }

    [Fact]
    public async Task ARankedDatabaseWhosePlanIsOnlyBeforeTheLookbackStart_ReadsNoPlan_AndCountsInPlansMissing()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedPlanBeforeTheLookbackAsync, async (postgres, ct) =>
        {
            var section = await SectionAsync(postgres, LateAsOf, ct);
            var query = Query(section, "0xD07");
            Assert.True(query.GetProperty("database_name").GetString() == "Sales", section.GetRawText());
            /* The samples before the lookback start are not read, so their Sort is not named and no plan is judged. */
            Assert.True(section.GetProperty("plans_missing").GetInt32() == 1, section.GetRawText());
            Assert.Empty(query.GetProperty("memory_operators").EnumerateArray());
        });
    }

    /// <summary>
    /// 0xD12: nine samples at one collection_time (11-28 14:30), more than a walk of three rows keeps. The three largest grants, App 90
    /// and 70 and Sales 80, sit at the 2nd, 8th and 5th place of the insertion order among six Batch samples of grants 4 to 9, so no run of
    /// three neighbouring rows, read from either end or from the middle, holds all three. Four older samples, 11-26 in App and Sales with
    /// grants of 9000 and 8000, which no walk of the newest three rows reads.
    /// </summary>
    private static async Task SeedTiesAtTheNewestTimeAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT 100 + r.id, r.t, $1, $2, r.db, '0xD12', '0xD12_SQL', '0xD12_' || r.id::text, 0, 400, 1000, 1000, 1, 0, 60, '<plan g=""' || r.g::text || '""/>', r.g
FROM (VALUES (1, $3::timestamp, 'Batch', 5), (2, $3::timestamp, 'App', 90), (3, $3::timestamp, 'Batch', 6), (4, $3::timestamp, 'Batch', 7),
             (5, $3::timestamp, 'Sales', 80), (6, $3::timestamp, 'Batch', 8), (7, $3::timestamp, 'Batch', 9), (8, $3::timestamp, 'App', 70),
             (9, $3::timestamp, 'Batch', 4), (10, $4::timestamp, 'App', 9000), (11, $4::timestamp, 'Sales', 8000), (12, $4::timestamp, 'App', 9000),
             (13, $4::timestamp, 'Sales', 8000)) AS r(id, t, db, g)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(new DateTime(2026, 11, 28, 14, 30, 0, DateTimeKind.Utc)),
            DarlingMcpTestData.Naive(new DateTime(2026, 11, 26, 14, 30, 0, DateTimeKind.Utc)));
    }

    /// <summary>The plan read of one hash in one database over the walk and recent limits given.</summary>
    private static async Task<(bool Picked, string? Inline, string? Database, long? LargestGrant)> PlanReadAsync(
        NpgsqlDataSource postgres, string hash, string database, int walkRows, int recentRows, CancellationToken ct)
    {
        var asOf = DateTime.SpecifyKind(LateAsOf, DateTimeKind.Unspecified);
        await using var command = postgres.CreateCommand(DarlingHeadroomReader.PlanRiskPlanReadSql);
        command.Parameters.AddWithValue(BoxId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { hash });
        command.Parameters.AddWithValue(asOf);
        command.Parameters.AddWithValue(2_000_000L);
        command.Parameters.AddWithValue(asOf.AddDays(-21));
        command.Parameters.AddWithValue(recentRows);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bytea, Array.Empty<byte[]>());
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new string?[] { database });
        command.Parameters.AddWithValue(walkRows);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var answer = (reader.GetBoolean(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(8) ? (long?)null : reader.GetInt64(8));
        Assert.False(await reader.ReadAsync(ct));
        return answer;
    }

    [Fact]
    public async Task ThePlanRead_KeepsTheLargestGrants_AmongRowsTiedAtTheWalksBoundaryTime_AndReadsNoOlderRow()
    {
        /* #11404: the walk of the hash's newest three rows ends inside the nine rows tied at 11-28 14:30. The rows it keeps are the three
           that sort first on the tie keys: grants 90 and 70 (App) and 80 (Sales), the 2nd, 8th and 5th rows written. A walk that cut the
           tied rows by their order in the store, from the front, the back or the middle, would keep at most one of them. Each database's
           largest grant and picked plan come from those three alone: Batch holds none of them, and the older rows (grants of 9000 and
           8000) are not read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedTiesAtTheNewestTimeAsync, async (postgres, ct) =>
        {
            var app = await PlanReadAsync(postgres, "0xD12", "App", walkRows: 3, recentRows: 3, ct);
            Assert.Equal((true, "<plan g=\"90\"/>", "App", (long?)90), app);
            var sales = await PlanReadAsync(postgres, "0xD12", "Sales", walkRows: 3, recentRows: 3, ct);
            Assert.Equal((true, "<plan g=\"80\"/>", "Sales", (long?)80), sales);
            var batch = await PlanReadAsync(postgres, "0xD12", "Batch", walkRows: 3, recentRows: 3, ct);
            Assert.Equal((false, null, null, (long?)null), batch);
            /* A walk of one row keeps the largest tied grant alone, so Sales has no row among the newest one and its walk reads no plan. */
            var one = await PlanReadAsync(postgres, "0xD12", "App", walkRows: 1, recentRows: 3, ct);
            Assert.Equal((true, "<plan g=\"90\"/>", "App", (long?)90), one);
            var none = await PlanReadAsync(postgres, "0xD12", "Sales", walkRows: 1, recentRows: 3, ct);
            Assert.Equal((false, null, null, (long?)null), none);
        });
    }

    /// <summary>
    /// A store as the field runs it: query_stats a hypertable of one-day chunks with the service's compression settings and tuning indexes,
    /// and its chunks older than a day before as_of compressed. 0xD08: Sales holds 5 samples on 11-23 with the crossing plan, and App
    /// <see cref="NewestChunkRows"/> samples on 11-24 and as many on 11-29, one a minute, with no plan. Ten other hashes run at each of
    /// App's minutes on the same server.
    /// </summary>
    private static async Task WithCompressedStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the plan risk database live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        /* #1922: the probe enables on its own connection, so an unpreloaded TimescaleDB cannot kill the one this test keeps using. */
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The compressed plan read test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await DarlingMcpTestData.ExecAsync(c, ct, "SELECT set_chunk_time_interval('collect.query_stats', INTERVAL '1 day')");
        await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.EnableCompressionSql(QueryStatsCollector.Instance));
        await PgTableTuning.ApplyAsync(c, NullLogger.Instance, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, BoxId, BoxServer, ct);
        var bodySucceeded = false;
        try
        {
            for (int i = 0; i < 5; i++)
            {
                await RowAsync(c, ct, 10 + i, new DateTime(2026, 11, 23, 10 + i, 30, 0, DateTimeKind.Utc), "Sales", "0xD08",
                    i == 0 ? 500_000_000 : 1_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, 4);
            }

            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT 1000 + b.n * 10000 + q.n * 1000 + i, b.at + i * interval '1 minute', $1, $2, 'App', q.hash, q.hash || '_SQL', q.hash || '_App', 0, 400, 1000, 1000, 1, 0, 60, NULL, 1024
FROM (VALUES (0, $3::timestamp), (1, $4::timestamp)) AS b(n, at)
CROSS JOIN (SELECT 0 AS n, '0xD08' AS hash UNION ALL SELECT k, '0xE0' || (k - 1)::text FROM generate_series(1, 10) AS k) AS q
CROSS JOIN generate_series(1, $5) AS i",
                BoxId, BoxServer, DarlingMcpTestData.Naive(new DateTime(2026, 11, 24, 0, 0, 0, DateTimeKind.Utc)),
                DarlingMcpTestData.Naive(new DateTime(2026, 11, 29, 12, 0, 0, DateTimeKind.Utc)), NewestChunkRows);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "SELECT compress_chunk(k, if_not_compressed => true) FROM show_chunks('collect.query_stats', older_than => $1::timestamp) AS k",
                DarlingMcpTestData.Naive(LateAsOf.AddDays(-1)));
            await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_stats");
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ThePlanRead_OverMoreTiedSamplesThanItsWalk_InACompressedChunkThatNeedsASort_ReadsEveryTie()
    {
        await WithCompressedStoreAsync(async (postgres, ct) =>
        {
            /* Twelve samples at one time, over a walk of five: the largest grant is kept only when every tie is read. */
            var at = new DateTime(2026, 11, 27, 6, 0, 0, DateTimeKind.Unspecified);
            await using (var seed = postgres.CreateCommand(
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT 900000 + i, $3, $1, $2, 'App', '0xAB1', 'S', 'P', 0, 400, 1000, 1000, 1, 0, 60, NULL, 1000 + i FROM generate_series(1, 12) AS i"))
            {
                seed.Parameters.AddWithValue(BoxId);
                seed.Parameters.AddWithValue(BoxServer);
                seed.Parameters.AddWithValue(at);
                await seed.ExecuteNonQueryAsync(ct);
            }

            await using (var compress = postgres.CreateCommand(
                "SELECT compress_chunk(k, if_not_compressed => true) FROM show_chunks('collect.query_stats', newer_than => $1::timestamp, older_than => $2::timestamp) AS k"))
            {
                compress.Parameters.AddWithValue(at.Date.AddDays(-1));
                compress.Parameters.AddWithValue(at.Date.AddDays(1).AddHours(12));
                await compress.ExecuteNonQueryAsync(ct);
            }

            var asOf = at.AddHours(1);
            await using var command = postgres.CreateCommand(DarlingHeadroomReader.PlanRiskPlanReadSql);
            command.Parameters.AddWithValue(BoxId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { "0xAB1" });
            command.Parameters.AddWithValue(asOf);
            command.Parameters.AddWithValue(2_000_000L);
            command.Parameters.AddWithValue(asOf.AddDays(-21));
            command.Parameters.AddWithValue(DarlingHeadroomReader.PlanRiskRecentRows);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bytea, Array.Empty<byte[]>());
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new string?[] { "App" });
            command.Parameters.AddWithValue(5);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(1012L, reader.GetInt64(reader.GetOrdinal("largest_grant_kb")));
        });
    }

    /// <summary>0xD08's samples in its newest chunk, more than <see cref="DarlingHeadroomReader.PlanRiskRecentRows"/>.</summary>
    private const int NewestChunkRows = DarlingHeadroomReader.PlanRiskRecentRows + 50;

    [Fact]
    public async Task ThePlanRead_OnACompressedStore_TakesTheHashIndex_AndReadsNoCompressedChunk_ForAHashWhoseRankedDatabaseHoldsFewSamples()
    {
        await WithCompressedStoreAsync(async (postgres, ct) =>
        {
            var asOf = DateTime.SpecifyKind(LateAsOf, DateTimeKind.Unspecified);
            await using var command = postgres.CreateCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingHeadroomReader.PlanRiskPlanReadSql);
            command.CommandTimeout = 120;
            command.Parameters.AddWithValue(BoxId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { "0xD08" });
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
               compressed chunk counted at its decompressing node. The walk reads the hash's rows chunk by chunk, newest first, each
               chunk's rows sorted on the tie keys, so it stops in the newest chunk, which holds more than the walk's rows of the hash. A
               wider walk crosses into the compressed chunks and decompresses the server's batches there. */
            var (walked, scans) = Walked(plan);
            Assert.True(walked > 0, json);
            Assert.True(walked <= NewestChunkRows,
                $"the plan read walked {walked} query_stats rows in {scans} scans for one hash, over the {NewestChunkRows} of its newest chunk: {json}");
            Assert.False(Ran(plan, n => n.TryGetProperty("Custom Plan Provider", out var p) && p.GetString() is "DecompressChunk" or "ColumnarScan"),
                "the plan read decompressed a chunk: " + json);
            Assert.True(Ran(plan, n => n.TryGetProperty("Index Name", out var i) && (i.GetString() ?? "").EndsWith("idx_query_stats_server_hash_time", StringComparison.Ordinal)),
                json);
        });
    }

    /// <summary>True when a node of the plan that ran (a chunk's index name carries the chunk's name in front) matches
    /// <paramref name="match"/>.</summary>
    private static bool Ran(JsonElement node, Func<JsonElement, bool> match)
    {
        if (match(node) && node.TryGetProperty("Actual Loops", out var loops) && loops.GetDouble() > 0)
        {
            return true;
        }

        return node.TryGetProperty("Plans", out var plans) && plans.EnumerateArray().Any(child => Ran(child, match));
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
