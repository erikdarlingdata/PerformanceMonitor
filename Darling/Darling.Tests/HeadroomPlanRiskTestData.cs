/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// The seeding and reading helpers the plan_risk section's live tests share (#10535, #11039): a crossing plan, the candidate and query_stats rows,
/// the section read, and the seams a stalled-store test clears.
/// </summary>
internal static class HeadroomPlanRiskTestData
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static DateTime AsOf => HeadroomCeilingsReadLiveTests.AsOf;

    /// <summary>A Wednesday inside the 21-day lookback, where the candidate rows are collected.</summary>
    private static readonly DateTime Matched = new(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);

    /// <summary>
    /// An estimated plan: a Sort over a Clustered Index Scan of 100,000 estimated rows on a table of 100,000, serial required 1,024 KB and
    /// serial desired 40,960 KB, and an EstimatedAvailableMemoryGrant of 52,428 KB. With no resource semaphore row that is the line, and the
    /// smallest k with 1,024 x 10 + 39,936 x k over 524,280 is 13, so the query crosses at 1.3x.
    /// </summary>
    internal const string CrossingPlanXml = """
        <?xml version="1.0" encoding="utf-8"?>
        <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.564" Build="16.0.4195.2"><BatchSequence><Batch><Statements><StmtSimple StatementText="SELECT a FROM dbo.T ORDER BY a" StatementId="1" StatementCompId="1" StatementType="SELECT" StatementSubTreeCost="12.5" StatementEstRows="100000" QueryHash="0x01" QueryPlanHash="0x02"><QueryPlan DegreeOfParallelism="1" CachedPlanSize="40" CompileTime="1" CompileCPU="1" CompileMemory="100"><MemoryGrantInfo SerialRequiredMemory="1024" SerialDesiredMemory="40960"/><OptimizerHardwareDependentProperties EstimatedAvailableMemoryGrant="52428" EstimatedPagesCached="1000" EstimatedAvailableDegreeOfParallelism="4" MaxCompileMemory="100000"/><RelOp NodeId="0" PhysicalOp="Sort" LogicalOp="Sort" EstimateRows="100000" EstimateIO="0.01" EstimateCPU="1" AvgRowSize="11" EstimatedTotalSubtreeCost="12.5" Parallel="0" EstimateRebinds="0" EstimateRewinds="0" EstimatedExecutionMode="Row"><OutputList><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></OutputList><MemoryFractions Input="1" Output="1"/><Sort Distinct="0"><OrderBy><OrderByColumn Ascending="1"><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></OrderByColumn></OrderBy><RelOp NodeId="1" PhysicalOp="Clustered Index Scan" LogicalOp="Clustered Index Scan" EstimateRows="100000" EstimatedRowsRead="100000" EstimateIO="1" EstimateCPU="0.1" AvgRowSize="11" EstimatedTotalSubtreeCost="1.1" TableCardinality="100000" Parallel="0" EstimateRebinds="0" EstimateRewinds="0" EstimatedExecutionMode="Row"><OutputList><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></OutputList><IndexScan Ordered="0" ForcedIndex="0" ForceScan="0" NoExpandHint="0" Storage="RowStore"><DefinedValues><DefinedValue><ColumnReference Database="[db]" Schema="[dbo]" Table="[T]" Column="a"/></DefinedValue></DefinedValues><Object Database="[db]" Schema="[dbo]" Table="[T]" Index="[PK_T]" IndexKind="Clustered" Storage="RowStore"/></IndexScan></RelOp></Sort></RelOp></QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>
        """;

    private static JsonElement Element(object node) => JsonSerializer.SerializeToElement(node, McpHelpers.JsonOptions);

    /// <summary>Minute SQL Server CPU rows over the hour starting at <paramref name="hour"/> only, so the candidate read matches that
    /// hour.</summary>
    internal static Task CpuHourAsync(NpgsqlConnection c, CancellationToken ct, DateTime hour) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + 7, t, $1, $2, t, 90, 5
FROM generate_series($3::timestamp, $3::timestamp + interval '59 minutes', interval '1 minute') AS t",
        BoxId, BoxServer, DarlingMcpTestData.Naive(hour));

    internal static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, CancellationToken ct, int seconds = 30, int serverId = 0, string? server = null) =>
        Element((await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
            postgres, serverId == 0 ? BoxId : serverId, server ?? BoxServer, "get_headroom_projection", AsOf, 21, seconds, null, ct)).Node);

    /// <summary>One query_stats row with every column the plan read and the spill read take.</summary>
    internal static Task FullRowAsync(
        NpgsqlConnection c, CancellationToken ct, long id, DateTime at, string hash, long cpuMicroseconds, string? planXml = null,
        long? planBytes = null, long maxGrantKb = 0, byte[]? digest = null, string? planHandle = null, long spills = 0) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, query_plan_xml_bytes, max_grant_kb, query_plan_digest)
VALUES ($3, $4, $1, $2, 'db', $5, $5 || '_SQL', $10, 0, 400, $6, $6, 10, $11, 3600, $7, $8, $9, $12)",
        BoxId, BoxServer, id, DarlingMcpTestData.Naive(at), hash, cpuMicroseconds,
        (object?)planXml ?? DBNull.Value, planBytes is { } b ? (object)b : DBNull.Value, maxGrantKb,
        (object?)planHandle ?? DBNull.Value, spills, (object?)digest ?? DBNull.Value);

    internal static Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>> Rollups(RollupAvailability availability, DateTime? queryStatsOldest = null) =>
        (_, _) => ValueTask.FromResult((availability, new RollupCoverage(new Dictionary<string, DateTime>(StringComparer.Ordinal), RawOldest(queryStatsOldest))));

    /// <summary>The measured oldest raw query_stats row, or no measured row for null.</summary>
    internal static Dictionary<string, DateTime> RawOldest(DateTime? queryStats) =>
        queryStats is { } oldest
            ? new(StringComparer.Ordinal) { ["query_stats"] = DarlingMcpTestData.Naive(oldest) }
            : new(StringComparer.Ordinal);

    /// <summary>#11039: a crossing plan and a spilling query, so both signals have a query to list.</summary>
    internal static async Task GrantAndSpillAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await CpuHourAsync(c, ct, Matched);
        await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml, maxGrantKb: 2048);
        await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xS01", 40_000_000, spills: 4);
    }

    internal static void ClearSpillSeams()
    {
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = null;
        DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = null;
        DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
    }
}
