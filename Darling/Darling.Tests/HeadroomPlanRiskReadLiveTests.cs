/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10535: the plan_risk section of get_headroom_projection on a live scratch store. A stored plan whose grant crosses the line lists its
/// query at its crossing multiplier with the line's source, a PostgreSQL target is not_collected without reading query_stats, a candidate
/// with no stored plan counts in plans_missing (unavailable when every one is), a plan the store did not keep for size counts in
/// plans_too_large, a plan collected after as_of is not read, the section's deadline and a throw give failed with the CPU answer complete,
/// and the section stays inside its byte cap while the whole reply fits the budget.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskReadLiveTests
{
    private const string PostgresServer = "darling-headroom-plan-risk-pg";
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);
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
    private static Task CpuHourAsync(NpgsqlConnection c, CancellationToken ct, DateTime hour) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + 7, t, $1, $2, t, 90, 5
FROM generate_series($3::timestamp, $3::timestamp + interval '59 minutes', interval '1 minute') AS t",
        BoxId, BoxServer, DarlingMcpTestData.Naive(hour));

    /// <summary>One query_stats row for <paramref name="hash"/> collected at <paramref name="at"/> with <paramref name="cpuMicroseconds"/>
    /// of CPU, its inline plan (null for none), the plan's measured size (null for none) and max_grant_kb.</summary>
    private static Task QueryRowAsync(
        NpgsqlConnection c, CancellationToken ct, int id, DateTime at, string hash, long cpuMicroseconds, string? planXml, long? planBytes = null,
        long maxGrantKb = 0) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, query_plan_xml_bytes, max_grant_kb)
VALUES ($3, $4, $1, $2, 'db', $5, $5, $6, $6, 10, 3600, $7, $8, $9)",
        BoxId, BoxServer, (long)id, DarlingMcpTestData.Naive(at), hash, cpuMicroseconds,
        (object?)planXml ?? DBNull.Value, planBytes is { } b ? (object)b : DBNull.Value, maxGrantKb);

    private static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, CancellationToken ct, int seconds = 30, int serverId = 0, string? server = null) =>
        Element((await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
            postgres, serverId == 0 ? BoxId : serverId, server ?? BoxServer, AsOf, 21, seconds, null, ct)).Node);

    [Fact]
    public async Task AStoredPlanWhoseGrantCrossesIsListedAtItsCrossingMultiplierWithTheLinesSource()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml, maxGrantKb: 2048);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("queries_checked").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(2048, node.GetProperty("largest_grant_given_kb").GetInt64());
            var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
            Assert.Equal("0xE01", query.GetProperty("query_hash").GetString());
            Assert.Equal("grant_scales_with_rows", query.GetProperty("signal").GetString());
            Assert.Equal("crosses_with_growth", query.GetProperty("state").GetString());
            Assert.Equal(1.3m, query.GetProperty("crossing_multiplier").GetDecimal());
            var line = query.GetProperty("line");
            Assert.Equal("per_query_grant_cap", line.GetProperty("kind").GetString());
            Assert.Equal(52428, line.GetProperty("kb").GetInt64());
            Assert.Equal(PlanRiskEngine.LineSourcePlan, line.GetProperty("source").GetString());
            Assert.Equal(40960, query.GetProperty("today_kb").GetInt64());
            Assert.Equal(52941, query.GetProperty("projected_kb").GetInt64());
            Assert.Equal("estimated", query.GetProperty("plan_kind").GetString());
            Assert.EndsWith(PlanRiskEngine.NotAForecastClause, query.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Contains(node.GetProperty("left_out").EnumerateArray(), l => l.GetProperty("signal").GetString() == "seek_tipping_point");
        });
    }

    [Fact]
    public async Task APostgreSqlTargetIsNotCollectedWithoutReadingQueryStats()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
        }, async (postgres, ct) =>
        {
            /* Another session holds query_stats, so a section that read it would wait on the lock past its 2 s deadline and answer failed. */
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            var node = await SectionAsync(postgres, ct, seconds: 2, serverId: PostgresId, server: PostgresServer);
            await tx.RollbackAsync(ct);
            Assert.Equal("not_collected", node.GetProperty("state").GetString());
            var sentence = node.GetProperty("sentence").GetString()!;
            Assert.StartsWith(PostgresServer + " runs ", sentence, StringComparison.Ordinal);
            Assert.EndsWith("This is a permanent engine gap, not a collection outage.", sentence, StringComparison.Ordinal);
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
        });
    }

    [Fact]
    public async Task ACandidateWithNoStoredPlanCountsInPlansMissing()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml);
            await QueryRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xE02", 40_000_000, null);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(2, node.GetProperty("queries_checked").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal("0xE01", Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("query_hash").GetString());
        });
    }

    [Fact]
    public async Task EveryCandidateWithNoStoredPlanIsUnavailable()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE02", 40_000_000, null);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
            Assert.StartsWith("None of the 1 queries with the most CPU has a stored plan at or before as_of, so no plan risk is judged.",
                node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task APlanTheStoreDidNotKeepForSizeCountsInPlansTooLarge()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml);
            /* Over the 512 KB capture cap: the row keeps the size and no plan, and no backlog copy was fetched yet. */
            await QueryRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xE03", 40_000_000, null, planBytes: 600_000);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Contains("get_oversized_plan_backlog", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Equal("0xE01", Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("query_hash").GetString());
        });
    }

    [Fact]
    public async Task APlanCollectedAfterAsOfIsNotRead()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, null);
            /* Only a row an hour after as_of holds the crossing plan: an as_of replay reads only rows collected by then. */
            await QueryRowAsync(c, ct, 2, AsOf.AddHours(1), "0xE01", 0, CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
        });
    }

    [Fact]
    public async Task AStalledParsePastTheDeadlineIsFailedWithTheCpuAnswerComplete()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = token => Task.Delay(Timeout.Infinite, token);
            try
            {
                var root = await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
                Assert.False(string.IsNullOrEmpty(root.GetProperty("cpu").GetProperty("state").GetString()));
                Assert.True(root.GetProperty("cpu").GetProperty("days_total").GetInt32() > 0);
                var planRisk = root.GetProperty("plan_risk");
                Assert.Equal("failed", planRisk.GetProperty("state").GetString());
                Assert.Equal(string.Create(CultureInfo.InvariantCulture,
                        $"The plan risk read timed out after {DarlingMcpHeadroomPlanRisk.ReadSeconds} s, so no plan risks are given. The CPU answer is complete."),
                    planRisk.GetProperty("sentence").GetString());
                Assert.Equal(0, planRisk.GetProperty("queries").GetArrayLength());
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = null;
            }
        });
    }

    [Fact]
    public async Task AThrowingReadIsFailedNamingTheExceptionType()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await QueryRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = _ => Task.FromException(new InvalidOperationException("seam"));
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("failed", node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU answer is complete.",
                    node.GetProperty("sentence").GetString());
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = null;
            }
        });
    }

    [Fact]
    public void TheSectionNeverPassesItsByteCapAndCountsTheQueriesItCuts()
    {
        var entries = Enumerable.Range(1, PlanRiskEngine.QueriesShown).Select(i => new PlanRiskEntry(
            "0xF0" + i.ToString(CultureInfo.InvariantCulture), new string('\u00e9', 900), 1000.0 * i, i, PlanRiskEngine.SignalGrant,
            PlanRiskEngine.EntryCrossesWithGrowth, 1.5m, PlanRiskEngine.LinePerQueryGrantCap, 52428, PlanRiskEngine.LineSourcePlan, 40960, 60000,
            null, null, "estimated", ["Sort"], "At 1.5x data, this query's estimated memory grant (40.0 MB today) would pass the 51.2 MB one query can be granted here. " + PlanRiskEngine.NotAForecastClause))
            .ToList();
        var result = new PlanRiskResult(PlanRiskEngine.StatePlanRisk, "sentence", 10, 10, 0, 0, entries, 2,
            [PlanRiskEngine.SeekTippingPointLeftOut], [], null, null);

        /* Uncut, the five long entries pass the cap, so the fit must drop some. */
        Assert.True(JsonSerializer.SerializeToUtf8Bytes(DarlingMcpHeadroomPlanRisk.Node(result, entries.Count), McpHelpers.JsonOptions).Length
            > DarlingMcpHeadroomPlanRisk.SectionBytes);

        var fittedNode = DarlingMcpHeadroomPlanRisk.Fitted(result, DarlingMcpHeadroomPlanRisk.SectionBytes);
        Assert.True(JsonSerializer.SerializeToUtf8Bytes(fittedNode, McpHelpers.JsonOptions).Length <= DarlingMcpHeadroomPlanRisk.SectionBytes);
        var fitted = Element(fittedNode);
        int shown = fitted.GetProperty("queries").GetArrayLength();
        Assert.InRange(shown, 0, entries.Count - 1);
        Assert.Equal(2 + entries.Count - shown, fitted.GetProperty("queries_left_off").GetInt32());
        Assert.Contains(string.Create(CultureInfo.InvariantCulture, $"queries_left_off counts {2 + entries.Count - shown} flagged queries"),
            fitted.GetProperty("queries_note").GetString(), StringComparison.Ordinal);

        var none = Element(DarlingMcpHeadroomPlanRisk.Fitted(result, 0));
        Assert.Equal(0, none.GetProperty("queries").GetArrayLength());
        Assert.Equal(2 + entries.Count, none.GetProperty("queries_left_off").GetInt32());
        Assert.Equal("plan_risk", none.GetProperty("state").GetString());
    }

    [Fact]
    public async Task TheWholeReplyWithPlanRiskFitsTheBudget()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
            for (int i = 1; i <= 10; i++)
            {
                await QueryRowAsync(c, ct, i, Matched.AddMinutes(30), "0xE" + i.ToString("00", CultureInfo.InvariantCulture), 10_000_000L * i, CrossingPlanXml);
            }
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: HeadroomCeilingsReadLiveTests.AsOfText, include_hours: true, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, json.Length.ToString(CultureInfo.InvariantCulture));
            var root = JsonDocument.Parse(json).RootElement;
            Assert.False(root.TryGetProperty("status", out _), json);
            var planRisk = root.GetProperty("plan_risk");
            Assert.Equal("plan_risk", planRisk.GetProperty("state").GetString());
            Assert.Equal(10, planRisk.GetProperty("queries_checked").GetInt32());
            int listed = planRisk.GetProperty("queries").GetArrayLength();
            Assert.InRange(listed, 0, PlanRiskEngine.QueriesShown);
            Assert.Equal(10 - listed, planRisk.GetProperty("queries_left_off").GetInt32());
            /* The reply is written compact with the options the section's cut measures with, so its own bytes are the section's. */
            Assert.True(Encoding.UTF8.GetByteCount(planRisk.GetRawText()) <= DarlingMcpHeadroomPlanRisk.SectionBytes);
        });
    }

    /// <summary>Times one full get_headroom_projection call and one plan risk section read on the seeded scratch store, each after one
    /// untimed warm-up call. Both milliseconds go to the test output and the console, marked PLANRISK-TIMING.</summary>
    [Fact]
    public async Task TimeFullProjection()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
            for (int i = 1; i <= 10; i++)
            {
                await QueryRowAsync(c, ct, i, Matched.AddMinutes(30), "0xE" + i.ToString("00", CultureInfo.InvariantCulture), 10_000_000L * i, CrossingPlanXml);
            }
        }, async (postgres, ct) =>
        {
            await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
            await SectionAsync(postgres, ct);

            var full = Stopwatch.StartNew();
            var root = await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
            full.Stop();
            var section = Stopwatch.StartNew();
            var node = await SectionAsync(postgres, ct);
            section.Stop();

            Assert.Equal("plan_risk", root.GetProperty("plan_risk").GetProperty("state").GetString());
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            var line = string.Create(CultureInfo.InvariantCulture,
                $"PLANRISK-TIMING full_ms={full.Elapsed.TotalMilliseconds:0.0} section_ms={section.Elapsed.TotalMilliseconds:0.0} without_section_ms={full.Elapsed.TotalMilliseconds - section.Elapsed.TotalMilliseconds:0.0}");
            TestContext.Current.TestOutputHelper?.WriteLine(line);
            Console.WriteLine(line);
        });
    }
}
