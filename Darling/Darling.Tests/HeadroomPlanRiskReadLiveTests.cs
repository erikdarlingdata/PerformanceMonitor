/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
using PerformanceMonitor.Darling.Storage;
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

    internal static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, CancellationToken ct, int seconds = 30, int serverId = 0, string? server = null) =>
        Element((await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
            postgres, serverId == 0 ? BoxId : serverId, server ?? BoxServer, "get_headroom_projection", AsOf, 21, seconds, null, ct)).Node);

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
            /* The plan's own line was read from no semaphore snapshot, so it names none. */
            Assert.False(line.TryGetProperty("snapshot_utc", out _));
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
            Assert.Contains("1 of them had no stored plan the section could read (0 too large to read", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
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
            var sentence = node.GetProperty("sentence").GetString();
            Assert.Contains("The 1 query with the most CPU has no stored plan the section could read", sentence, StringComparison.Ordinal);
            /* #11073: the retention in words, never the setting's key. */
            Assert.EndsWith("The store keeps a plan only for the plan content retention period after it was last seen, so an older plan may have been purged.",
                sentence, StringComparison.Ordinal);
            Assert.DoesNotContain("plan_content_retention_days", sentence, StringComparison.Ordinal);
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
            try
            {
                /* The section's own deadline, at 1 s: a parse stalled past it answers failed, the timeout named. */
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = token => Task.Delay(Timeout.Infinite, token);
                var node = await SectionAsync(postgres, ct, seconds: 1);
                Assert.Equal("failed", node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read timed out after 1 s, so no plan risks are given. The CPU answer is complete.", node.GetProperty("sentence").GetString());
                Assert.Equal(0, node.GetProperty("queries").GetArrayLength());

                /* A timeout inside the whole answer leaves the CPU answer complete. */
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = _ => Task.FromException(new TimeoutException("seam"));
                var root = await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
                Assert.False(string.IsNullOrEmpty(root.GetProperty("cpu").GetProperty("state").GetString()));
                Assert.True(root.GetProperty("cpu").GetProperty("days_total").GetInt32() > 0);
                var planRisk = root.GetProperty("plan_risk");
                Assert.Equal("failed", planRisk.GetProperty("state").GetString());
                Assert.Equal(string.Create(CultureInfo.InvariantCulture,
                        $"The plan risk read timed out after {DarlingMcpHeadroomPlanRisk.ReadSeconds} s, so no plan risks are given. The CPU answer is complete."),
                    planRisk.GetProperty("sentence").GetString());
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
    public void TheQueriesNoteReadsInTheSingularAtOneAndThePluralAboveIt()
    {
        /* #11072: each count in the note takes its own number. */
        static PlanRiskEntry Entry(int i) => new(
            "0xF0" + i.ToString(CultureInfo.InvariantCulture), "Sales", 1000.0 * i, i, PlanRiskEngine.SignalGrant,
            PlanRiskEngine.EntryCrossesWithGrowth, 1.5m, PlanRiskEngine.LinePerQueryGrantCap, 52428, PlanRiskEngine.LineSourcePlan, 40960, 60000,
            null, null, "estimated", ["Sort"], "sentence");
        static string? Note(int listed, int shown)
        {
            var result = new PlanRiskResult(PlanRiskEngine.StatePlanRisk, "sentence", 10, 10, 0, 0,
                Enumerable.Range(1, listed).Select(Entry).ToList(), 0, [PlanRiskEngine.SeekTippingPointLeftOut], [], null, null);
            return Element(DarlingMcpHeadroomPlanRisk.Node(result, shown)).GetProperty("queries_note").GetString();
        }

        Assert.Equal("The reply budget listed 1 of the 2 queries the section shows, so queries_left_off counts 1 flagged query left off the list.", Note(2, 1));
        Assert.Equal("The reply budget listed 0 of the 2 queries the section shows, so queries_left_off counts 2 flagged queries left off the list.", Note(2, 0));
        Assert.Equal("The reply budget listed 0 of the 1 query the section shows, so queries_left_off counts 1 flagged query left off the list.", Note(1, 0));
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

    /// <summary>A plan whose grant never scales (desired equals required), so it is judged and never listed.</summary>
    private static readonly string FixedPlanXml = PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(40960, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000))));

    /// <summary>One query_stats row with every column the plan read and the spill read take.</summary>
    private static Task FullRowAsync(
        NpgsqlConnection c, CancellationToken ct, long id, DateTime at, string hash, long cpuMicroseconds, string? planXml = null,
        long? planBytes = null, long maxGrantKb = 0, byte[]? digest = null, string? planHandle = null, long spills = 0) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, query_plan_xml_bytes, max_grant_kb, query_plan_digest)
VALUES ($3, $4, $1, $2, 'db', $5, $5 || '_SQL', $10, 0, 400, $6, $6, 10, $11, 3600, $7, $8, $9, $12)",
        BoxId, BoxServer, id, DarlingMcpTestData.Naive(at), hash, cpuMicroseconds,
        (object?)planXml ?? DBNull.Value, planBytes is { } b ? (object)b : DBNull.Value, maxGrantKb,
        (object?)planHandle ?? DBNull.Value, spills, (object?)digest ?? DBNull.Value);

    /// <summary>A captured oversized backlog copy of <paramref name="hash"/>'s row under <paramref name="planHandle"/>.</summary>
    private static Task BacklogAsync(NpgsqlConnection c, CancellationToken ct, string hash, string planHandle, DateTime capturedAt, string planXml = CrossingPlanXml) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.oversized_plan_backlog (server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset, database_name, query_hash, observed_bytes, first_seen_at, last_seen_at, plan_xml, captured_at, attempt_count)
VALUES ($1, 'query_stats', $2, $3 || '_SQL', 0, 400, 'db', $3, 600000, $4, $4, $5, $4, 0)",
        BoxId, planHandle, hash, DarlingMcpTestData.Naive(capturedAt), planXml);

    internal static Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>> Rollups(RollupAvailability availability) =>
        (_, _) => ValueTask.FromResult((availability, new RollupCoverage(new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal))));

    [Fact]
    public async Task AHashWhoseNewestHundredSamplesHoldNoPlanCountsInPlansMissingThoughAnOlderRowDoes()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(1), "0xN01", 50_000_000, CrossingPlanXml);
            for (int i = 0; i < DarlingHeadroomReader.PlanRiskRecentRows; i++)
            {
                await FullRowAsync(c, ct, 100 + i, Matched.AddMinutes(2).AddSeconds(10 * i), "0xN01", 1_000_000);
            }
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
        });
    }

    [Fact]
    public async Task TwoRowsAtTheNewestTimePickTheLargerGrantsPlan()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xT01", 50_000_000, CrossingPlanXml, maxGrantKb: 4096);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xT01", 50_000_000, FixedPlanXml, maxGrantKb: 1024);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xT02", 40_000_000, FixedPlanXml, maxGrantKb: 4096);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xT02", 40_000_000, CrossingPlanXml, maxGrantKb: 1024);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(2, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal("0xT01", Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("query_hash").GetString());
        });
    }

    [Fact]
    public async Task ADigestWithNoDimensionRowCountsAsMissing()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xD01", 50_000_000, digest: [0xde, 0xad, 0xbe, 0xef]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_too_large").GetInt32());
        });
    }

    [Fact]
    public async Task MoreThanAHundredRowsAtTheNewestTimeKeepTheLargerGrantsPlan()
    {
        /* #10978: 101 rows of one hash at its newest collection_time. The larger grant's row is stored first and the cut to the newest 100
           keeps it, so its plan is the one read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xL01", 50_000_000, CrossingPlanXml, maxGrantKb: 4096);
            for (int i = 0; i < DarlingHeadroomReader.PlanRiskRecentRows; i++)
            {
                await FullRowAsync(c, ct, 100 + i, Matched.AddMinutes(30), "0xL01", 1_000, FixedPlanXml, maxGrantKb: 1024);
            }
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal("0xL01", Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("query_hash").GetString());
        });
    }

    [Fact]
    public async Task ANewerDigestWithNoDimensionRowDoesNotHideAnOlderReadablePlan()
    {
        /* #10978: after a retention gap the newest sample's digest has no content row. The older samples, one inline and one by a digest
           whose dimension row is kept, are among the newest 100, so the newest of them with stored content is read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, now())", new byte[] { 0x0a, 0x0b }, CrossingPlanXml);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xG01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xG01", 50_000_000, digest: [0xde, 0xad, 0xbe, 0xef]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(10), "0xG02", 40_000_000, FixedPlanXml);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(20), "0xG02", 40_000_000, digest: [0x0a, 0x0b]);
            await FullRowAsync(c, ct, 5, Matched.AddMinutes(30), "0xG02", 40_000_000, digest: [0xfe, 0xed]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(2, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            var listed = node.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_hash").GetString()).OrderBy(h => h, StringComparer.Ordinal).ToList();
            Assert.Equal(["0xG01", "0xG02"], listed);
        });
    }

    /// <summary>A plan dimension row under <paramref name="digest"/> with the given text and gzip bytes (null for none).</summary>
    private static Task DimRowAsync(NpgsqlConnection c, CancellationToken ct, byte[] digest, string? xml, byte[]? gz) => DarlingMcpTestData.ExecAsync(c, ct,
        "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen) VALUES ($1, $2, $3, now())",
        digest, (object?)xml ?? DBNull.Value, (object?)gz ?? DBNull.Value);

    private static List<string?> ListedHashes(JsonElement node) =>
        node.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_hash").GetString()).OrderBy(h => h, StringComparer.Ordinal).ToList();

    [Fact]
    public async Task ANewerEmptyInlinePlanDoesNotHideAnOlderReadablePlan()
    {
        /* #10992: the newest sample holds an empty inline xml string (0xZ01) or only whitespace (0xZ02). Neither is a plan, so the older
           sample's crossing plan is read and listed, and neither query counts as a plan the section could not read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xZ01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xZ01", 50_000_000, "");
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(10), "0xZ02", 40_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xZ02", 40_000_000, " \r\n\t ");
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(2, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(["0xZ01", "0xZ02"], ListedHashes(node));
            Assert.All(node.GetProperty("queries").EnumerateArray(), q => Assert.Equal(1.3m, q.GetProperty("crossing_multiplier").GetDecimal()));
            Assert.DoesNotContain("had no stored plan the section could read", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ANewerDigestWhoseDimensionRowIsEmptyDoesNotHideAnOlderReadablePlan()
    {
        /* #10992: the newest sample's digest has a dimension row, but it holds empty text and no gzip bytes (0xY01), no text and empty gzip
           bytes (0xY02), or only whitespace (0xY03). None is a plan, so each older sample's crossing plan is read and listed. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x10, 0x01], "", null);
            await DimRowAsync(c, ct, [0x10, 0x02], null, Array.Empty<byte>());
            await DimRowAsync(c, ct, [0x10, 0x03], "  \n  ", null);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xY01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xY01", 50_000_000, digest: [0x10, 0x01]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(10), "0xY02", 40_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xY02", 40_000_000, digest: [0x10, 0x02]);
            await FullRowAsync(c, ct, 5, Matched.AddMinutes(10), "0xY03", 30_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 6, Matched.AddMinutes(30), "0xY03", 30_000_000, digest: [0x10, 0x03]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(3, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(["0xY01", "0xY02", "0xY03"], ListedHashes(node));
            Assert.DoesNotContain("had no stored plan the section could read", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ADimensionRowWithEmptyTextAndGzipBytesIsReadFromItsGzipBytes()
    {
        /* #10992: empty text beside real gzip bytes is the gzip plan, not an empty plan. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x20, 0x01], "", PayloadDimensions.CompressContent(CrossingPlanXml));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xW01", 50_000_000, digest: [0x20, 0x01]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(1.3m, Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("crossing_multiplier").GetDecimal());
        });
    }

    [Fact]
    public async Task AQueryWithOnlyEmptyStoredPlansStillCountsInPlansMissing()
    {
        /* #10992: with no readable row to fall through to, an empty inline plan (0xV01) and an empty dimension row (0xV02) count in
           plans_missing as before, and with no other candidate the section is unavailable. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x30, 0x01], "", null);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xV01", 50_000_000, "");
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xV02", 40_000_000, digest: [0x30, 0x01]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(2, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
            Assert.Contains("None of the 2 queries with the most CPU has a stored plan", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheBacklogCopyUnderATooLargeRowsKeyIsReadOnlyWhenCapturedInsideTheLookbackByAsOf()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xB01", 50_000_000, planBytes: 600_000, planHandle: "0xPH01");
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xB02", 40_000_000, planBytes: 600_000, planHandle: "0xPH02");
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xB03", 30_000_000, planBytes: 600_000, planHandle: "0xPH03");
            await BacklogAsync(c, ct, "0xB01", "0xPH01", Matched.AddHours(1));
            await BacklogAsync(c, ct, "0xB02", "0xPH02", AsOf.AddHours(1));
            await BacklogAsync(c, ct, "0xB03", "0xPH03", HeadroomCeilingsReadLiveTests.From.AddHours(-1));
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(2, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
            Assert.Equal("0xB01", query.GetProperty("query_hash").GetString());
            Assert.Equal(1.3m, query.GetProperty("crossing_multiplier").GetDecimal());
        });
    }

    [Fact]
    public async Task ANewerEmptyBacklogCopyDoesNotHideAnOlderReadableCopy()
    {
        /* #10992: two too-large rows under different plan handles. The newer captured backlog copy is an empty string, so the older captured
           copy, a crossing plan, is read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xU01", 50_000_000, planBytes: 600_000, planHandle: "0xPH11");
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xU01", 50_000_000, planBytes: 600_000, planHandle: "0xPH12");
            await BacklogAsync(c, ct, "0xU01", "0xPH11", Matched.AddHours(1));
            await BacklogAsync(c, ct, "0xU01", "0xPH12", Matched.AddMinutes(90), "");
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(1.3m, Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("crossing_multiplier").GetDecimal());
        });
    }

    [Fact]
    public async Task ANewerDigestWhoseGzipInflatesToNoContentDoesNotHideAnOlderReadablePlan()
    {
        /* #10992: the default write path and the recompression maintenance store a plan's text through CompressContent with NULL text.
           The newest sample's dimension row is CompressContent("") (0xX01, the zero-byte case: GZipStream writes nothing for "", so the
           store's octet_length test passes it over before any inflate) or the gzip of whitespace (0xX02, inflated and passed over), and
           the older sample's crossing plan is listed. 0xX04 has exactly two newer digests whose gzip is whitespace above its readable
           sample, so it is listed on the third read (#11011). 0xX03 has three, one per read, so it counts in plans_missing. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x40, 0x01], null, PayloadDimensions.CompressContent(""));
            await DimRowAsync(c, ct, [0x40, 0x02], null, PayloadDimensions.CompressContent(" \r\n\t "));
            await DimRowAsync(c, ct, [0x40, 0x03], null, PayloadDimensions.CompressContent(" "));
            await DimRowAsync(c, ct, [0x40, 0x04], null, PayloadDimensions.CompressContent("  "));
            await DimRowAsync(c, ct, [0x40, 0x05], null, PayloadDimensions.CompressContent("\n"));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xX01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xX01", 50_000_000, digest: [0x40, 0x01]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(10), "0xX02", 40_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xX02", 40_000_000, digest: [0x40, 0x02]);
            await FullRowAsync(c, ct, 5, Matched.AddMinutes(10), "0xX03", 30_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 6, Matched.AddMinutes(20), "0xX03", 30_000_000, digest: [0x40, 0x03]);
            await FullRowAsync(c, ct, 7, Matched.AddMinutes(30), "0xX03", 30_000_000, digest: [0x40, 0x04]);
            await FullRowAsync(c, ct, 8, Matched.AddMinutes(40), "0xX03", 30_000_000, digest: [0x40, 0x05]);
            await DimRowAsync(c, ct, [0x40, 0x06], null, PayloadDimensions.CompressContent(" "));
            await DimRowAsync(c, ct, [0x40, 0x07], null, PayloadDimensions.CompressContent("\t"));
            await FullRowAsync(c, ct, 9, Matched.AddMinutes(10), "0xX04", 60_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 10, Matched.AddMinutes(20), "0xX04", 60_000_000, digest: [0x40, 0x06]);
            await FullRowAsync(c, ct, 11, Matched.AddMinutes(30), "0xX04", 60_000_000, digest: [0x40, 0x07]);
        }, async (postgres, ct) =>
        {
            Assert.Empty(PayloadDimensions.CompressContent(""));
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(3, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            /* All three cross at 1.3x, so 0xX04, with the most CPU, is shown first; the section's size decides how many of the rest it shows. */
            Assert.True(node.GetProperty("queries").GetArrayLength() > 0, "plan_risk shows no query, so the first shown cannot be 0xX04: " + node.GetRawText());
            Assert.Equal("0xX04", node.GetProperty("queries")[0].GetProperty("query_hash").GetString());
            Assert.Equal(3, node.GetProperty("queries").GetArrayLength() + node.GetProperty("queries_left_off").GetInt32());
            Assert.All(node.GetProperty("queries").EnumerateArray(), q => Assert.Equal(1.3m, q.GetProperty("crossing_multiplier").GetDecimal()));
        });
    }

    [Fact]
    public async Task ATooLargePlanWhoseOnlyBacklogCopyIsEmptyCountsInPlansTooLarge()
    {
        /* #10992: a too-large row whose only captured backlog copy is empty has no usable copy, so it is a too-large plan, not a missing one. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xK01", 50_000_000, planBytes: 600_000, planHandle: "0xPH21");
            await BacklogAsync(c, ct, "0xK01", "0xPH21", Matched.AddHours(1), "");
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(1, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
        });
    }

    [Fact]
    public async Task TextOfOnlyANoBreakSpaceIsContentToThePickAndToTheRead()
    {
        /* #10992: content is any character other than space, tab, CR or LF, in the store's test and the read's alike. U+00A0 is content to
           both: the newest inline plan (0xA01) and the newest dimension text (0xA02, beside gzip of a crossing plan) are picked, fail to
           parse and count in plans_missing, and the older readable sample is not read. Were the read to call it whitespace, 0xA02's gzip
           plan would be read and listed. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x50, 0x01], "\u00A0", PayloadDimensions.CompressContent(CrossingPlanXml));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xA01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xA01", 50_000_000, "\u00A0");
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(10), "0xA02", 40_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xA02", 40_000_000, digest: [0x50, 0x01]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(2, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
        });
    }

    [Fact]
    public async Task AnInlinePlanAfterMoreThanSixtyFourWhitespaceCharactersIsReadAndListed()
    {
        /* #10992: the first 64 characters are all whitespace, so the whole-text test finds the plan that follows and it is read. */
        string plan = new string(' ', 40) + "\r\n" + new string('\t', 30) + CrossingPlanXml[CrossingPlanXml.IndexOf("<ShowPlanXML", StringComparison.Ordinal)..];
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xS01", 50_000_000, plan);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(1.3m, Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("crossing_multiplier").GetDecimal());
        });
    }

    [Fact]
    public async Task BlankDimensionTextBesideGzipThatDoesNotInflateCountsInPlansMissing()
    {
        /* #10992: blank text sends the read to the gzip bytes, and bytes that are not gzip are an unreadable plan, counted in plans_missing
           beside a readable candidate rather than failing the section. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x60, 0x01], " ", [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b]);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xC01", 50_000_000, digest: [0x60, 0x01]);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xC02", 40_000_000, CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(["0xC02"], ListedHashes(node));
        });
    }

    /// <summary>The byte order mark, U+FEFF.</summary>
    private const string Bom = "\uFEFF";

    [Fact]
    public async Task APlanOfOnlyAByteOrderMarkIsBlankAsTextAndAsGzip()
    {
        /* #11011: the gzip read drops a leading U+FEFF, so gzip of only a BOM inflates to no content, and text of only a BOM is no content
           to the store's test and the read's alike. Each newest sample holds a BOM, alone or with whitespace: inline (0xF01, 0xF02),
           dimension text (0xF03, 0xF04), gzip (0xF05, 0xF06) and gzip of two BOMs (0xF07, which inflates to one BOM). Each falls through
           to its older crossing plan, which is read and listed (9 crossing plans, shown or left off for the section's size). 0xF08's only sample is a BOM as dimension text beside gzip of a crossing plan, read
           from the gzip. 0xF09's newer captured backlog copy is a BOM, so its older captured copy is read. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x70, 0x03], Bom, null);
            await DimRowAsync(c, ct, [0x70, 0x04], Bom + " \r\n", null);
            await DimRowAsync(c, ct, [0x70, 0x05], null, PayloadDimensions.CompressContent(Bom));
            await DimRowAsync(c, ct, [0x70, 0x06], null, PayloadDimensions.CompressContent(Bom + " \r\n"));
            await DimRowAsync(c, ct, [0x70, 0x07], null, PayloadDimensions.CompressContent(Bom + Bom));
            await DimRowAsync(c, ct, [0x70, 0x08], Bom, PayloadDimensions.CompressContent(CrossingPlanXml));
            string[] newer = [Bom, Bom + " \r\n"];
            for (int i = 1; i <= 7; i++)
            {
                string hash = "0xF0" + i.ToString(CultureInfo.InvariantCulture);
                long cpu = (100 - i) * 1_000_000L;
                await FullRowAsync(c, ct, 10 * i, Matched.AddMinutes(10), hash, cpu, CrossingPlanXml);
                await FullRowAsync(c, ct, 10 * i + 1, Matched.AddMinutes(30), hash, cpu, i <= 2 ? newer[i - 1] : null, digest: i <= 2 ? null : [0x70, (byte)i]);
            }

            await FullRowAsync(c, ct, 80, Matched.AddMinutes(30), "0xF08", 92_000_000, digest: [0x70, 0x08]);
            await FullRowAsync(c, ct, 90, Matched.AddMinutes(10), "0xF09", 91_000_000, planBytes: 600_000, planHandle: "0xPH71");
            await FullRowAsync(c, ct, 91, Matched.AddMinutes(30), "0xF09", 91_000_000, planBytes: 600_000, planHandle: "0xPH72");
            await BacklogAsync(c, ct, "0xF09", "0xPH71", Matched.AddHours(1));
            await BacklogAsync(c, ct, "0xF09", "0xPH72", Matched.AddMinutes(90), Bom);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(9, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(9, node.GetProperty("queries").GetArrayLength() + node.GetProperty("queries_left_off").GetInt32());
            Assert.All(node.GetProperty("queries").EnumerateArray(), q => Assert.Equal(1.3m, q.GetProperty("crossing_multiplier").GetDecimal()));
        });
    }

    [Fact]
    public async Task AGzipPlanMissingItsEightByteTrailerIsJudgedAsTheWholePlan()
    {
        /* #11011: a gzip member cut before its CRC32 and size trailer still holds every deflate block. .NET's GZipStream inflates it to the
           whole plan without an exception, so the plan is judged: 0xR01's newest sample is its crossing plan's gzip less the last 8 bytes,
           over an older plan that is never listed, and 0xR01 is listed at 1.3x. */
        byte[] whole = PayloadDimensions.CompressContent(CrossingPlanXml);
        byte[] cut = whole[..^8];
        Assert.Equal(CrossingPlanXml, PayloadDimensions.DecompressContent(cut));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x71, 0x01], null, cut);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xR01", 50_000_000, FixedPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xR01", 50_000_000, digest: [0x71, 0x01]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(1.3m, Assert.Single(node.GetProperty("queries").EnumerateArray()).GetProperty("crossing_multiplier").GetDecimal());
        });
    }

    [Fact]
    public async Task APlanWithALeadingByteOrderMarkIsJudgedAsInlineTextAsDimensionTextAndAsGzip()
    {
        /* #11011, #11025: the gzip read drops a leading U+FEFF, and the parse drops every leading one from text, so the same crossing plan
           after a BOM is judged and listed whether it is stored inline (0xE01), as dimension text (0xE02) or as gzip (0xE03). The plan holds
           a second U+FEFF in its StatementText value, which is the plan's own text and is kept. */
        string plan = CrossingPlanXml.Replace("ORDER BY a\"", "ORDER BY a" + Bom + "\"", StringComparison.Ordinal);
        Assert.NotEqual(CrossingPlanXml, plan);
        Assert.Equal(plan, DarlingPlanRiskRead.WithoutLeadingBom(Bom + plan));
        Assert.Equal(plan, DarlingPlanRiskRead.WithoutLeadingBom(Bom + Bom + plan));
        Assert.Equal(plan, DarlingPlanRiskRead.WithoutLeadingBom(Bom + Bom + Bom + plan));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x73, 0x02], Bom + plan, null);
            await DimRowAsync(c, ct, [0x73, 0x03], null, PayloadDimensions.CompressContent(Bom + plan));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, Bom + plan);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xE02", 40_000_000, digest: [0x73, 0x02]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xE03", 30_000_000, digest: [0x73, 0x03]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(3, node.GetProperty("plans_parsed").GetInt32());
            var queries = node.GetProperty("queries");
            Assert.True(queries.GetArrayLength() > 0, "plan_risk shows no query: " + node.GetRawText());
            /* All three cross at 1.3x, so 0xE01, with the most CPU, is shown first; the section's size decides how many of the rest it shows. */
            Assert.Equal("0xE01", queries[0].GetProperty("query_hash").GetString());
            Assert.Equal(3, queries.GetArrayLength() + node.GetProperty("queries_left_off").GetInt32());
            Assert.All(queries.EnumerateArray(), q => Assert.Equal(1.3m, q.GetProperty("crossing_multiplier").GetDecimal()));
        });
    }

    [Fact]
    public async Task APlanWithTwoLeadingByteOrderMarksIsJudgedAsInlineTextAsDimensionTextAndAsGzip()
    {
        /* #11025: the gzip read drops one leading U+FEFF and the parse drops every leading one, so a crossing plan after two BOMs is judged
           and listed alike stored inline (0xB01), as dimension text (0xB02) and as gzip (0xB03, which inflates to one BOM and the plan). */
        string twice = Bom + Bom + CrossingPlanXml;
        Assert.Equal(Bom + CrossingPlanXml, PayloadDimensions.DecompressContent(PayloadDimensions.CompressContent(twice)));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x74, 0x02], twice, null);
            await DimRowAsync(c, ct, [0x74, 0x03], null, PayloadDimensions.CompressContent(twice));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xB01", 50_000_000, twice);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xB02", 40_000_000, digest: [0x74, 0x02]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xB03", 30_000_000, digest: [0x74, 0x03]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(3, node.GetProperty("plans_parsed").GetInt32());
            var queries = node.GetProperty("queries");
            Assert.True(queries.GetArrayLength() > 0, "plan_risk shows no query: " + node.GetRawText());
            Assert.Equal("0xB01", queries[0].GetProperty("query_hash").GetString());
            Assert.Equal(3, queries.GetArrayLength() + node.GetProperty("queries_left_off").GetInt32());
            Assert.All(queries.EnumerateArray(), q => Assert.Equal(1.3m, q.GetProperty("crossing_multiplier").GetDecimal()));
        });
    }

    [Fact]
    public async Task APlanAtTheParseCapAfterALeadingByteOrderMarkIsParsedAsTextAndAsGzip()
    {
        /* #11025: the parse cap measures the UTF-8 bytes of the text after its leading BOMs are dropped. An XML comment of U+00E9 (2 bytes
           in UTF-8, 1 character), and one ASCII x when the byte count left is odd, pads the crossing plan to exactly the cap's bytes, and a
           BOM goes before it: stored inline (0xT01) and as gzip (0xT02) it is parsed in both forms. 0xT03 (inline)
           and 0xT04 (gzip) are the same with one more x, one byte over the cap, so both count in plans_too_large. The padded plan holds about
           half as many characters as bytes, so a cap that counted characters would parse 0xT03 and 0xT04. The gzip forms carry two BOMs:
           the inflate drops one, so one still reaches the cap, which on the gzip path too measures the text after the strip. */
        int left = (int)DarlingPlanRiskRead.PlanRiskMaxParseBytes - Encoding.UTF8.GetByteCount(CrossingPlanXml) - "<!---->".Length;
        string padding = new string('\u00E9', left / 2) + new string('x', left % 2);
        string atCap = CrossingPlanXml.Replace("<BatchSequence>", "<!--" + padding + "--><BatchSequence>", StringComparison.Ordinal);
        string overCap = CrossingPlanXml.Replace("<BatchSequence>", "<!--" + padding + "x--><BatchSequence>", StringComparison.Ordinal);
        Assert.Equal(DarlingPlanRiskRead.PlanRiskMaxParseBytes, Encoding.UTF8.GetByteCount(atCap));
        Assert.Equal(DarlingPlanRiskRead.PlanRiskMaxParseBytes + 1, Encoding.UTF8.GetByteCount(overCap));
        Assert.True(overCap.Length < DarlingPlanRiskRead.PlanRiskMaxParseBytes, "the over-cap plan is not under the cap in characters");
        byte[] atCapGz = PayloadDimensions.CompressContent(Bom + Bom + atCap);
        Assert.Equal(Bom + atCap, PayloadDimensions.DecompressContent(atCapGz));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x75, 0x02], null, atCapGz);
            await DimRowAsync(c, ct, [0x75, 0x04], null, PayloadDimensions.CompressContent(Bom + Bom + overCap));
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xT01", 50_000_000, Bom + atCap);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xT02", 40_000_000, digest: [0x75, 0x02]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xT03", 30_000_000, Bom + overCap);
            await FullRowAsync(c, ct, 4, Matched.AddMinutes(30), "0xT04", 20_000_000, digest: [0x75, 0x04]);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(2, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(2, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
        });
    }

    [Fact]
    public async Task AGzipPlanCutInsideItsDeflateDataCountsInPlansMissingAndItsOlderPlanIsNotRead()
    {
        /* #11011: a gzip plan cut at half its length, inside its deflate data. .NET's GZipStream returns the text the blocks it holds inflate
           to, a non-blank start of the plan, without an exception. That text is content, so the read keeps the pick (only gzip that inflates
           to no content is passed over for an older sample), the parse fails and 0xQ01 counts in plans_missing: its older crossing plan is
           not read and not listed. 0xQ02's readable plan keeps the section answering. */
        byte[] whole = PayloadDimensions.CompressContent(CrossingPlanXml);
        byte[] cut = whole[..(whole.Length / 2)];
        string? start = PayloadDimensions.DecompressContent(cut);
        Assert.NotNull(start);
        Assert.True(start.Length > 0 && start.Length < CrossingPlanXml.Length && CrossingPlanXml.StartsWith(start, StringComparison.Ordinal),
            $"the cut gzip inflated to {start.Length} characters, not a non-empty start of the {CrossingPlanXml.Length}-character plan");
        Assert.True(DarlingHeadroomReader.HasPlanContent(start));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await DimRowAsync(c, ct, [0x72, 0x01], null, cut);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(10), "0xQ01", 50_000_000, CrossingPlanXml);
            await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xQ01", 50_000_000, digest: [0x72, 0x01]);
            await FullRowAsync(c, ct, 3, Matched.AddMinutes(30), "0xQ02", 40_000_000, CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("plan_risk", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(1, node.GetProperty("plans_missing").GetInt32());
            Assert.Equal(["0xQ02"], ListedHashes(node));
        });
    }

    [Fact]
    public async Task LargestGrantGivenIsTheHighestAmongTheCandidatesNewestRowsOnly()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            for (int i = 1; i <= DarlingHeadroomReader.PlanRiskCandidates; i++)
            {
                await FullRowAsync(c, ct, i, Matched.AddMinutes(30), "0xG" + i.ToString("00", CultureInfo.InvariantCulture), 20_000_000, maxGrantKb: 1000 + i);
            }

            /* The eleventh hash by CPU is no candidate, so its larger grant is not read. */
            await FullRowAsync(c, ct, 99, Matched.AddMinutes(30), "0xG99", 1_000_000, maxGrantKb: 99_999);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(DarlingHeadroomReader.PlanRiskCandidates, node.GetProperty("queries_checked").GetInt32());
            Assert.Equal(1000 + DarlingHeadroomReader.PlanRiskCandidates, node.GetProperty("largest_grant_given_kb").GetInt64());
        });
    }

    [Fact]
    public async Task SpillingRowsAreListedWithTheirSpillsAndIntervalExecutionsAndARowAtTheFloorIsNot()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xS01", 50_000_000, spills: 4);
            /* At the floor itself (the lookback start on a store with no rollups): instant rows read (floor, as_of]. */
            await FullRowAsync(c, ct, 2, HeadroomCeilingsReadLiveTests.From, "0xS01", 0, spills: 7);
        }, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("plan_risk", node.GetProperty("state").GetString());
                var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
                Assert.Equal("spills_today", query.GetProperty("state").GetString());
                Assert.Equal(4, query.GetProperty("spills").GetInt64());
                Assert.Equal(10, query.GetProperty("executions_in_spill_intervals").GetInt64());
                Assert.Equal(Matched.AddMinutes(30), query.GetProperty("last_spill_utc").GetDateTime().ToUniversalTime());
                Assert.Equal(JsonValueKind.Null, node.GetProperty("spill_reach_note").ValueKind);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }
        });
    }

    /// <summary>#11039: a crossing plan and a spilling query, so both signals have a query to list.</summary>
    internal static async Task GrantAndSpillAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await CpuHourAsync(c, ct, Matched);
        await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xE01", 50_000_000, CrossingPlanXml, maxGrantKb: 2048);
        await FullRowAsync(c, ct, 2, Matched.AddMinutes(30), "0xS01", 40_000_000, spills: 4);
    }

    /// <summary>A hook that says it was entered, then holds until its own token is cancelled.</summary>
    private static Func<CancellationToken, Task> HeldUntilCancelled(TaskCompletionSource entered) => async token =>
    {
        entered.TrySetResult();
        await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
    };

    internal static void ClearSpillSeams()
    {
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = null;
        DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = null;
        DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
    }

    [Fact]
    public async Task ASpillsReadHeldPastItsOwnDeadlineKeepsTheRankingAndPlansAndSaysTheSpillsWereNotRead()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            /* The spills read holds until its own deadline (1 s) trips. The section's is 30 s, so only the spills read's own trips. */
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = HeldUntilCancelled(entered);
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = TimeSpan.FromSeconds(1);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.True(entered.Task.IsCompleted);
                Assert.Equal("plan_risk", node.GetProperty("state").GetString());
                Assert.Equal(2, node.GetProperty("queries_checked").GetInt32());
                Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
                Assert.False(node.GetProperty("spills_read").GetBoolean());
                var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
                Assert.Equal("0xE01", query.GetProperty("query_hash").GetString());
                Assert.Equal("crosses_with_growth", query.GetProperty("state").GetString());
                Assert.Equal(1, query.GetProperty("cpu_rank").GetInt32());
                Assert.Equal(JsonValueKind.Null, query.GetProperty("spills").ValueKind);
                Assert.Equal(JsonValueKind.Null, query.GetProperty("executions_in_spill_intervals").ValueKind);
                Assert.Equal(JsonValueKind.Null, query.GetProperty("last_spill_utc").ValueKind);
                Assert.Equal(JsonValueKind.Null, node.GetProperty("spill_reach_note").ValueKind);
                const string NotRead = "The spill read did not finish within its 1 s, so no query's spills are shown and no query is judged on its spills.";
                var assumption = Assert.Single(node.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "spills_not_read");
                Assert.Equal(NotRead, assumption.GetProperty("sentence").GetString());
                Assert.EndsWith(NotRead, node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            }
            finally
            {
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task ASpillsReadThatCompletesListsTheSpillsAndSaysTheyWereRead()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("plan_risk", node.GetProperty("state").GetString());
                Assert.True(node.GetProperty("spills_read").GetBoolean());
                var queries = node.GetProperty("queries").EnumerateArray().ToList();
                Assert.Equal(new[] { "0xS01", "0xE01" }, queries.Select(q => q.GetProperty("query_hash").GetString()).ToArray());
                var spill = queries[0];
                Assert.Equal("spills_today", spill.GetProperty("state").GetString());
                Assert.Equal(4, spill.GetProperty("spills").GetInt64());
                Assert.Equal(10, spill.GetProperty("executions_in_spill_intervals").GetInt64());
                Assert.Equal(Matched.AddMinutes(30), spill.GetProperty("last_spill_utc").GetDateTime().ToUniversalTime());
                Assert.Equal("crosses_with_growth", queries[1].GetProperty("state").GetString());
                Assert.DoesNotContain(node.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "spills_not_read");
            }
            finally
            {
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task TheSectionDeadlineTrippingDuringTheSpillsReadStillFailsTheSection()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            /* The spills read's own deadline never trips, so only the section's (1 s) can end the held read. */
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = HeldUntilCancelled(entered);
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = Timeout.InfiniteTimeSpan;
            try
            {
                var node = await SectionAsync(postgres, ct, seconds: 1);
                Assert.True(entered.Task.IsCompleted);
                Assert.Equal("failed", node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read timed out after 1 s, so no plan risks are given. The CPU answer is complete.", node.GetProperty("sentence").GetString());
                Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
                Assert.False(node.GetProperty("spills_read").GetBoolean());
            }
            finally
            {
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task APlanReadThatThrowsStopsTheHeldSpillsReadBeforeTheSectionFails()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            /* The spills read holds until its token is cancelled, and its own deadline never trips. The plan read throws once the spills
               read is held, so only the throw path's cancel can end the held read before the section answers. After the cancel the
               hook holds again on a second gate, so a throw path that does not await the spills read answers while the hook is held. */
            var spillsEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var spillsCancelSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSpills = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var spillsEnded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = async token =>
            {
                spillsEntered.TrySetResult();
                try
                {
                    await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
                }
                finally
                {
                    bool cancelled = token.IsCancellationRequested;
                    spillsCancelSeen.TrySetResult();
                    await releaseSpills.Task;
                    spillsEnded.TrySetResult(cancelled);
                }
            };
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = Timeout.InfiniteTimeSpan;
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async token =>
            {
                await spillsEntered.Task.WaitAsync(token);
                throw new InvalidOperationException("seam");
            };
            try
            {
                var section = SectionAsync(postgres, ct);
                /* A read that fails before the spills hook starts answers the section with spillsCancelSeen never set, so the wait races
                   the hook's cancel against the section and fails the test when the section answers first. */
                if (await Task.WhenAny(spillsCancelSeen.Task, section).WaitAsync(ct) != spillsCancelSeen.Task)
                {
                    var early = await section;
                    Assert.Fail("the section answered before the held spills read saw its cancel: " + early.GetRawText());
                }

                /* The second gate opens once the section answers, or after 2 s when it does not: a throw path that awaits the spills
                   read cannot answer while the hook is held, so it answers only after the gate opens, whatever the wait. */
                await Task.WhenAny(section, Task.Delay(TimeSpan.FromSeconds(2), ct));
                bool answeredWhileHeld = section.IsCompleted;
                releaseSpills.TrySetResult();
                var node = await section;
                bool endedWhenReturned = spillsEnded.Task.IsCompleted;
                Assert.Equal("failed", node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU answer is complete.",
                    node.GetProperty("sentence").GetString());
                Assert.False(answeredWhileHeld, "the section answered while the stopped spills read was still held");
                Assert.True(endedWhenReturned, "the held spills read was still running when the section answered");
                Assert.True(await spillsEnded.Task, "the held spills read ended without its token cancelled");
            }
            finally
            {
                releaseSpills.TrySetResult();
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task ASpillsReadThatThrowsAStoreErrorAfterItsOwnDeadlineTripsFailsTheSection()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            /* The spills read holds until its own deadline (1 s) trips, then throws an error that is not a cancellation. The section's
               deadline is 30 s, so the own deadline has tripped and the section's has not when the error lands. */
            var tripped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = async token =>
            {
                try
                {
                    await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
                }
                catch (OperationCanceledException)
                {
                    tripped.TrySetResult(token.IsCancellationRequested);
                }

                throw new InvalidOperationException("store error");
            };
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = TimeSpan.FromSeconds(1);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.True(tripped.Task.IsCompleted && await tripped.Task, "the spills read's own deadline did not trip before the error");
                Assert.Equal("failed", node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU answer is complete.",
                    node.GetProperty("sentence").GetString());
                Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
            }
            finally
            {
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task ThePlanReadAndTheSpillsReadBothStartBeforeEitherIsAwaited()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(GrantAndSpillAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.None);
            /* Each hook waits for the other to be entered. Run one after the other, the first never sees the second, holds until the
               section's 10 s deadline and the section fails. Run side by side, both pass and the spills are read. */
            var plansEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var spillsEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async token =>
            {
                plansEntered.TrySetResult();
                await spillsEntered.Task.WaitAsync(token);
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = async token =>
            {
                spillsEntered.TrySetResult();
                await plansEntered.Task.WaitAsync(token);
            };
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = Timeout.InfiniteTimeSpan;
            try
            {
                var node = await SectionAsync(postgres, ct, seconds: 10);
                Assert.Equal("plan_risk", node.GetProperty("state").GetString());
                Assert.True(node.GetProperty("spills_read").GetBoolean());
                Assert.True(plansEntered.Task.IsCompleted);
                Assert.True(spillsEntered.Task.IsCompleted);
                Assert.Equal(2, node.GetProperty("queries").GetArrayLength());
            }
            finally
            {
                ClearSpillSeams();
            }
        });
    }

    [Fact]
    public async Task ASpillBeforeTheReachFloorIsNotReadAndTheNoteSaysWhatDecidedTheFloor()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xS01", 50_000_000, spills: 4);
        }, async (postgres, ct) =>
        {
            /* A tiered store with no measured raw floor reaches its raw retention back from now, past this as_of. */
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.All);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
                var note = node.GetProperty("spill_reach_note").GetString()!;
                Assert.StartsWith("Spills are read from raw query_stats only, back to ", note, StringComparison.Ordinal);
                Assert.Contains("the later of the oldest raw row this store keeps (else its raw retention back from now) and the raw window get_query_trend serves", note, StringComparison.Ordinal);
                Assert.Contains("That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's 504 hours is judged.", note, StringComparison.Ordinal);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }
        });
    }

    [Fact]
    public async Task ASpillFloorPastTheWindowEndSaysTheSpillsWereNotReadNotNothingFlagged()
    {
        /* #11082: a judged plan that crosses no line and a spill the floor leaves out of reach. With the floor past as_of no spill row is
           in reach, so the answer is spills_not_read with spills_read false, never nothing_flagged, and it names the floor, not a deadline. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xR01", 50_000_000, FixedPlanXml, spills: 4);
        }, async (postgres, ct) =>
        {
            /* A tiered store with no measured raw floor reaches its raw retention back from now, past this as_of. */
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = Rollups(RollupAvailability.All);
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("spills_not_read", node.GetProperty("state").GetString());
                Assert.False(node.GetProperty("spills_read").GetBoolean());
                Assert.Equal(1, node.GetProperty("plans_parsed").GetInt32());
                Assert.Equal(0, node.GetProperty("queries").GetArrayLength());
                Assert.EndsWith("That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's 504 hours is judged.", node.GetProperty("spill_reach_note").GetString()!, StringComparison.Ordinal);
                const string OutOfReach = "No spill row is in reach: the spill floor is at or after the window end, as spill_reach_note says, so no query's spills are shown and no query is judged on its spills.";
                var assumption = Assert.Single(node.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "spills_not_read");
                Assert.Equal(OutOfReach, assumption.GetProperty("sentence").GetString());
                Assert.EndsWith(OutOfReach, node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }
        });
    }

    [Fact]
    public async Task AResourceSemaphoreRowForTheDefaultPoolsRegularSemaphoreIsTheLine()
    {
        var older = Matched.AddHours(-2);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xL01", 50_000_000, CrossingPlanXml);
            /* An older snapshot at 900 MB, then the newest: the default pool's regular semaphore at 200 MB beside its small-query
               semaphore and the internal pool's regular semaphore at 900 MB. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb)
VALUES (4, $4, $2, $3, 0, 2, 900), (1, $1, $2, $3, 0, 2, 200), (2, $1, $2, $3, 1, 2, 900), (3, $1, $2, $3, 0, 1, 900)",
                DarlingMcpTestData.Naive(Matched), BoxId, BoxServer, DarlingMcpTestData.Naive(older));
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
            var line = query.GetProperty("line");
            /* 25% of 200 MB is 51,200 KB, and the smallest k with 1,024 x 10 + 39,936 x k over 512,000 is 13. */
            Assert.Equal(PlanRiskEngine.LineSourceSemaphore, line.GetProperty("source").GetString());
            Assert.Equal(51200, line.GetProperty("kb").GetInt64());
            Assert.Equal(1.3m, query.GetProperty("crossing_multiplier").GetDecimal());
            /* The line names the newest snapshot, the one its kb was read from. */
            Assert.Equal("2026-11-25T14:00:00.0000000Z", line.GetProperty("snapshot_utc").GetString());
        });
    }

    private static int _rgId = 9000;

    /// <summary>One resource_governor_stats group row collected at <paramref name="at"/> with <paramref name="cap"/> as its
    /// request_max_memory_grant_percent (#11042).</summary>
    private static async Task GroupCapAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, int groupId, int poolId, double? cap)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.resource_governor_stats
    (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, statistics_start_time, total_cpu_usage_ms,
     total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds, request_max_memory_grant_percent)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 0, 0, 0, 0, 300, $9)",
            (long)Interlocked.Increment(ref _rgId), DarlingMcpTestData.Naive(at), BoxId, BoxServer, groupId, groupId == 2 ? "default" : "g" + groupId,
            poolId, DarlingMcpTestData.Naive(Matched.AddDays(-30)), (object?)cap ?? DBNull.Value);
    }

    private static Task SemaphoreAsync(NpgsqlConnection c, CancellationToken ct) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb)
VALUES (1, $1, $2, $3, 0, 2, 200)",
        DarlingMcpTestData.Naive(Matched), BoxId, BoxServer);

    [Fact]
    public async Task TheDefaultWorkloadGroupsStoredCapIsTheLine_AndAnotherGroupsPoolsOrLaterRowsAreNot()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xG01", 50_000_000, CrossingPlanXml);
            await SemaphoreAsync(c, ct);
            await GroupCapAsync(c, ct, Matched.AddMinutes(1), 2, 2, 50);       /* an older default group cap */
            await GroupCapAsync(c, ct, Matched.AddMinutes(10), 2, 2, 12.5);    /* the newest in the window: the line */
            await GroupCapAsync(c, ct, Matched.AddMinutes(20), 256, 2, 10);    /* another group, newer: ignored */
            await GroupCapAsync(c, ct, Matched.AddMinutes(25), 2, 1, 3);       /* the default group's id in another pool: ignored */
            await GroupCapAsync(c, ct, AsOf.AddHours(1), 2, 2, 5);             /* after the window end: ignored */
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
            var line = query.GetProperty("line");
            /* 12.5% of 200 MB is 25,600 KB, under the plan's 40,960 KB serial desired grant, so it is over the line today. */
            Assert.Equal(25600, line.GetProperty("kb").GetInt64());
            Assert.Equal(PlanRiskEngine.EntryCappedToday, query.GetProperty("state").GetString());
            var keys = node.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("grant_cap_default_group_percent", keys);
            Assert.DoesNotContain("grant_cap_default_percent", keys);
        });
    }

    [Theory]
    [InlineData(null)]
    [InlineData(150.0)]
    public async Task ANullOrOutOfRangeDefaultGroupCap_KeepsTheQuarterLine(double? stored)
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xG02", 50_000_000, CrossingPlanXml);
            await SemaphoreAsync(c, ct);
            await GroupCapAsync(c, ct, Matched.AddMinutes(10), 2, 2, stored);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            var query = Assert.Single(node.GetProperty("queries").EnumerateArray());
            Assert.Equal(51200, query.GetProperty("line").GetProperty("kb").GetInt64());
            Assert.Equal(1.3m, query.GetProperty("crossing_multiplier").GetDecimal());
            var keys = node.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("grant_cap_default_percent", keys);
            Assert.DoesNotContain("grant_cap_default_group_percent", keys);
            var fallback = node.GetProperty("assumptions").EnumerateArray().Single(a => a.GetProperty("key").GetString() == "grant_cap_default_percent");
            Assert.Contains("No usable stored default workload group setting is in the window", fallback.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AStoredZeroDefaultGroupCap_IsKeptApartFromNoRow_AndNoGrantIsJudgedAgainstALine()
    {
        /* #11042: a 0 cap runs each query at the memory it requires. The plan that crosses the 25% line (see the test above) is not flagged. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xG03", 50_000_000, CrossingPlanXml);
            await SemaphoreAsync(c, ct);
            await GroupCapAsync(c, ct, Matched.AddMinutes(10), 2, 2, 0.0);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Empty(node.GetProperty("queries").EnumerateArray());
            Assert.Equal(PlanRiskEngine.StateUnavailable, node.GetProperty("state").GetString());
            var keys = node.GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("grant_cap_default_group_zero", keys);
            Assert.DoesNotContain("grant_cap_default_percent", keys);
            Assert.DoesNotContain("grant_cap_default_group_percent", keys);
        });
    }

    [Fact]
    public async Task ASnapshotWithNoDefaultPoolRowIsNamedAsSuchWhenNoPlanHasALine()
    {
        /* #10978: the window holds a snapshot, but only the internal pool's row, and the plan carries no EstimatedAvailableMemoryGrant. */
        var noAvailable = PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)), availableKb: null));
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xS01", 50_000_000, noAvailable);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb)
VALUES (1, $1, $2, $3, 0, 1, 900)",
                DarlingMcpTestData.Naive(Matched), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal("unavailable", node.GetProperty("state").GetString());
            Assert.Equal(1, node.GetProperty("plans_without_line").GetInt32());
            var sentence = node.GetProperty("sentence").GetString();
            Assert.Contains("no default pool regular semaphore with a target above 0", sentence, StringComparison.Ordinal);
            Assert.DoesNotContain("no resource semaphore snapshot", sentence, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task APlanOverTheParseCapCountsInPlansTooLarge()
    {
        /* An XML comment pads the plan past the parse cap's UTF-8 bytes. The row's own size is under the capture cap, so only the parse cap moves it. */
        string padded = CrossingPlanXml.Replace("<BatchSequence>", "<!--" + new string('x', (int)DarlingMcpHeadroomPlanRisk.PlanRiskMaxParseBytes) + "--><BatchSequence>", StringComparison.Ordinal);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, Matched);
            await FullRowAsync(c, ct, 1, Matched.AddMinutes(30), "0xP01", 50_000_000, padded);
        }, async (postgres, ct) =>
        {
            var node = await SectionAsync(postgres, ct);
            Assert.Equal(1, node.GetProperty("plans_too_large").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(0, node.GetProperty("plans_missing").GetInt32());
        });
    }

    /// <summary>#10535: the one ranking statement picks the ten the per-hour read picked, on hours from the io hourly and edge hours from raw
    /// rows, with a tie at the tenth place going to the smaller hash.</summary>
    [Fact]
    public async Task TheRankingStatementPicksTheSameTenAsThePerHourRead()
    {
        var old = new DateTime(2026, 11, 20, 9, 0, 0, DateTimeKind.Utc);
        var recent = new DateTime(2026, 11, 29, 9, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
            for (int k = 1; k <= 12; k++)
            {
                /* Hash 11 ties hash 10 exactly, half its CPU in an hour the io hourly serves and half in an edge hour read raw. */
                long micro = (13 - (k == 11 ? 10 : k)) * 5_000_000L;
                string hash = "0xR" + k.ToString("00", CultureInfo.InvariantCulture);
                await FullRowAsync(c, ct, 1000 + k, old.AddMinutes(30), hash, micro);
                await FullRowAsync(c, ct, 2000 + k, recent.AddMinutes(30), hash, micro);
            }

            await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            /* The per-hour read takes the procedure kind too, so the store holds its io hourly as well. */
            await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
        }, async (postgres, ct) =>
        {
            var from = HeadroomCeilingsReadLiveTests.From;
            var hours = Enumerable.Range(0, 21 * 24 + 1).Select(i => from.AddHours(i)).Where(h => h < AsOf).ToList();
            var coverage = HeadroomCeilingsReadLiveTests.CoverageOf(from, AsOf.AddDays(-2));

            var perHour = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, from, AsOf, hours, DarlingHeadroomReader.PlanRiskCandidates, 30, coverage, ct);
            var oldPick = perHour.Consumers
                .Where(x => x.Kind == DarlingHeadroomReader.QueryKind && !x.Rest && x.Key.Length > 0)
                .GroupBy(x => x.Key, StringComparer.Ordinal)
                .Select(g => (Hash: g.Key, CpuMs: g.Sum(x => x.CpuMs)))
                .OrderByDescending(x => x.CpuMs)
                .ThenBy(x => x.Hash, StringComparer.Ordinal)
                .Take(DarlingHeadroomReader.PlanRiskCandidates)
                .Select(x => x.Hash)
                .ToList();

            var ranked = await DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(postgres, BoxId, from, AsOf, hours, DarlingHeadroomReader.PlanRiskCandidates, 30, coverage, ct);
            var newPick = DarlingMcpHeadroomPlanRisk.Ranked(ranked).Select(x => x.Hash).ToList();

            var expected = Enumerable.Range(1, 10).Select(k => "0xR" + k.ToString("00", CultureInfo.InvariantCulture)).ToList();
            Assert.Equal(expected, oldPick);
            Assert.Equal(expected, newPick);
            /* 15,000 ms from the io hourly and 15,000 ms from the raw edge hour. */
            Assert.Equal(30_000.0, ranked.Single(r => r.QueryHash == "0xR10").CpuMs);
        });
    }

    /// <summary>#10535: the ranking reads only the hours holding a SQL Server CPU sample, on every arm. A hash whose CPU sits only in an io
    /// hourly bucket, or only in a raw edge hour, with no CPU sample in that hour does not rank, though it has the most CPU.</summary>
    [Fact]
    public async Task AHashWhoseCpuSitsOnlyInHoursWithNoCpuSampleDoesNotRank()
    {
        var old = new DateTime(2026, 11, 20, 9, 0, 0, DateTimeKind.Utc);
        var oldNoSample = new DateTime(2026, 11, 21, 9, 0, 0, DateTimeKind.Utc);
        var recent = new DateTime(2026, 11, 29, 9, 0, 0, DateTimeKind.Utc);
        var recentNoSample = new DateTime(2026, 11, 29, 11, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, old);
            await CpuHourAsync(c, ct, recent);
            await FullRowAsync(c, ct, 1, old.AddMinutes(30), "0xS01", 5_000_000);
            await FullRowAsync(c, ct, 2, oldNoSample.AddMinutes(30), "0xS02", 50_000_000);
            await FullRowAsync(c, ct, 3, recent.AddMinutes(30), "0xS03", 3_000_000);
            await FullRowAsync(c, ct, 4, recentNoSample.AddMinutes(30), "0xS04", 50_000_000);
            await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
        }, async (postgres, ct) =>
        {
            var from = HeadroomCeilingsReadLiveTests.From;
            var hours = Enumerable.Range(0, 21 * 24 + 1).Select(i => from.AddHours(i)).Where(h => h < AsOf).ToList();
            var coverage = HeadroomCeilingsReadLiveTests.CoverageOf(from, AsOf.AddDays(-2));

            var ranked = await DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(postgres, BoxId, from, AsOf, hours, DarlingHeadroomReader.PlanRiskCandidates, 30, coverage, ct);

            /* 0xS01 from the io hourly at a sampled hour, 0xS03 from a raw edge hour with a sample. */
            Assert.Equal(new[] { "0xS01", "0xS03" }, ranked.Select(r => r.QueryHash));
            Assert.Equal(5_000.0, ranked[0].CpuMs);
            Assert.Equal(3_000.0, ranked[1].CpuMs);
        });
    }
}
