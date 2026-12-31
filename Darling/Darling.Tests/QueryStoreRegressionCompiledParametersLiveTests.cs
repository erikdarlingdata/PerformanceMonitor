/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10842: each get_query_store_regressions row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue
/// text, as the plan writes it) and compiled_parameters_plan_id, from the plan the (database, query_id) group ran under last in the
/// recent window, with a tie going to the higher plan_id. The field is null when the plan has no parameter list, no plan is stored,
/// or one parameter has two values, and mcp.dataDetail replaces the values (maskLiterals) or withholds them (metadataOnly) and keeps
/// the names. The regression rows are written through the real collector write path, the plans through the plan map and dimension.
/// Lite's twin is QueryStoreRegressionCompiledParametersTests.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres (QueryStoreRegressionsFailureGroupsLiveTests.OpenAsync) and works entirely inside it. It
   shares the gap-cache collection with the other regressions table tests, because the gate's cadence check reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionCompiledParametersLiveTests
{
    private const int ServerId = QueryStoreRegressionsFailureGroupsLiveTests.ServerId;
    private const string Db = QueryStoreRegressionsFailureGroupsLiveTests.Db;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string PlanWith(params (string Name, string Value)[] parameters) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>"
        + (parameters.Length == 0
            ? ""
            : "<ParameterList>" + string.Concat(parameters.Select(p =>
                $"<ColumnReference Column=\"{p.Name}\" ParameterCompiledValue=\"{p.Value.Replace("'", "&apos;", StringComparison.Ordinal)}\" />")) + "</ParameterList>")
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    private static async Task WritePlanAsync(
        DarlingCollectorRunner runner, ServerRuntime server, CollectorContext context, long intervalId, DateTime first,
        long queryId, long planId, long executions, long cpuUs, CancellationToken ct)
    {
        var row = new QueryStoreCollector.Row
        {
            DatabaseName = Db,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first,
            LastExecutionTime = first.AddMinutes(30),
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + planId.ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "(@p1 int)SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = executions,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = cpuUs,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = intervalId,
            IntervalStartTimeUtc = first,
        };
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [row], server, first.AddMinutes(40), context, ct);
    }

    private static async Task StorePlanAsync(NpgsqlConnection connection, long planId, string xml, DateTime seen, CancellationToken ct)
    {
        var stored = xml + "<!-- plan " + planId.ToString(CultureInfo.InvariantCulture) + " -->";
        var digest = PayloadDimensions.Digest(stored);
        await using (var dim = new NpgsqlCommand("INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING", connection))
        {
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest });
            dim.Parameters.AddWithValue(stored);
            dim.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seen);
            await dim.ExecuteNonQueryAsync(ct);
        }

        await using var map = new NpgsqlCommand("INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1,$2,$3,$4,$5,$6)", connection);
        map.Parameters.AddWithValue(ServerId);
        map.Parameters.AddWithValue(Db);
        map.Parameters.AddWithValue(planId);
        map.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = digest });
        map.Parameters.AddWithValue("0x" + planId.ToString("X8", CultureInfo.InvariantCulture));
        map.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seen);
        await map.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Every query below regressed (a baseline interval of plan 1, then slower recent intervals), so each is listed:
    /// 81 ran plan 811 early and plan 812 last in the window, each stored with other values (812 speaks for the query),
    /// 82 ran plans 821 and 822 at the same instant (the higher plan_id, 822), 83's plan has no parameter list, 84's plan is not
    /// stored, 85's plan lists one parameter twice with two values, and 86 is the interval-table-only case of the interval test below, and 87's plan_id is nulled in the last test so it has no plan in reach.
    /// </summary>
    private static Task<QueryStoreRegressionsFailureGroupsLiveTests.Rig> OpenAsync(CancellationToken ct) =>
        QueryStoreRegressionsFailureGroupsLiveTests.OpenAsync(async (runner, server, context, today, start) =>
        {
            long id = 9900;
            await WritePlanAsync(runner, server, context, ++id, start.AddDays(-12), 90, 900, 5, 1_000, ct);
            foreach (var q in new long[] { 81, 82, 83, 84, 85, 86, 87 })
                await WritePlanAsync(runner, server, context, ++id, start.AddDays(-4).AddHours(2), q, 1, 100, 1_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(1), 81, 811, 1_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(3), 81, 812, 1_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 82, 821, 1_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 82, 822, 1_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 83, 831, 2_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 84, 841, 2_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 85, 851, 2_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 86, 861, 2_000, 4_000, ct);
            await WritePlanAsync(runner, server, context, ++id, start.AddHours(2), 87, 871, 2_000, 4_000, ct);
        }, ct);

    private static async Task<(QueryStoreRegressionsFailureGroupsLiveTests.Rig Rig, string Json)> ReadAsync(CancellationToken ct)
    {
        var rig = await OpenAsync(ct);
        var seen = rig.Start;
        await StorePlanAsync(rig.Connection, 811, PlanWith(("@p1", "(7)")), seen, ct);
        await StorePlanAsync(rig.Connection, 812, PlanWith(("@p1", "(42)"), ("@customer_name", "N'abc'")), seen, ct);
        await StorePlanAsync(rig.Connection, 821, PlanWith(("@p1", "(1)")), seen, ct);
        await StorePlanAsync(rig.Connection, 822, PlanWith(("@p1", "(2)")), seen, ct);
        await StorePlanAsync(rig.Connection, 831, PlanWith(), seen, ct);
        await StorePlanAsync(rig.Connection, 851, PlanWith(("@p1", "(1)"), ("@p1", "(2)")), seen, ct);

        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, "qsfail", 48, DatabaseFilter.One(Db), 30, false, null, NullLogger.Instance, ct);
        return (rig, json);
    }

    private static JsonElement Row(string json, long queryId) =>
        JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray()
            .Single(r => r.GetProperty("query_id").GetInt64() == queryId).Clone();

    [Fact]
    public async Task ARowCarriesTheCompiledValuesOfThePlanThatRanLast_AndAQueryWithNoListCarriesNone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10842 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var (rig, json) = await ReadAsync(ct);
        await using var _ = rig;

        var last = Row(json, 81);
        Assert.Equal(812, last.GetProperty("compiled_parameters_plan_id").GetInt64());
        var values = last.GetProperty("compiled_parameters");
        Assert.Equal("(42)", values.GetProperty("@p1").GetString());
        Assert.Equal("N'abc'", values.GetProperty("@customer_name").GetString());

        var tied = Row(json, 82);
        Assert.Equal(822, tied.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Equal("(2)", tied.GetProperty("compiled_parameters").GetProperty("@p1").GetString());

        /* #10861 item A: a group whose recent plan gave no values (no parameter list, not stored, a parameter with two values) still
           names that plan, so a null plan id can only mean "no plan in reach". */
        foreach (var (queryId, planId) in new[] { (83L, 831L), (84L, 841L), (85L, 851L) })
        {
            var row = Row(json, queryId);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
            Assert.Equal(planId, row.GetProperty("compiled_parameters_plan_id").GetInt64());
        }
    }

    [Fact]
    public async Task MaskLiteralsReplacesTheValues_AndMetadataOnlyWithholdsThem_BothKeepingTheNames()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10842 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var (rig, json) = await ReadAsync(ct);
        await using var _ = rig;

        foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
        {
            var masked = Row(McpDataDetailMasker.MaskJson(json, mode), 81);
            var values = masked.GetProperty("compiled_parameters");
            Assert.True(values.TryGetProperty("@p1", out var p1), mode.ToString());
            Assert.True(values.TryGetProperty("@customer_name", out var name), mode.ToString());
            foreach (var value in new[] { p1.GetString()!, name.GetString()! })
            {
                Assert.DoesNotContain("42", value, StringComparison.Ordinal);
                Assert.DoesNotContain("abc", value, StringComparison.Ordinal);
            }

            Assert.Equal(812, masked.GetProperty("compiled_parameters_plan_id").GetInt64());
        }

        var full = Row(McpDataDetailMasker.MaskJson(json, McpDataDetail.Full), 81);
        Assert.Equal("(42)", full.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    /// <summary>
    /// #10848 review: a recent-plan read that throws still returns the rows, and the response says why every compiled_parameters is
    /// null instead of leaving a null that reads as "the plan has no parameter list". The failure is real: the plan dimension the read
    /// joins is renamed away in this test's own database. A healthy read carries a null note.
    /// </summary>
    [Fact]
    public async Task AFailedRecentPlanRead_StillReturnsTheRows_AndSaysWhyTheFieldIsNull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10842 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var (rig, healthy) = await ReadAsync(ct);
        await using var _ = rig;
        Assert.Equal(JsonValueKind.Null, JsonDocument.Parse(healthy).RootElement.GetProperty("compiled_parameters_note").ValueKind);

        await using (var rename = new NpgsqlCommand("ALTER TABLE query_plan_dim RENAME TO query_plan_dim_gone", rig.Connection))
        {
            await rename.ExecuteNonQueryAsync(ct);
        }

        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, "qsfail", 48, DatabaseFilter.One(Db), 30, false, null, NullLogger.Instance, ct);

        var root = JsonDocument.Parse(json).RootElement;
        Assert.Equal(DarlingMcpQueryStoreRegressionTools.RecentPlanReadFailedNote, root.GetProperty("compiled_parameters_note").GetString());
        var row = Row(json, 81);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters_plan_id").ValueKind);
    }

    /// <summary>
    /// #10848 review: a regression read from the interval table (an as_of older than raw retention, or a long window) names groups
    /// raw may no longer hold. The recent plan was picked from raw rows only, so both fields were null, which reads as "the plan has no
    /// parameter list". Query 86's raw rows are deleted here, so only the interval table knows its plan_id.
    /// </summary>
    [Fact]
    public async Task ARegressionReadFromTheIntervalTableStillFindsTheRecentPlanWhenRawHoldsNoRowOfTheGroup()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10842 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await StorePlanAsync(rig.Connection, 861, PlanWith(("@p1", "(86)")), rig.Start, ct);
        await using (var purge = new NpgsqlCommand("DELETE FROM query_store_stats WHERE server_id = $1 AND query_id = 86", rig.Connection))
        {
            purge.Parameters.AddWithValue(ServerId);
            await purge.ExecuteNonQueryAsync(ct);
        }

        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, "qsfail", 48, DatabaseFilter.One(Db), 30, false, null, NullLogger.Instance, ct);

        Assert.Equal("interval_table", JsonDocument.Parse(json).RootElement.GetProperty("history_source").GetString());
        var row = Row(json, 86);
        Assert.Equal(861, row.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Equal("(86)", row.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    /// <summary>
    /// #10861 item A: a group the read lists but that has no plan in reach of the window (every snapshot of query 87, raw and interval,
    /// carries a NULL plan_id) has both fields null, which is now different from a group whose plan has no parameter list (query 83:
    /// plan id set, values null).
    /// </summary>
    [Fact]
    public async Task ARowWithNoPlanInReachHasBothFieldsNull_WhileARowWhosePlanHasNoListNamesThePlan()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10842 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await StorePlanAsync(rig.Connection, 831, PlanWith(), rig.Start, ct);
        foreach (var table in new[] { "query_store_stats", "collect.query_store_interval_wide", "collect.query_store_interval_latest" })
        {
            await using var clear = new NpgsqlCommand($"UPDATE {table} SET plan_id = NULL WHERE server_id = $1 AND query_id = 87", rig.Connection);
            clear.Parameters.AddWithValue(ServerId);
            await clear.ExecuteNonQueryAsync(ct);
        }

        var json = await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, "qsfail", 48, DatabaseFilter.One(Db), 30, false, null, NullLogger.Instance, ct);

        var noPlan = Row(json, 87);
        Assert.Equal(JsonValueKind.Null, noPlan.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(JsonValueKind.Null, noPlan.GetProperty("compiled_parameters_plan_id").ValueKind);
        var noList = Row(json, 83);
        Assert.Equal(JsonValueKind.Null, noList.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(831, noList.GetProperty("compiled_parameters_plan_id").GetInt64());
    }
}
