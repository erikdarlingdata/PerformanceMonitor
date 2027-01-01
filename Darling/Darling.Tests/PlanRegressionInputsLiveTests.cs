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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5630: the PLAN_REGRESSION fact does not compare two plans compiled for different inputs. A parameter-sensitive query
/// (its cheap plan served a small location, its slow plan a large one) and a statement with OPTION (RECOMPILE) (each call
/// gets its own plan) are not plan choices that got worse, and the advice to force the cheap plan made the slow case
/// slower.
///
/// <para>Live, over seeded rows only: Query Store stats (the raw slice and the interval table), statement text, and
/// stored plans with small ShowPlanXML fixtures that carry <c>ParameterCompiledValue</c>. The fixtures are the four
/// reported cases (a recompiling lookup, two parameter-sensitive manifest lists, and the single-hash control) plus a real
/// regression with the SAME compiled values, which must still report; two queries whose inputs cannot be checked stay
/// reported and are counted. Every reader of the list is asserted: the offenders on the context, the regressed-queries
/// drill-down, and the force-plan targets built from it.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PlanRegressionInputsLiveTests
{
    private const int ServerId = -563001;
    private const int CapServerId = -563002;
    private const int ReplicaServerId = -563003;
    private const int FailServerId = -563004;
    private const int HashServerId = -563005;
    private const string Db = "inputsdb";
    private const int LiveTimeoutSeconds = 60;

    private const long RecompileLookup = 1;
    private const long ManifestsB = 2;
    private const long ManifestsA = 3;
    private const long ManifestsControl = 4;
    private const long RealRegression = 5;
    private const long NoPlansStored = 6;
    private const long Withheld = 7;
    private const long OutputGrew = 8;
    private const long StatsFlip = 9;
    private const long RowsUnknown = 10;

    private const string StatsEarly = "2026-01-05T10:00:00";
    private const string StatsLate = "2026-01-09T10:00:00";

    private static DateTime TruncateToSeconds(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    /// <summary>A synthetic plan. <paramref name="statsDate"/> adds an OptimizerStatsUsage with three statistics last updated then; null adds none.</summary>
    private static string PlanFor(string statement, string? location, string? statsDate = null) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\"><BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"" + System.Security.SecurityElement.Escape(statement) + "\" StatementId=\"1\" StatementType=\"SELECT\">"
        + "<QueryPlan CachedPlanSize=\"16\">"
        + (statsDate is null ? string.Empty
            : "<OptimizerStatsUsage>"
              + string.Concat(new[] { "stat_a", "stat_b", "stat_c" }.Select(n =>
                  "<StatisticsInfo Database=\"[inputsdb]\" Schema=\"[dbo]\" Table=\"[widgets]\" Statistics=\"[" + n
                  + "]\" ModificationCount=\"0\" SamplingPercent=\"100\" LastUpdate=\"" + statsDate + "\"/>"))
              + "</OptimizerStatsUsage>")
        + (location is null ? string.Empty
            : "<ParameterList><ColumnReference Column=\"@location_id\" ParameterDataType=\"int\" ParameterCompiledValue=\""
              + location + "\" ParameterRuntimeValue=\"" + location + "\"/></ParameterList>")
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    private static AnalysisContext NewContext(int serverId, DateTime periodStart, DateTime periodEnd) => new()
    {
        ServerId = serverId,
        ServerName = "RegrInputsSrv",
        TimeRangeStart = periodStart,
        TimeRangeEnd = periodEnd,
        ServerUtcOffset = TimeSpan.Zero,
    };

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task APlanRegressionThatIsOnlyAChangeOfInputIsNotReported_AgainstDevPostgres(bool intervalTable, bool daily)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5630 plan-inputs test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                await SeedAsync(connection, periodStart, periodEnd, intervalTable, ct);
                await InsertCostlyQueryAsync(connection, ManifestsB, periodEnd, ct);
                await InsertCostlyQueryAsync(connection, OutputGrew, periodEnd, ct);
                if (daily)
                {
                    /* Build the closed days, so the read takes them from the per-day totals (the live half of the read holds the rest). */
                    var windowDay = periodStart.Date;
                    for (var d = -PgFactCollector.PlanRegressionWindowDays; d <= -3; d++)
                    {
                        await PlanRegressionDaily.BuildDayAsync(connection, ServerId, DateOnly.FromDateTime(windowDay.AddDays(d)), periodEnd, ct);
                    }

                    /* A built day carries rowcount_sum: the sum of rows times calls for a plan whose intervals all counted rows, and
                       NULL for the plan with an interval that did not (query 10's older plan). */
                    await using var sums = new NpgsqlCommand(
                        "SELECT plan_id, rowcount_sum FROM collect.plan_regression_daily WHERE server_id = $1 AND plan_id IN (81, 101, 51) ORDER BY plan_id", connection);
                    sums.Parameters.AddWithValue(ServerId);
                    await using var sumReader = await sums.ExecuteReaderAsync(ct);
                    var seen = new Dictionary<long, decimal?>();
                    while (await sumReader.ReadAsync(ct))
                    {
                        seen[sumReader.GetInt64(0)] = sumReader.IsDBNull(1) ? null : sumReader.GetDecimal(1);
                    }

                    Assert.Equal(2_500m, seen[81]);
                    Assert.Equal(49_800m, seen[51]);
                    Assert.Null(seen[101]);
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ServerId, periodStart, periodEnd);
            var facts = await new PgFactCollector(postgres).CollectFactsAsync(pass);
            var fact = facts.Single(f => f.Key == "PLAN_REGRESSION");

            /* #14426: only the two lists that differ by value are kept as cheaper plans, not the recompiling lookup or the grown output. */
            Assert.Equal(
                [new CheaperPlanForOtherValues(Db, "0xQH" + ManifestsB, 1_000_000, 1_000), new CheaperPlanForOtherValues(Db, "0xQH" + ManifestsA, 500_000, 1_000)],
                pass.CheaperPlansForOtherValues!.OrderBy(c => c.QueryHash, StringComparer.Ordinal));
            var costly = facts.Single(f => f.Key == "BAD_ACTOR_0xQH" + ManifestsB);
            Assert.Equal(1_000, costly.Metadata[CheaperPlanForOtherValues.CurrentPlanKey], precision: 6);
            Assert.Equal(1, costly.Metadata[CheaperPlanForOtherValues.CheaperPlanKey], precision: 6);
            Assert.DoesNotContain(CheaperPlanForOtherValues.CheaperPlanKey, facts.Single(f => f.Key == "BAD_ACTOR_0xQH" + OutputGrew).Metadata.Keys);

            /* The path the read took is the one the case names. */
            Assert.Equal(intervalTable, pass.PlanRegressionReadsIntervalTable);
            Assert.Equal(daily, pass.PlanRegressionWindowStart is not null);

            /* Kept: the two whose inputs cannot be checked (no stored plans; a statement the filter withheld), the statistics flip,
               the real regression with the same compiled values, and the one whose older row count is unknown. Out: the recompiling
               lookup, both lists that differ only by value, and the plan whose cost followed a 26,000-row output. The control
               never regressed. */
            var expected = new[] { Withheld, NoPlansStored, StatsFlip, RealRegression, RowsUnknown };
            Assert.NotNull(pass.PlanRegressionOffenders);
            Assert.Equal(
                expected.Select(q => new PlanRegressionOffender(Db, q)),
                pass.PlanRegressionOffenders!.Select(o => o with { QueryHash = null }));
            Assert.Equal(5, fact.Metadata["offender_count"]);
            Assert.Equal(Withheld, fact.Metadata["worst_query_id"]);
            Assert.Equal(4, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(3, fact.Metadata["inputs_unverified_count"]);
            /* The worst kept offender is the withheld statement, which was not checked. */
            Assert.Equal(0, fact.Metadata["worst_input_basis"]);

            /* Every other reader of the list agrees: the drill-down and the force-plan targets built from it. */
            var finding = new AnalysisFinding
            {
                RootFactKey = "PLAN_REGRESSION",
                StoryPath = "PLAN_REGRESSION",
                PathKeys = ["PLAN_REGRESSION"],
                Severity = 1.0,
            };
            await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], pass);

            var rows = JsonSerializer.SerializeToElement(finding.DrillDown!["regressed_queries"]).EnumerateArray().ToList();
            Assert.Equal(
                expected.OrderBy(q => q),
                rows.Select(r => r.GetProperty("query_id").GetInt64()).OrderBy(q => q));

            var targets = FactRemediation.ExtractPlanRegressionTargets(finding);
            Assert.All(targets, t => Assert.Contains(t.QueryId, expected));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    [Theory]
    [InlineData(StatsFlip, 2)]
    [InlineData(RealRegression, 1)]
    public async Task TheWorstInputBasisIsTheWorstKeptOffenders_AgainstDevPostgres(long query, int basis)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5631 input basis test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        /* The class's tests run in no fixed order, so any of them can be the first to meet a store no migration has reached: each one migrates before it deletes or reads. */
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);

            /* The plan whose cost followed its output ranks first by factor and is dropped, so the worst KEPT offender is the
               query under test. */
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                await SeedAsync(connection, periodStart, periodEnd, false, ct, only: [OutputGrew, query]);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            Assert.Equal(query, fact.Metadata["worst_query_id"]);
            Assert.Equal(1, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(0, fact.Metadata["inputs_unverified_count"]);
            Assert.Equal(basis, fact.Metadata["worst_input_basis"]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    [Fact]
    public async Task TheTwentyOffenderCutIsMadeAfterTheInputCheck_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5630 cut test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);

            /* Twenty-five recompiling queries rank ABOVE twenty-two real regressions. A cut of 20 made before the check
               would keep only recompiling queries, drop them all, and report nothing. */
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                for (long q = 100; q < 125; q++)
                {
                    await InsertStatsAsync(connection, CapServerId, q, 1000 + q * 10, "0xBEST" + q, 1_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, CapServerId, q, 1001 + q * 10, "0xLATE" + q, 1_000_000 + q, periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, CapServerId, q, "SELECT 1 OPTION (RECOMPILE)", periodEnd, ct);
                }

                for (long q = 200; q < 222; q++)
                {
                    await InsertStatsAsync(connection, CapServerId, q, 1000 + q * 10, "0xBEST" + q, 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, CapServerId, q, 1001 + q * 10, "0xLATE" + q, 600_000 + (q * 1_000), periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, CapServerId, q, "SELECT 2", periodEnd, ct);
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(CapServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            Assert.Equal(20, fact.Metadata["offender_count"]);
            Assert.Equal(25, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(
                Enumerable.Range(202, 20).Select(q => (long)q).OrderBy(q => q),
                pass.PlanRegressionOffenders!.Select(o => o.QueryId).OrderBy(q => q));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    [Fact]
    public async Task AQueryOneReplicaExcludes_LeavesBeforeTheCut_AndAPlaceGoesToTheNextQuery_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5630 replica test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";
            const long Split = 399;

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                /* Twenty-two queries that stay; they share one pair of plans (compiled for the same value). */
                await InsertPlanAsync(connection, 5001, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5002, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                for (long q = 300; q < 322; q++)
                {
                    await InsertStatsAsync(connection, ReplicaServerId, q, 5001, "0xBESTSHARED", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, ReplicaServerId, q, 5002, "0xLATESHARED", 600_000 + (q * 1_000), periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, ReplicaServerId, q, Text, periodEnd, ct);
                }

                /* Query 399 on two replicas. The primary's plans were compiled for the same value and rank first; the
                   secondary's were compiled for different values over unchanged statistics and rank last, below the cut of the others. */
                await InsertPlanAsync(connection, 5011, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5012, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5013, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5014, PlanFor(Text, "(1)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Split, 5011, "0xP1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct, "PRIMARY");
                await InsertStatsAsync(connection, ReplicaServerId, Split, 5012, "0xP2", 5_000_000, periodEnd, periodStart, periodEnd, false, ct, "PRIMARY");
                await InsertStatsAsync(connection, ReplicaServerId, Split, 5013, "0xS1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct, "SECONDARY");
                await InsertStatsAsync(connection, ReplicaServerId, Split, 5014, "0xS2", 500_000, periodEnd, periodStart, periodEnd, false, ct, "SECONDARY");
                await InsertTextAsync(connection, ReplicaServerId, Split, Text, periodEnd, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ReplicaServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            /* The query leaves whole, before the cut, so twenty of the twenty-two others fill the twenty places. */
            Assert.Equal(20, fact.Metadata["offender_count"]);
            Assert.Equal(1, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(20, pass.PlanRegressionOffenders!.Count);
            Assert.DoesNotContain(pass.PlanRegressionOffenders, o => o.QueryId == Split);
            /* #14426: the secondary's pair says nothing about the primary's plan. */
            Assert.Empty(pass.CheaperPlansForOtherValues!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>
    /// #10262: query 399 was renumbered, so it holds two statements. Statement 0xQHOLD's two plans were compiled for different values
    /// over unchanged statistics (a change of input, left out), and statement 0xQHNEW's two plans for the same value (a real
    /// regression). The verdict on the older statement leaves the newer one reported, and the drill-down lists only the newer one, on the
    /// raw, the interval table and the daily route (the statement filter is bound into each route's own statement).
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AChangeOfInputOnOneStatement_UnderARenumberedQueryId_LeavesTheOtherStatementsRealRegression_AgainstDevPostgres(bool intervalTable, bool daily)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10262 statement test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";
            const long Renumbered = 399;
            const long Control = 300;

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                /* A control query that stays, so the fact is raised whatever query 399's verdict is. */
                await InsertPlanAsync(connection, 5001, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5002, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5001, "0xC1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5002, "0xC2", 600_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ReplicaServerId, Control, Text, periodEnd, ct);

                /* The older statement ranks first (it lost more CPU) and is a change of input; the newer one is a real regression. */
                await InsertPlanAsync(connection, 5013, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5014, PlanFor(Text, "(1)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5011, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5012, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Renumbered, 5013, "0xS1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHOLD");
                await InsertStatsAsync(connection, ReplicaServerId, Renumbered, 5014, "0xS2", 9_000_000, periodEnd, periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHOLD");
                await InsertStatsAsync(connection, ReplicaServerId, Renumbered, 5011, "0xP1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHNEW");
                await InsertStatsAsync(connection, ReplicaServerId, Renumbered, 5012, "0xP2", 5_000_000, periodEnd, periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHNEW");
                await InsertTextAsync(connection, ReplicaServerId, Renumbered, Text, periodEnd, ct);
                if (intervalTable)
                {
                    /* The table is read only when its oldest row reaches below the window's start; one old, steady query does it. */
                    await InsertStatsAsync(connection, ReplicaServerId, 99, 991, "0xOLD", 2_000, periodStart.AddDays(-16), periodStart, periodEnd, intervalTable, ct);
                    await CoverAsync(connection, ReplicaServerId, periodEnd, ct);
                }

                if (daily)
                {
                    /* The closed days come from the per-day totals, the best plans' days among them. */
                    for (var d = -PgFactCollector.PlanRegressionWindowDays; d <= -3; d++)
                    {
                        await PlanRegressionDaily.BuildDayAsync(connection, ReplicaServerId, DateOnly.FromDateTime(periodStart.Date.AddDays(d)), periodEnd, ct);
                    }
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ReplicaServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            /* The route the read took is the one the case names. */
            Assert.Equal(intervalTable, pass.PlanRegressionReadsIntervalTable);
            Assert.Equal(daily, pass.PlanRegressionWindowStart is not null);

            Assert.Equal(1, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(
                [$"{Renumbered}|0xQHNEW", $"{Control}|0xQH{Control}"],
                pass.PlanRegressionOffenders!.Select(o => $"{o.QueryId}|{o.QueryHash}").OrderByDescending(k => k, StringComparer.Ordinal));

            /* The drill-down over the fact's offenders: query 399 is listed once, by the newer statement's two plans. */
            var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
            await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], pass);
            Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var listed), "the drill-down returned no regressed_queries");
            var renumberedRows = JsonSerializer.SerializeToElement(listed).EnumerateArray()
                .Where(r => r.GetProperty("query_id").GetInt64() == Renumbered)
                .Select(r => r.GetProperty("best_plan_hash").GetString() + "|" + r.GetProperty("latest_plan_hash").GetString())
                .ToList();
            Assert.Equal(["0xP1|0xP2"], renumberedRows);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    [Fact]
    public async Task PlansThatCannotBeRead_AreOneEventForThePass_AndDoNotMarkTheFamilyNotRead_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #5630 plan-read failure test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";

            /* Three regressed queries whose stored plans are not readable: every plan read fails. */
            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                for (long q = 400; q < 403; q++)
                {
                    await InsertPlanAsync(connection, q * 10 + 1, PlanFor(Text, "(7)"), gz: false, periodEnd, ct, FailServerId, corruptGzip: true);
                    await InsertPlanAsync(connection, q * 10 + 2, PlanFor(Text, "(7)"), gz: false, periodEnd, ct, FailServerId, corruptGzip: true);
                    await InsertStatsAsync(connection, FailServerId, q, q * 10 + 1, "0xBEST" + q, 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, FailServerId, q, q * 10 + 2, "0xLATE" + q, 600_000 + (q * 1_000), periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, FailServerId, q, Text, periodEnd, ct);
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(FailServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            /* The check could not run, so the three stay, counted unverified, as before the check existed. */
            Assert.Equal(3, fact.Metadata["offender_count"]);
            Assert.Equal(0, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(3, fact.Metadata["inputs_unverified_count"]);

            /* The fact was produced and carries the gap, so the family is not recorded as unread, and certainly not once
               per failed read. */
            Assert.DoesNotContain(pass.CollectionFailures, f => f.Read == "CollectPlanRegressionFactsAsync");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>
    /// #10262, #11408: query 398 holds a hashed statement and a statement with a NULL hash, each with a cheap plan and a dearer one, and the two
    /// statements are one query with a NULL hash. It has one pair, the cheapest plan against the newest: the hashed statement's cheap plan (0xR1)
    /// and the NULL-hash statement's newest plan (0xX2), a pair that crosses the two statements. Its other two plans form no pair of their own.
    /// When the two plans of the pair were compiled for different values over the same statistics, the change of input explains the cost and
    /// the whole query is left out of the fact and the drill-down. When they were compiled for the same value, the query is reported once, by
    /// that pair, with a NULL hash on the offender and one row in the drill-down.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AQueryWithAHashedAndANullHashStatement_IsOnePair_LeftOutWhenTheValuesDiffer_AndReportedOnceWhenTheyMatch_AgainstDevPostgres(
        bool valuesDiffer)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10262 NULL-hash statement test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";
            const long Mixed = 398;
            const long Control = 300;
            /* The pair is 0xR1 (hashed, 200,000 us a call, the cheapest) against 0xX2 (NULL hash, 9,000,000 us a call, run last). The other two
               plans, 0xX1 (400,000 us) and 0xR2 (5,000,000 us, run 10 minutes before 0xX2), are neither the cheapest nor the newest. All four are
               compiled for (7) over the same statistics, and 0xX2 for (1) when the values differ. */
            var newestInputs = valuesDiffer ? "(1)" : "(7)";

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                /* A control query that stays, so the fact is raised and the drill-down reads the fact's offenders. */
                await InsertPlanAsync(connection, 5001, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5002, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5001, "0xC1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5002, "0xC2", 600_000, periodEnd, periodStart, periodEnd, false, ct);
                await InsertTextAsync(connection, ReplicaServerId, Control, Text, periodEnd, ct);

                foreach (var plan in new long[] { 5021, 5022, 5023 })
                {
                    await InsertPlanAsync(connection, plan, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                }

                await InsertPlanAsync(connection, 5024, PlanFor(Text, newestInputs, StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Mixed, 5021, "0xR1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, false, ct, queryHash: "0xQHMIX");
                await InsertStatsAsync(connection, ReplicaServerId, Mixed, 5023, "0xX1", 400_000, periodStart.AddDays(-4), periodStart, periodEnd, false, ct, queryHash: NoQueryHash);
                await InsertStatsAsync(connection, ReplicaServerId, Mixed, 5022, "0xR2", 5_000_000, periodEnd.AddMinutes(-10), periodStart, periodEnd, false, ct, queryHash: "0xQHMIX");
                await InsertStatsAsync(connection, ReplicaServerId, Mixed, 5024, "0xX2", 9_000_000, periodEnd, periodStart, periodEnd, false, ct, queryHash: NoQueryHash);
                await InsertTextAsync(connection, ReplicaServerId, Mixed, Text, periodEnd, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ReplicaServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
            var mixedRows = async () =>
            {
                await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], pass);
                Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var listed), "the drill-down returned no regressed_queries");
                return JsonSerializer.SerializeToElement(listed).EnumerateArray()
                    .Where(r => r.GetProperty("query_id").GetInt64() == Mixed)
                    .Select(r => r.GetProperty("best_plan_hash").GetString() + "|" + r.GetProperty("latest_plan_hash").GetString())
                    .ToList();
            };

            if (valuesDiffer)
            {
                /* The verdict on the pair covers the whole query: no row of it is kept, and the control is the one offender. */
                Assert.Equal(1, fact.Metadata["cross_input_excluded_count"]);
                Assert.Equal([$"{Control}|0xQH{Control}"], pass.PlanRegressionOffenders!.Select(o => $"{o.QueryId}|{o.QueryHash}"));
                Assert.Empty(await mixedRows());
            }
            else
            {
                /* The query is one offender with no statement hash, and the drill-down lists the one pair, never the two plans of each statement. */
                Assert.Equal(0, fact.Metadata["cross_input_excluded_count"]);
                Assert.Equal(
                    [$"{Mixed}|", $"{Control}|0xQH{Control}"],
                    pass.PlanRegressionOffenders!.Select(o => $"{o.QueryId}|{o.QueryHash}").OrderByDescending(k => k, StringComparer.Ordinal));
                Assert.Equal(["0xR1|0xX2"], await mixedRows());
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>
    /// #10262, #11408: 98 recompiling queries and one real regression outrank query 397, so it is the 100th candidate, the last one inside the
    /// fact's cut. It holds a hashed statement and a NULL-hash statement, which are one query with one pair: the hashed statement's cheapest plan
    /// (0xR1) against the NULL-hash statement's newest (0xX2), compiled for different values over the same statistics. The input check judges
    /// that pair, finds a change of input, and leaves 397 out whole, on the raw, the interval table and the daily route. A route that loses the
    /// NULL-hash rows never forms the pair and reports 397 by its hashed statement.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AQueryWithANullHashStatementAtTheCut_IsJudgedAsOneQuery_AndLeftOutWhole_AgainstDevPostgres(bool intervalTable, bool daily)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10262 cut test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";
            const long Cut = 397;
            const long Control = 300;
            const int Fillers = 98;

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                for (long q = 600; q < 600 + Fillers; q++)
                {
                    await InsertStatsAsync(connection, ReplicaServerId, q, 1000 + q * 10, "0xBEST" + q, 1_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct);
                    await InsertStatsAsync(connection, ReplicaServerId, q, 1001 + q * 10, "0xLATE" + q, 20_000_000 + q, periodEnd, periodStart, periodEnd, intervalTable, ct);
                    await InsertTextAsync(connection, ReplicaServerId, q, "SELECT 1 OPTION (RECOMPILE)", periodEnd, ct);
                }

                /* A real regression that outranks the fillers, so the fact still has an offender once 397 is left out. */
                await InsertPlanAsync(connection, 5035, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5036, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5035, "0xC1", 1_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ReplicaServerId, Control, 5036, "0xC2", 30_000_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ReplicaServerId, Control, Text, periodEnd, ct);

                /* The pair is 0xR1 (the cheapest, 200,000 us a call) against 0xX2 (run last, 10 minutes after 0xR2): neither ranking rests on a tie. */
                await InsertPlanAsync(connection, 5031, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5032, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5033, PlanFor(Text, "(7)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertPlanAsync(connection, 5034, PlanFor(Text, "(1)", StatsEarly), gz: true, periodEnd, ct, ReplicaServerId);
                await InsertStatsAsync(connection, ReplicaServerId, Cut, 5031, "0xR1", 200_000, periodStart.AddDays(-5), periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHMIX");
                await InsertStatsAsync(connection, ReplicaServerId, Cut, 5033, "0xX1", 400_000, periodStart.AddDays(-4), periodStart, periodEnd, intervalTable, ct, queryHash: NoQueryHash);
                await InsertStatsAsync(connection, ReplicaServerId, Cut, 5032, "0xR2", 9_000_000, periodEnd.AddMinutes(-10), periodStart, periodEnd, intervalTable, ct, queryHash: "0xQHMIX");
                await InsertStatsAsync(connection, ReplicaServerId, Cut, 5034, "0xX2", 5_000_000, periodEnd, periodStart, periodEnd, intervalTable, ct, queryHash: NoQueryHash);
                await InsertTextAsync(connection, ReplicaServerId, Cut, Text, periodEnd, ct);
                if (intervalTable)
                {
                    /* The table is read only when its oldest row reaches below the window's start; one old, steady query does it. */
                    await InsertStatsAsync(connection, ReplicaServerId, 99, 991, "0xOLD", 2_000, periodStart.AddDays(-16), periodStart, periodEnd, intervalTable, ct);
                    await CoverAsync(connection, ReplicaServerId, periodEnd, ct);
                }

                if (daily)
                {
                    /* The closed days come from the per-day totals, the best plans' days among them. */
                    for (var d = -PgFactCollector.PlanRegressionWindowDays; d <= -3; d++)
                    {
                        await PlanRegressionDaily.BuildDayAsync(connection, ReplicaServerId, DateOnly.FromDateTime(periodStart.Date.AddDays(d)), periodEnd, ct);
                    }
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(ReplicaServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            /* The route the read took is the one the case names. */
            Assert.Equal(intervalTable, pass.PlanRegressionReadsIntervalTable);
            Assert.Equal(daily, pass.PlanRegressionWindowStart is not null);

            /* The fillers and the whole of 397 are left out, and the control is the one offender. */
            Assert.Equal(Fillers + 1, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal([$"{Control}|0xQH{Control}"], pass.PlanRegressionOffenders!.Select(o => $"{o.QueryId}|{o.QueryHash}"));

            var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
            await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], pass);
            Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var listed), "the drill-down returned no regressed_queries");
            var cutRows = JsonSerializer.SerializeToElement(listed).EnumerateArray()
                .Where(r => r.GetProperty("query_id").GetInt64() == Cut)
                .Select(r => r.GetProperty("best_plan_hash").GetString() + "|" + r.GetProperty("latest_plan_hash").GetString())
                .ToList();
            Assert.Empty(cutRows);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>A query hash <see cref="InsertStatsAsync"/> writes as NULL on the raw table and the interval table, as a statement the read cannot tell apart.</summary>
    private const string NoQueryHash = "<null>";

    /// <summary>The map hash a case takes from the stats row of its plan_id, as the collector writes it.</summary>
    private const string OwnMapHash = "<own>";

    /// <summary>
    /// #10260: the input check compares the stored plans of the two plan_ids only when each is the plan the compare named. Every query below is
    /// a regression whose two stored plans were compiled for different values over the same statistics, a compare that drops the query when the
    /// plans are the compared ones. What decides, per query, is each side's <c>QueryPlanHash</c> attribute in its plan text (<c>text</c>), the
    /// plan map's <c>plan_hash</c> when the text has none (<c>map</c>), and neither (the check keeps its own verdict).
    /// <list type="bullet">
    /// <item>601, 602: each text carries the compared hash, in the stored upper-case form and in lower case: dropped.</item>
    /// <item>603, 604: the latest or the best text carries another hash: kept, unverified.</item>
    /// <item>605: no text hash, each map hash is the compared one: dropped. 606: the latest map hash is another one: kept, unverified.</item>
    /// <item>607: no text hash and no map hash: the check keeps its own verdict: dropped.</item>
    /// <item>608: each text carries the compared hash and the map hash moved: the text decides: dropped.</item>
    /// <item>609: both sides are one plan_id (it carries both hashes), and its one stored plan names no hash and the map holds none: the pair is not compared, kept, unverified, though a compare of the plan with itself would say the values are the same.</item>
    /// <item>610, 611: two queries hold the same two plan_ids under different hashes (the ids were renumbered). The stored plans carry 610's
    /// hashes: 610 is dropped and 611 is kept, unverified. The pass's outcome cache is keyed by both hashes, so the second query does not take the
    /// first one's verdict for the same two ids.</item>
    /// </list>
    /// </summary>
    [Fact]
    public async Task TheInputCheckComparesAPlanOnlyWhenItIsThePlanTheCompareNamed_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10260 plan hash test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            var periodStart = periodEnd.AddHours(-4);
            const string Text = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";
            var best = periodStart.AddDays(-5);

            /* Query, the hash of the best plan's text and of the latest plan's text (null: none), the map hash of each (OwnMapHash: the id's own
               stats hash, null: none), and whether the compare drops the query. */
            var cases = new (long Query, string? BestText, string? LatestText, string? BestMap, string? LatestMap, bool Dropped)[]
            {
                (601, "0xBH601", "0xLH601", OwnMapHash, OwnMapHash, true),
                (602, "0xbh602", "0xlh602", OwnMapHash, OwnMapHash, true),
                (603, "0xBH603", "0xOTHER603", OwnMapHash, OwnMapHash, false),
                (604, "0xOTHER604", "0xLH604", OwnMapHash, OwnMapHash, false),
                (605, null, null, OwnMapHash, OwnMapHash, true),
                (606, null, null, OwnMapHash, "0xMOVED606", false),
                (607, null, null, null, null, true),
                (608, "0xBH608", "0xLH608", "0xMOVED608", "0xMOVED608", true),
            };

            await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
            {
                foreach (var c in cases)
                {
                    var bestPlan = (c.Query * 10) + 1;
                    var latestPlan = (c.Query * 10) + 2;
                    await InsertStatsAsync(connection, HashServerId, c.Query, bestPlan, "0xBH" + c.Query, 200_000, best, periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, HashServerId, c.Query, latestPlan, "0xLH" + c.Query, 600_000, periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, HashServerId, c.Query, Text, periodEnd, ct);
                    await InsertPlanAsync(connection, bestPlan, WithPlanHash(PlanFor(Text, "(201)", StatsEarly), c.BestText), gz: true, periodEnd, ct,
                        HashServerId, overrideMapHash: c.BestMap != OwnMapHash, mapHashOverride: c.BestMap);
                    await InsertPlanAsync(connection, latestPlan, WithPlanHash(PlanFor(Text, "(1)", StatsEarly), c.LatestText), gz: true, periodEnd, ct,
                        HashServerId, overrideMapHash: c.LatestMap != OwnMapHash, mapHashOverride: c.LatestMap);
                }

                /* 609: plan 6091 carries both hashes, the cheap one early and the costly one late. Its stored plan and its map row name no hash, so only the one plan_id rule keeps the pair out of the compare. */
                await InsertStatsAsync(connection, HashServerId, 609, 6091, "0xBH609", 200_000, best, periodStart, periodEnd, false, ct);
                await InsertStatsAsync(connection, HashServerId, 609, 6091, "0xLH609", 600_000, periodEnd, periodStart, periodEnd, false, ct);
                await InsertTextAsync(connection, HashServerId, 609, Text, periodEnd, ct);
                await InsertPlanAsync(connection, 6091, PlanFor(Text, "(7)"), gz: true, periodEnd, ct, HashServerId, overrideMapHash: true);

                /* 610 and 611: Query Store renumbered its ids, so two queries of the database hold the same two plan_ids, each under its own pair of
                   hashes. The plans stored under the ids carry query 610's hashes: its compare is of the stored plans (dropped) and query 611's is
                   not (kept, unverified), whichever of the two the check meets first. */
                foreach (var q in new long[] { 610, 611 })
                {
                    await InsertStatsAsync(connection, HashServerId, q, 6101, "0xBH" + q, 200_000, best, periodStart, periodEnd, false, ct);
                    await InsertStatsAsync(connection, HashServerId, q, 6102, "0xLH" + q, 600_000, periodEnd, periodStart, periodEnd, false, ct);
                    await InsertTextAsync(connection, HashServerId, q, Text, periodEnd, ct);
                }

                await InsertPlanAsync(connection, 6101, WithPlanHash(PlanFor(Text, "(201)", StatsEarly), "0xBH610"), gz: true, periodEnd, ct,
                    HashServerId, overrideMapHash: true);
                await InsertPlanAsync(connection, 6102, WithPlanHash(PlanFor(Text, "(1)", StatsEarly), "0xLH610"), gz: true, periodEnd, ct,
                    HashServerId, overrideMapHash: true);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            var pass = NewContext(HashServerId, periodStart, periodEnd);
            var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass))
                .Single(f => f.Key == "PLAN_REGRESSION");

            var kept = cases.Where(c => !c.Dropped).Select(c => c.Query).Append(609L).Append(611L).OrderBy(q => q).ToList();
            var dropped = cases.Count(c => c.Dropped) + 1;
            Assert.Equal(kept, pass.PlanRegressionOffenders!.Select(o => o.QueryId).OrderBy(q => q));
            Assert.Equal(dropped, fact.Metadata["cross_input_excluded_count"]);
            Assert.Equal(kept.Count, fact.Metadata["inputs_unverified_count"]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>The plan with <paramref name="hash"/> as the <c>QueryPlanHash</c> of its statement; the plan itself when the hash is null.</summary>
    private static string WithPlanHash(string plan, string? hash) =>
        hash is null ? plan : plan.Replace("StatementId=\"1\"", "StatementId=\"1\" QueryPlanHash=\"" + hash + "\"", StringComparison.Ordinal);

    /* ── The seed ──────────────────────────────────────────────────────────────────────────────────────
       Each query has a cheap plan that last ran five days back and a costlier plan running at the window's end. */
    private static async Task SeedAsync(
        NpgsqlConnection connection, DateTime periodStart, DateTime periodEnd, bool intervalTable, CancellationToken ct,
        long[]? only = null)
    {
        bool On(long queryId) => only is null || only.Contains(queryId);
        var best = periodStart.AddDays(-5);
        const string ManifestText = "SELECT TOP (50) m.manifest_id FROM dbo.manifest AS m WHERE m.location_id = @location_id ORDER BY m.amount DESC";
        const string LookupText = "SELECT i.item_id FROM dbo.item AS i WHERE i.package_id = @package_id OPTION (RECOMPILE)";
        const string RealText = "SELECT o.order_id FROM dbo.orders AS o WHERE o.customer_id = @location_id";

        {
            if (intervalTable)
            {
                /* The table is read only when its oldest row reaches below the window's start; one old, steady query does it. */
                await InsertStatsAsync(connection, ServerId, 99, 991, "0xOLD", 2_000, periodStart.AddDays(-16), periodStart, periodEnd, intervalTable, ct);
            }

            /* 1: a recompiling lookup, three plan hashes, the slow one 400x the cheap one. Its plans carry the SAME compiled
               values: it is the hint that excludes it. */
            if (On(RecompileLookup))
            {
                await InsertStatsAsync(connection, ServerId, RecompileLookup, 11, "0xA1", 1_000, best, periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ServerId, RecompileLookup, 12, "0xA2", 5_000, best.AddHours(1), periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ServerId, RecompileLookup, 13, "0xA3", 400_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ServerId, RecompileLookup, LookupText, periodEnd, ct);
                foreach (var planId in new long[] { 11, 12, 13 })
                {
                    await InsertPlanAsync(connection, planId, PlanFor(LookupText, null), gz: true, periodEnd, ct);
                }
            }

            /* 2 and 3: parameter-sensitive lists, two hashes, compiled for different locations over the same statistics: only the
               values differ, so a real change of input and not a plan regression. */
            if (On(ManifestsB) || On(ManifestsA))
            {
                foreach (var (queryId, bestPlan, latestPlan, latestCpu) in new[] { (ManifestsB, 21L, 22L, 100_000L), (ManifestsA, 31L, 32L, 50_000L) })
                {
                    await InsertStatsAsync(connection, ServerId, queryId, bestPlan, "0xB" + bestPlan, 1_000, best, periodStart, periodEnd, intervalTable, ct);
                    await InsertStatsAsync(connection, ServerId, queryId, latestPlan, "0xB" + latestPlan, latestCpu * 10, periodEnd, periodStart, periodEnd, intervalTable, ct);
                    await InsertTextAsync(connection, ServerId, queryId, ManifestText, periodEnd, ct);
                    await InsertPlanAsync(connection, bestPlan, PlanFor(ManifestText, "(201)", StatsEarly), gz: true, periodEnd, ct);
                    await InsertPlanAsync(connection, latestPlan, PlanFor(ManifestText, "(1)", StatsEarly), gz: queryId == ManifestsB, periodEnd, ct);
                }
            }

            /* 4: the control: one hash for every call, so there is nothing to compare. */
            if (On(ManifestsControl))
            {
                await InsertStatsAsync(connection, ServerId, ManifestsControl, 41, "0xC1", 200_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ServerId, ManifestsControl, ManifestText, periodEnd, ct);
                await InsertPlanAsync(connection, 41, PlanFor(ManifestText, "(1)"), gz: true, periodEnd, ct);
            }

            /* 5: a real regression: two hashes, the SAME compiled values, the latest 3x the best. */
            if (On(RealRegression))
            {
                await InsertStatsAsync(connection, ServerId, RealRegression, 51, "0xD1", 200_000, best, periodStart, periodEnd, intervalTable, ct, avgRowcount: 996);
                await InsertStatsAsync(connection, ServerId, RealRegression, 52, "0xD2", 600_000, periodEnd, periodStart, periodEnd, intervalTable, ct, avgRowcount: 996);
                await InsertTextAsync(connection, ServerId, RealRegression, RealText, periodEnd, ct);
                await InsertPlanAsync(connection, 51, PlanFor(RealText, "(7)"), gz: true, periodEnd, ct);
                await InsertPlanAsync(connection, 52, PlanFor(RealText, "(7)"), gz: true, periodEnd, ct);
            }

            /* 6: no plans stored: the check cannot run, so the query stays and is counted. */
            if (On(NoPlansStored))
            {
                await InsertStatsAsync(connection, ServerId, NoPlansStored, 61, "0xE1", 200_000, best, periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ServerId, NoPlansStored, 62, "0xE2", 800_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ServerId, NoPlansStored, RealText, periodEnd, ct);
            }

            /* 7: a statement the filter withheld: its text and its compiled values are the placeholder, so two placeholders
               must never compare Same. The plans go through the real filter, as the collector stores them. */
            if (On(Withheld))
            {
                var secret = "CREATE LOGIN [w5630] WITH PASSWORD = N'S3cret-5630'";
                await InsertStatsAsync(connection, ServerId, Withheld, 71, "0xF1", 200_000, best, periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ServerId, Withheld, 72, "0xF2", 1_000_000, periodEnd, periodStart, periodEnd, intervalTable, ct);
                await InsertTextAsync(connection, ServerId, Withheld, SensitiveStatements.PlaceholderText, periodEnd, ct);
                await InsertPlanAsync(connection, 71, SensitiveStatements.Xml(PlanFor(secret, "(5)"))!, gz: true, periodEnd, ct);
                await InsertPlanAsync(connection, 72, SensitiveStatements.Xml(PlanFor(secret, "(5)"))!, gz: true, periodEnd, ct);
            }

        {
            const string WidgetText = "SELECT w.widget_id FROM dbo.widgets AS w WHERE w.owner_id = @owner_id";

            /* 8: a plan whose cost followed a bigger output. The newer plan returns 26,000 rows per call against 50, and the cost per
               row is no worse (factor 187, 520x the rows). No plan is stored: the rows alone decide, so a read of plans would
               leave it kept as unverified instead. */
            if (On(OutputGrew))
            {
                await InsertStatsAsync(connection, ServerId, OutputGrew, 81, "0xG1", 2_000, best, periodStart, periodEnd, intervalTable, ct, avgRowcount: 50);
                await InsertStatsAsync(connection, ServerId, OutputGrew, 82, "0xG2", 374_000, periodEnd, periodStart, periodEnd, intervalTable, ct, avgRowcount: 26_000);
                await InsertTextAsync(connection, ServerId, OutputGrew, WidgetText, periodEnd, ct);
            }

            /* 9: a statistics flip. Three compiled values differ (here one), the statistics were all updated between the compiles,
               and the output is flat (0 rows): kept, with basis 2. */
            if (On(StatsFlip))
            {
                await InsertStatsAsync(connection, ServerId, StatsFlip, 91, "0xH1", 200_000, best, periodStart, periodEnd, intervalTable, ct, avgRowcount: 0);
                await InsertStatsAsync(connection, ServerId, StatsFlip, 92, "0xH2", 700_000, periodEnd, periodStart, periodEnd, intervalTable, ct, avgRowcount: 0);
                await InsertTextAsync(connection, ServerId, StatsFlip, WidgetText, periodEnd, ct);
                await InsertPlanAsync(connection, 91, PlanFor(WidgetText, "(3)", StatsEarly), gz: true, periodEnd, ct);
                await InsertPlanAsync(connection, 92, PlanFor(WidgetText, "(9)", StatsLate), gz: true, periodEnd, ct);
            }

            /* 10: the older plan has an interval with no row count (avg_rowcount NULL), so its rows per call are unknown on every
               read path, the daily path included (its rowcount_sum is NULL for the day). The newer plan returns 26,000 rows, which
               would drop it were the older count known; unknown, no output is assumed, so it stays, unverified. */
            if (On(RowsUnknown))
            {
                await InsertStatsAsync(connection, ServerId, RowsUnknown, 101, "0xI1", 200_000, best, periodStart, periodEnd, intervalTable, ct);
                await InsertStatsAsync(connection, ServerId, RowsUnknown, 102, "0xI2", 500_000, periodEnd, periodStart, periodEnd, intervalTable, ct, avgRowcount: 26_000);
                await InsertTextAsync(connection, ServerId, RowsUnknown, WidgetText, periodEnd, ct);
            }
        }
        }

        if (intervalTable)
        {
            await CoverAsync(connection, ServerId, periodEnd, ct);
        }
    }

    /// <summary>The interval table's coverage claim for <paramref name="serverId"/>, from 40 days before <paramref name="periodEnd"/>, so the read takes the table.</summary>
    private static async Task CoverAsync(NpgsqlConnection connection, int serverId, DateTime periodEnd, CancellationToken ct)
    {
        await using var coverage = new NpgsqlCommand(
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $2) "
            + "ON CONFLICT (server_id) DO UPDATE SET filled_since = EXCLUDED.filled_since", connection);
        coverage.Parameters.AddWithValue(serverId);
        coverage.Parameters.AddWithValue(NpgsqlDbType.Timestamp, periodEnd.Date.AddDays(-40));
        await coverage.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertStatsAsync(
        NpgsqlConnection connection, int serverId, long queryId, long planId, string planHash, long cpuUs, DateTime lastExec,
        DateTime periodStart, DateTime periodEnd, bool intervalTable, CancellationToken ct, string? replicaRole = null, long? avgRowcount = null,
        string? queryHash = null)
    {
        var statementHash = queryHash ?? "0xQH" + queryId.ToString(CultureInfo.InvariantCulture);
        var firstExec = lastExec.AddHours(-1);
        if (intervalTable)
        {
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO collect.query_store_interval_latest
(
    server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
    collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
    last_execution_time, is_forced_plan, force_failure_count, avg_rowcount
)
VALUES ($1, $2, $3, $4, NULL, $4, $5, $6, $7, $8, 50, $9, $10, $11, false, 0, $12)", connection)
            { CommandTimeout = LiveTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);
            cmd.Parameters.AddWithValue(Db);
            cmd.Parameters.AddWithValue(queryId);
            cmd.Parameters.AddWithValue(planId);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, firstExec);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, periodEnd.AddMinutes(-5));
            cmd.Parameters.AddWithValue(planHash);
            cmd.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Text,
                Value = statementHash == NoQueryHash ? DBNull.Value : statementHash
            });
            cmd.Parameters.AddWithValue(cpuUs);
            cmd.Parameters.AddWithValue(cpuUs + 20_000);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lastExec);
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)avgRowcount ?? DBNull.Value });
            await cmd.ExecuteNonQueryAsync(ct);
            return;
        }

        await using var raw = new NpgsqlCommand(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time,
     query_hash, query_plan_hash, execution_count,
     avg_cpu_time_us, avg_duration_us, is_forced_plan, force_failure_count, avg_rowcount)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $16, $8, $9, $10, $11, $12, $13, 50, $14, $15, false, 0, $17)", connection)
        { CommandTimeout = LiveTimeoutSeconds };
        raw.Parameters.AddWithValue(CollectionIdGenerator.Next());
        raw.Parameters.AddWithValue(periodEnd.AddMinutes(-5));
        raw.Parameters.AddWithValue(serverId);
        raw.Parameters.AddWithValue("RegrInputsSrv");
        raw.Parameters.AddWithValue(Db);
        raw.Parameters.AddWithValue(queryId);
        raw.Parameters.AddWithValue(planId);
        raw.Parameters.AddWithValue(planId);
        raw.Parameters.AddWithValue(firstExec);
        raw.Parameters.AddWithValue(firstExec);
        raw.Parameters.AddWithValue(lastExec);
        raw.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = statementHash == NoQueryHash ? DBNull.Value : statementHash
        });
        raw.Parameters.AddWithValue(planHash);
        raw.Parameters.AddWithValue(cpuUs);
        raw.Parameters.AddWithValue(cpuUs + 20_000);
        raw.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)replicaRole ?? DBNull.Value });
        raw.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)avgRowcount ?? DBNull.Value });
        await raw.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertTextAsync(
        NpgsqlConnection connection, int serverId, long queryId, string text, DateTime lastSeen, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, $4, $5)",
            connection) { CommandTimeout = LiveTimeoutSeconds };
        cmd.Parameters.AddWithValue(serverId);
        cmd.Parameters.AddWithValue(Db);
        cmd.Parameters.AddWithValue(queryId);
        cmd.Parameters.AddWithValue(text);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lastSeen);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertPlanAsync(
        NpgsqlConnection connection, long planId, string plan, bool gz, DateTime lastSeen, CancellationToken ct,
        int serverId = ServerId, bool corruptGzip = false, bool overrideMapHash = false, string? mapHashOverride = null)
    {
        /* A plan is stored once under its digest. The fixtures differ per plan_id by a comment, so no digest is shared
           between plans of different queries. */
        var stored = plan + "<!-- w5630 plan " + planId.ToString(CultureInfo.InvariantCulture) + " -->";
        await using (var dim = new NpgsqlCommand(
            gz || corruptGzip
                ? "INSERT INTO query_plan_dim (digest, query_plan_gz, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING"
                : "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            connection) { CommandTimeout = LiveTimeoutSeconds })
        {
            dim.Parameters.AddWithValue(PayloadDimensions.Digest(stored));
            if (corruptGzip)
            {
                /* Bytes that are not a gzip stream: reading the plan back throws. */
                dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 } });
            }
            else if (gz)
            {
                dim.Parameters.AddWithValue(PayloadDimensions.CompressContent(stored));
            }
            else
            {
                dim.Parameters.AddWithValue(stored);
            }

            dim.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lastSeen);
            await dim.ExecuteNonQueryAsync(ct);
        }

        /* #10260: the map names the hash of the plan it holds for the id, as the collector writes it, and the input check compares that hash with
           the hash the stats rows of the id carry (the plan the compare named). The fixtures here are the plans of the stats rows seeded under the
           same id, so the map holds the hash of the id's own stats row; an id with no stats row has none, which the check reads as unknown. */
        string? mapHash = mapHashOverride;
        if (!overrideMapHash)
        {
            await using var lookup = new NpgsqlCommand(
                "SELECT COALESCE((SELECT query_plan_hash FROM query_store_stats WHERE server_id = $1 AND plan_id = $2 LIMIT 1), "
                + "(SELECT query_plan_hash FROM collect.query_store_interval_latest WHERE server_id = $1 AND plan_id = $2 LIMIT 1))",
                connection) { CommandTimeout = LiveTimeoutSeconds };
            lookup.Parameters.AddWithValue(serverId);
            lookup.Parameters.AddWithValue(planId);
            mapHash = await lookup.ExecuteScalarAsync(ct) as string;
        }

        await using var map = new NpgsqlCommand(
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)",
            connection) { CommandTimeout = LiveTimeoutSeconds };
        map.Parameters.AddWithValue(serverId);
        map.Parameters.AddWithValue(Db);
        map.Parameters.AddWithValue(planId);
        map.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = PayloadDimensions.Digest(stored) });
        map.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)mapHash ?? DBNull.Value });
        map.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lastSeen);
        await map.ExecuteNonQueryAsync(ct);
    }

    private static async Task<NpgsqlConnection> OpenWithSearchPathAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection);
        await setPath.ExecuteNonQueryAsync(ct);
        return connection;
    }

    /// <summary>One plan cache row that makes the query one of the server's costliest: 500 runs at 200 ms of CPU each.</summary>
    private static async Task InsertCostlyQueryAsync(NpgsqlConnection connection, long queryId, DateTime periodEnd, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     sql_handle, plan_handle, creation_time, query_text, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, min_dop, max_dop)
VALUES ($1, $2, $3, 'inputs-server', $4, $5, '0xCP', '0xCS', '0xCH', $6, 'SELECT 1', 500, 100000000, 100000000, 5000, 0, 1, 1)", connection)
        { CommandTimeout = LiveTimeoutSeconds };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(periodEnd.AddMinutes(-30), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue("0xQH" + queryId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(periodEnd.AddDays(-1), DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var server in new[] { ServerId, CapServerId, ReplicaServerId, FailServerId, HashServerId })
        {
            foreach (var table in new[]
            {
                "query_store_stats",
                "query_stats",
                "collect.query_store_interval_latest",
                "collect.query_store_interval_latest_coverage",
                "collect.query_store_text",
                /* #5812: the days the daily case built. Left behind, a rerun on the same database finds them valid under the
                   next case's coverage claim, and the interval-table case reads the daily path. */
                "collect.plan_regression_daily",
                "collect.plan_regression_daily_built",
            })
            {
                await using var cmd = new NpgsqlCommand("DELETE FROM " + table + " WHERE server_id = $1", connection) { CommandTimeout = LiveTimeoutSeconds };
                cmd.Parameters.AddWithValue(server);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        /* The plans this class stored, through its map; a plan's dimension row goes with its last map row. */
        foreach (var server in new[] { ServerId, ReplicaServerId, FailServerId, HashServerId })
        {
            await using var dims = new NpgsqlCommand(
                "WITH stamps AS (DELETE FROM query_plan_dim_seen WHERE digest IN (SELECT digest FROM collect.query_store_plan_map WHERE server_id = $1)) DELETE FROM query_plan_dim WHERE digest IN (SELECT digest FROM collect.query_store_plan_map WHERE server_id = $1)", connection)
            { CommandTimeout = LiveTimeoutSeconds };
            dims.Parameters.AddWithValue(server);
            await dims.ExecuteNonQueryAsync(ct);

            await using var maps = new NpgsqlCommand("DELETE FROM collect.query_store_plan_map WHERE server_id = $1", connection) { CommandTimeout = LiveTimeoutSeconds };
            maps.Parameters.AddWithValue(server);
            await maps.ExecuteNonQueryAsync(ct);
        }
    }
}
