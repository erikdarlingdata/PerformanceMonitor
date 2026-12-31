/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the read covers every server of the store, so the test needs a store with only its own rows. */

/// <summary>
/// #14256: the cost alert judges the newest UTC day, which just after midnight has too few runs to reach the added-cost floor. That is no recovery.
/// </summary>
public sealed class CollectorCostClearAfterMidnightLiveTests
{
    private const string Collector = "query_store";
    private static readonly DateTime Day = new(2026, 6, 17, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task ANewDayWithTooFewRuns_HoldsTheClear_AndAGoodDayClearsOnce()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the cost alert midnight test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SET search_path TO collect, config, public");
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Two servers, because only a rise on a majority of at least two pages. */
        for (var id = 1; id <= 2; id++)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "cost-midnight-" + id, ct);
        }

        for (var back = 5; back >= 1; back--)
        {
            await CostAsync(connection, Day.AddDays(-back).AddHours(12), 100, 10_000, ct);
        }

        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        int Fired() => h.Deliverer.Outcomes.Count(o => o.MetricName == "Collector Cost Regression");
        int Cleared() => h.History.Records.Count(r => r.MetricName == "Cost Regression Cleared");
        async Task TickAsync(DateTime at)
        {
            h.Now = at;
            await e.EvaluateCollectorCostAsync(postgres, ct);
        }

        /* Runs go from 100 ms to 1,000 ms late in the day: 280 ms per run over the day. */
        await CostAsync(connection, Day.AddHours(22), 125, 35_000, ct);
        await TickAsync(Day.AddHours(22.5));
        Assert.Equal(2, Fired());

        /* Past midnight each run is still as slow, but four of them do not reach the floor. */
        await CostAsync(connection, Day.AddDays(1), 4, 4_000, ct);
        await TickAsync(Day.AddDays(1).AddHours(1));
        Assert.Equal(0, Cleared());
        Assert.Equal(2, Fired());

        await CostAsync(connection, Day.AddDays(1).AddHours(20), 100, 100_000, ct);
        await TickAsync(Day.AddDays(1).AddHours(20.5));
        Assert.Equal(0, Cleared());

        /* The next day is cheap again. Four runs do not prove it. A server with no rows left has nothing to wait for. */
        await CostAsync(connection, Day.AddDays(2), 4, 400, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_cost WHERE server_id = 2");
        await TickAsync(Day.AddDays(2).AddHours(1));
        Assert.Equal(1, Cleared());

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.servers WHERE server_id = 2");
        await CostAsync(connection, Day.AddDays(2).AddHours(20), 100, 10_000, ct, servers: 1);
        await TickAsync(Day.AddDays(2).AddHours(20.5));
        await TickAsync(Day.AddDays(2).AddHours(21.5));
        Assert.Equal(2, Cleared());
    }

    [Fact]
    public async Task ABaselineDayThatLeavesTheWindow_HoldsTheClear_UntilThePairCanBeJudgedAgain()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the cost alert baseline test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SET search_path TO collect, config, public");
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        for (var id = 1; id <= 2; id++)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "cost-baseline-" + id, ct);
        }

        /* Three baseline days, the fewest that can be judged. The oldest leaves the 14 day window at noon. */
        foreach (var back in new[] { 14, 13, 12 })
        {
            await CostAsync(connection, Day.AddDays(-back).AddHours(12), 100, 10_000, ct);
        }

        await CostAsync(connection, Day.AddHours(9), 100, 50_000, ct);

        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        int Fired() => h.Deliverer.Outcomes.Count(o => o.MetricName == "Collector Cost Regression");
        int Cleared() => h.History.Records.Count(r => r.MetricName == "Cost Regression Cleared");
        async Task TickAsync(DateTime at)
        {
            h.Now = at;
            await e.EvaluateCollectorCostAsync(postgres, ct);
        }

        await TickAsync(Day.AddHours(11.5));
        Assert.Equal(2, Fired());

        /* The newest day is the same slow one that raised the alert. */
        await TickAsync(Day.AddHours(12.5));
        Assert.Equal(0, Cleared());
        Assert.Equal(2, Fired());

        /* The next day is cheap, and the slow day is the third baseline day. */
        await CostAsync(connection, Day.AddDays(1).AddHours(9), 100, 10_000, ct);
        await TickAsync(Day.AddDays(1).AddHours(10));
        Assert.Equal(2, Cleared());
    }

    private static async Task CostAsync(NpgsqlConnection connection, DateTime at, int runs, long totalMs, CancellationToken ct, int servers = 2)
    {
        for (var id = 1; id <= servers; id++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.collector_cost
    (metric_time, server_id, database_name, collector_name, run_count, total_sql_ms, max_sql_ms, total_storage_ms, total_rows)
VALUES ($1, $2, NULL, $3, $4, $5, $6, 0, 0);",
                DarlingMcpTestData.Naive(at), id, Collector, runs, totalMs, totalMs / runs);
        }
    }
}
