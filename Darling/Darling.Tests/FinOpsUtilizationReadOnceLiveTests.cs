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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11777: the CPU right-sizing, memory right-sizing and VM right-sizing rules all read the same utilization efficiency, and
/// <see cref="DarlingFinOpsRecommendationsReader.GetRecommendationsAsync"/> ran that read once per rule. It runs it once per call,
/// and a read that fails is still reported under each of the three rule labels.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class FinOpsUtilizationReadOnceLiveTests
{
    private const int ServerId = -911_778;

    /// <summary>A column only the utilization efficiency statement selects, so a count of commands containing it counts that read.</summary>
    private const string UtilizationStatementMarker = "AS avg_cpu_pct";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task OneCall_ReadsTheUtilizationEfficiencyOnce_ForAllThreeRules()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live FinOps test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var counter = new CommandCountingLoggerFactory();
        await using var dataSource = new NpgsqlDataSourceBuilder(scratch.ConnectionString).UseLoggerFactory(counter).Build();

        var failed = new List<string>();
        await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(
            dataSource, ServerId, 1000m, 30, (label, _) => failed.Add(label), cancellationToken: ct);

        Assert.Empty(failed);
        Assert.Equal(1, counter.Provider.CountContaining(UtilizationStatementMarker));
    }

    [Fact]
    public async Task AFailedUtilizationRead_IsReadOnce_AndReportsUnderEachOfTheThreeRules()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live FinOps test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            /* The read joins v_memory_stats, so a store without it fails the read on every attempt. */
            await using var drop = new NpgsqlCommand("DROP VIEW v_memory_stats", connection);
            await drop.ExecuteNonQueryAsync(ct);
        }

        var counter = new CommandCountingLoggerFactory();
        await using var dataSource = new NpgsqlDataSourceBuilder(scratch.ConnectionString).UseLoggerFactory(counter).Build();

        var failed = new List<string>();
        await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(
            dataSource, ServerId, 1000m, 30, (label, _) => failed.Add(label), cancellationToken: ct);

        Assert.Equal(1, counter.Provider.CountContaining(UtilizationStatementMarker));
        foreach (var label in new[] { "CPU right-sizing", "Memory right-sizing", "VM right-sizing" })
        {
            Assert.Single(failed, f => f == label);
        }
    }
}
