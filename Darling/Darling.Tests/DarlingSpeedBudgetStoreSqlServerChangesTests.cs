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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync, through
   DarlingSpeedBudgetSeedFixture) and drops it through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2, part F2b. */

/// <summary>
/// The SQL Server change and capture families of the speed-budget seed answer with data (#11715): each read is called the way the harness calls it and must not
/// answer empty, unavailable or with an error, because a hollow answer times an empty read.
/// </summary>
public sealed class DarlingSpeedBudgetStoreSqlServerChangesTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreSqlServerChangesTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private static readonly string[] HollowStatuses = ["empty", "unavailable", "not_collected", "precondition", "error", "invalid"];

    /// <summary>The status word of an answer, null for a data answer (a data answer carries no top-level status).</summary>
    private static string? StatusOf(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.ValueKind == JsonValueKind.Object
               && document.RootElement.TryGetProperty("status", out var status) ? status.GetString() : null;
    }

    private static async Task AssertDataAsync(string server, IReadOnlyList<(string Tool, Func<NpgsqlDataSource, string, Task<string>> Read)> reads, DarlingSeeded seeded)
    {
        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        var hollow = new List<string>();
        foreach (var (tool, read) in reads)
        {
            var json = await read(dataSource, server);
            var status = StatusOf(json);
            if (status is not null && Array.IndexOf(HollowStatuses, status) >= 0)
            {
                hollow.Add($"{tool}: {status}");
            }
        }

        Assert.True(hollow.Count == 0, $"Hollow answers for {server}: {string.Join(", ", hollow)}");
    }

    private static readonly CancellationToken Ct = CancellationToken.None;

    [Fact]
    public async Task TheThreeConfigChangeReads_AnswerWithData_ForTheBusyAndTheQuietServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_server_config_changes", (pg, s) => DarlingMcpConfigHistoryTools.GetServerConfigChanges(pg, s, 168, null, null, Ct)),
            ("get_database_config_changes", (pg, s) => DarlingMcpConfigHistoryTools.GetDatabaseConfigChanges(pg, s, 168, DatabaseFilter.All, null, null, Ct)),
            ("get_trace_flag_changes", (pg, s) => DarlingMcpConfigHistoryTools.GetTraceFlagChanges(pg, s, 168, null, null, Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }

    [Fact]
    public async Task TheForcedPlanAndHintReads_AnswerWithData_InTheDayAndTheWeekWindow()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_forced_plans", (pg, s) => DarlingMcpForcedPlanTools.GetForcedPlans(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_forced_plans (7d)", (pg, s) => DarlingMcpForcedPlanTools.GetForcedPlans(pg, server_name: s, hours_back: 168, cancellationToken: Ct)),
            ("get_query_store_hints", (pg, s) => DarlingMcpForcedPlanTools.GetQueryStoreHints(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_query_store_hints (7d)", (pg, s) => DarlingMcpForcedPlanTools.GetQueryStoreHints(pg, server_name: s, hours_back: 168, cancellationToken: Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }

    [Fact]
    public async Task TheQueryPileupAndClientTimeoutReads_AnswerWithData_ForTheBusyAndTheQuietServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_query_pileups", (pg, s) => DarlingMcpWhoDroveItTools.GetQueryPileups(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_client_timeouts", (pg, s) => DarlingMcpClientTimeoutTools.GetClientTimeouts(pg, server_name: s, hours_back: 1, cancellationToken: Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }
}
