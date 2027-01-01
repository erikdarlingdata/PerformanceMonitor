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
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync, through
   DarlingSpeedBudgetSeedFixture) and drops it through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2, part F2. */

/// <summary>
/// The SQL Server event families of the speed-budget seed answer with data (#11715): each read is called the way the harness calls it and must not
/// answer empty, unavailable or with an error, because a hollow answer times an empty read.
/// </summary>
public sealed class DarlingSpeedBudgetStoreSqlServerEventsTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreSqlServerEventsTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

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
    public async Task TheNineHealthParserReads_AnswerWithData_ForTheBusyAndTheQuietServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("system_health", (pg, s) => DarlingMcpHealthParserTools.GetSystemHealth(pg, s, 24, 50, null, null, Ct)),
            ("cpu_tasks", (pg, s) => DarlingMcpHealthParserTools.GetCPUTasks(pg, s, 24, 50, null, null, Ct)),
            ("io_issues", (pg, s) => DarlingMcpHealthParserTools.GetIOIssues(pg, s, 24, 50, null, null, Ct)),
            ("memory_broker", (pg, s) => DarlingMcpHealthParserTools.GetMemoryBroker(pg, s, 24, 50, null, null, Ct)),
            ("memory_conditions", (pg, s) => DarlingMcpHealthParserTools.GetMemoryConditions(pg, s, 24, 50, null, null, Ct)),
            ("memory_node_oom", (pg, s) => DarlingMcpHealthParserTools.GetMemoryNodeOOM(pg, s, 24, 50, null, null, Ct)),
            ("scheduler_issues", (pg, s) => DarlingMcpHealthParserTools.GetSchedulerIssues(pg, s, 24, 50, null, null, Ct)),
            ("severe_errors", (pg, s) => DarlingMcpHealthParserTools.GetSevereErrors(pg, s, 24, 50, cancellationToken: Ct)),
            ("significant_waits", (pg, s) => DarlingMcpHealthParserTools.GetSignificantWaits(pg, s, 24, 50, cancellationToken: Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }

    [Fact]
    public async Task TheDefaultTraceRead_AnswersWithData_ForTheBusyAndTheQuietServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_default_trace_events", (pg, s) => DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(pg, s, 24, 100, null, null, null, Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }
}
