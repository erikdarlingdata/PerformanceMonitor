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
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync, through
   DarlingSpeedBudgetSeedFixture) and drops it through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2, part F3c. */

/// <summary>
/// The SQL Agent and alert families of the speed-budget seed answer with data (#11715): each read is called the way the harness calls it and must not
/// answer empty, unavailable or with an error, because a hollow answer times an empty read.
/// </summary>
public sealed class DarlingSpeedBudgetStoreSqlServerAgentTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreSqlServerAgentTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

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
    public async Task TheJobAndAgentAlertReads_AnswerWithData_ForTheBusyAndTheQuietServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_job_history", (pg, s) => DarlingMcpJobTools.GetJobHistory(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_job_history (7d)", (pg, s) => DarlingMcpJobTools.GetJobHistory(pg, server_name: s, hours_back: 168, cancellationToken: Ct)),
            ("get_agent_alerts", (pg, s) => DarlingMcpAgentAlertTools.GetAgentAlerts(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_maintenance_jobs", (pg, s) => DarlingMcpPerfCastMaintenanceTools.GetMaintenanceJobs(pg, s, Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads, seeded);
    }

    [Fact]
    public async Task TheJobHistory_HoldsFailedAndLongRuns_ForTheBusyServer()
    {
        var seeded = Seeded;
        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        var failed = JsonDocument.Parse(await DarlingMcpJobTools.GetJobHistory(dataSource, server_name: "SeedBusy01", hours_back: 168, status: "Failed", limit: 500, cancellationToken: Ct));
        Assert.True(failed.RootElement.GetProperty("shown").GetInt32() > 0, "no failed run in the week");
        var long_ = JsonDocument.Parse(await DarlingMcpJobTools.GetJobHistory(dataSource, server_name: "SeedBusy01", hours_back: 168, min_duration_seconds: 300, limit: 500, cancellationToken: Ct));
        Assert.True(long_.RootElement.GetProperty("shown").GetInt32() > 0, "no run over five minutes in the week");
    }

    [Fact]
    public async Task TheAlertHistoryAndTheAlertSettings_AnswerWithData()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_alert_history", (pg, s) => DarlingMcpAlertTools.GetAlertHistory(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("get_alert_history (7d)", (pg, s) => DarlingMcpAlertTools.GetAlertHistory(pg, server_name: s, hours_back: 168, cancellationToken: Ct)),
            ("get_alert_settings", (pg, s) => DarlingMcpAlertTools.GetAlertSettings(pg, server_name: s, cancellationToken: Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedBlocking01", reads, seeded);

        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        using var settings = JsonDocument.Parse(await DarlingMcpAlertTools.GetAlertSettings(dataSource, cancellationToken: Ct));
        Assert.True(settings.RootElement.GetProperty("excluded_databases").GetArrayLength() > 0, "the settings answer holds no excluded database");
    }

    [Fact]
    public async Task TheCapacityProtectionAuditAndAgentChangeReads_AnswerWithData_ForTheBusyServer()
    {
        var seeded = Seeded;
        var reads = new List<(string, Func<NpgsqlDataSource, string, Task<string>>)>
        {
            ("get_identity_capacity", (pg, s) => DarlingMcpIdentityCapacityTools.GetIdentityCapacity(pg, server_name: s, cancellationToken: Ct)),
            ("get_database_protection", (pg, s) => DarlingMcpDatabaseProtectionTools.GetDatabaseProtection(pg, server_name: s, hours_back: 24, cancellationToken: Ct)),
            ("audit_config", (pg, s) => DarlingMcpTools.AuditConfig(new DarlingAnalysisService(pg), pg, s, Ct)),
            ("get_agent_changes", (pg, s) => DarlingMcpIncidentActionTools.GetAgentChanges(pg, cancellationToken: Ct)),
        };

        await AssertDataAsync("SeedBusy01", reads, seeded);
        await AssertDataAsync("SeedQuiet01", reads.Take(3).ToList(), seeded);
    }
}
