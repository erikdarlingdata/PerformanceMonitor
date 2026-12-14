/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11120: the PerfCast pick starts its plan risk read beside its CPU read, so a SQL Server target with no counted CPU hour (the pick
/// answers unavailable and shows no plan risks) can have a plan risk read that failed before the CPU read returned. That pick's Viewer
/// log must hold no "plan risk read" line, and a pick that answers with data still logs the line for a plan risk read that failed.
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class PerfCastTabUnavailablePickPlanRiskLiveTests : IDisposable
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static DateTime AsOf => HeadroomCeilingsReadLiveTests.AsOf;
    private const int LookbackDays = 21;
    private const string PlanRiskLine = "plan risk read";

    /// <summary>A Wednesday inside the 21-day lookback, where the candidate rows are collected.</summary>
    private static readonly DateTime Matched = new(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);

    private readonly string _logDir =
        Path.Combine(Path.GetTempPath(), "darling-viewerlog-tests", Guid.NewGuid().ToString("N"));

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    public void Dispose()
    {
        try
        {
            ViewerLogger.Shutdown();
            if (Directory.Exists(_logDir))
            {
                Directory.Delete(_logDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    private static string LogText()
    {
        ViewerLogger.Flush();
        var file = ViewerLogger.GetCurrentLogFile();
        return File.Exists(file) ? File.ReadAllText(file) : "";
    }

    /// <summary>The store: migrated, the server registered and a query with a stored plan in the lookback, so the plan risk read reaches its
    /// plan read. The CPU hours are seeded only when <paramref name="withCpu"/>.</summary>
    private static async Task SeedAsync(ScratchPostgres scratch, bool withCpu, CancellationToken ct)
    {
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", c))
        {
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
            }
        }

        await DarlingMcpTestData.RegisterServerAsync(c, BoxId, BoxServer, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
        if (withCpu)
        {
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        }
        else
        {
            /* Five minutes of CPU samples in the candidate's hour, short of the 30 sampled minutes that make an hour count: the plan risk
               read ranks the hours holding a CPU sample, so it reaches its plan read, and the pick answers unavailable. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 40, 10
FROM generate_series($3::timestamp, $3::timestamp + interval '4 minutes', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(Matched));
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, max_grant_kb)
VALUES (1, $3, $1, $2, 'db', '0xE01', '0xE01', 50000000, 50000000, 10, 3600, $4, 2048)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(Matched.AddMinutes(30)), HeadroomPlanRiskTestData.CrossingPlanXml);
    }

    /// <summary>Reads the pick with its plan risk read failing at its plan read and its CPU read held until that failure has ended, so the
    /// plan risk read has failed before the CPU read answers. Returns the read and whether the plan risk read reached its plan read.</summary>
    private async Task<(ViewerPerfCastRead Read, bool PlanRiskFailed)> ReadWithEarlyPlanRiskFailureAsync(bool withCpu, CancellationToken ct)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await SeedAsync(scratch, withCpu, ct);
        var bodySucceeded = false;
        try
        {
            ViewerLogger.Initialize(_logDir);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var timer = new ViewerLoadTimer();
            var planRiskFailed = false;
            viewer.PlanRiskBeforePlansReadOverride = _ =>
            {
                planRiskFailed = true;
                return Task.FromException(new InvalidOperationException("seam"));
            };
            /* Each read is booked once it has ended, so the plan risk read's phase says it has failed and answered. */
            viewer.CpuReadBeforeOverride = token => TestWait.UntilAsync(
                () => timer.PhaseNames.Contains("perfcast plan risk read"), "the plan risk read to fail", TimeSpan.FromSeconds(20), token);

            var query = new ViewerPerfCastQuery(new DarlingServer(BoxId, BoxServer, BoxServer, true, null), AsOf, LookbackDays, 28, 1.0, LevelShiftChoice.Unresolved)
            {
                Timer = timer,
            };
            var read = await viewer.ReadPerfCastCpuAsync(query, ct);
            bodySucceeded = true;
            return (read, planRiskFailed);
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnUnavailablePick_LogsNoPlanRiskLine_WhenItsPlanRiskReadFailedBeforeTheCpuReadReturned()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the PerfCast unavailable pick live tests (they mint their own scratch database).");
        var (read, planRiskFailed) = await ReadWithEarlyPlanRiskFailureAsync(withCpu: false, TestContext.Current.CancellationToken);

        Assert.True(planRiskFailed, "the plan risk read never failed, so the test shows nothing");
        Assert.Equal(ViewerPerfCastRead.Unavailable, read.Status);
        Assert.Null(read.PlanRisk);
        Assert.DoesNotContain(PlanRiskLine, LogText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task APickWithData_LogsOnePlanRiskLine_WhenItsPlanRiskReadFailed_AndShowsTheFailure()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the PerfCast unavailable pick live tests (they mint their own scratch database).");
        var (read, planRiskFailed) = await ReadWithEarlyPlanRiskFailureAsync(withCpu: true, TestContext.Current.CancellationToken);

        Assert.True(planRiskFailed);
        Assert.Equal(ViewerPerfCastRead.Data, read.Status);
        Assert.Equal(ViewerPerfCastPlanRisk.Failed, read.PlanRisk?.State);
        var line = Assert.Single(LogText().Split('\n'), l => l.Contains(PlanRiskLine, StringComparison.Ordinal));
        Assert.Contains("[WARN ]", line, StringComparison.Ordinal);
    }
}
