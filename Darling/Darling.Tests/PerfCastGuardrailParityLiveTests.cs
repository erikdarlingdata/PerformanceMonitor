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
using System.Windows;
using System.Windows.Controls;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the Viewer's PerfCast tab and <c>get_headroom_projection</c> read the same saved projection guardrail
/// (<see cref="PerfCastGuardrailRead"/>), so for the same server at the same as-of they give the same quiet answer and the same confidence. A
/// server at a steady 10%, quiet on its own, has a saved projection whose 80% band its next five hours miss: as of after the check pass the
/// guardrail is tripped, as of the save it is clear. Each case reads the tool's reply and the tab's read over one scratch store, and renders
/// the tab's read (STA).
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastGuardrailParityLiveTests
{
    private const string Server = "darling-perfcast-parity";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);
    private const int LookbackDays = 14;
    private const int LookaheadDays = 28;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheTabAndTheTool_GiveTheSameQuietAnswerAndConfidence_TrippedThenClear()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast guardrail parity live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        var saveAt = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        var afterPass = saveAt.AddHours(7);

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
            {
                if (await probe.ExecuteScalarAsync(ct) is true)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
                }
            }

            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, Server);
            await MinutesAsync(connection, ct, saveAt.AddDays(-LookbackDays), afterPass, 10);
            await CountsAsync(connection, ct, saveAt.AddDays(-LookbackDays), saveAt.AddHours(8), 8);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            /* A saved projection with a decision whose 80% band (40 to 48.5) the steady 10% misses by far more than the tolerance in each of
               its five hours. CPU never changes, so the server is quiet unless the guardrail turns quiet off. */
            const string detail = "{\"cpu_count_changes\": [], \"decision\": {\"metric\": \"cpu_p95\", \"limit\": 80, \"crosses\": false, \"by_utc\": \"2026-12-20T00:00:00Z\", \"weekday\": \"Sunday\", \"sentence\": \"test decision\"}}";
            await PerfCastSavedProjectionStore.SaveAsync(
                postgres, ServerId, saveAt, "mcp:test",
                new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1, 8, 65536, Detail: detail),
                Enumerable.Range(0, 5).Select(i => new PerfCastProjectionHour("cpu_p95", saveAt.AddHours(i), 44.25, 40, 48.5, 30, 58.5)).ToList(),
                [], [], 30, ct);
            var pass = await PerfCastProjectionCheckStore.RunPassAsync(
                postgres, afterPass, PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, TimeSpan.FromSeconds(60), TimeProvider.System, NullLogger.Instance, ct);
            Assert.Equal(5, pass.Missed);

            /* Tripped: as of after the pass, the five misses are known. */
            var trippedTool = await ToolAsync(postgres, afterPass, ct);
            Assert.True(trippedTool.GetProperty("guardrail").GetProperty("tripped").GetBoolean());
            Assert.NotEqual("quiet", trippedTool.GetProperty("state").GetString());
            await AssertSameAnswerAsync(viewer, trippedTool, afterPass, ct, expectTripped: true);

            /* Clear: as of the save, no check is known yet, and the quiet server is quiet on both paths. */
            var clearTool = await ToolAsync(postgres, saveAt, ct);
            Assert.False(clearTool.GetProperty("guardrail").GetProperty("tripped").GetBoolean());
            Assert.Equal("quiet", clearTool.GetProperty("state").GetString());
            await AssertSameAnswerAsync(viewer, clearTool, saveAt, ct, expectTripped: false);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task AssertSameAnswerAsync(ViewerDataService viewer, JsonElement tool, DateTime asOf, CancellationToken ct, bool expectTripped)
    {
        var server = new DarlingServer(ServerId, Server, Server, true, null);
        var read = await viewer.ReadPerfCastCpuAsync(
            new ViewerPerfCastQuery(server, asOf, LookbackDays, LookaheadDays, 1.0, LevelShiftChoice.Unresolved), ct);
        Assert.Equal(ViewerPerfCastRead.Data, read.Status);
        Assert.NotNull(read.Projection);
        Assert.NotNull(read.Guardrail);
        Assert.Equal(expectTripped, read.Guardrail.Tripped);
        Assert.Equal(tool.GetProperty("guardrail").GetProperty("tripped").GetBoolean(), read.Guardrail.Tripped);

        string? toolQuiet = tool.GetProperty("quiet_sentence").ValueKind == JsonValueKind.Null ? null : tool.GetProperty("quiet_sentence").GetString();
        bool toolLowConfidence = tool.GetProperty("low_confidence").GetBoolean();
        var summary = read.Projection.Summary;
        Assert.Equal(tool.GetProperty("state").GetString() == "quiet", summary.Headroom.State == PerfCastHeadroomState.Quiet);
        Assert.Equal(expectTripped, toolLowConfidence);
        Assert.Equal(expectTripped, toolQuiet is null);

        /* The tab's own answer, rendered: the same quiet sentence (or none) and the same confidence as the tool's reply. */
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(read);
            var stateLine = ((TextBlock)tab.FindName("StateLine")).Text;
            var lowConfidence = ((TextBlock)tab.FindName("LowConfidenceLine")).Visibility == Visibility.Visible;
            Assert.Equal(toolLowConfidence, lowConfidence);
            if (toolQuiet is null)
            {
                Assert.EndsWith(summary.Headroom.Sentence, stateLine, StringComparison.Ordinal);
                if (summary.QuietSentence is { } quiet)
                {
                    Assert.DoesNotContain(quiet, stateLine, StringComparison.Ordinal);
                }
            }
            else
            {
                Assert.Equal("Projection: " + toolQuiet, stateLine);
            }
        });
    }

    private static async Task<JsonElement> ToolAsync(NpgsqlDataSource postgres, DateTime asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
            postgres, Server, lookback_days: LookbackDays, lookahead_days: LookaheadDays,
            as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct)).RootElement.GetProperty("cpu");

    /// <summary>Minute CPU rows over [<paramref name="from"/>, <paramref name="to"/>), one per minute at <paramref name="percent"/>.</summary>
    private static Task MinutesAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, DateTime to, int percent) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);

    /// <summary>A CPU count row every hour over [<paramref name="from"/>, <paramref name="to"/>).</summary>
    private static Task CountsAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, DateTime to, int cpuCount) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10, t, $1, $2, 960, $5, $5, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), cpuCount);
}
