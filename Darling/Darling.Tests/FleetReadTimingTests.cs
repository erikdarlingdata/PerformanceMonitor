/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#nullable enable

using System;
using System.Linq;
using System.Net.Http;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the one live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>#12020: a slow <c>/api/fleet</c> read explains itself. The route sends Server-Timing, and a run that recorded through
/// <see cref="DarlingWebEndpoints.WebRouteRun"/> offers a slow-read entry under its own route name with the steps it ran.</summary>
public sealed class FleetReadTimingTests
{
    private static ReadAdmission Admission() => new(new TimerTimeProvider(), ReadAdmission.DefaultWaitCap, null, 2);

    /// <summary>The pipeline over an unreachable store: the fleet read fails at its first statement, and the header is still written,
    /// with the run's own span and the whole request. The header holds only metric names and durations.</summary>
    [Fact(Timeout = 60_000)]
    public async Task ApiFleet_SendsServerTiming_WithStoreAndTotal()
    {
        var (app, postgres) = await ReadCacheWebEndToEndTests.BuildServer(Admission(), new ReadLatencyAccumulator());
        await using var _app = app;
        await using var _postgres = postgres;
        using var client = app.GetTestServer().CreateClient();

        using var response = await client.GetAsync("/api/fleet", TestContext.Current.CancellationToken);

        Assert.True(response.Headers.TryGetValues("Server-Timing", out var values), "the response has a Server-Timing header");
        var header = string.Join(", ", values!);
        var metrics = header.Split(", ").Select(m => m.Split(';')[0]).ToArray();
        Assert.Equal(["admit", "store", "total"], metrics);
        Assert.DoesNotContain("get_fleet_overview", header, StringComparison.Ordinal);
        Assert.DoesNotContain("SELECT", header, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The same pipeline with a slow-read log that keeps every run: the failed fleet read leaves one entry under the route
    /// the read-latency history uses for it.</summary>
    [Fact(Timeout = 60_000)]
    public async Task ApiFleet_LeavesASlowReadEntry_UnderItsOwnRoute()
    {
        var slowReads = new SlowReadLog(0);
        var (app, postgres) = await ReadCacheWebEndToEndTests.BuildServer(Admission(), new ReadLatencyAccumulator(), slowReads: slowReads);
        await using var _app = app;
        await using var _postgres = postgres;
        using var client = app.GetTestServer().CreateClient();

        using var response = await client.GetAsync("/api/fleet?hours=2", TestContext.Current.CancellationToken);

        Assert.True(slowReads.TryRead(out var record), "the fleet route offered a slow-read entry");
        Assert.Equal("get_fleet_overview", record!.Route);
        Assert.Equal("web", record.Surface);
        Assert.Equal("error", record.Outcome);
        Assert.False(slowReads.TryRead(out _), "one entry for one request");
    }

    /// <summary>A run over the threshold is offered with the steps its scope holds, each under its fixed name, and a run under the
    /// threshold is not. The record carries no statement text: the label is the step's name and the hash is eight hex characters.</summary>
    [Fact]
    public void ARouteRun_OffersItsSteps_WhenItIsOverTheThreshold_AndNothingWhenItIsNot()
    {
        var slowRecord = RunOne(new SlowReadLog(0));
        Assert.NotNull(slowRecord);
        Assert.Equal("get_fleet_overview", slowRecord!.Route);
        Assert.Equal("ok", slowRecord.Outcome);
        var steps = JsonNode.Parse(slowRecord.StatementsJson)!.AsArray();
        Assert.Equal(["fleet:cpu", "fleet:memory"], steps.Select(s => (string)s!["label"]!).ToArray());
        Assert.All(steps, s => Assert.Equal(8, ((string)s!["hash"]!).Length));
        Assert.DoesNotContain("SELECT", slowRecord.StatementsJson, StringComparison.OrdinalIgnoreCase);

        Assert.Null(RunOne(new SlowReadLog(600_000)));

        static SlowReadRecord? RunOne(SlowReadLog log)
        {
            var recorder = new ReadLatencyRecorder(new ReadLatencyAccumulator(), null, log);
            var context = new DefaultHttpContext();
            using var opened = ReadScope.Open(null);
            using (var run = new DarlingWebEndpoints.WebRouteRun(recorder, "get_fleet_overview", ReadWindowBand.OneHour, context, opened.Scope))
            {
                using (ReadScope.Step("fleet:cpu"))
                {
                    opened.Scope.AddStatement("SELECT secret_column FROM secret_table", 3, 1);
                }

                using (ReadScope.Step("fleet:memory"))
                {
                    opened.Scope.AddStatement("SELECT other FROM other_table", 4, 2);
                }

                run.Complete(ReadOutcome.Ok);
            }

            return log.TryRead(out var record) ? record : null;
        }
    }

    /// <summary>The step names reach the statements of the real fleet read over a store: the statements of the roll-up carry the fixed
    /// <c>fleet:*</c> names, and not the first line of their SQL (a bare SELECT for most of them).</summary>
    [Fact]
    public async Task TheFleetRead_NamesItsStatements_ByStep()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live fleet step test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
            }

            ReadStatementCapture.Register();
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Utc);
            using var opened = ReadScope.Open(null);
            opened.Scope.CaptureStatements = true;

            await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

            var labels = opened.Scope.Snapshot().Select(t => t.Label).ToList();
            Assert.All(labels, label => Assert.StartsWith("fleet:", label, StringComparison.Ordinal));
            foreach (var step in new[] { "fleet:servers", "fleet:cpu", "fleet:last_collection", "fleet:collection_health", "fleet:tags" })
            {
                Assert.Contains(step, labels);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
