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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the alert on what the agent activity runs stored. #1776 own-store: the test runs on its own scratch database.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentActivityAlertLiveTests
{
    private const int ServerId = 140862;
    private static readonly DateTime Start = new(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task AMissingOrChangedSession_FiresOnce_AndAHealthyOneDoesNot()
    {
        var pg = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(pg), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(pg!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var alertStore = AgentIdentityLiveTests.PoolOfOne(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator());
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        harness.Deliverer.Inner = new AgentIdentityLiveTests.PoolUsingDeliverer(alertStore);
        var evaluator = harness.Build();
        AgentLogin[] logins = [new(7, "agent")];
        var state = new Dictionary<string, string>();

        /* One run's stored outcome and one alert pass a minute later. */
        async Task<List<AlertOutcome>> RunAsync(DateTime at, string? finding, Exception? fault = null)
        {
            var context = new CollectorContext { ServerId = ServerId, ServerName = "s", CollectionTime = at, Deltas = new CollectorDeltaCalculator(), AgentLogins = logins, State = state };
            var after = DarlingCollectorRunner.StateAfter(new AgentActivityEnsure(AgentActivitySessionStep.Create, null, finding, null, fault), context, at);
            foreach (var (key, value) in after)
            {
                state[key] = value;
            }

            await runner.SaveCollectorStateAsync(ServerId, AgentActivityCollector.Instance.Name, after, ct);
            var before = harness.Deliverer.Outcomes.Count;
            harness.Now = at.AddMinutes(1);
            await evaluator.CheckAgentActivityAsync(alertStore, ServerId, "s", ct);
            return harness.Deliverer.Outcomes.Skip(before).ToList();
        }

        /* No marked login, so nothing is expected to run. */
        Assert.Empty(await RunAsync(Start, "The session was missing."));
        await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        state.Clear();

        var altered = Assert.Single(await RunAsync(Start.AddDays(1), "The filter was changed."));
        Assert.Equal((DarlingSelfAlertEvaluator.AgentActivityStoppedMetric, AlertSeverityLevel.Critical), (altered.MetricName, altered.Severity));
        Assert.Contains("The filter was changed.", altered.DetailText, StringComparison.Ordinal);

        /* Healthy runs, and a restart of the service, repeat nothing. */
        Assert.Empty(await RunAsync(Start.AddDays(3), null));
        evaluator = harness.Build();
        Assert.Empty(await RunAsync(Start.AddDays(4), null));

        /* A session that cannot be created fires at once, and again after a day. */
        var fault = new InvalidOperationException("denied");
        Assert.Single(await RunAsync(Start.AddDays(5), "No session.", fault));
        Assert.Empty(await RunAsync(Start.AddDays(5).AddHours(12), "No session.", fault));
        Assert.Single(await RunAsync(Start.AddDays(6).AddHours(1), "No session.", fault));
        Assert.Empty(await RunAsync(Start.AddDays(8), null));
    }

    /// <summary>The worker's own pass: a run that would clear the finding never comes while the collector is off.</summary>
    [Fact]
    public async Task AStandingFinding_IsNotJudged_WhileTheCollectorIsOff()
    {
        var pg = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(pg), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(pg!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        await new DarlingCollectorRunner(store, new CollectorDeltaCalculator()).SaveCollectorStateAsync(
            ServerId, AgentActivityCollector.Instance.Name,
            new Dictionary<string, string> { [AgentActivityCollector.FindingStateKey] = new AgentActivityFinding(Start, true, "No session.").ToString() }, ct);
        var harness = new DarlingSelfAlertTests.Harness();
        var worker = SelfAlertFleetPassTests.MakeWorker();
        worker.StoreForTests = store;
        worker.SelfAlertsForTests = harness.Build();
        var server = SelfAlertFleetPassTests.MakeServer("s", connected: true);
        server.Config.StoredServerId = ServerId;

        async Task<int> FiredByAsync(DateTime at, bool enabled)
        {
            worker.ScheduleOverridesForTest = [new(ServerId, AgentActivityCollector.Instance.Name, null, null, enabled)];
            harness.Now = at;
            server.NextSelfAlertSweep = DateTime.MinValue;
            Assert.True(worker.TryStartSelfAlertPass([server], ct));
            await worker.SelfAlertPassForTests!;
            return harness.Deliverer.Outcomes.Count(static o => o.MetricName == DarlingSelfAlertEvaluator.AgentActivityStoppedMetric);
        }

        Assert.Equal(1, await FiredByAsync(Start.AddMinutes(1), enabled: true));
        Assert.Equal(1, await FiredByAsync(Start.AddDays(1).AddHours(1), enabled: false));
        Assert.Equal(2, await FiredByAsync(Start.AddDays(1).AddHours(2), enabled: true));
    }
}
