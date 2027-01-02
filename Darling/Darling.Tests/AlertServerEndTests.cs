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
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>A server that leaves monitoring ends its open alerts (#14650).</summary>
public sealed class AlertServerEndTests
{
    private const string Volume = "Volume Free Space";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static AlertEngineTests.Harness WithLowVolume()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.LowDiskEnabled = true;
        h.Adapter.Volumes.Add(new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 102400, FreeMb = 8192 });
        return h;
    }

    [Fact]
    public async Task AnOpenAlert_GetsOneEnd_AndAServerAddedAgainStartsANewOne()
    {
        var h = WithLowVolume();
        var engine = h.Build();
        var snapshot = AlertEngineTests.Harness.Snapshot();
        await engine.EvaluateServerAsync(snapshot, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await engine.EndServerAsync("another-server", "another-server", Ct);
        Assert.Empty(h.Resolutions);

        await engine.EndServerAsync(snapshot.ServerKey, snapshot.ServerName, Ct);
        await engine.EndServerAsync(snapshot.ServerKey, snapshot.ServerName, Ct);
        var end = Assert.Single(h.Resolutions);
        Assert.Equal((Volume, "Volume Free Space Resolved", false), (end.MetricName, end.Title, end.ReachedNobody));

        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>The sweep that waits while the server ends would otherwise alert for a server that is gone.</summary>
    [Fact]
    public async Task ASweepThatWaitedForTheEnd_DoesNotAlertAgain()
    {
        var h = WithLowVolume();
        var ending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var engine = new AlertEngine(
            h.Settings, h.Adapter, h.StateStore, h.Deliverer, _ => false,
            resolutionCallback: async (_, _) =>
            {
                ending.SetResult();
                await release.Task;
            },
            utcNow: () => h.Now);
        var snapshot = AlertEngineTests.Harness.Snapshot();
        await engine.EvaluateServerAsync(snapshot, Ct);

        var end = engine.EndServerAsync(snapshot.ServerKey, snapshot.ServerName, Ct);
        await Task.WhenAny(ending.Task, end);
        var sweep = engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(), Ct);
        Assert.False(sweep.IsCompleted);
        release.SetResult();
        await end;

        Assert.False((await sweep).Evaluated);
        Assert.Single(h.Deliverer.Outcomes);
    }

    /// <summary>The removal lands during a pass. Its alerts, known only to the history, end after that pass and before the server that
    /// was added again under the same id is evaluated.</summary>
    [Fact]
    public async Task ARemovedServer_EndsAfterTheRunningPass_AndBeforeTheServerAddedAgainIsEvaluated()
    {
        var h = new AlertEngineTests.Harness();
        h.OpenFireReader = (query, _) => Task.FromResult(query.MetricName == "High CPU"
            ? AlertHistoryStanding.Of(new AlertHistoryFire(h.Now.AddHours(-1), 97, null))
            : AlertHistoryStanding.Empty);
        var engine = h.Build();
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var removed = SelfAlertFleetPassTests.MakeServer("removed", connected: true);
        var readded = new DarlingWorker.ServerLoopState { Config = removed.Config, Runtime = removed.Runtime };
        var servers = new List<DarlingWorker.ServerLoopState> { removed };
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var endsSeen = new List<int>();
        worker.AlertServerOverride = async (server, _) =>
        {
            if (server == removed)
            {
                running.SetResult();
                await held.Task;
            }

            endsSeen.Add(h.Resolutions.Count);
        };

        Assert.True(worker.TryStartAlertEnginePass(new[] { removed }, 1, engine, new DarlingConfig(), null, Ct));
        await running.Task.WaitAsync(Ct);
        worker.ReconcileServers(servers, Array.Empty<MonitoredServer>());
        Assert.False(worker.TryStartAlertEnginePass(new[] { readded }, 1, engine, new DarlingConfig(), null, Ct));
        held.SetResult();
        await worker.AlertEnginePassForTests!;
        Assert.True(worker.TryStartAlertEnginePass(new[] { readded }, 1, engine, new DarlingConfig(), null, Ct));
        await worker.AlertEnginePassForTests!;

        Assert.Equal(new[] { 0, 1 }, endsSeen);
        Assert.Equal("High CPU", Assert.Single(h.Resolutions).MetricName);
    }

    [Theory]
    [InlineData(-1, 1)]
    [InlineData(1, 0)]
    public async Task AServiceAlertAboutTheServer_Ends_UnlessTheServerAddedAgainSentIt(int minutesAfterRemoval, int ends)
    {
        var h = new DarlingSelfAlertTests.Harness();
        var left = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        h.History.StandingFor = (key, metric) => key == "7" && metric == "Server Unreachable"
            ? AlertHistoryStanding.Of(new AlertHistoryFire(left.AddMinutes(minutesAfterRemoval), 0, null))
            : AlertHistoryStanding.Empty;
        var evaluator = new DarlingSelfAlertEvaluator(h.Settings, h.Deliverer, h.History, _ => false);

        await evaluator.EndServerAsync(7, "SQL01", left, Ct);

        Assert.Equal(ends, h.History.Records.Count(r => r.MetricName == "Server Restored"));
        Assert.Equal(ends, h.History.Records.Count);
    }

    /// <summary>No reconnect follows a removal, so the end itself has to resolve the incident that the fire opened.</summary>
    [Fact]
    public async Task ARemovedServer_ResolvesItsServerUnreachableIncident()
    {
        var left = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        var settings = new DarlingAlertSettings(config);
        var history = new DarlingSelfAlertTests.FakeHistoryStore
        {
            StandingFor = (_, metric) => metric == "Server Unreachable"
                ? AlertHistoryStanding.Of(new AlertHistoryFire(left.AddMinutes(-1), 0, null))
                : AlertHistoryStanding.Empty,
        };
        var posts = new List<string>();
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history)
        {
            PostPagerDutyAsyncOverride = (_, payload) =>
            {
                posts.Add(payload);
                return Task.FromResult<string?>(null);
            },
        };
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance, utcNow: () => left);
        await deliverer.DeliverAsync(new AlertOutcome(
            "7", "SQL01", "Server Unreachable", "offline", "online", Context: null, DetailText: null,
            NumericCurrentValue: 0, NumericThresholdValue: 0, Muted: false, Severity: null), Ct);

        await new DarlingSelfAlertEvaluator(settings, deliverer, history, _ => false).EndServerAsync(7, "SQL01", left, Ct);

        var events = posts.Select(p => JsonDocument.Parse(p).RootElement).ToList();
        Assert.Equal(new[] { "trigger", "resolve" }, events.Select(e => e.GetProperty("event_action").GetString()));
        Assert.Single(events.Select(e => e.GetProperty("dedup_key").GetString()).Distinct());
        Assert.DoesNotContain("Restored", posts[1], StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The pass that ends the removed server's alerts ran while this one was still sending.</summary>
    [Fact]
    public async Task AServerRemovedWhileItsUnreachableAlertIsSending_GetsThatAlertClosed()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var sending = new ActingDeliverer();
        h.Deliverer.Inner = sending;
        var evaluator = h.Build();
        await evaluator.ApplyConnectionOutcomeAsync(7, "SQL01", online: true, null, Ct);
        sending.DuringSend = async () =>
        {
            evaluator.Forget(7);
            await evaluator.EndServerAsync(7, "SQL01", h.Now, Ct);
            h.History.StandingFor = (_, metric) => metric == "Server Unreachable"
                ? AlertHistoryStanding.Of(new AlertHistoryFire(h.Now, 0, null))
                : AlertHistoryStanding.Empty;
        };

        await evaluator.ApplyConnectionOutcomeAsync(7, "SQL01", online: false, "no route", Ct);

        Assert.Equal("Server Unreachable", Assert.Single(h.Deliverer.Outcomes).MetricName);
        Assert.Single(h.History.Records, r => r.MetricName == "Server Restored");
    }

    private sealed class ActingDeliverer : IAlertDeliverer
    {
        public Func<Task>? DuringSend { get; set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            if (DuringSend is { } act)
            {
                await act();
            }

            return null;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WithAlertsOff_TheEndIsOnlyRecorded(bool clearIsOwed)
    {
        var h = WithLowVolume();
        var engine = h.Build();
        var snapshot = AlertEngineTests.Harness.Snapshot();
        await engine.EvaluateServerAsync(snapshot, Ct);
        if (clearIsOwed)
        {
            h.Adapter.Volumes[0].FreeMb = 90000;
            await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(suppressed: true), Ct);
            Assert.Empty(h.Resolutions);
        }

        h.Settings.AlertsEnabled = false;
        await engine.EndServerAsync(snapshot.ServerKey, snapshot.ServerName, Ct);

        var end = Assert.Single(h.Resolutions);
        Assert.Equal((Volume, true), (end.MetricName, end.ReachedNobody));
    }

    /// <summary>A muted row reaches no channel, and an open Viewer shows no toast for it.</summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task WithItsAlertsOff_TheEndOfServerUnreachableIsOnlyRecorded(bool alerts, bool connectionChanges)
    {
        var h = new DarlingSelfAlertTests.Harness();
        h.Settings.AlertsEnabled = alerts;
        var left = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        h.History.StandingFor = (_, metric) => metric == "Server Unreachable"
            ? AlertHistoryStanding.Of(new AlertHistoryFire(left.AddMinutes(-1), 0, null))
            : AlertHistoryStanding.Empty;
        var evaluator = new DarlingSelfAlertEvaluator(
            h.Settings, h.Deliverer, h.History, _ => false, notifyConnectionChanges: () => connectionChanges);

        await evaluator.EndServerAsync(7, "SQL01", left, Ct);

        Assert.True(Assert.Single(h.History.Records).Muted);
    }

    /// <summary>Nothing else closes the incident of an alert that no check confirmed since the start.</summary>
    [Fact]
    public async Task AnOldAlertThatNoCheckConfirmed_GetsItsEndSent()
    {
        var h = new AlertEngineTests.Harness();
        h.OpenFireReader = (query, _) => Task.FromResult(query.MetricName == "High CPU"
            ? AlertHistoryStanding.Of(new AlertHistoryFire(h.Now.AddDays(-8), 97, null))
            : AlertHistoryStanding.Empty);

        await h.Build().EndServerAsync("sql01", "SQL01", Ct);

        Assert.False(Assert.Single(h.Resolutions).ReachedNobody);
    }

    /// <summary>A stamp that stays would keep the same state quiet after the server is added again.</summary>
    [Fact]
    public async Task ADatabaseAlertKnownOnlyToTheHistory_LosesItsStamp()
    {
        var h = new AlertEngineTests.Harness();
        h.StateStore.Memory["Archive"] = "OFFLINE";
        h.OpenFireReader = (query, _) => Task.FromResult(query.MetricName == DatabaseStateTokens.MetricName
            ? AlertHistoryStanding.Of(new AlertHistoryFire(h.Now.AddHours(-1), 0, "{\"FiredSubject\":\"Archive\"}"))
            : AlertHistoryStanding.Empty);

        await h.Build().EndServerAsync("sql01", "SQL01", Ct);

        Assert.Equal("Archive", Assert.Single(h.Resolutions).Subject);
        Assert.Empty(h.StateStore.Memory);
    }

    [Fact]
    public async Task ALongRunningJob_AlertsAgainForAServerAddedAgainInsideTheCooldown()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.LongRunningJobEnabled = true;
        h.Adapter.AnomalousJobs.Add(new AnomalousJobInfo
        {
            JobName = "Nightly ETL", JobId = "job-1", StartTime = h.Now.AddHours(-1),
            CurrentDurationSeconds = 3600, AvgDurationSeconds = 900, PercentOfAverage = 400,
        });
        var engine = h.Build();
        var snapshot = AlertEngineTests.Harness.Snapshot();
        await engine.EvaluateServerAsync(snapshot, Ct);
        await engine.EndServerAsync(snapshot.ServerKey, snapshot.ServerName, Ct);

        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(), Ct);

        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }
}
