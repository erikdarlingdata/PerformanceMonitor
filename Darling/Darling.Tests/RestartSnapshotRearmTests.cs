/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #10166: an instance restart that no collector run fails on never drops the connection, so <c>server_properties</c>,
/// <c>server_config</c> and <c>trace_flags</c> (on-load collectors, recaptured daily) kept the old build and settings for up to a
/// day. A run that saw the instance's identity move makes the three due now. These cases drive the worker's re-arm with the
/// measurements a run carries, with no store.
/// </summary>
public sealed class RestartSnapshotRearmTests
{
    private static readonly string[] Snapshots = ["server_properties", "server_config", "trace_flags"];

    private static DarlingWorker MakeWorker() =>
        new(
            NullLogger<DarlingWorker>.Instance,
            NullLoggerFactory.Instance,
            new McpRuntimeState(),
            new WebRuntimeState(),
            new MonitoredServerRegistryState(),
            new CollectorRuntimeState(),
            new WebTlsCertificateState(),
            new BaselineCache(),
            new ReadLatencyAccumulator());

    private static DarlingWorker.ServerLoopState MakeServer()
    {
        var config = new MonitoredServer { Name = "restart-rearm-test", Host = "restart-rearm-test" };
        var runtime = new ServerRuntime
        {
            Config = config,
            ConnectionString = "Server=tcp:restart-rearm-test,1433;Initial Catalog=master;Encrypt=True",
            Target = new CollectorTargetInfo(),
            StorageName = "restart-rearm-test",
            ServerId = 0,
        };
        return new DarlingWorker.ServerLoopState { Config = config, Runtime = runtime };
    }

    /// <summary>A server that connected earlier today: each snapshot is a day out, and wait_stats (not a snapshot) is due in a minute.</summary>
    private static (DarlingWorker.ServerLoopState Server, DateTime Day) Settled()
    {
        var server = MakeServer();
        var day = DateTime.UtcNow.AddHours(20);
        foreach (var name in Snapshots)
        {
            server.NextDue[name] = day;
        }

        server.NextDue["wait_stats"] = DateTime.UtcNow.AddMinutes(1);
        return (server, day);
    }

    private static CollectorMeasurement[] IdentityMoved(long count = 1) =>
        [new CollectorMeasurement(ServerEpoch.IdentityChangesMeasurement, count)];

    [Fact]
    public void ANewStartTime_MakesTheThreeSnapshotsDueNow()
    {
        var worker = MakeWorker();
        var (server, _) = Settled();
        var before = DateTime.UtcNow;

        Assert.True(worker.RearmInstanceSnapshotsOnRestart(server, IdentityMoved()));

        foreach (var name in Snapshots)
        {
            Assert.True(server.NextDue[name] <= DateTime.UtcNow, name + " is due now");
            Assert.True(server.NextDue[name] >= before.AddSeconds(-1), name + " was moved by this call");
        }

        Assert.True(server.NextDue["wait_stats"] > DateTime.UtcNow, "another collector's schedule is untouched");
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void AnUnchangedStartTime_ReArmsNothing(long count)
    {
        var worker = MakeWorker();
        var (server, day) = Settled();

        Assert.False(worker.RearmInstanceSnapshotsOnRestart(server, IdentityMoved(count)));
        Assert.False(worker.RearmInstanceSnapshotsOnRestart(
            server, [new CollectorMeasurement(ServerEpoch.StatementsChangesMeasurement, 1)]));
        Assert.False(worker.RearmInstanceSnapshotsOnRestart(server, CollectorContext.NoMeasurements));

        foreach (var name in Snapshots)
        {
            Assert.Equal(day, server.NextDue[name]);
        }
    }

    /// <summary>The first sight of a server has no prior start time: the epoch rule reports no move and the run carries no measurement.</summary>
    [Fact]
    public void TheFirstSightOfAServer_IsNoMove()
    {
        Assert.False(ServerEpoch.IsNewEpoch(null, new ServerEpoch.Stamp(new DateTime(2026, 11, 1, 3, 0, 0), "FIRST")));
        Assert.True(ServerEpoch.IsNewEpoch(
            new ServerEpoch.Stamp(new DateTime(2026, 11, 1, 3, 0, 0), "FIRST"),
            new ServerEpoch.Stamp(new DateTime(2026, 12, 1, 3, 0, 0), "FIRST")));
    }

    [Fact]
    public void AFrequencyOverrideAboveZero_KeepsItsFixedSchedule()
    {
        var worker = MakeWorker();
        worker.ScheduleOverridesForTest = [new ScheduleOverride(null, "server_properties", 60, null, null)];
        var (server, day) = Settled();

        Assert.True(worker.RearmInstanceSnapshotsOnRestart(server, IdentityMoved()));

        Assert.Equal(day, server.NextDue["server_properties"]);
        Assert.True(server.NextDue["server_config"] <= DateTime.UtcNow);
        Assert.True(server.NextDue["trace_flags"] <= DateTime.UtcNow);
    }

    [Fact]
    public void ADisabledSnapshot_AndOneWithARunTime_AreLeftAlone()
    {
        var worker = MakeWorker();
        worker.ScheduleOverridesForTest = [new ScheduleOverride(null, "trace_flags", null, null, Enabled: false)];
        var (server, day) = Settled();
        server.RunTimeSlots["server_config"] = new DarlingWorker.RunTimeSlot(120, 1440, server.Clock.Id, null);

        Assert.True(worker.RearmInstanceSnapshotsOnRestart(server, IdentityMoved()));

        Assert.Equal(day, server.NextDue["trace_flags"]);
        Assert.Equal(day, server.NextDue["server_config"]);
        Assert.True(server.NextDue["server_properties"] <= DateTime.UtcNow);
    }

    [Fact]
    public void ASnapshotThatIsNotScheduled_IsNotScheduledAgain()
    {
        var worker = MakeWorker();
        var server = MakeServer();

        Assert.True(worker.RearmInstanceSnapshotsOnRestart(server, IdentityMoved()));

        Assert.Empty(server.NextDue);
    }
}
