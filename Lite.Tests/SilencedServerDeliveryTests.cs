/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>#12638: a silence is stored under the server's own id and stops delivery, an acknowledgement does not, and a standing
/// availability group condition decided during a silence is announced when the silence ends.</summary>
public class SilencedServerDeliveryTests
{
    private static ServerConnection Server() => new() { ServerName = "sql-" + Guid.NewGuid().ToString("N") };

    private static AgReplicaReading Replica(string role, string connected) => new("AG1", "NODE2", role, connected);

    private static AgDatabaseReading Database(string name, long lag, bool suspended) =>
        new("AG1", name, "NODE2", SecondaryLagSeconds: lag, RedoQueueSizeKb: 0, IsSuspended: suspended, SuspendReasonDesc: null);

    [Fact]
    public void ASilence_StopsDelivery_ForTheServerEntry_AndSurvivesATabCloseAndARestart()
    {
        var server = Server();
        var storeId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        Assert.NotEqual(server.Id, storeId.ToString());

        /* A file of its own: other test classes save the default one, which would drop this silence before the reload. */
        var file = System.IO.Path.Combine(System.IO.Path.GetTempPath(), server.Id + ".json");
        var state = new AlertStateService(file);
        state.SilenceServer(server.Id);
        Assert.True(state.IsDeliverySilenced(server));

        state.RemoveAcknowledgement(server.Id);
        Assert.True(new AlertStateService(file).IsDeliverySilenced(server));

        state.RemoveServerState(server.Id);
        Assert.False(state.IsDeliverySilenced(server));
        System.IO.File.Delete(file);
    }

    [Fact]
    public void AnAcknowledgement_HidesTheBadge_AndDoesNotStopDelivery()
    {
        var server = Server();
        var state = new AlertStateService();

        state.AcknowledgeAlert(server.Id);

        Assert.False(state.UpdateAlertCounts(server.Id, 1, 0, hasLowDisk: false, hasFailedJob: false, latestEventTimeUtc: null));
        Assert.False(state.IsDeliverySilenced(server));
        state.RemoveServerState(server.Id);
    }

    [Fact]
    public void SuspendedAndLagging_DecidedDuringASilence_AreAnnouncedWhenItEnds()
    {
        var e = new AgAlertEvaluator();
        /* A first sighting of a suspension is a silent baseline, so SalesB starts out moving. */
        e.EvaluateDatabases(7, new[] { Database("SalesB", lag: 0, suspended: false) }, 300, 0, TimeSpan.Zero);
        var databases = new[] { Database("SalesA", lag: 900, suspended: false), Database("SalesB", lag: 0, suspended: true) };

        var silenced = e.EvaluateDatabases(7, databases, 300, 0, TimeSpan.Zero);
        foreach (var alert in silenced)
        {
            e.NoteSuppressed(alert);
        }

        var after = e.EvaluateDatabases(7, databases, 300, 0, TimeSpan.Zero);

        Assert.Equal(2, silenced.Count);
        Assert.Equal(silenced.Select(a => a.MetricName), after.Select(a => a.MetricName));
    }

    [Fact]
    public void ADisconnectIsAnnouncedAfterTheSilence_AndAFailoverDuringItIsNot()
    {
        var e = new AgAlertEvaluator();
        Assert.Empty(e.EvaluateReplicas(7, new[] { Replica("SECONDARY", "CONNECTED") }));
        var changed = new[] { Replica("PRIMARY", "DISCONNECTED") };

        var silenced = e.EvaluateReplicas(7, changed);
        foreach (var alert in silenced)
        {
            e.NoteSuppressed(alert);
        }

        var after = e.EvaluateReplicas(7, changed);

        Assert.Equal(2, silenced.Count);
        Assert.Equal(AgAlertPolicy.ReplicaDisconnectedMetric, Assert.Single(after).MetricName);
    }

    [Fact]
    public void TheResumeStatement_DoublesAClosingBracketInTheDatabaseName()
    {
        var e = new AgAlertEvaluator();
        e.EvaluateDatabases(7, new[] { Database("a]b", lag: 0, suspended: false) }, 300, 0, TimeSpan.Zero);

        var alert = Assert.Single(e.EvaluateDatabases(7, new[] { Database("a]b", lag: 0, suspended: true) }, 300, 0, TimeSpan.Zero));

        Assert.Contains("ALTER DATABASE [a]]b] SET HADR RESUME", alert.DetailText, StringComparison.Ordinal);
    }
}
