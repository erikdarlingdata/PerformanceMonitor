/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12342: the two distributed availability group (DAG) collectors, <see cref="DagLinkStatesCollector"/> and
/// <see cref="DagLinkDatabaseStatesCollector"/>, run through their real batches and real readers against a REAL DAG, the two
/// container rig <c>Darling/tools/dag-rig/dag-rig.ps1</c> builds (a global primary and a forwarder, each a single-replica
/// clusterless availability group, joined by one DAG). The fixture rows the other DAG tests use are written by hand, so this is the
/// only test that shows what a real DAG returns: which side sees which rows, which columns read NULL, and what a broken link looks like.
///
/// <para>Gated on <c>DARLING_TEST_DAG_SETTINGS</c>, the path of the kit's <c>connection.json</c> (<c>dag-rig.ps1 -Mode Env</c> prints it;
/// the sa password file sits next to it), so it skips where there is no rig. It uses no PostgreSQL store, so there is no scratch
/// database to clean up. It carries no LiveSql leg label: the leg's host variable is DARLING_TEST_SQL, and this class reads the kit's
/// own settings instead. The disconnect test stops the forwarder's mirroring endpoint and starts it again in a finally block.</para>
/// </summary>
public sealed class DagLinkCollectorsLiveTests
{
    private const string EnvName = "DARLING_TEST_DAG_SETTINGS";

    private sealed record Node(string Container, string Ag, string ConnectionString);

    private sealed record Rig(string Dag, string Database, string Endpoint, Node A, Node B);

    private static Rig? LoadRig()
    {
        var path = Environment.GetEnvironmentVariable(EnvName);
        if (string.IsNullOrEmpty(path) || !File.Exists(path))
        {
            return null;
        }

        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        var root = doc.RootElement;
        var password = File.ReadAllText(Path.Combine(Path.GetDirectoryName(path)!, root.GetProperty("passwordFile").GetString()!)).Trim();

        Node NodeOf(string key)
        {
            var n = root.GetProperty(key);
            var builder = new SqlConnectionStringBuilder
            {
                DataSource = n.GetProperty("host").GetString() + "," + n.GetProperty("port").GetInt32(),
                InitialCatalog = "master",
                UserID = root.GetProperty("user").GetString()!,
                Password = password,
                TrustServerCertificate = true,
                Encrypt = SqlConnectionEncryptOption.Optional,
                ApplicationName = "Darling.Tests.DagLinkCollectorsLive",
                ConnectTimeout = 30,
            };
            return new Node(n.GetProperty("container").GetString()!, n.GetProperty("ag").GetString()!, builder.ConnectionString);
        }

        return new Rig(root.GetProperty("dag").GetString()!, root.GetProperty("database").GetString()!, root.GetProperty("endpoint").GetString()!, NodeOf("a"), NodeOf("b"));
    }

    /// <summary>Runs the collector's real batch through the shipped command builder and its real <c>ReadAsync</c>, the way the host does.</summary>
    private static async Task<List<TRow>> CollectAsync<TRow>(CollectorDefinitionBase<TRow> definition, Node node, CancellationToken ct)
    {
        var context = new CollectorContext { ServerId = 1, ServerName = node.Container, CollectionTime = DateTime.UtcNow, Deltas = null! };
        await using var connection = new SqlConnection(node.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(definition.BuildQuery(context), connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await definition.ReadAsync(reader, context, ct);
    }

    private static Task<List<DagLinkStatesCollector.Row>> LinksAsync(Node node, CancellationToken ct) => CollectAsync(DagLinkStatesCollector.Instance, node, ct);

    private static Task<List<DagLinkDatabaseStatesCollector.Row>> DatabasesAsync(Node node, CancellationToken ct) => CollectAsync(DagLinkDatabaseStatesCollector.Instance, node, ct);

    private static async Task SetEndpointAsync(Rig rig, string state, CancellationToken ct)
    {
        await using var connection = new SqlConnection(rig.B.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand("ALTER ENDPOINT " + "[" + rig.Endpoint + "] STATE = " + state + ";", connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Polls a condition every 2 seconds. The link state is a DMV the engine updates on its own schedule, so a state change is
    /// waited for, never assumed after a fixed sleep.</summary>
    private static async Task<T> WaitForAsync<T>(Func<Task<T>> read, Func<T, bool> done, int timeoutSeconds, string what, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        T value;
        while (true)
        {
            value = await read();
            if (done(value))
            {
                return value;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"{what} did not happen within {timeoutSeconds} seconds");
            }

            await Task.Delay(TimeSpan.FromSeconds(2), ct);
        }
    }

    private static DagLinkReading Reading(DagLinkStatesCollector.Row r) =>
        new(r.DagName!, r.MemberAgName!, r.RoleDesc, r.ConnectedStateDesc, r.SynchronizationHealthDesc, r.IsLocal, r.LastConnectErrorDescription);

    [Fact]
    public async Task ARealDag_ReportsAConnectedHealthyLink_FromBothSides_WithTheDatabaseOnTheGlobalPrimaryOnly()
    {
        var rig = LoadRig();
        Assert.SkipWhen(rig is null, "Set " + EnvName + " to the dag-rig connection.json to run the real distributed AG collector test.");
        var ct = TestContext.Current.CancellationToken;

        /* The link may still be settling after a previous test: wait for the global primary's view to be fully connected. */
        var primary = await WaitForAsync(() => LinksAsync(rig!.A, ct), rows => rows.Count == 2 && rows.All(r => r.ConnectedStateDesc == "CONNECTED" && r.SynchronizationHealthDesc == "HEALTHY"), 120, "a connected, healthy link on the global primary", ct);

        Assert.All(primary, r => Assert.Equal(rig!.Dag, r.DagName));
        var own = Assert.Single(primary, r => r.MemberAgName == rig!.A.Ag);
        Assert.Equal("PRIMARY", own.RoleDesc);
        Assert.Equal("ONLINE", own.OperationalStateDesc);
        Assert.True(own.IsLocal);
        Assert.Equal("ASYNCHRONOUS_COMMIT", own.AvailabilityModeDesc);
        Assert.Equal("MANUAL", own.FailoverModeDesc);
        Assert.Equal("AUTOMATIC", own.SeedingModeDesc);
        Assert.Equal("tcp://" + rig.A.Container + ":5022", own.EndpointUrl);
        Assert.Null(own.LastConnectErrorNumber);
        Assert.Equal(36, own.GroupId!.Length);

        /* The remote member of the link, as the global primary sees it. A remote row carries no operational state: the DMV reads it NULL. */
        var remote = Assert.Single(primary, r => r.MemberAgName == rig.B.Ag);
        Assert.Equal("SECONDARY", remote.RoleDesc);
        Assert.Null(remote.OperationalStateDesc);
        Assert.False(remote.IsLocal);
        Assert.Equal("tcp://" + rig.B.Container + ":5022", remote.EndpointUrl);
        Assert.Equal(own.GroupId, remote.GroupId);

        /* The forwarder sees ONE row: its own side, fully populated. The global primary's member row is in the catalog but has no row in
           sys.dm_hadr_availability_replica_states on the forwarder, so the collector's inner join drops it. */
        var forwarder = await WaitForAsync(() => LinksAsync(rig.B, ct), rows => rows.Count == 1 && rows[0].ConnectedStateDesc == "CONNECTED", 120, "the forwarder's own link row", ct);
        var mine = Assert.Single(forwarder);
        Assert.Equal(rig.Dag, mine.DagName);
        Assert.Equal(rig.B.Ag, mine.MemberAgName);
        Assert.Equal("SECONDARY", mine.RoleDesc);
        Assert.Equal("ONLINE", mine.OperationalStateDesc);
        Assert.Equal("CONNECTED", mine.ConnectedStateDesc);
        Assert.Equal("HEALTHY", mine.SynchronizationHealthDesc);
        Assert.True(mine.IsLocal);
        Assert.Equal(own.GroupId, mine.GroupId);

        /* The database row: the global primary carries the forwarder's copy of the database, with a lag figure. */
        var databases = await WaitForAsync(() => DatabasesAsync(rig.A, ct), rows => rows.Count == 1 && rows[0].SynchronizationHealthDesc == "HEALTHY", 120, "the database row on the global primary", ct);
        var db = Assert.Single(databases);
        Assert.Equal(rig.Dag, db.DagName);
        Assert.Equal(rig.B.Ag, db.MemberAgName);
        Assert.Equal(rig.Database, db.DatabaseName);
        Assert.False(db.IsLocal);
        Assert.Contains(db.SynchronizationStateDesc, new[] { "SYNCHRONIZING", "SYNCHRONIZED" });
        Assert.False(db.IsSuspended);
        Assert.NotNull(db.SecondaryLagSeconds);
        Assert.True(db.SecondaryLagSeconds >= 0);
        Assert.NotNull(db.LogSendQueueSize);
        Assert.NotNull(db.RedoQueueSize);
        Assert.NotNull(db.LastCommitTime);

        /* The forwarder has NO row for the DAG in sys.dm_hadr_database_replica_states, only for its own ordinary group, so the collector
           reads zero rows there. A reader must not expect the forwarder's database to appear under the DAG. */
        Assert.Empty(await DatabasesAsync(rig.B, ct));
    }

    [Fact]
    public async Task AStoppedForwarderEndpoint_ShowsTheLinkDisconnected_AlertsOnceForTheTwoViews_AndResolvesAfterTheRestart()
    {
        var rig = LoadRig();
        Assert.SkipWhen(rig is null, "Set " + EnvName + " to the dag-rig connection.json to run the real distributed AG collector test.");
        var ct = TestContext.Current.CancellationToken;
        var harness = new DarlingSelfAlertTests.Harness();
        var evaluator = harness.Build();
        const int primaryServerId = 100;
        const int forwarderServerId = 200;

        async Task SweepBothAsync()
        {
            var fromPrimary = (await LinksAsync(rig!.A, ct)).Select(Reading).ToArray();
            var fromForwarder = (await LinksAsync(rig.B, ct)).Select(Reading).ToArray();
            await evaluator.ApplyDagLinkHealthAsync(forwarderServerId, "forwarder-server", fromForwarder, ct);
            await evaluator.ApplyDagLinkHealthAsync(primaryServerId, "primary-server", fromPrimary, ct);
        }

        var stopped = false;
        try
        {
            await WaitForAsync(() => LinksAsync(rig!.A, ct), rows => rows.Count == 2 && rows.All(r => r.ConnectedStateDesc == "CONNECTED" && r.SynchronizationHealthDesc == "HEALTHY"), 120, "a connected, healthy link before the stop", ct);
            await SweepBothAsync();
            Assert.DoesNotContain(harness.Deliverer.Outcomes, o => o.MetricName == DagAlertPolicy.LinkDisconnectedMetric);

            stopped = true;
            await SetEndpointAsync(rig!, "STOPPED", ct);

            var broken = await WaitForAsync(() => LinksAsync(rig!.A, ct), rows => rows.Any(r => r.ConnectedStateDesc == "DISCONNECTED"), 120, "the global primary to report the link DISCONNECTED", ct);
            var link = Assert.Single(broken, r => r.MemberAgName == rig.B.Ag);
            Assert.Equal("DISCONNECTED", link.ConnectedStateDesc);
            Assert.Equal("NOT_HEALTHY", link.SynchronizationHealthDesc);
            Assert.Equal("SECONDARY", link.RoleDesc);
            Assert.False(link.IsLocal);
            Assert.NotNull(link.LastConnectErrorNumber);
            Assert.False(string.IsNullOrEmpty(link.LastConnectErrorDescription));
            Assert.NotNull(link.LastConnectErrorTime);

            /* The database row of the broken link: not synchronizing and not healthy, with no log send queue to read. The lag figure is not
               asserted: it reads 0 on an idle link and grows as staleness once writes are pending. */
            var brokenDatabase = Assert.Single(await DatabasesAsync(rig.A, ct));
            Assert.Equal("NOT SYNCHRONIZING", brokenDatabase.SynchronizationStateDesc);
            Assert.Equal("NOT_HEALTHY", brokenDatabase.SynchronizationHealthDesc);
            Assert.Null(brokenDatabase.LogSendQueueSize);

            /* The forwarder's own row reads DISCONNECTED too once its own endpoint is stopped, with its synchronization health still
               HEALTHY and a last connection error NUMBER of 0 (not NULL) that carries the text "endpoint is in disabled or stopped state".
               Its database rows stay absent. A reader that treats a non-NULL error number as a real error would show error 0. */
            var forwarderRows = await WaitForAsync(() => LinksAsync(rig.B, ct), rows => rows.Count == 1 && rows[0].ConnectedStateDesc == "DISCONNECTED", 120, "the forwarder's own row to read DISCONNECTED", ct);
            var forwarderRow = Assert.Single(forwarderRows);
            Assert.Equal("HEALTHY", forwarderRow.SynchronizationHealthDesc);
            Assert.True(forwarderRow.IsLocal);
            Assert.Equal(0, forwarderRow.LastConnectErrorNumber);
            Assert.Contains("stopped", forwarderRow.LastConnectErrorDescription, StringComparison.OrdinalIgnoreCase);

            /* Both servers report the same link; the global primary's view is the complete one, so the alert fires once however often each is read. */
            await SweepBothAsync();
            await SweepBothAsync();
            var fired = Assert.Single(harness.Deliverer.Outcomes, o => o.MetricName == DagAlertPolicy.LinkDisconnectedMetric);
            Assert.Contains(rig.Dag, fired.DetailText, StringComparison.Ordinal);
            Assert.Contains(rig.B.Ag, fired.DetailText, StringComparison.Ordinal);
            Assert.DoesNotContain(harness.History.Records, r => r.MetricName == DagAlertPolicy.LinkReconnectedMetric);

            await SetEndpointAsync(rig, "STARTED", ct);
            stopped = false;
            await WaitForAsync(() => LinksAsync(rig.A, ct), rows => rows.Count == 2 && rows.All(r => r.ConnectedStateDesc == "CONNECTED" && r.SynchronizationHealthDesc == "HEALTHY"), 120, "the link to reconnect after the restart", ct);
            var healed = Assert.Single(await LinksAsync(rig.A, ct), r => r.MemberAgName == rig.B.Ag);
            Assert.Null(healed.LastConnectErrorNumber);

            await SweepBothAsync();
            Assert.Single(harness.History.Records, r => r.MetricName == DagAlertPolicy.LinkReconnectedMetric);
            Assert.Single(harness.Deliverer.Outcomes, o => o.MetricName == DagAlertPolicy.LinkDisconnectedMetric);
        }
        finally
        {
            if (stopped)
            {
                await SetEndpointAsync(rig!, "STARTED", CancellationToken.None);
            }
        }
    }
}
