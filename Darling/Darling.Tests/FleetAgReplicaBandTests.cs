/* Copyright (c) 2026 Erik Darling, Darling Data LLC

   This file is part of the SQL Server Performance Monitor.

   Licensed under the MIT License. See LICENSE file in the project root for full license information. */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10161: a disconnected AG replica never moved its primary's Fleet card. The card now bands at least Warning when the
/// primary's newest fresh AG sample holds a replica get_ag_health grades Warning or worse, and never Critical for that alone.
/// </summary>
public sealed class FleetAgReplicaBandTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingAgStatesReader.ReplicaStateRow Row(
        string replica, string role, bool isLocal, string connected = "CONNECTED", string sync = "HEALTHY", DateTime? at = null, int serverId = 1, string ag = "AG1") =>
        new(serverId, "primary-1", at ?? Now.AddMinutes(-1), ag, replica, role, isLocal,
            isLocal ? "ONLINE" : null, connected, isLocal ? "ONLINE" : null, sync, "SYNCHRONOUS_COMMIT", "AUTOMATIC", null, null);

    private static ServerHealthMetrics HealthyMetrics(bool agUnhealthy = false, bool identityCritical = false) => new()
    {
        CpuPercentForAlert = 10,
        CpuSource = FleetCpuSource.RingBuffer,
        FailedCollectorCount = 0,
        CollectorCount = 5,
        AgReplicaUnhealthy = agUnhealthy,
        IdentityCapacityCritical = identityCritical,
    };

    [Fact]
    public void ADisconnectedReplicaUnderThePrimaryRaisesTheOverallBandToWarning()
    {
        var problems = DarlingAgReplicaBands.Of(
            [Row("P", "PRIMARY", true), Row("DR", "SECONDARY", false, connected: "DISCONNECTED", sync: "NOT_HEALTHY")], Now);

        var problem = Assert.Single(problems).Value;
        Assert.Equal(1, problem.Count);
        AssertNames(problem.Reason, "AG1", "DR", "DISCONNECTED");

        var metrics = HealthyMetrics(agUnhealthy: problems.Count > 0);
        Assert.Equal(HealthSeverity.Warning, ServerHealthClassifier.OverallMetricSeverity(metrics));
        Assert.Equal(FleetHealthBand.Warning, ServerHealthClassifier.ClassifyBand(true, false, false, ServerHealthClassifier.OverallMetricSeverity(metrics)));
    }

    [Fact]
    public void AHealthyAvailabilityGroupLeavesTheBandHealthy()
    {
        var problems = DarlingAgReplicaBands.Of([Row("P", "PRIMARY", true), Row("S", "SECONDARY", false)], Now);

        Assert.Empty(problems);
        Assert.Equal(HealthSeverity.Healthy, ServerHealthClassifier.OverallMetricSeverity(HealthyMetrics(agUnhealthy: problems.Count > 0)));
    }

    [Fact]
    public void AStaleSampleBandsNothing()
    {
        var stale = Now - ServerHealthThresholds.OfflineThreshold - TimeSpan.FromMinutes(1);
        var problems = DarlingAgReplicaBands.Of(
            [Row("P", "PRIMARY", true, at: stale), Row("DR", "SECONDARY", false, connected: "DISCONNECTED", at: stale)], Now);

        Assert.Empty(problems);
    }

    [Fact]
    public void ASecondarysOwnViewOfTheGroupBandsNothing()
    {
        /* A secondary reports its own row only, and the remote primary row it lists is not local: only the primary's card reads the group. */
        var problems = DarlingAgReplicaBands.Of(
            [Row("P", "PRIMARY", false, connected: "DISCONNECTED"), Row("S", "SECONDARY", true)], Now);

        Assert.Empty(problems);
    }

    [Fact]
    public void AServerAlreadyCriticalForAnotherReasonStaysCritical()
    {
        Assert.Equal(HealthSeverity.Critical, ServerHealthClassifier.OverallMetricSeverity(HealthyMetrics(agUnhealthy: true, identityCritical: true)));
    }

    [Fact]
    public void ADisconnectedReplicaAloneIsNeverCritical()
    {
        Assert.Equal(HealthSeverity.Warning, ServerHealthClassifier.OverallMetricSeverity(new ServerHealthMetrics { AgReplicaUnhealthy = true }));
    }

    [Fact]
    public void TheCardNamesTheReplicaTheAgHealthReadGradesUnhealthy()
    {
        /* One predicate: every row the fleet reads as a problem is a replica DarlingAgReader.Build bands Warning or worse, and the reverse. */
        var rows = new[]
        {
            Row("P", "PRIMARY", true), Row("A", "SECONDARY", false), Row("B", "SECONDARY", false, connected: "DISCONNECTED"),
            Row("C", "SECONDARY", false, sync: "PARTIALLY_HEALTHY"),
        };

        var view = Assert.Single(DarlingAgReader.Build(rows.Select(ToReaderRow).ToArray(), [], Now).AvailabilityGroups);
        var fleet = DarlingAgReplicaBands.Of(rows, Now).Single().Value;

        var graded = view.Replicas.Where(r => r.Severity >= HealthSeverity.Warning).Select(r => r.ReplicaServerName).Order().ToArray();
        Assert.Equal(["B", "C"], graded);
        Assert.Equal(2, fleet.Count);
        AssertNames(fleet.Problems[0], "AG1", "B", "DISCONNECTED");
        AssertNames(fleet.Problems[1], "AG1", "C", "PARTIALLY_HEALTHY");
    }

    private static DarlingAgReader.ReplicaRow ToReaderRow(DarlingAgStatesReader.ReplicaStateRow r) =>
        new(r.ServerId, r.ServerName, r.CollectionTime, r.AgName, r.ReplicaServerName, r.RoleDesc, r.IsLocal, r.OperationalStateDesc, r.ConnectedStateDesc,
            r.RecoveryHealthDesc, r.SynchronizationHealthDesc, r.AvailabilityModeDesc, r.FailoverModeDesc, r.EndpointUrl, r.GroupId, r.PrimaryReplica);

    [Fact]
    public void AnUnhealthyReplicaMovesTheFleetScoreByExactlyOneWarning()
    {
        /* The weight of one Warning is read off a metric at its Warning bar, so the test never restates it. Same band on both sides: only the metrics differ. */
        var healthy = HealthyMetrics();
        var oneMetricWarning = HealthyMetrics() with { CpuPercentForAlert = ServerHealthThresholds.CpuWarningPercent };
        Assert.Equal(HealthSeverity.Warning, ServerHealthClassifier.OverallMetricSeverity(oneMetricWarning));

        long Score(ServerHealthMetrics m) => ServerHealthClassifier.FleetHealthScore(FleetHealthBand.Warning, m);
        var oneWarning = Score(oneMetricWarning) - Score(healthy);

        Assert.True(oneWarning > 0);
        Assert.Equal(oneWarning, Score(HealthyMetrics(agUnhealthy: true)) - Score(healthy));
    }

    /// <summary>The reason names the group, the replica and its state (the words, not their layout).</summary>
    internal static void AssertNames(string reason, params string[] names)
    {
        foreach (var name in names)
        {
            Assert.Contains(name, reason, StringComparison.Ordinal);
        }
    }

}

/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>#10161: the fleet read end to end over a scratch store, through <see cref="DarlingFleetReader.GetFleetOverviewAsync"/>.</summary>
public sealed class FleetAgReplicaBandLiveTests
{
    [Fact]
    public async Task TheFleetOverviewBandsAPrimaryWithADisconnectedReplicaWarningAndLeavesTheOthersAlone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live fleet AG band test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var now = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), DateTimeKind.Utc);
            var down = await SeedPrimaryAsync(connection, "fleet-ag-down", now, now.AddMinutes(-2), "DISCONNECTED", ct);
            var healthy = await SeedPrimaryAsync(connection, "fleet-ag-healthy", now, now.AddMinutes(-2), "CONNECTED", ct);
            var stale = await SeedPrimaryAsync(connection, "fleet-ag-stale", now, now.AddHours(-3), "DISCONNECTED", ct);
            var noAg = await SeedPrimaryAsync(connection, "fleet-ag-none", now, null, "CONNECTED", ct);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

            var downCard = result.Cards.Single(c => c.ServerId == down);
            Assert.Equal(FleetHealthBand.Warning, downCard.Band);
            Assert.NotEqual(HealthSeverity.Critical, downCard.OverallMetricSeverity);
            FleetAgReplicaBandTests.AssertNames(downCard.AgReplicaProblems!.Reason, "AG1", "DR", "DISCONNECTED");

            Assert.Equal(FleetHealthBand.Healthy, result.Cards.Single(c => c.ServerId == healthy).Band);
            Assert.Null(result.Cards.Single(c => c.ServerId == healthy).AgReplicaProblems);
            Assert.Null(result.Cards.Single(c => c.ServerId == stale).AgReplicaProblems);
            Assert.Equal(FleetHealthBand.Healthy, result.Cards.Single(c => c.ServerId == stale).Band);
            Assert.Equal(FleetHealthBand.Healthy, result.Cards.Single(c => c.ServerId == noAg).Band);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>A collecting server (a recent success row, so it reads online and measured) that is the primary of AG1 with one DR replica in the given connected
    /// state, sampled at <paramref name="agSampleAt"/>, or with no AG at all when that is null.</summary>
    internal static async Task<int> SeedPrimaryAsync(
        NpgsqlConnection connection, string name, DateTime now, DateTime? agSampleAt, string drConnected, System.Threading.CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ($1, $2, $3, 'wait_stats', $4, 'SUCCESS')",
            CollectionIdGenerator.Next(), serverId, name, DarlingMcpTestData.Naive(now.AddMinutes(-1)));

        if (agSampleAt is null)
        {
            return serverId;
        }

        foreach (var (replica, role, connected, sync) in new[]
        {
            (name, "PRIMARY", "CONNECTED", "HEALTHY"),
            ("DR", "SECONDARY", drConnected, drConnected == "DISCONNECTED" ? "NOT_HEALTHY" : "HEALTHY"),
        })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local, operational_state_desc, connected_state_desc, recovery_health_desc, synchronization_health_desc, availability_mode_desc, failover_mode_desc)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(agSampleAt.Value), serverId, name, "AG1", replica, role, role == "PRIMARY",
                role == "PRIMARY" ? "ONLINE" : null, connected, role == "PRIMARY" ? "ONLINE" : null, sync, "ASYNCHRONOUS_COMMIT", "MANUAL");
        }

        return serverId;
    }
}
