using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7068: Lite's AG Sync Fell Behind is not announced again after a restart while the lag stands, per availability group
/// database, and the DuckDB read that seeds it returns every open fire so two databases behind each stay quiet.
/// </summary>
public sealed class StandingAgSyncRestartSeedTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string Ag = "AG1";
    private const string Replica = "NODE2";
    private static readonly DateTime Start = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _conn;

    public StandingAgSyncRestartSeedTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _conn?.Dispose();

    private sealed class FakeHistory : IAlertHistoryStore
    {
        public AlertHistoryStanding Standing { get; set; } = AlertHistoryStanding.Empty;
        public bool Throws { get; set; }
        public int Reads { get; private set; }

        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);

        public Task<AlertHistoryStanding> GetStandingAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
        {
            /* These rows are lag and disconnect alerts, so the read of suspended databases finds none. */
            if (metricName == AgAlertPolicy.DatabaseSuspendedMetric)
            {
                return Task.FromResult(AlertHistoryStanding.Empty);
            }

            Reads++;
            if (Throws)
            {
                throw new InvalidOperationException("history is down");
            }

            return Task.FromResult(Standing);
        }
    }

    private static AgDatabaseReading Reading(string database, bool behind) =>
        new(Ag, database, Replica, SecondaryLagSeconds: behind ? 900 : 0, RedoQueueSizeKb: 0, IsSuspended: false, SuspendReasonDesc: null);

    private static AlertHistoryFire Fire(string database, DateTime at) => new(
        at, 0, AlertContextSerializer.Serialize(AgAlertContexts.ForDatabase(database, Ag, Replica)));

    private static AlertHistoryClear Clear(string database, DateTime at) => new(
        at, null, $"Database {database} in AG {Ag} on replica {Replica} has caught up with the primary.");

    private static int SyncAlerts(AgAlertEvaluator e, params AgDatabaseReading[] databases) =>
        e.EvaluateDatabases(7, databases, 300, 0, TimeSpan.Zero).Count(a => !a.IsResolution && a.MetricName == AgAlertPolicy.SyncFellBehindMetric);

    private static async Task<int> SweepAsync(AgAlertEvaluator e, params AgDatabaseReading[] databases)
    {
        await e.SeedStandingAsync(7, databases, 300, 0);
        return SyncAlerts(e, databases);
    }

    private static AgAlertEvaluator Build(FakeHistory history) => new(() => Start, history);

    private static AgReplicaReading ReplicaReading(string replica, string connected, string? groupId = null) =>
        new(Ag, replica, "SECONDARY", connected, GroupId: groupId);

    private static async Task<List<AgAlert>> ReplicaSweepAsync(AgAlertEvaluator e, params AgReplicaReading[] replicas)
    {
        await e.SeedReplicasAsync(7, replicas);
        return e.EvaluateReplicas(7, replicas);
    }

    /// <summary>The message the disconnect alert really writes to the history, read off a fire.</summary>
    private static string DisconnectDetail()
    {
        var e = new AgAlertEvaluator(() => Start);
        e.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "CONNECTED") });
        return Assert.Single(e.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "DISCONNECTED") })).DetailText;
    }

    private const string GroupA = "11111111-1111-1111-1111-111111111111";
    private const string GroupB = "22222222-2222-2222-2222-222222222222";

    /* #13872: two groups can share their name and replica name, and each is its own incident. */
    [Fact]
    public void TwoGroupsOfOneNameAndReplica_AreTwoIncidents()
    {
        var a = new AgAlertEvaluator(() => Start);
        a.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "CONNECTED", GroupA) });
        var lostA = Assert.Single(a.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "DISCONNECTED", GroupA) }));

        var b = new AgAlertEvaluator(() => Start);
        b.EvaluateReplicas(8, new[] { ReplicaReading(Replica, "CONNECTED", GroupB) });
        var lostB = Assert.Single(b.EvaluateReplicas(8, new[] { ReplicaReading(Replica, "DISCONNECTED", GroupB) }));
        var backB = Assert.Single(b.EvaluateReplicas(8, new[] { ReplicaReading(Replica, "CONNECTED", GroupB) }));

        Assert.Equal(lostB.Context?.AgReplicaIdentity, backB.Context?.AgReplicaIdentity);
        Assert.NotEqual(lostA.Context?.AgReplicaIdentity, backB.Context?.AgReplicaIdentity);
    }

    [Theory]
    [InlineData(GroupA, 1)]
    [InlineData(GroupB, 0)]
    public async Task AReplicaConnectedAtFirstSighting_AnswersOnlyItsOwnGroupsOpenDisconnect(string groupId, int reconnects)
    {
        var a = new AgAlertEvaluator(() => Start);
        a.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "CONNECTED", GroupA) });
        var lost = Assert.Single(a.EvaluateReplicas(7, new[] { ReplicaReading(Replica, "DISCONNECTED", GroupA) }));
        await InsertAsync(
            Start.AddHours(-2), AgAlertPolicy.ReplicaDisconnectedMetric, AlertContextSerializer.Serialize(lost.Context!), lost.DetailText);

        var alerts = await ReplicaSweepAsync(
            new AgAlertEvaluator(() => Start, new DuckDbAlertHistoryStore(_duckDb)), ReplicaReading(Replica, "CONNECTED", groupId));

        Assert.Equal(reconnects, alerts.Count);
        Assert.All(alerts, x => Assert.Equal(lost.Context?.AgReplicaIdentity, x.Context?.AgReplicaIdentity));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ADisconnectOpenFromBeforeTheUpgrade_IsClosedUnderItsOwnIdentity(bool firstSeenDisconnected)
    {
        await InsertAsync(Start.AddHours(-2), AgAlertPolicy.ReplicaDisconnectedMetric, null, DisconnectDetail());
        var e = new AgAlertEvaluator(() => Start, new DuckDbAlertHistoryStore(_duckDb));
        if (firstSeenDisconnected)
        {
            Assert.Empty(await ReplicaSweepAsync(e, ReplicaReading(Replica, "DISCONNECTED", GroupA)));
        }

        var back = Assert.Single(await ReplicaSweepAsync(e, ReplicaReading(Replica, "CONNECTED", GroupA)));
        Assert.Equal(AgAlertPolicy.ReplicaReconnectedMetric, back.MetricName);
        Assert.Equal("AG1:NODE2", back.Context?.AgReplicaIdentity);
    }

    /* #12592: a replica that came back while Lite was closed, read through the real DuckDB history. */
    [Fact]
    public async Task AReplicaConnectedAtFirstSighting_WithAnOpenDisconnectInHistory_Reconnects_AndTheAnswerHolds()
    {
        await InsertAsync(Start.AddHours(-2), AgAlertPolicy.ReplicaDisconnectedMetric, null, DisconnectDetail());
        var store = new DuckDbAlertHistoryStore(_duckDb);

        var alert = Assert.Single(await ReplicaSweepAsync(new AgAlertEvaluator(() => Start, store), ReplicaReading(Replica, "CONNECTED")));
        Assert.Equal(AgAlertPolicy.ReplicaReconnectedMetric, alert.MetricName);
        Assert.Contains("when it reconnected is not known", alert.DetailText, StringComparison.Ordinal);

        /* The reconnect's own row answers the disconnect, so the next start says nothing. */
        await InsertAsync(Start.AddHours(-1), AgAlertPolicy.ReplicaReconnectedMetric, null, alert.DetailText);
        Assert.Empty(await ReplicaSweepAsync(new AgAlertEvaluator(() => Start, store), ReplicaReading(Replica, "CONNECTED")));
    }

    [Fact]
    public async Task AReplicaWithNoOpenDisconnect_StaysSilent_AndTheHistoryIsReadOnce()
    {
        var history = new FakeHistory();
        var e = Build(history);
        var replicas = new[] { ReplicaReading(Replica, "CONNECTED"), ReplicaReading("NODE3", "CONNECTED") };

        Assert.Empty(await ReplicaSweepAsync(e, replicas));
        Assert.Empty(await ReplicaSweepAsync(e, replicas));
        Assert.Equal(1, history.Reads);
    }

    [Fact]
    public async Task AFailedReplicaHistoryRead_StaysSilent_AndTheNextDisconnectStillAlerts()
    {
        var e = Build(new FakeHistory { Throws = true });

        Assert.Empty(await ReplicaSweepAsync(e, ReplicaReading(Replica, "CONNECTED")));
        var alert = Assert.Single(await ReplicaSweepAsync(e, ReplicaReading(Replica, "DISCONNECTED")));
        Assert.Equal(AgAlertPolicy.ReplicaDisconnectedMetric, alert.MetricName);
    }

    [Fact]
    public async Task ALagThatEndedWhileLiteWasClosed_WritesItsRecovery()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("SalesA", Start.AddHours(-5)) }, Array.Empty<AlertHistoryClear>()) };
        var e = Build(history);
        var caughtUp = new[] { Reading("SalesA", false) };

        await e.SeedStandingAsync(7, caughtUp, 300, 0);
        var alert = Assert.Single(e.EvaluateDatabases(7, caughtUp, 300, 0, TimeSpan.Zero));

        Assert.True(alert.IsResolution);
        Assert.Equal("AG Sync Recovered", alert.MetricName);
    }

    [Fact]
    public async Task ALagReadBackFromHistory_AndRedecidedDuringASilence_StillWritesItsRecovery()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("SalesA", Start.AddHours(-5)) }, Array.Empty<AlertHistoryClear>()) };
        var e = Build(history);
        var behind = new[] { Reading("SalesA", true) };
        var refire = TimeSpan.FromMinutes(5);

        await e.SeedStandingAsync(7, behind, 300, 0);
        var silenced = Assert.Single(e.EvaluateDatabases(7, behind, 300, 0, refire));
        e.NoteSuppressed(silenced);

        var alert = Assert.Single(e.EvaluateDatabases(7, new[] { Reading("SalesA", false) }, 300, 0, refire));
        Assert.Equal("AG Sync Recovered", alert.MetricName);
    }

    [Fact]
    public async Task TwoStandingDatabases_AfterARestart_FireNothing_AndTheHistoryIsReadOnce()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("SalesB", Start.AddHours(-5)), Fire("SalesA", Start.AddHours(-9)) }, Array.Empty<AlertHistoryClear>()) };
        var e = Build(history);

        Assert.Equal(0, await SweepAsync(e, Reading("SalesA", true), Reading("SalesB", true)));
        Assert.Equal(0, await SweepAsync(e, Reading("SalesA", true), Reading("SalesB", true)));
        Assert.Equal(1, history.Reads);
    }

    [Fact]
    public async Task WithNoHistory_TheStandingLagAnnouncesOnce()
    {
        var e = Build(new FakeHistory());

        Assert.Equal(1, await SweepAsync(e, Reading("SalesA", true)));
        Assert.Equal(0, await SweepAsync(e, Reading("SalesA", true)));
    }

    [Fact]
    public async Task ADatabaseClearedBeforeTheRestart_FiresAgain_TheOtherStaysQuiet()
    {
        var history = new FakeHistory
        {
            Standing = new AlertHistoryStanding(
                new[] { Fire("SalesB", Start.AddHours(-5)), Fire("SalesA", Start.AddHours(-9)) },
                new[] { Clear("SalesA", Start.AddHours(-7)) })
        };

        Assert.Equal(1, await SweepAsync(Build(history), Reading("SalesA", true), Reading("SalesB", true)));
    }

    [Fact]
    public async Task DatabaseSales_IsAnnounced_WhenOnlySales2HasAnOpenRow()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("Sales2", Start.AddHours(-5)) }, Array.Empty<AlertHistoryClear>()) };

        Assert.Equal(1, await SweepAsync(Build(history), Reading("Sales", true), Reading("Sales2", true)));
    }

    [Fact]
    public async Task AClearOfSales2_DoesNotCloseSales()
    {
        var history = new FakeHistory
        {
            Standing = new AlertHistoryStanding(
                new[] { Fire("Sales2", Start.AddHours(-5)), Fire("Sales", Start.AddHours(-9)) },
                new[] { Clear("Sales2", Start.AddHours(-3)) })
        };

        /* Sales stays quiet from its own open row; Sales2 was cleared and is announced. */
        Assert.Equal(1, await SweepAsync(Build(history), Reading("Sales", true), Reading("Sales2", true)));
    }

    [Fact]
    public async Task AClearOfALongerReplicaName_DoesNotCloseTheShorterOne()
    {
        var history = new FakeHistory
        {
            Standing = new AlertHistoryStanding(
                new[] { Fire("Sales", Start.AddHours(-9)) },
                new[] { new AlertHistoryClear(Start.AddHours(-3), null, $"Database Sales in AG {Ag} on replica {Replica}2 has caught up with the primary.") })
        };

        Assert.Equal(0, await SweepAsync(Build(history), Reading("Sales", true)));
    }

    [Fact]
    public async Task ADatabaseSeenCaughtUpFirst_ThenBehind_Fires()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("SalesA", Start.AddHours(-9)) }, Array.Empty<AlertHistoryClear>()) };
        var e = Build(history);

        Assert.Equal(0, await SweepAsync(e, Reading("SalesA", false)));
        Assert.Equal(1, await SweepAsync(e, Reading("SalesA", true)));
    }

    [Fact]
    public async Task ADifferentDatabase_Fires_AndAFailedReadFallsBackToFiring_ReadOnce()
    {
        var history = new FakeHistory { Standing = new AlertHistoryStanding(new[] { Fire("SalesA", Start.AddHours(-9)) }, Array.Empty<AlertHistoryClear>()) };
        Assert.Equal(1, await SweepAsync(Build(history), Reading("SalesA", true), Reading("SalesC", true)));

        var failing = new FakeHistory { Throws = true };
        var e = Build(failing);
        Assert.Equal(1, await SweepAsync(e, Reading("SalesA", true)));
        await SweepAsync(e, Reading("SalesA", true));
        Assert.Equal(1, failing.Reads);
    }

    private async Task InsertAsync(DateTime at, string metric, string? context, string? detail, int serverId = 7, string serverName = "Srv")
    {
        _conn ??= _duckDb.CreateConnection();
        if (_conn.State != System.Data.ConnectionState.Open)
        {
            await _conn.OpenAsync();
        }

        using var cmd = _conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json)
VALUES ($1, $2, $3, $4, 0, 0, true, 'email', NULL, false, $5, $6)";
        cmd.Parameters.Add(new DuckDBParameter { Value = at });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
        cmd.Parameters.Add(new DuckDBParameter { Value = metric });
        cmd.Parameters.Add(new DuckDBParameter { Value = detail ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = context ?? (object)DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task TheDuckDbStore_ReturnsEveryOpenFire_AndAClearNamingOneDatabaseClosesOnlyIt()
    {
        var store = new DuckDbAlertHistoryStore(_duckDb);
        var ctxA = AlertContextSerializer.Serialize(AgAlertContexts.ForDatabase("SalesA", Ag, Replica));
        var ctxB = AlertContextSerializer.Serialize(AgAlertContexts.ForDatabase("SalesB", Ag, Replica));
        await InsertAsync(Start.AddHours(-9), "AG Sync Fell Behind", ctxA, "a");
        await InsertAsync(Start.AddHours(-5), "AG Sync Fell Behind", ctxB, "b");
        var titles = new[] { "AG Sync Recovered" };

        var standing = await store.GetStandingAsync("7", "AG Sync Fell Behind", titles, null, Start);
        Assert.Equal(2, standing.Fires.Count);
        bool OwnsA(AlertHistoryFire f) => AgAlertContexts.OwnsDatabaseFire(f.ContextJson, Ag, "SalesA", Replica);
        bool OwnsB(AlertHistoryFire f) => AgAlertContexts.OwnsDatabaseFire(f.ContextJson, Ag, "SalesB", Replica);
        Assert.NotNull(standing.OpenFor(OwnsA));
        Assert.NotNull(standing.OpenFor(OwnsB));
        Assert.Equal(Start.AddHours(-5), (await store.GetOpenFireAsync("7", "AG Sync Fell Behind", titles, null, Start))!.FireAtUtc);

        await InsertAsync(Start.AddHours(-7), "AG Sync Recovered", null, $"Database SalesA in AG {Ag} on replica {Replica} has caught up with the primary.");
        standing = await store.GetStandingAsync("7", "AG Sync Fell Behind", titles, null, Start);
        Assert.Null(standing.OpenFor(OwnsA, c => AgAlertContexts.OwnsSyncClear(c.DetailText, Ag, "SalesA", Replica)));
        Assert.NotNull(standing.OpenFor(OwnsB, c => AgAlertContexts.OwnsSyncClear(c.DetailText, Ag, "SalesB", Replica)));
    }

    [Fact]
    public async Task TheDuckDbStore_ReadsASingleKeyFleetMetricFromTheZeroBucket_AndNoOther()
    {
        var store = new DuckDbAlertHistoryStore(_duckDb);
        await InsertAsync(Start.AddDays(-2), "Collection Falling Behind", null, "fleet", serverId: 0, serverName: "store");
        await InsertAsync(Start.AddDays(-2), "Store Job Over Cadence", null, "job 1", serverId: 0, serverName: "store");

        Assert.NotNull(await store.GetOpenFireAsync("fleetgate", "Collection Falling Behind", new[] { "Collection Falling Behind Cleared" }, null, Start));
        Assert.Null(await store.GetOpenFireAsync("store:job:1", "Store Job Over Cadence", new[] { "Store Job Cadence Recovered" }, null, Start));

        await InsertAsync(Start.AddDays(-1), "Collection Falling Behind Cleared", null, "clear", serverId: 0, serverName: "store");
        Assert.Null(await store.GetOpenFireAsync("fleetgate", "Collection Falling Behind", new[] { "Collection Falling Behind Cleared" }, null, Start));
    }
}
