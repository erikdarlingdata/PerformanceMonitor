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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12342: the distributed availability group grid on the viewer's AG tab. The projection (<see cref="DagLinkTopology"/>) is pure and is
/// driven over fixture rows: a DAG as the global primary sees it (its own group and the forwarder's), as the forwarder sees it (its own
/// side only), a disconnected link, and none. The live fact reads two snapshots through <see cref="ViewerDataService.GetDagLinksAsync"/>,
/// so a DAG that is gone from the newest snapshot does not linger from an older one.
/// </summary>
public sealed class DagLinkViewerReadTests
{
    private static readonly DateTime Now = new(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc);

    private static DagLinkRow Link(int serverId, string member, bool? isLocal, string? connected, string? health, string server = "primary-1",
        string dag = "DAG1", string? mode = "ASYNCHRONOUS_COMMIT", DateTime? when = null, int? errorNumber = null, string? error = null) =>
        new()
        {
            ServerId = serverId,
            ServerName = server,
            CollectionTime = when ?? Now,
            DagName = dag,
            MemberAgName = member,
            IsLocal = isLocal,
            ConnectedStateDesc = connected,
            SynchronizationHealthDesc = health,
            AvailabilityModeDesc = mode,
            LastConnectErrorNumber = errorNumber,
            LastConnectErrorDescription = error,
        };

    private static DagLinkDatabaseRow Db(int serverId, string member, string database, long? lag, bool suspended = false,
        string state = "SYNCHRONIZING", DateTime? commit = null, string dag = "DAG1", string server = "primary-1") =>
        new()
        {
            ServerId = serverId,
            ServerName = server,
            CollectionTime = Now,
            DagName = dag,
            MemberAgName = member,
            DatabaseName = database,
            SynchronizationStateDesc = state,
            IsSuspended = suspended,
            SecondaryLagSeconds = lag,
            LastCommitTime = commit,
        };

    [Fact]
    public void GlobalPrimarySide_OneRowPerLink_RemoteRowJudgesTheLinkAndWorstLagSpansTheDatabases()
    {
        var links = new[]
        {
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"),
            Link(1, "AGWEST", false, "CONNECTED", "HEALTHY"),
        };
        var databases = new[]
        {
            Db(1, "AGWEST", "Orders", 12, commit: Now.AddSeconds(-12)),
            Db(1, "AGWEST", "Billing", 45, commit: Now.AddSeconds(-45)),
            Db(1, "AGEAST", "Orders", null),
        };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, databases, Now));

        Assert.Equal("DAG1", view.DagNameDisplay);
        Assert.Equal("AGEAST", view.LocalGroupDisplay);
        Assert.Equal("AGWEST", view.RemoteGroupDisplay);
        Assert.Equal("CONNECTED", view.ConnectedDisplay);
        Assert.Equal("HEALTHY", view.SynchronizationHealthDisplay);
        Assert.Equal("45 s", view.WorstLagDisplay);
        Assert.Equal(Now.AddSeconds(-12), view.LastCommitTime);
        Assert.Equal(3, view.DatabaseCount);
        Assert.Equal(HealthSeverity.Healthy, view.Severity);
        Assert.Equal(["Orders", "Billing", "Orders"], view.Databases.Select(d => d.DatabaseDisplay).ToArray());
    }

    [Fact]
    public void ForwarderSide_SeesOnlyItsOwnRow_SoTheRemoteGroupIsEmptyAndTheLocalRowJudgesTheLink()
    {
        var links = new[] { Link(2, "AGWEST", true, "CONNECTED", "NOT_HEALTHY", server: "forwarder-1") };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now));

        Assert.Equal("AGWEST", view.LocalGroupDisplay);
        Assert.Equal("", view.RemoteGroupDisplay);
        Assert.Equal("DAG1, Critical, AGWEST, CONNECTED", view.AutomationName);
        Assert.Equal("NOT_HEALTHY", view.SynchronizationHealthDisplay);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Equal("none collected", view.DatabasesDisplay);
        Assert.Equal("—", view.WorstLagDisplay);
        Assert.Equal("—", view.LastCommitDisplay);
    }

    /* #12342, shapes read from a real DAG: a forwarder's one row is fully populated, its connection error number is 0 (not NULL) while the
       endpoint is stopped, it has no database rows, and the global primary's idle broken link reads lag 0. */
    [Fact]
    public void ARealForwarderRow_WithErrorNumberZero_ShowsNoErrorTextAndNoRemoteGroup()
    {
        var links = new[] { Link(2, "AGWEST", true, "DISCONNECTED", "HEALTHY", server: "forwarder-1", errorNumber: 0) };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now));

        Assert.Equal("", view.ErrorDisplay);
        Assert.Null(view.LastConnectErrorNumber);
        Assert.DoesNotContain("error 0", view.LinkSummary, StringComparison.Ordinal);
        Assert.Equal("AGWEST", view.LocalGroupDisplay);
        Assert.Equal("", view.RemoteGroupDisplay);
        Assert.Equal("DAG1, Critical, AGWEST, DISCONNECTED", view.AutomationName);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
    }

    [Fact]
    public void ARealErrorNumber_StillShowsItsText()
    {
        var links = new[] { Link(2, "AGWEST", true, "DISCONNECTED", "NOT_HEALTHY", errorNumber: 10061, error: "refused") };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now));

        Assert.Contains("10061", view.ErrorDisplay, StringComparison.Ordinal);
    }

    [Fact]
    public void LagZeroOnAnIdleDisconnectedLink_SaysTheLinkIsDown_AndOnAConnectedOneReadsAsLag()
    {
        var down = new[] { Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"), Link(1, "AGWEST", false, "DISCONNECTED", "NOT_HEALTHY") };
        var up = new[] { Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"), Link(1, "AGWEST", false, "CONNECTED", "HEALTHY") };
        var dbs = new[] { Db(1, "AGWEST", "Orders", 0) };

        Assert.Equal("0 s (link down)", Assert.Single(DagLinkTopology.BuildLinks(down, dbs, Now)).WorstLagDisplay);
        Assert.Equal("0 s", Assert.Single(DagLinkTopology.BuildLinks(up, dbs, Now)).WorstLagDisplay);
    }

    [Fact]
    public void DisconnectedLink_BandsCritical_CarriesItsLastErrorAndSortsBeforeAHealthyOne()
    {
        var links = new[]
        {
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY", dag: "DAGA"),
            Link(1, "AGWEST", false, "CONNECTED", "HEALTHY", dag: "DAGA"),
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY", dag: "DAGZ"),
            Link(1, "AGSOUTH", false, "DISCONNECTED", "NOT_HEALTHY", dag: "DAGZ", errorNumber: 10060, error: "A connection attempt failed"),
        };

        var views = DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now);

        Assert.Equal(["DAGZ", "DAGA"], views.Select(v => v.DagName).ToArray());
        Assert.Equal(HealthSeverity.Critical, views[0].Severity);
        Assert.Equal("DISCONNECTED", views[0].ConnectedDisplay);
        Assert.Contains("10060", views[0].ErrorDisplay, StringComparison.Ordinal);
        Assert.Equal("", views[1].ErrorDisplay);
        Assert.Equal("2 links, 1 critical", DagLinkTopology.BuildSummary(views));
    }

    [Fact]
    public void NoLinks_IsAnEmptyListAndAnEmptySummary()
    {
        var views = DagLinkTopology.BuildLinks(Array.Empty<DagLinkRow>(), new[] { Db(1, "AGWEST", "Orders", 5) }, Now);

        Assert.Empty(views);
        Assert.Equal("none observed", DagLinkTopology.BuildSummary(views));
    }

    [Fact]
    public void ASuspendedDatabase_IsLeftOutOfTheWorstLag_IsCountedAndBandsTheLinkCritical()
    {
        var links = new[]
        {
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"),
            Link(1, "AGWEST", false, "CONNECTED", "HEALTHY"),
        };
        var databases = new[]
        {
            Db(1, "AGWEST", "Orders", 20),
            Db(1, "AGWEST", "Billing", 9000, suspended: true, state: "NOT SYNCHRONIZING"),
        };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, databases, Now));

        Assert.Equal("20 s", view.WorstLagDisplay);
        Assert.Equal("2 (1 suspended)", view.DatabasesDisplay);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Equal("9,000 s (suspended)", view.Databases.Single(d => d.DatabaseName == "Billing").LagDisplay);
    }

    /* #12377 review: a NULL-side row (quorum loss) is not outranked by the local row. The local row is a healthy primary, so judging it
       would band a link Healthy while the unknown-side row reads DISCONNECTED. */
    [Fact]
    public void ANullSideRow_JudgesTheLinkBeforeTheLocalRow_SoADisconnectedLinkIsNotBandedHealthy()
    {
        var links = new[]
        {
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"),
            Link(1, "AGWEST", null, "DISCONNECTED", "NOT_HEALTHY"),
        };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now));

        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Equal("DISCONNECTED", view.ConnectedDisplay);
        Assert.Equal("NOT_HEALTHY", view.SynchronizationHealthDisplay);
        Assert.Equal("AGEAST", view.LocalGroup);
        Assert.Equal("AGWEST (side unknown)", view.RemoteGroupDisplay);
    }

    [Fact]
    public void ARowWithNoKnownSide_IsNotLabelledLocalOrRemote_AndADatabaseRowWithNoLinkIsDropped()
    {
        var links = new[] { Link(2, "AGWEST", null, null, null, server: "forwarder-1") };
        var databases = new[] { Db(2, "AGWEST", "Orders", 3, server: "forwarder-1"), Db(9, "AGWEST", "Ghost", 3) };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, databases, Now));

        Assert.Equal("—", view.LocalGroupDisplay);
        Assert.Equal("AGWEST (side unknown)", view.RemoteGroupDisplay);
        Assert.Equal("—", view.ConnectedDisplay);
        Assert.Equal(HealthSeverity.Unknown, view.ConnectedSeverity);
        Assert.Equal(["Orders"], view.Databases.Select(d => d.DatabaseName).ToArray());
    }

    [Fact]
    public void ALinkWhoseSnapshotIsOlderThanTheOfflineMark_ReadsStaleAndAtLeastWarning()
    {
        var old = Now - ServerHealthThresholds.OfflineThreshold - TimeSpan.FromMinutes(5);
        var links = new[]
        {
            Link(1, "AGEAST", true, "CONNECTED", "HEALTHY", when: old),
            Link(1, "AGWEST", false, "CONNECTED", "HEALTHY", when: old),
        };

        var view = Assert.Single(DagLinkTopology.BuildLinks(links, Array.Empty<DagLinkDatabaseRow>(), Now));

        Assert.True(view.IsStale);
        Assert.Equal("Stale", view.SeverityLabel);
        Assert.Equal(HealthSeverity.Warning, view.Severity);
    }

    [Fact]
    public void TheDigest_ChangesWhenADisplayedValueChanges_AndHoldsWhenNothingDid()
    {
        List<DagLinkView> Build(long lag) => DagLinkTopology.BuildLinks(
            new[] { Link(1, "AGEAST", true, "CONNECTED", "HEALTHY"), Link(1, "AGWEST", false, "CONNECTED", "HEALTHY") },
            new[] { Db(1, "AGWEST", "Orders", lag) },
            Now);

        Assert.Equal(DagLinkTopology.ComputeDigest(Build(10)), DagLinkTopology.ComputeDigest(Build(10)));
        Assert.NotEqual(DagLinkTopology.ComputeDigest(Build(10)), DagLinkTopology.ComputeDigest(Build(11)));
    }

    [Fact]
    public async Task GetDagLinksAsync_ReadsEachServersNewestSnapshot_ForTheGlobalPrimaryAndTheForwarder_AndNothingWhenThereIsNone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live distributed AG viewer read.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.Empty(await viewer.GetDagLinksAsync(ct));

            const string primary = "darling-dag-primary";
            const string forwarder = "darling-dag-forwarder";
            var primaryId = ServerIdHelper.GetDeterministicHashCode(primary);
            var forwarderId = ServerIdHelper.GetDeterministicHashCode(forwarder);
            await DarlingMcpTestData.RegisterServerAsync(connection, primaryId, primary, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, forwarderId, forwarder, ct);

            var older = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            var newest = older.AddMinutes(5);

            /* The older snapshot of the primary names a second DAG that the newest one no longer has. */
            await InsertLinkAsync(connection, ct, older, primaryId, primary, "DAGOLD", "AGEAST", true, "CONNECTED");
            await InsertLinkAsync(connection, ct, older, primaryId, primary, "DAG1", "AGEAST", true, "CONNECTED");
            await InsertLinkAsync(connection, ct, newest, primaryId, primary, "DAG1", "AGEAST", true, "CONNECTED");
            await InsertLinkAsync(connection, ct, newest, primaryId, primary, "DAG1", "AGWEST", false, "DISCONNECTED");
            await InsertLinkAsync(connection, ct, newest, forwarderId, forwarder, "DAG1", "AGWEST", true, "CONNECTED");
            await InsertDatabaseAsync(connection, ct, older, primaryId, primary, "DAG1", "AGWEST", "Orders", 500);
            await InsertDatabaseAsync(connection, ct, newest, primaryId, primary, "DAG1", "AGWEST", "Orders", 12);
            await InsertDatabaseAsync(connection, ct, newest, primaryId, primary, "DAG1", "AGWEST", "Billing", 30);

            var views = await viewer.GetDagLinksAsync(ct);

            Assert.Equal(2, views.Count);
            Assert.DoesNotContain(views, v => v.DagName == "DAGOLD");
            var fromPrimary = views.Single(v => v.ServerId == primaryId);
            Assert.Equal("AGEAST", fromPrimary.LocalGroup);
            Assert.Equal("AGWEST", fromPrimary.RemoteGroup);
            Assert.Equal("DISCONNECTED", fromPrimary.ConnectedDisplay);
            Assert.Equal(HealthSeverity.Critical, fromPrimary.Severity);
            Assert.Equal(2, fromPrimary.DatabaseCount);
            Assert.Equal(30, fromPrimary.WorstLagSeconds);
            var fromForwarder = views.Single(v => v.ServerId == forwarderId);
            Assert.Equal("AGWEST", fromForwarder.LocalGroup);
            Assert.Equal("none collected", fromForwarder.DatabasesDisplay);

            /* #14157: a display name two servers share carries the address. */
            var shared = await viewer.GetDagLinksAsync(() => Task.FromResult(new List<DarlingServer>
            {
                new(primaryId, "sql-a.example.com", "Sales Reporting", true, 16),
                new(forwarderId, "sql-b.example.com", "Sales Reporting", true, 16),
            }), ct);
            Assert.Equal("Sales Reporting (sql-a.example.com)", shared.Single(v => v.ServerId == primaryId).ServerName);
            Assert.Equal("Sales Reporting (sql-b.example.com)", shared.Single(v => v.ServerId == forwarderId).ServerName);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#14354: a later successful run without rows ends a server's link in every read, whether its snapshot is recent or days old. A failed run
    /// ends nothing, nor does a run after the time a past read asks for. A third server with a current link keeps it. Without a link there is no lag,
    /// so such a run of either collector ends the database rows. A link can have no database row, so only its own collector ends it.</summary>
    [Theory]
    [InlineData("SUCCESS", "SUCCESS", false, false)]
    [InlineData("ERROR", "ERROR", true, true)]
    [InlineData("SUCCESS", "ERROR", false, false)]
    [InlineData("ERROR", "SUCCESS", true, false)]
    public async Task ALinkEndsWithALaterSuccessfulRunWithoutRows(string linkRun, string databaseRun, bool linkStays, bool databaseStays)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live distributed AG viewer read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        const int recent = 1, old = 2, current = 3;
        foreach (var (id, at) in new[] { (recent, now.AddMinutes(-4)), (old, now.AddDays(-2)), (current, now.AddMinutes(-5)) })
        {
            var server = "darling-dag-" + id;
            await DarlingMcpTestData.RegisterServerAsync(connection, id, server, ct);
            await InsertLinkAsync(connection, ct, at, id, server, "DAG1", "AGEAST", true, "CONNECTED");
            await InsertDatabaseAsync(connection, ct, at, id, server, "DAG1", "AGEAST", "Orders", 12);
            foreach (var (collector, status) in new[] { ("dag_link_states", linkRun), ("dag_link_db_states", databaseRun) })
            {
                /* The run before the snapshot found nothing on every server. Only the first two have one after it. */
                await InsertRunAsync(connection, ct, at.AddMinutes(-1), id, server, collector, "SUCCESS");
                if (id != current) await InsertRunAsync(connection, ct, at.AddMinutes(2), id, server, collector, status);
            }
        }

        int[] Expected(bool stays) => stays ? [recent, old, current] : [current];
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        Assert.Equal(Expected(linkStays), (await viewer.GetDagLinksAsync(ct)).Select(v => v.ServerId).Order());

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(Expected(databaseStays), (await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(postgres, null, now, ct)).Select(r => r.ServerId).Order());
        var past = now.AddMinutes(-3);
        Assert.Contains(await DarlingDagLinkReader.GetLinkStatesAsync(postgres, null, past, past, ct), r => r.ServerId == recent);
        Assert.Contains(await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(postgres, null, past, past, ct), r => r.ServerId == recent);
    }

    private static Task InsertRunAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, DateTime when, int serverId, string server,
        string collector, string status) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, $4, $5, 5, $6, 0)",
            CollectionIdGenerator.Next(), serverId, server, collector, DarlingMcpTestData.Naive(when), status);

    private static Task InsertLinkAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, DateTime when, int serverId, string server,
        string dag, string member, bool isLocal, string connected) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, connected_state_desc, synchronization_health_desc, availability_mode_desc, is_local)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(when), serverId, server, dag, member, connected,
            connected == "CONNECTED" ? "HEALTHY" : "NOT_HEALTHY", "ASYNCHRONOUS_COMMIT", isLocal);

    private static Task InsertDatabaseAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, DateTime when, int serverId, string server,
        string dag, string member, string database, long lag) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_db_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, database_name, is_local, synchronization_state_desc, is_suspended, secondary_lag_seconds)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(when), serverId, server, dag, member, database, false, "SYNCHRONIZING", false, lag);
}
