/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #12342: Lite's distributed availability group grid reads <c>dag_link_states</c> and <c>dag_link_db_states</c> through
/// <see cref="LocalDataService.GetDagLinksAsync"/> into the shared <see cref="DagLinkTopology"/>. Fixture rows: a DAG as the global primary
/// sees it, as the forwarder sees it, a disconnected link, and none. A DAG missing from a server's newest snapshot does not linger from an
/// older one, and the two tables are windowed on their own newest snapshots.
/// </summary>
public sealed class DagLinkTabReadTests : IClassFixture<SharedDuckDbFixture>
{
    private static readonly DateTime Newest = new(2026, 12, 20, 9, 30, 0);
    private static readonly DateTime Older = Newest.AddMinutes(-5);

    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _data;
    private long _nextId = 1;

    public DagLinkTabReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _data = new LocalDataService(_duckDb);
    }

    [Fact]
    public async Task NoRowsAtAll_IsNoLinks()
    {
        Assert.Empty(await _data.GetDagLinksAsync());
    }

    [Fact]
    public async Task GlobalPrimarySide_ReadsOneLinkWithItsGroupsAndTheWorstDatabaseLag()
    {
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGEAST", true, "CONNECTED", "HEALTHY");
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", false, "CONNECTED", "HEALTHY");
        await DatabaseAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", "Orders", 12, Newest.AddSeconds(-12));
        await DatabaseAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", "Billing", 45, Newest.AddSeconds(-45));

        var view = Assert.Single(await _data.GetDagLinksAsync());

        Assert.Equal("DAG1", view.DagNameDisplay);
        Assert.Equal("primary-1", view.ServerName);
        Assert.Equal("AGEAST", view.LocalGroupDisplay);
        Assert.Equal("AGWEST", view.RemoteGroupDisplay);
        Assert.Equal("CONNECTED", view.ConnectedDisplay);
        Assert.Equal("45 s", view.WorstLagDisplay);
        Assert.Equal(Newest.AddSeconds(-12), view.LastCommitTime);
        Assert.Equal(2, view.Databases.Count);
    }

    [Fact]
    public async Task ForwarderSide_ReadsItsOwnRowOnly_WithNullStatesKeptAsDashesAndNoRemoteGroup()
    {
        await LinkAsync(Newest, 2, "forwarder-1", "DAG1", "AGWEST", true, null, null);

        var view = Assert.Single(await _data.GetDagLinksAsync());

        Assert.Equal("AGWEST", view.LocalGroupDisplay);
        Assert.Equal("", view.RemoteGroupDisplay);
        Assert.Equal("—", view.ConnectedDisplay);
        Assert.Equal("none collected", view.DatabasesDisplay);
    }

    /* #12342: a real forwarder with its endpoint stopped reads one row, DISCONNECTED, with error number 0 (not NULL) and no database rows. */
    [Fact]
    public async Task ForwarderRowWithErrorNumberZero_ShowsNoErrorTextAndNoRemoteGroup()
    {
        await LinkAsync(Newest, 2, "forwarder-1", "DAG1", "AGWEST", true, "DISCONNECTED", "HEALTHY", 0, "");

        var view = Assert.Single(await _data.GetDagLinksAsync());

        Assert.Equal("", view.ErrorDisplay);
        Assert.Equal("AGWEST", view.LocalGroupDisplay);
        Assert.Equal("", view.RemoteGroupDisplay);
        Assert.Equal("DISCONNECTED", view.ConnectedDisplay);
    }

    [Fact]
    public async Task DisconnectedLink_ReadsCriticalWithItsLastConnectionError()
    {
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGEAST", true, "CONNECTED", "HEALTHY");
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", false, "DISCONNECTED", "NOT_HEALTHY", 10060, "A connection attempt failed");

        var view = Assert.Single(await _data.GetDagLinksAsync());

        Assert.Equal("DISCONNECTED", view.ConnectedDisplay);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Contains("10060", view.ErrorDisplay, StringComparison.Ordinal);
    }

    [Fact]
    public async Task OnlyEachServersNewestSnapshotIsRead_ADagGoneFromItDoesNotLinger_AndEachTableHasItsOwnNewest()
    {
        await LinkAsync(Older, 1, "primary-1", "DAGOLD", "AGEAST", true, "CONNECTED", "HEALTHY");
        await LinkAsync(Older, 1, "primary-1", "DAG1", "AGEAST", true, "CONNECTED", "HEALTHY");
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGEAST", true, "CONNECTED", "HEALTHY");
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", false, "CONNECTED", "HEALTHY");
        /* A second server whose newest snapshot is the older instant: it keeps its own, not the fleet's newest. */
        await LinkAsync(Older, 2, "forwarder-1", "DAG1", "AGWEST", true, "CONNECTED", "HEALTHY");
        /* The database table's newest snapshot is its own: older than the link table's, and the newer reading wins within it. */
        await DatabaseAsync(Older, 1, "primary-1", "DAG1", "AGWEST", "Orders", 900, null);
        await DatabaseAsync(Older.AddMinutes(1), 1, "primary-1", "DAG1", "AGWEST", "Orders", 7, null);

        var views = await _data.GetDagLinksAsync();

        Assert.DoesNotContain(views, v => v.DagName == "DAGOLD");
        Assert.Equal(2, views.Count);
        var fromPrimary = views.Single(v => v.ServerId == 1);
        Assert.Equal("AGWEST", fromPrimary.RemoteGroup);
        Assert.Equal(7, fromPrimary.WorstLagSeconds);
        Assert.Equal(1, fromPrimary.DatabaseCount);
        Assert.Equal("AGWEST", views.Single(v => v.ServerId == 2).LocalGroup);
    }

    /// <summary>#14354: a server without a distributed group stores no link row, so a later successful run without rows ends the link for the tab and
    /// for the alerts. A failed run says nothing about it. The second server's link has no later run and stays. Without a link there is no lag, so such
    /// a run of either collector ends the database rows. A link can have no database row, so only its own collector ends it.</summary>
    [Theory]
    [InlineData("SUCCESS", "SUCCESS", 0, false, false)]
    [InlineData("SUCCESS", "SUCCESS", 2, true, true)]
    [InlineData("ERROR", "ERROR", 0, true, true)]
    [InlineData("SUCCESS", "ERROR", 0, false, false)]
    [InlineData("ERROR", "SUCCESS", 0, true, false)]
    public async Task ALinkEndsWithALaterSuccessfulRunWithoutRows(string linkRun, string databaseRun, int rows, bool linkStays, bool databaseStays)
    {
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGEAST", true, "CONNECTED", "HEALTHY");
        await DatabaseAsync(Newest, 1, "primary-1", "DAG1", "AGEAST", "Orders", 7, null);
        await LinkAsync(Older, 2, "forwarder-1", "DAG1", "AGWEST", true, "CONNECTED", "HEALTHY");
        await RunAsync(1, "dag_link_states", Newest.AddMinutes(-1), "SUCCESS", 0);
        await RunAsync(1, "dag_link_states", Newest.AddMinutes(1), linkRun, rows);
        await RunAsync(1, "dag_link_db_states", Newest.AddMinutes(1), databaseRun, rows);

        var views = await _data.GetDagLinksAsync();
        var (linkTime, links) = await _data.GetLatestDagLinkStatesAsync(1);
        var (databaseTime, databases) = await _data.GetLatestDagDatabaseStatesAsync(1);

        int[] expected = linkStays ? [1, 2] : [2];
        Assert.Equal(expected, views.Select(v => v.ServerId).Order());
        Assert.All(views, v => Assert.True(v.IsStale));
        Assert.Equal((linkStays, linkStays ? 1 : 0), (linkTime is not null, links.Count));
        Assert.Equal((databaseStays, databaseStays ? 1 : 0), (databaseTime is not null, databases.Count));
    }

    private Task RunAsync(int serverId, string collector, DateTime when, string status, int rows) => ExecuteAsync($@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected)
VALUES ({_nextId++}, TIMESTAMP '{when:yyyy-MM-dd HH:mm:ss}', {serverId}, 'server', '{collector}', 5, '{status}', {rows})");

    private async Task LinkAsync(DateTime when, int serverId, string server, string dag, string member, bool isLocal, string? connected, string? health,
        int? errorNumber = null, string? error = null)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, connected_state_desc,
    synchronization_health_desc, availability_mode_desc, is_local, last_connect_error_number, last_connect_error_description)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'ASYNCHRONOUS_COMMIT', $9, $10, $11)";
        command.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        command.Parameters.Add(new DuckDBParameter { Value = when });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = server });
        command.Parameters.Add(new DuckDBParameter { Value = dag });
        command.Parameters.Add(new DuckDBParameter { Value = member });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)connected ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)health ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = isLocal });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)errorNumber ?? DBNull.Value });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)error ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task DatabaseAsync(DateTime when, int serverId, string server, string dag, string member, string database, long lag, DateTime? commit)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO dag_link_db_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, database_name, is_local,
    synchronization_state_desc, is_suspended, secondary_lag_seconds, last_commit_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, false, 'SYNCHRONIZING', false, $8, $9)";
        command.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        command.Parameters.Add(new DuckDBParameter { Value = when });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = server });
        command.Parameters.Add(new DuckDBParameter { Value = dag });
        command.Parameters.Add(new DuckDBParameter { Value = member });
        command.Parameters.Add(new DuckDBParameter { Value = database });
        command.Parameters.Add(new DuckDBParameter { Value = lag });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)commit ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /* #13882: the alert reads carry what tells two groups with one name apart. */
    [Fact]
    public async Task TheAlertReadOfTheLinks_CarriesTheEndpoint()
    {
        await LinkAsync(Newest, 1, "primary-1", "DAG1", "AGWEST", false, "CONNECTED", "HEALTHY");
        await ExecuteAsync("UPDATE dag_link_states SET endpoint_url = 'tcp://west.test:5022'");

        var (_, links) = await _data.GetLatestDagLinkStatesAsync(1);

        Assert.Equal("tcp://west.test:5022", Assert.Single(links).EndpointUrl);
    }

    [Fact]
    public async Task TheAlertReadsOfAnAvailabilityGroup_CarryTheGroupId()
    {
        await ExecuteAsync(@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, group_id)
VALUES (1, TIMESTAMP '2026-12-20 09:30:00', 1, 'primary-1', 'AG1', 'NODE1', 'group-one')");
        await ExecuteAsync(@"
INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, group_id)
VALUES (1, TIMESTAMP '2026-12-20 09:30:00', 1, 'primary-1', 'AG1', 'Orders', 'NODE1', 'group-two')");

        var (_, replicas) = await _data.GetLatestAgReplicaStatesAsync(1);
        var (_, databases) = await _data.GetLatestAgDatabaseReplicaStatesAsync(1);

        Assert.Equal("group-one", Assert.Single(replicas).GroupId);
        Assert.Equal("group-two", Assert.Single(databases).GroupId);
    }

    private async Task ExecuteAsync(string sql)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
