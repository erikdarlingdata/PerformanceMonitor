/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #12342: the distributed availability group link rows go through the exact append path the collector run uses (prefix columns, the
/// collector's own payload, EndRow) into a freshly initialized DuckDB, and read back. The appender writes by position, so a table whose
/// columns drift from the payload fails at EndRow. The fixture is a two-group link as the global primary sees it (its own row and the
/// forwarder's row) and as the forwarder sees it (its own side only), and a store with no such rows reads zero.
/// </summary>
public sealed class DagLinkRoundTripTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public DagLinkRoundTripTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public async Task LinkStates_RoundTrip_ForTheGlobalPrimarySideAndTheForwarderSide_WithNullsKeptNull()
    {
        var errorTime = new DateTime(2026, 12, 20, 9, 30, 0);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0L, await CountAsync(connection, "dag_link_states"));
        Assert.Equal(0L, await CountAsync(connection, "dag_link_database_states"));

        /* Global primary side: its own group (local) and the forwarder (remote, disconnected, with the last connection error). */
        Append(connection, DagLinkStatesCollector.Instance, 1, new DagLinkStatesCollector.Row(
            "DAG1", "AGEAST", "PRIMARY", "ONLINE", "CONNECTED", "HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC", "TCP://east:5022", true,
            null, null, null, "33333333-3333-3333-3333-333333333333"));
        Append(connection, DagLinkStatesCollector.Instance, 1, new DagLinkStatesCollector.Row(
            "DAG1", "AGWEST", "SECONDARY", null, "DISCONNECTED", "NOT_HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC", "TCP://west:5022", false,
            10060, "A connection attempt failed", errorTime, "33333333-3333-3333-3333-333333333333"));
        /* Forwarder side: its own row only, every state column NULL under quorum loss. */
        Append(connection, DagLinkStatesCollector.Instance, 2, new DagLinkStatesCollector.Row(
            "DAG1", "AGWEST", null, null, null, null, null, null, null, null, null, null, null, null, null));

        Assert.Equal(3L, await CountAsync(connection, "dag_link_states"));
        Assert.Equal("DISCONNECTED", await ScalarAsync(connection, "SELECT connected_state_desc FROM dag_link_states WHERE server_id = 1 AND member_ag_name = 'AGWEST'"));
        Assert.Equal(10060, Convert.ToInt32(await ScalarAsync(connection, "SELECT last_connect_error_number FROM dag_link_states WHERE server_id = 1 AND member_ag_name = 'AGWEST'"), System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(errorTime, await ScalarAsync(connection, "SELECT last_connect_error_time FROM dag_link_states WHERE server_id = 1 AND member_ag_name = 'AGWEST'"));
        Assert.Equal(true, await ScalarAsync(connection, "SELECT is_local FROM dag_link_states WHERE server_id = 1 AND member_ag_name = 'AGEAST'"));
        Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT is_local FROM dag_link_states WHERE server_id = 2"));
        Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT connected_state_desc FROM dag_link_states WHERE server_id = 2"));
        Assert.Equal("33333333-3333-3333-3333-333333333333", await ScalarAsync(connection, "SELECT group_id FROM dag_link_states WHERE server_id = 1 AND member_ag_name = 'AGEAST'"));
    }

    [Fact]
    public async Task LinkDatabaseStates_RoundTrip_WithASuspendedDatabaseAndNullGauges()
    {
        var commit = new DateTime(2026, 12, 20, 9, 0, 0);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        Append(connection, DagLinkDatabaseStatesCollector.Instance, 1, new DagLinkDatabaseStatesCollector.Row(
            "DAG1", "AGWEST", "Orders", false, "SYNCHRONIZING", "HEALTHY", false, null, 4096L, 512L, 2048L, 256L, 12L,
            commit, commit.AddSeconds(1), "33333333-3333-3333-3333-333333333333"));
        Append(connection, DagLinkDatabaseStatesCollector.Instance, 1, new DagLinkDatabaseStatesCollector.Row(
            "DAG1", "AGWEST", "Billing", false, "NOT SYNCHRONIZING", "NOT_HEALTHY", true, "SUSPEND_FROM_USER", null, null, 1024L, 0L, 62L,
            null, null, null));

        Assert.Equal(2L, await CountAsync(connection, "dag_link_database_states"));
        Assert.Equal(4096L, Convert.ToInt64(await ScalarAsync(connection, "SELECT log_send_queue_size FROM dag_link_database_states WHERE database_name = 'Orders'"), System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(commit, await ScalarAsync(connection, "SELECT last_commit_time FROM dag_link_database_states WHERE database_name = 'Orders'"));
        Assert.Equal(true, await ScalarAsync(connection, "SELECT is_suspended FROM dag_link_database_states WHERE database_name = 'Billing'"));
        Assert.Equal("SUSPEND_FROM_USER", await ScalarAsync(connection, "SELECT suspend_reason_desc FROM dag_link_database_states WHERE database_name = 'Billing'"));
        Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT log_send_queue_size FROM dag_link_database_states WHERE database_name = 'Billing'"));
        Assert.Equal(62L, Convert.ToInt64(await ScalarAsync(connection, "SELECT secondary_lag_seconds FROM dag_link_database_states WHERE database_name = 'Billing'"), System.Globalization.CultureInfo.InvariantCulture));
        /* The ordinary AG tables are not written by the DAG collectors. */
        Assert.Equal(0L, await CountAsync(connection, "ag_replica_states"));
        Assert.Equal(0L, await CountAsync(connection, "ag_database_replica_states"));
    }

    /* collection_id is the table's primary key, so each appended row takes the next id. */
    private long _nextCollectionId = 1;

    private void Append<TRow>(DuckDBConnection connection, ICollectorDefinition<TRow> definition, int serverId, TRow row)
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());
        using var appender = connection.CreateAppender(definition.TargetTable);
        var appenderRow = appender.CreateRow();
        if (definition.IncludesCollectionId)
        {
            appenderRow.AppendValue(_nextCollectionId++);
        }

        appenderRow.AppendValue(context.CollectionTime).AppendValue(serverId).AppendValue("s");
        var writer = new AppenderCollectorRowWriter { CurrentRow = appenderRow };
        definition.WritePayload(row, writer, context);
        appenderRow.EndRow();
    }

    private static async Task<long> CountAsync(DuckDBConnection connection, string table)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT count(*) FROM {table}";
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<object> ScalarAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return (await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }
}
