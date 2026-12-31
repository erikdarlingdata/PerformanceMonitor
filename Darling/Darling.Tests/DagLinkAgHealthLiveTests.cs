/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12342: <c>get_ag_health</c> answers the distributed availability groups from the newest <c>dag_link_states</c> and
/// <c>dag_link_db_states</c> snapshot of each server, next to the ordinary groups and without changing them. Needs DARLING_TEST_PG.
/// </summary>
[Collection("live-postgres")]
public sealed class DagLinkAgHealthLiveTests
{
    private const string Primary = "darling-dag-primary-e2e";
    private const string Forwarder = "darling-dag-forwarder-e2e";
    private const string Plain = "darling-dag-plain-e2e";
    private static readonly int PrimaryId = ServerIdHelper.GetDeterministicHashCode(Primary);
    private static readonly int ForwarderId = ServerIdHelper.GetDeterministicHashCode(Forwarder);
    private static readonly int PlainId = ServerIdHelper.GetDeterministicHashCode(Plain);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AgHealth_AnswersTheNewestDagLinkSnapshot_AndAnEmptySectionForAServerWithNoDag()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live distributed AG test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            foreach (var (id, name) in new[] { (PrimaryId, Primary), (ForwarderId, Forwarder), (PlainId, Plain) })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, operational_state_desc, connected_state_desc, recovery_health_desc, synchronization_health_desc, availability_mode_desc, failover_mode_desc, endpoint_url)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2)), id, name, "AG_LOCAL", "NODE1", "PRIMARY",
                    "ONLINE", "CONNECTED", "ONLINE", "HEALTHY", "SYNCHRONOUS_COMMIT", "AUTOMATIC", "TCP://NODE1:5022");
            }

            var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);
            var older = newest.AddMinutes(-10);

            // The older primary snapshot says DISCONNECTED: only the newest one may be answered.
            await InsertLinkAsync(connection, ct, PrimaryId, Primary, older, "DAG1", "AG_WEST", "SECONDARY", false, "DISCONNECTED", "NOT_HEALTHY");
            await InsertLinkAsync(connection, ct, PrimaryId, Primary, newest, "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY");
            await InsertLinkAsync(connection, ct, PrimaryId, Primary, newest, "DAG1", "AG_WEST", "SECONDARY", false, "CONNECTED", "HEALTHY");
            await InsertLinkAsync(connection, ct, ForwarderId, Forwarder, newest, "DAG1", "AG_WEST", "SECONDARY", true, "DISCONNECTED", "NOT_HEALTHY");
            await InsertDatabaseAsync(connection, ct, PrimaryId, Primary, newest, "AG_WEST", "Sales", 7);
            await InsertDatabaseAsync(connection, ct, PrimaryId, Primary, newest, "AG_WEST", "Orders", 300);

            var all = Parse(await DarlingMcpAgTools.GetAgHealth(postgres, null, 1000, cancellationToken: ct));
            var views = all.GetProperty("distributed_ags").EnumerateArray().ToList();
            Assert.Equal(2, views.Count);
            Assert.Equal(2, all.GetProperty("distributed_ags_total").GetInt32());
            Assert.False(all.GetProperty("distributed_ags_truncated").GetBoolean());

            var fromPrimary = views.Single(v => v.GetProperty("server_name").GetString() == Primary);
            Assert.Equal("CONNECTED", fromPrimary.GetProperty("link_connected_state").GetString());
            Assert.Equal("AG_EAST", fromPrimary.GetProperty("local_group").GetString());
            Assert.Equal("AG_WEST", fromPrimary.GetProperty("remote_group").GetString());
            Assert.Equal(2, fromPrimary.GetProperty("members").GetArrayLength());
            Assert.Equal(300, fromPrimary.GetProperty("worst_secondary_lag_seconds").GetInt64());
            Assert.Equal("Orders", fromPrimary.GetProperty("databases")[0].GetProperty("database_name").GetString());

            var fromForwarder = views.Single(v => v.GetProperty("server_name").GetString() == Forwarder);
            Assert.Equal("DISCONNECTED", fromForwarder.GetProperty("link_connected_state").GetString());
            Assert.Equal("Critical", fromForwarder.GetProperty("severity").GetString());

            // The ordinary groups are unchanged: the DAG never shows as an availability group.
            Assert.All(all.GetProperty("availability_groups").EnumerateArray(), g => Assert.Equal("AG_LOCAL", g.GetProperty("ag_name").GetString()));

            var plain = Parse(await DarlingMcpAgTools.GetAgHealth(postgres, Plain, 1000, cancellationToken: ct));
            Assert.Equal(0, plain.GetProperty("distributed_ags").GetArrayLength());
            Assert.Equal(1, plain.GetProperty("availability_group_count").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static JsonElement Parse(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static Task InsertLinkAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string dag, string member, string role,
        bool local, string connected, string health) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, operational_state_desc, connected_state_desc, synchronization_health_desc, availability_mode_desc, is_local, group_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,'ONLINE',$8,$9,'ASYNCHRONOUS_COMMIT',$10,'dag-guid')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, dag, member, role, connected, health, local);

    private static Task InsertDatabaseAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, string member, string database, long lag) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_db_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, database_name, is_local, synchronization_state_desc, is_suspended, log_send_queue_size, log_send_rate, redo_queue_size, redo_rate, secondary_lag_seconds, last_commit_time, group_id)
VALUES ($1,$2,$3,$4,'DAG1',$5,$6,false,'SYNCHRONIZING',false,10,20,30,40,$7,$8,'dag-guid')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, member, database, lag, DarlingMcpTestData.Naive(at.AddSeconds(-5)));

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = string.Join(",", new[] { PrimaryId, ForwarderId, PlainId });
        var sql = string.Join(" ", new[] { "ag_replica_states", "dag_link_states", "dag_link_db_states" }
            .Select(tbl => $"DELETE FROM {tbl} WHERE server_id IN ({ids});"))
            + $" DELETE FROM servers WHERE server_id IN ({ids});";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
