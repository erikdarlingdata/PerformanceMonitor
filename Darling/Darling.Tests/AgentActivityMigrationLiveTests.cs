/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>V421 (#14086): the rung and its rewind, and the names a server's marked logins resolve to. #1776 own-store: the test rewinds the ladder.</summary>
public sealed class AgentActivityMigrationLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheRung_CreatesTheTableAgainAfterARewind_AndAMarkedLoginResolvesToItsCurrentName()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V421 rung's live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await RungRewindArtifacts.DropSentinelsAboveAsync(connection, AgentActivityTable.Version - 1, ct);
        await ExecAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {AgentActivityTable.Version}", ct);
        Assert.False(await TableExistsAsync(connection, ct));
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TableExistsAsync(connection, ct));

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var renamed = (await AgentIdentityStore.MarkAsync(store, 1, "old_name", AgentIdentity.Login, [1], "test", null, 30, ct)).IdentityId;
        var fleet = (await AgentIdentityStore.MarkAsync(store, null, "fleet_agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AgentIdentityStore.MarkAsync(store, 2, "other_server", AgentIdentity.Login, null, "test", null, 30, ct);
        await AgentIdentityStore.MarkAsync(store, 1, "contained", AgentIdentity.ContainedUser, [2], "test", null, 30, ct);
        await ExecAsync(connection, $@"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES
    (1, '2030-01-01', 1, 's', {renamed}, 'old_name', 'login', 'h', '{AgentGrant.LoginName}', '', '', '', '', '', 'old_name', '', 0, 0),
    (2, '2030-01-02', 1, 's', {renamed}, 'old_name', 'login', 'h', '{AgentGrant.LoginName}', '', '', '', '', '', 'new_name', '', 0, 0)", ct);

        Assert.Equal([new AgentLogin(renamed, "new_name"), new AgentLogin(fleet, "fleet_agent")], await AgentIdentityStore.ReadLoginsForServerAsync(store, 1, static (_, _) => Task.FromResult<string?>(null), 30, ct));
    }

    [Fact]
    public async Task AMarkBySid_FollowsTheSid_AndNeverALoginThatTookItsName()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run this live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bySid = (await AgentIdentityStore.MarkAsync(store, 1, "agent", AgentIdentity.Login, [1], "test", null, 30, ct)).IdentityId;
        var byName = (await AgentIdentityStore.MarkAsync(store, 1, "named", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        Task CaptureAsync(int day, long identity, params (string RowType, string Name)[] rows) => ExecAsync(connection, $@"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES {string.Join(", ", rows.Select(r => $"({day}, '2030-01-{day:00}', 1, 's', {identity}, 'p', 'login', 'h', '{r.RowType}', '', '', '', '', '', '{r.Name}', '', 0, 0)"))}", ct);
        async Task<AgentLogin?> LoginAsync(long identity) => (await AgentIdentityStore.ReadLoginsForServerAsync(store, 1, (sid, _) => Task.FromResult(sid is [3] ? "agent_moved" : null), 30, ct)).SingleOrDefault(l => l.IdentityId == identity);

        await CaptureAsync(1, bySid, (AgentGrant.Principal, "0x01"), (AgentGrant.LoginName, "agent_renamed"));
        Assert.Equal("agent_renamed", (await LoginAsync(bySid))?.LoginName);

        /* A mark moved to another sid does not use the name that belongs to the first one. */
        Assert.Equal(bySid, (await AgentIdentityStore.MarkAsync(store, 1, "agent", AgentIdentity.Login, [2], "test", null, 30, ct)).IdentityId);
        Assert.Equal("agent", (await LoginAsync(bySid))?.LoginName);

        /* The sid is gone, so a login of the marked name is another one. A mark by name has only the name. */
        await CaptureAsync(2, bySid, (AgentGrant.Absent, ""));
        await CaptureAsync(2, byName, (AgentGrant.Absent, ""));
        Assert.Null(await LoginAsync(bySid));
        Assert.Equal("named", (await LoginAsync(byName))?.LoginName);

        /* That capture was of the earlier sid, so the name comes from the server. */
        await AgentIdentityStore.MarkAsync(store, 1, "agent", AgentIdentity.Login, [3], "test", null, 30, ct);
        Assert.Equal("agent_moved", (await LoginAsync(bySid))?.LoginName);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<bool> TableExistsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT to_regclass('collect.agent_activity') IS NOT NULL", connection);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }
}
