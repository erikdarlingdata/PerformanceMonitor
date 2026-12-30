/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
        var renamed = await AgentIdentityStore.MarkAsync(store, 1, "old_name", AgentIdentity.Login, [1], "test", null, 30, ct);
        var fleet = await AgentIdentityStore.MarkAsync(store, null, "fleet_agent", AgentIdentity.Login, null, "test", null, 30, ct);
        await AgentIdentityStore.MarkAsync(store, 2, "other_server", AgentIdentity.Login, null, "test", null, 30, ct);
        await AgentIdentityStore.MarkAsync(store, 1, "contained", AgentIdentity.ContainedUser, [2], "test", null, 30, ct);
        await ExecAsync(connection, $@"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES
    (1, '2030-01-01', 1, 's', {renamed}, 'old_name', 'login', 'h', '{AgentGrant.LoginName}', '', '', '', '', '', 'old_name', '', 0, 0),
    (2, '2030-01-02', 1, 's', {renamed}, 'old_name', 'login', 'h', '{AgentGrant.LoginName}', '', '', '', '', '', 'new_name', '', 0, 0)", ct);

        Assert.Equal([new AgentLogin(renamed, "new_name"), new AgentLogin(fleet, "fleet_agent")], await AgentIdentityStore.ReadLoginsForServerAsync(store, 1, 30, ct));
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
