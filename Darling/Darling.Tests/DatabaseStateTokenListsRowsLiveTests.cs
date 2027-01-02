/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which states alert with no baseline, and which are never learned as one (#2189), for every state the editor offers.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DatabaseStateTokenListsRowsLiveTests
{
    [Fact]
    public async Task OnlyIntegrityStatesAlertWithoutABaseline_AndOnlySteadyStatesAreLearned()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var newest = LiveClock.NowNotAfterReal();

        foreach (var at in new[] { newest.AddMinutes(-5), newest })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc, is_in_standby)
SELECT 1, $1, 1, 'srv', v.name, v.state, v.standby
FROM (VALUES ('online', 'ONLINE', false), ('offline', 'OFFLINE', false), ('suspect', 'SUSPECT', false),
             ('recovery_pending', 'RECOVERY_PENDING', false), ('emergency', 'EMERGENCY', false),
             ('restoring', 'RESTORING', false), ('recovering', 'RECOVERING', false),
             ('standby', 'RESTORING', true)) AS v (name, state, standby)", at);
        }

        Assert.Equal(["emergency", "recovery_pending", "suspect"], await NamesAsync(DarlingDatabaseStateDeviations.Sql));

        foreach (var seed in new[] { DarlingAlertReadAdapter.SeedDatabaseStateExpectedSql, DatabaseStateExpectedStore.SeedSql })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.database_state_expected");
            await DarlingMcpTestData.ExecAsync(connection, ct, seed, 1);
            Assert.Equal(["offline=OFFLINE", "online=ONLINE", "standby=STANDBY"], await NamesAsync(
                "SELECT database_name || '=' || expected_state FROM config.database_state_expected WHERE server_id = $1 ORDER BY database_name"));
        }

        async Task<List<string>> NamesAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue(1);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var names = new List<string>();
            while (await reader.ReadAsync(ct))
            {
                names.Add(reader.GetString(0));
            }

            return names;
        }
    }
}
