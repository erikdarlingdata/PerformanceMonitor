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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database. */
/// <summary>Two rungs that add columns, run on a store whose rows were written before them.</summary>
public sealed class StoreColumnRungsLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ATempDbRowFromBeforeTheCeilingColumn_HasNoCeiling_AndTheViewServesTheNewColumn()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, """
                ALTER TABLE collect.tempdb_stats DROP COLUMN max_size_mb CASCADE;
                INSERT INTO collect.tempdb_stats (collection_id, collection_time, server_id, server_name) VALUES (1, '2026-03-01 10:00', 814673, 'old-row');
                """, ct);

            var rung = PgMigrations.Scripts.Single(s => s.Version == 81).Sql;
            await ExecAsync(store, rung, ct);
            Assert.Equal(DBNull.Value, await ScalarAsync(store, "SELECT max_size_mb FROM collect.v_tempdb_stats WHERE server_id = 814673", ct));

            await ExecAsync(store, "UPDATE collect.tempdb_stats SET max_size_mb = 65536.25 WHERE server_id = 814673", ct);
            await ExecAsync(store, rung, ct);
            Assert.Equal(65536.25m, await ScalarAsync(store, "SELECT max_size_mb FROM collect.v_tempdb_stats WHERE server_id = 814673", ct));
        });
    }

    [Fact]
    public async Task ServersAndForcesFromBeforeTheRemediationLogin_HaveNoCredential_AndReadAsTheBots()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, """
                ALTER TABLE config.config_monitored_servers DROP COLUMN remediation_username CASCADE, DROP COLUMN remediation_encrypted_password CASCADE;
                ALTER TABLE collect.plan_force_actions DROP COLUMN actor CASCADE;
                INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (814673, 'old-row', 'old-host');
                INSERT INTO collect.plan_force_actions (action_time, server_id, server_name, database_name, query_id, plan_id, action, mode, decision, reasons,
                    regression_factor, latest_cpu_per_exec_us, best_cpu_per_exec_us, parameter_sensitivity_cofired, outcome)
                VALUES ('2026-03-01 10:00', 814673, 'old-row', 'appdb', 1, 1, 'would_force', 'unattended', 'withheld', '', 0, 0, 0, false, 'blocked');
                """, ct);

            var rung = PgMigrations.Scripts.Single(s => s.Version == RemediationCredentialRungTests.RungVersion).Sql;
            await ExecAsync(store, rung, ct);
            Assert.Equal(1L, await ScalarAsync(store,
                "SELECT count(*) FROM config.config_monitored_servers WHERE server_id = 814673 AND remediation_username IS NULL AND remediation_encrypted_password IS NULL", ct));
            Assert.Equal("bot", await ScalarAsync(store, "SELECT actor FROM collect.plan_force_actions WHERE server_id = 814673", ct));

            /* A second run keeps what an operator set since. */
            await ExecAsync(store, "UPDATE config.config_monitored_servers SET remediation_username = 'fixer', remediation_encrypted_password = 'cipher' WHERE server_id = 814673", ct);
            await ExecAsync(store, rung, ct);
            Assert.Equal("fixer/cipher", await ScalarAsync(store,
                "SELECT remediation_username || '/' || remediation_encrypted_password FROM config.config_monitored_servers WHERE server_id = 814673", ct));
        });
    }

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await body(store, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
