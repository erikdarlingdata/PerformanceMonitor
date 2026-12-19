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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12102: a login that holds <c>pg_ls_logdir()</c> and <c>pg_read_file</c> one by one, with no <c>pg_monitor</c>, has no EXECUTE on
/// <c>pg_current_logfile(text)</c>. PostgreSQL checks EXECUTE when a statement starts, so the tail that always named the function failed
/// the whole read with 42501 for that login. <see cref="PgCurrentLogFileCapability"/> asks first, and the tail is sent without the call
/// when the answer is no. These tests create such a role in the shared test database and run the log-event reader's real query as it.
/// </summary>
[Collection("live-postgres")]
public sealed class PgCurrentLogFileCapabilityLiveTests
{
    private const string Password = "pm_test_curlogfile";

    private static string? Root => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static CollectorContext NewContext(bool currentLogFileGranted) => new()
    {
        ServerId = 1,
        ServerName = "live-rig-as-target",
        CollectionTime = DateTime.UtcNow,
        Deltas = new CollectorDeltaCalculator(),
        LogHashKey = TestLogHashKeys.Fixed,
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 18, PostgresVersionNum = 180000 },
        PgCurrentLogFileGranted = currentLogFileGranted,
        State = CollectorContext.NoState,
    };

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task DropRoleAsync(NpgsqlConnection admin, string role)
    {
        await ExecuteAsync(admin,
            $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '{role}') THEN "
            + $"EXECUTE 'DROP OWNED BY {role}'; EXECUTE 'DROP ROLE {role}'; END IF; END $$");
    }

    /// <summary>
    /// Runs the log-event reader's real tail query as <paramref name="connection"/>'s login and reads every row it returns. The shared test
    /// server has logging_collector off, so the tail answers its logging-collector-off marker row. What the call proves is that the statement
    /// starts and runs for the login, which is where 42501 comes from.
    /// </summary>
    private static async Task<int> RunTailAsync(NpgsqlConnection connection, bool currentLogFileGranted, CancellationToken ct)
    {
        var context = NewContext(currentLogFileGranted);
        await using var command = LiveTailQuery.Command(PgLogEventsCollector.Instance.BuildQuery(context), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = 0;
        while (await reader.ReadAsync(ct))
        {
            rows++;
        }

        return rows;
    }

    private static async Task WithRoleAsync(string role, Func<NpgsqlConnection, NpgsqlConnectionStringBuilder, Task> body)
    {
        var root = Root!;
        await using var admin = new NpgsqlConnection(root);
        await admin.OpenAsync();
        await DropRoleAsync(admin, role);
        await ExecuteAsync(admin, $"CREATE ROLE {role} LOGIN PASSWORD '{Password}' NOSUPERUSER");

        var bodySucceeded = false;
        try
        {
            await ExecuteAsync(admin, $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_logdir() TO {role}");
            await ExecuteAsync(admin, $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file(text, bigint, bigint) TO {role}");

            var builder = new NpgsqlConnectionStringBuilder(root) { Username = role, Password = Password, Pooling = false };
            await body(admin, builder);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(root, bodySucceeded, async (cleanup, _) => await DropRoleAsync(cleanup, role));
        }
    }

    [Fact]
    public async Task ALoginWithoutExecuteOnPgCurrentLogfile_StillTailsTheLog_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(Root), "Set DARLING_TEST_PG to run the pg_current_logfile capability live tests.");
        var ct = TestContext.Current.CancellationToken;
        var role = "pm_test_curlogfile_" + Guid.NewGuid().ToString("N")[..8];

        await WithRoleAsync(role, async (admin, builder) =>
        {
            await using var connection = new NpgsqlConnection(builder.ConnectionString);
            await connection.OpenAsync(ct);

            PgCurrentLogFileCapability.Reset();
            var granted = await PgCurrentLogFileCapability.IsGrantedAsync(connection, role, ct);
            Assert.False(granted);

            /* The tail the probe's answer picks reads without a 42501. */
            await RunTailAsync(connection, granted, ct);

            /* The tail that names the function is refused for this login, which is what every read did before the probe. */
            var refused = await Assert.ThrowsAsync<PostgresException>(() => RunTailAsync(connection, currentLogFileGranted: true, ct));
            Assert.Equal("42501", refused.SqlState);
        });
    }

    [Fact]
    public async Task TheProbeReadsFalseWithoutTheGrantAndTrueAfterIt_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(Root), "Set DARLING_TEST_PG to run the pg_current_logfile capability live tests.");
        var ct = TestContext.Current.CancellationToken;
        var role = "pm_test_curlogfile_" + Guid.NewGuid().ToString("N")[..8];

        await WithRoleAsync(role, async (admin, builder) =>
        {
            await using (var connection = new NpgsqlConnection(builder.ConnectionString))
            {
                await connection.OpenAsync(ct);
                PgCurrentLogFileCapability.Reset();
                Assert.False(await PgCurrentLogFileCapability.IsGrantedAsync(connection, role, ct));
            }

            await ExecuteAsync(admin, $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_current_logfile(text) TO {role}");
            PgCurrentLogFileCapability.Reset();

            await using (var connection = new NpgsqlConnection(builder.ConnectionString))
            {
                await connection.OpenAsync(ct);
                var granted = await PgCurrentLogFileCapability.IsGrantedAsync(connection, role, ct);
                Assert.True(granted);

                /* With the grant the tail that names the function runs for this login too. */
                await RunTailAsync(connection, granted, ct);
            }
        });
    }

    [Fact]
    public void TheTailNamesPgCurrentLogfileOnlyWhenTheLoginMayCallIt()
    {
        string[] tails =
        {
            PgServerLogTail.TailCteSql, PgServerLogTail.TailCteBinarySql,
            PgServerLogTail.TailCsvCteSql, PgServerLogTail.TailCsvCteBinarySql,
            PgServerLogTail.TailJsonCteSql, PgServerLogTail.TailJsonCteBinarySql,
        };

        foreach (var tail in tails)
        {
            Assert.Contains("pg_current_logfile", PgServerLogTail.WithResume(tail, NewContext(true)).Text, StringComparison.Ordinal);
            Assert.DoesNotContain("pg_current_logfile", PgServerLogTail.WithResume(tail, NewContext(false)).Text, StringComparison.Ordinal);
        }
    }
}
