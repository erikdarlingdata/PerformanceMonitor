/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Reflection;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.ComposeStoreRolesLiveTests;

namespace Darling.Tests;

/// <summary>
/// <see cref="ComposeStoreRolesLiveTests"/>, continued: the roles script run by a non-superuser owner, the carve, and roles administered elsewhere. Its helpers stay on that class.
///
/// <para>#10584: these tests were one class with the rest of <see cref="ComposeStoreRolesLiveTests"/>, and a class runs
/// whole on one CI test leg. Each test boots and migrates its own cluster (about 7 to 17 s), so the class outlasted a leg.
/// Split by test, the packer spreads the parts over legs. Each test keeps its own cluster, since it changes roles,
/// grants and server settings that the next test must not see.</para>
///
/// <para><b>#1776 own-store</b>: each test boots its own cluster, so neither races the shared store. In the
/// <c>darling-config-env</c> collection for the same reason as <see cref="ComposeStoreRolesLiveTests"/>: every test
/// here publishes the process-wide compose-store verdict.</para>
/// </summary>
[Collection("darling-config-env")]
public sealed class ComposeStoreRolesOwnerLiveTests
{
    /// <summary>
    /// An owner that is not a superuser (a login with <c>CREATEROLE</c> that owns the store), with pg_stat_statements
    /// tracking utility statements for it. Without a superuser or a SET grant, step 0 cannot turn tracking off, so
    /// pg_stat_statements would record every password statement verbatim: the script stops at the guard instead, with
    /// no role created and no password anywhere in pg_stat_statements. With the grant it runs, and a re-run with new
    /// passwords really changes them (the ALTER ROLE lines used to name NOSUPERUSER, which fails for such an owner on
    /// every version, so nothing was ever rotated while psql exited 0). A superuser's later rotation is not refused
    /// for the owner's ADMIN OPTION on the roles it created.
    /// </summary>
    [Fact]
    public async Task ANonSuperuserOwner_StopsAtTheGuardWithoutTheSetGrant_AndProvisionsAndRotatesWithIt_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-owner-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await BootMigratedAsync(cluster, ct);
            Assert.SkipUnless(await OwnerScalarAsync<long>(owner, "SELECT count(*) FROM pg_catalog.pg_settings WHERE name = 'pg_stat_statements.track_utility'", ct) == 1,
                "pg_stat_statements is not loaded in this cluster, so there is no utility tracking to guard against.");
            await ExecAsync(owner, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);
            var byo = await MakeNonSuperuserOwnerAsync(owner, ct);
            await ExecAsync(owner, "SELECT pg_stat_statements_reset()", ct);

            var first = new[] { "AdminPwOwnerR1a", "ViewerPwOwnerR1a", "McpPwOwnerR1a" };
            var stopped = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, first, ct);
            Assert.True(stopped.ExitCode == 3, $"psql exited {stopped.ExitCode}, not 3, for an owner that cannot turn utility tracking off.{Environment.NewLine}{stopped.Error}");
            Assert.Contains("pg_stat_statements.track_utility is on", stopped.Error, StringComparison.Ordinal);
            Assert.Contains("GRANT SET ON PARAMETER pg_stat_statements.track_utility", stopped.Error, StringComparison.Ordinal);
            foreach (var role in Roles)
            {
                Assert.False(await RoleExistsAsync(owner, role, ct), $"the guard's stop still created {role}.");
            }

            await AssertNoPasswordInStatementStatisticsAsync(owner, first, ct);

            await ExecAsync(owner, "GRANT SET ON PARAMETER pg_stat_statements.track_utility TO byo", ct);
            var provisioned = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, first, ct);
            Assert.True(provisioned.ExitCode == 0, $"psql exited {provisioned.ExitCode} for the owner that was granted SET.{Environment.NewLine}{provisioned.Error}");
            Assert.DoesNotContain("pg_stat_statements.track_utility is on", provisioned.Error, StringComparison.Ordinal);
            const string HashSql = "SELECT rolpassword FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";
            var firstHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            Assert.False(string.IsNullOrEmpty(firstHash), "the run did not set viewer's password.");
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", first[1]), ct));
            await AssertNoPasswordInStatementStatisticsAsync(owner, first, ct);

            var second = new[] { "AdminPwOwnerR1b", "ViewerPwOwnerR1b", "McpPwOwnerR1b" };
            var rotated = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, second, ct);
            Assert.True(rotated.ExitCode == 0, $"psql exited {rotated.ExitCode}.{Environment.NewLine}{rotated.Error}");
            Assert.NotEqual(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", second[1]), ct));
            await Assert.ThrowsAsync<PostgresException>(() => CurrentUserAsync(Login(owner, "viewer", first[1]), ct));
            await AssertNoPasswordInStatementStatisticsAsync(owner, second, ct);

            /* Adopted roles that picked up attributes and a membership since, run by this owner: it takes back what its own
               privileges allow (CREATEROLE, which it holds and has ADMIN OPTION to change) and says so for the rest
               (CREATEDB, which it does not hold, and a membership granted by a superuser in a role it has no ADMIN OPTION on). */
            await ExecAsync(owner, "ALTER ROLE viewer CREATEROLE CREATEDB; ALTER ROLE mcp CREATEROLE; CREATE ROLE plain_r1 NOLOGIN; GRANT plain_r1 TO viewer;", ct);
            var partial = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, second, ct);
            Assert.True(partial.ExitCode == 0, $"psql exited {partial.ExitCode}.{Environment.NewLine}{partial.Error}");
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT bool_or(rolcreaterole) FROM pg_catalog.pg_roles WHERE rolname IN ('admin', 'viewer', 'mcp')", ct),
                "the owner did not take back CREATEROLE, which its own privileges allow.");
            Assert.Contains("Role \"viewer\" still has the CREATEDB attribute", partial.Error, StringComparison.Ordinal);
            Assert.Contains("Role \"viewer\" is still a member of \"plain_r1\"", partial.Error, StringComparison.Ordinal);
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT rolcreatedb FROM pg_catalog.pg_roles WHERE rolname = 'viewer'", ct));

            /* A first run by this owner, then a superuser's rotation: the owner holds ADMIN OPTION on the roles it made,
               and it is the database owner, so the guard does not refuse. The superuser's run takes back the rest. */
            var third = new[] { "AdminPwOwnerR1c", "ViewerPwOwnerR1c", "McpPwOwnerR1c" };
            var superuserRun = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, third, ct);
            Assert.True(superuserRun.ExitCode == 0, $"a superuser's rotation after the owner's first run was refused (exit {superuserRun.ExitCode}).{Environment.NewLine}{superuserRun.Error}");
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", third[1]), ct));
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT rolcreatedb FROM pg_catalog.pg_roles WHERE rolname = 'viewer'", ct));
            Assert.Equal(0L, await OwnerScalarAsync<long>(
                owner, "SELECT count(*) FROM pg_catalog.pg_auth_members AS a JOIN pg_catalog.pg_roles AS m ON m.oid = a.member WHERE m.rolname IN ('admin', 'viewer', 'mcp')", ct));
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// The blanket <c>GRANT SELECT ON ALL TABLES IN SCHEMA config</c> and the secret-column carve are one transaction.
    /// (1) A store without <c>config.config_notification_routes</c> (below V131), run with <c>-v ON_ERROR_STOP=1</c>:
    /// the carve used to stop at the routes REVOKE and leave mcp's whole carve unapplied; now the pair is skipped, the
    /// carve commits, and neither viewer nor mcp can read a secret column afterwards. (2) A statement in the carve that
    /// fails (a column the list names is gone), with the stop on and with it off: nothing from the transaction
    /// commits, so neither role holds the blanket SELECT the carve was meant to narrow.
    /// </summary>
    [Fact]
    public async Task TheCarve_CommitsWithItsBlanketGrant_OrNotAtAll_WithOrWithoutStopOnError_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-carve-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await BootMigratedAsync(cluster, ct);
            var passwords = new[] { "AdminPwCarveR1", "ViewerPwCarveR1", "McpPwCarveR1" };

            /* 1. Below V131, with the stop on. The run still ends at the script's later routes grant for mcp (exit 3),
                  after the carve has committed. */
            await ExecAsync(owner, "DROP TABLE config.config_notification_routes CASCADE", ct);
            var stopOn = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, passwords, ct, "-v", "ON_ERROR_STOP=1");
            Assert.True(stopOn.ExitCode == 3, $"psql exited {stopOn.ExitCode}, not 3.{Environment.NewLine}{stopOn.Error}");
            foreach (var role in new[] { "viewer", "mcp" })
            {
                await AssertCarveAppliedAsync(owner, role, skipTable: "config_notification_routes", ct);
            }

            /* 2. A carve statement that fails. */
            await ExecAsync(owner, "DROP OWNED BY admin, viewer, web, mcp CASCADE; DROP ROLE admin, viewer, web, mcp;", ct);
            await ExecAsync(owner, "ALTER TABLE config.config_command RENAME COLUMN service_instance TO service_instance_renamed", ct);
            foreach (var extra in new[] { new[] { "-v", "ON_ERROR_STOP=1" }, Array.Empty<string>() })
            {
                var failed = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, passwords, ct, extra);
                Assert.Contains("service_instance", failed.Error, StringComparison.Ordinal);
                foreach (var role in new[] { "viewer", "mcp" })
                {
                    Assert.False(await OwnerScalarAsync<bool>(owner, $"SELECT pg_catalog.has_table_privilege('{role}', 'config.config_alert_settings', 'SELECT')", ct),
                        $"{role} holds the blanket SELECT on config after a failed carve (run {(extra.Length == 0 ? "without" : "with")} stop on error).");
                    Assert.False(await OwnerScalarAsync<bool>(owner, $"SELECT pg_catalog.has_column_privilege('{role}', 'config.config_notification', 'smtp_encrypted_password', 'SELECT')", ct),
                        $"{role} can read a secret column after a failed carve.");
                    Assert.False(await OwnerScalarAsync<bool>(owner, $"SELECT pg_catalog.has_schema_privilege('{role}', 'config', 'USAGE')", ct),
                        $"{role} kept USAGE on config from a transaction that did not commit.");
                }

                await ExecAsync(owner, "DROP OWNED BY admin, viewer, web, mcp CASCADE; DROP ROLE admin, viewer, web, mcp;", ct);
            }
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// The marker is a public string, so a login with <c>CREATEROLE</c> can pre-create <c>viewer</c> with it: from
    /// PostgreSQL 16 that login holds ADMIN OPTION on the role it created, and kept it after the operator's run re-keyed
    /// and granted the role. The script now refuses a marked role another non-superuser holds ADMIN OPTION on, before it
    /// re-keys or grants anything. A plain membership (<c>GRANT viewer TO some_analyst</c>) is not refused. And an
    /// adopted role, which keeps whatever it was given since, loses what managed provisioning takes back:
    /// <c>CREATEROLE</c>, <c>CREATEDB</c>, <c>REPLICATION</c>, <c>BYPASSRLS</c> and every membership, including one
    /// another role granted and one the member granted onward.
    /// </summary>
    [Fact]
    public async Task AMarkedRoleAdministeredElsewhere_IsRefused_APlainMembershipIsNot_AndAnAdoptedRoleLosesWhatManagedTakesBack_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-marked-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await BootMigratedAsync(cluster, ct);
            Assert.SkipUnless(await OwnerScalarAsync<int>(owner, "SELECT current_setting('server_version_num')::int", ct) >= 160000,
                "A CREATEROLE login holds ADMIN OPTION on the roles it creates from PostgreSQL 16.");
            const string HashSql = "SELECT coalesce(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";

            /* 1. Another login creates viewer with the marker. */
            await ExecAsync(owner, "CREATE ROLE other_holder_r1 LOGIN CREATEROLE NOSUPERUSER PASSWORD 'OtherHolderPwR1'", ct);
            await ExecAsync(Login(owner, "other_holder_r1", "OtherHolderPwR1"),
                "CREATE ROLE viewer LOGIN; COMMENT ON ROLE viewer IS 'darling-managed';", ct);
            Assert.True(await OwnerScalarAsync<bool>(owner,
                "SELECT bool_or(a.admin_option) FROM pg_catalog.pg_auth_members a JOIN pg_catalog.pg_roles m ON m.oid = a.member JOIN pg_catalog.pg_roles g ON g.oid = a.roleid WHERE m.rolname = 'other_holder_r1' AND g.rolname = 'viewer'", ct),
                "the other login does not hold ADMIN OPTION on the role it created: this server does not give it one, so the scenario proves nothing.");
            var claimed = await OwnerScalarAsync<string>(owner, HashSql, ct);

            var stopped = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, new[] { "AdminPwMarkedR1", "ViewerPwMarkedR1", "McpPwMarkedR1" }, ct);
            Assert.True(stopped.ExitCode == 3, $"psql exited {stopped.ExitCode}, not 3: the script did not refuse the marked role.{Environment.NewLine}{stopped.Error}");
            Assert.Contains("Role \"viewer\" carries the 'darling-managed' marker", stopped.Error, StringComparison.Ordinal);
            Assert.Contains("other_holder_r1", stopped.Error, StringComparison.Ordinal);
            Assert.Equal(claimed, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.False(await RoleExistsAsync(owner, "admin", ct), "the refusal left the admin role behind.");
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.has_schema_privilege('viewer', 'config', 'USAGE')", ct), "the refused role was granted privileges.");

            /* 2. Not refused: the same run once nobody else administers the roles, and a plain membership afterwards. */
            await ExecAsync(owner, "DROP ROLE viewer; DROP ROLE other_holder_r1;", ct);
            var provisioned = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, new[] { "AdminPwMarkedR1b", "ViewerPwMarkedR1b", "McpPwMarkedR1b" }, ct);
            Assert.True(provisioned.ExitCode == 0, $"psql exited {provisioned.ExitCode}.{Environment.NewLine}{provisioned.Error}");
            var provisionedHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            await ExecAsync(owner, "CREATE ROLE some_analyst_r1 NOLOGIN; GRANT viewer TO some_analyst_r1;", ct);
            var rerun = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, new[] { "AdminPwMarkedR1c", "ViewerPwMarkedR1c", "McpPwMarkedR1c" }, ct);
            Assert.True(rerun.ExitCode == 0, $"a plain membership in viewer made the script refuse it (exit {rerun.ExitCode}).{Environment.NewLine}{rerun.Error}");
            Assert.NotEqual(provisionedHash, await OwnerScalarAsync<string>(owner, HashSql, ct));

            /* 3. An adopted role loses what managed provisioning takes back (the compose test's own plant). */
            await ExecAsync(owner,
                "ALTER ROLE viewer CREATEROLE CREATEDB REPLICATION BYPASSRLS;"
                + " ALTER ROLE mcp CREATEROLE;"
                + " GRANT pg_read_all_data TO mcp;"
                + " CREATE ROLE granter_r1 NOLOGIN; GRANT pg_monitor TO granter_r1 WITH ADMIN OPTION;"
                + " SET ROLE granter_r1; GRANT pg_monitor TO admin; RESET ROLE;"
                + " GRANT pg_signal_backend TO mcp WITH ADMIN OPTION;"
                + " CREATE ROLE reporting_r1 NOLOGIN;"
                + " SET ROLE mcp; GRANT pg_signal_backend TO reporting_r1; RESET ROLE;", ct);
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT bool_or(rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls) FROM pg_catalog.pg_roles WHERE rolname IN ('admin', 'viewer', 'mcp')", ct));
            var adopted = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, new[] { "AdminPwMarkedR1d", "ViewerPwMarkedR1d", "McpPwMarkedR1d" }, ct);
            Assert.True(adopted.ExitCode == 0, $"psql exited {adopted.ExitCode}.{Environment.NewLine}{adopted.Error}");
            Assert.False(await OwnerScalarAsync<bool>(
                owner, "SELECT bool_or(rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls OR rolsuper) FROM pg_catalog.pg_roles WHERE rolname IN ('admin', 'viewer', 'mcp')", ct),
                "an adopted role kept an attribute managed provisioning takes back.");
            Assert.Equal(0L, await OwnerScalarAsync<long>(
                owner, "SELECT count(*) FROM pg_catalog.pg_auth_members AS a JOIN pg_catalog.pg_roles AS m ON m.oid = a.member WHERE m.rolname IN ('admin', 'viewer', 'mcp')", ct));
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('reporting_r1', 'pg_signal_backend', 'MEMBER')", ct));
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('some_analyst_r1', 'viewer', 'MEMBER')", ct),
                "the strip took back a membership IN a script role, which the twin leaves alone.");
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// A superuser does the first run, then the owner (a login with <c>CREATEROLE</c> that is not a superuser and owns the
    /// store) runs the script with new passwords. From PostgreSQL 16 the owner holds no ADMIN OPTION on roles a superuser
    /// made, so each <c>ALTER ROLE ... PASSWORD</c> line failed, the server wrote the failed statement with its password to
    /// its log, no password changed, and psql exited 0. The guard now stops the run first: exit 3, the roles and the GRANT
    /// statements named in the message, no password sent and none in the server log. The statements the message prints
    /// (run by a superuser) let the same run through, and it changes the passwords. An owner that re-runs the script over
    /// roles it created itself holds ADMIN OPTION on them and is not stopped.
    /// </summary>
    [Fact]
    public async Task ANonSuperuserOwner_OverRolesASuperuserMade_StopsAtTheGuard_LogsNoPassword_AndPassesWithAdminOption_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-admin-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await BootMigratedAsync(cluster, ct);
            Assert.SkipUnless(await OwnerScalarAsync<int>(owner, "SELECT current_setting('server_version_num')::int", ct) >= 160000,
                "A CREATEROLE login holds ADMIN OPTION only on the roles it creates, and needs it to change another role, from PostgreSQL 16.");
            await ExecAsync(owner, "ALTER SYSTEM SET log_min_error_statement = 'error'", ct);
            await ExecAsync(owner, "SELECT pg_reload_conf()", ct);
            const string HashSql = "SELECT coalesce(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";

            /* 1. A superuser's first run makes the roles, and the store then belongs to the non-superuser owner. */
            var first = new[] { "AdminPwNoAdminR1a", "ViewerPwNoAdminR1a", "McpPwNoAdminR1a" };
            var superuserRun = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, first, ct);
            Assert.True(superuserRun.ExitCode == 0, $"psql exited {superuserRun.ExitCode} for the superuser's first run.{Environment.NewLine}{superuserRun.Error}");
            var firstHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            Assert.NotEqual(string.Empty, firstHash);
            var byo = await MakeNonSuperuserOwnerAsync(owner, ct);
            await ExecAsync(owner, "ALTER ROLE byo SET pg_stat_statements.track_utility = off", ct);
            Assert.False(await OwnerScalarAsync<bool>(owner,
                "SELECT pg_catalog.pg_has_role('byo', 'viewer', 'MEMBER WITH ADMIN OPTION')", ct),
                "the owner already holds ADMIN OPTION on a role a superuser made, so the scenario proves nothing.");

            /* 2. The owner's run with new passwords stops at the guard, sends no password and logs none. */
            var second = new[] { "AdminPwNoAdminR1b", "ViewerPwNoAdminR1b", "McpPwNoAdminR1b" };
            var stopped = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, second, ct);
            Assert.True(stopped.ExitCode == 3, $"psql exited {stopped.ExitCode}, not 3: the owner's run got past the guard.{Environment.NewLine}{stopped.Error}");
            Assert.Contains("does not hold ADMIN OPTION on these roles: admin, mcp, viewer", stopped.Error, StringComparison.Ordinal);
            Assert.DoesNotContain("permission denied to alter role", stopped.Error, StringComparison.Ordinal);
            Assert.Equal(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", first[1]), ct));

            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(owner, "SELECT 'LogControlNoAdminR1' FROM no_such_table_r1", ct));
            var log = await WaitForServerLogAsync(dataDirectory, new[] { "LogControlNoAdminR1", "does not hold ADMIN OPTION on these roles" }, ct);
            foreach (var password in second)
            {
                Assert.DoesNotContain(password, log, StringComparison.Ordinal);
            }

            /* 3. The statements the message prints, run by a superuser, are the remedy. */
            var grants = System.Text.RegularExpressions.Regex.Match(stopped.Error, @"run this script again: (?<sql>GRANT [^\r\n]*)");
            Assert.True(grants.Success, $"the stop does not print the GRANT statements.{Environment.NewLine}{stopped.Error}");
            Assert.Contains("GRANT viewer TO byo WITH ADMIN OPTION;", grants.Groups["sql"].Value, StringComparison.Ordinal);
            await ExecAsync(owner, grants.Groups["sql"].Value, ct);
            var granted = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, second, ct);
            Assert.True(granted.ExitCode == 0, $"psql exited {granted.ExitCode} after the superuser granted ADMIN OPTION.{Environment.NewLine}{granted.Error}");
            Assert.NotEqual(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", second[1]), ct));
            await Assert.ThrowsAsync<PostgresException>(() => CurrentUserAsync(Login(owner, "viewer", first[1]), ct));

            /* 4. Roles the owner made itself: it holds ADMIN OPTION on them, so its re-run is not stopped and rotates them. */
            await ExecAsync(owner, "DROP OWNED BY admin, viewer, web, mcp CASCADE; DROP ROLE admin, viewer, web, mcp;", ct);
            var third = new[] { "AdminPwNoAdminR1c", "ViewerPwNoAdminR1c", "McpPwNoAdminR1c" };
            var created = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, third, ct);
            Assert.True(created.ExitCode == 0, $"psql exited {created.ExitCode} for the owner's own first run.{Environment.NewLine}{created.Error}");
            var thirdHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            Assert.NotEqual(string.Empty, thirdHash);
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('byo', 'viewer', 'MEMBER WITH ADMIN OPTION')", ct),
                "the owner does not hold ADMIN OPTION on the role it created.");
            var fourth = new[] { "AdminPwNoAdminR1d", "ViewerPwNoAdminR1d", "McpPwNoAdminR1d" };
            var rerun = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, fourth, ct);
            Assert.True(rerun.ExitCode == 0, $"the owner's re-run over roles it created was stopped (exit {rerun.ExitCode}).{Environment.NewLine}{rerun.Error}");
            Assert.DoesNotContain("ADMIN OPTION on these roles", rerun.Error, StringComparison.Ordinal);
            Assert.NotEqual(thirdHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", fourth[1]), ct));
            Assert.Equal("mcp", await CurrentUserAsync(Login(owner, "mcp", fourth[2]), ct));
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }
}
