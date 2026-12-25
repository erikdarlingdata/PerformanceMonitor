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
/// <see cref="ComposeStoreRolesLiveTests"/>, continued: the roles script guard against a runner that cannot change the roles, and the server log it leaves. Its helpers stay on that class.
///
/// <para>#10584: these tests were one class with the rest of <see cref="ComposeStoreRolesLiveTests"/>, and a class runs
/// whole on one CI test leg. Split by test, the packer spreads the parts over legs. Each test keeps its own cluster, since it
/// changes roles, grants and server settings that the next test must not see. It starts from a copy of the class's
/// <see cref="PreparedCluster"/>, which is initialized and migrated once.</para>
///
/// <para><b>#1776 own-store</b>: each test boots its own cluster, so neither races the shared store. In the
/// <c>darling-config-env</c> collection for the same reason as <see cref="ComposeStoreRolesLiveTests"/>: every test
/// here publishes the process-wide compose-store verdict.</para>
/// </summary>
[Collection("darling-config-env")]
public sealed class ComposeStoreRolesRunnerLiveTests(PreparedCluster prepared) : IClassFixture<PreparedCluster>
{
    /// <summary>
    /// From PostgreSQL 16 a revoke removes only the membership row recorded with the grantor it names, and warns, without an
    /// error, when it finds none. The owner holds ADMIN OPTION on a role it created, but a membership in that role that a
    /// superuser granted is recorded with the superuser as grantor, so a plain revoke by the owner left it in place and a
    /// role that reads every table survived the run. The guard now also asks that the owner can act as the recorded grantor.
    /// (1) The owner cannot: exit 3 at the guard, no password sent, the membership still there. (2) The owner can (it is a
    /// member of the grantor): the run revokes the membership GRANTED BY that grantor, and the roles keep none.
    /// </summary>
    [Fact]
    public async Task ARunnerWithAdminOption_ButNotTheRecordedGrantor_StopsAtTheGuard_AndRevokesOnceItCanActAsTheGrantor_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-grantor-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            Assert.SkipUnless(await OwnerScalarAsync<int>(owner, "SELECT current_setting('server_version_num')::int", ct) >= 160000,
                "Before PostgreSQL 16 a revoke ignores the grantor, so a membership cannot outlast it.");
            const string HashSql = "SELECT coalesce(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";
            const string MembershipSql = "SELECT count(*) FROM pg_catalog.pg_auth_members AS a JOIN pg_catalog.pg_roles m ON m.oid = a.member WHERE m.rolname IN ('admin', 'viewer', 'mcp')";

            /* 1. The owner makes the three roles (so it holds ADMIN OPTION on them) and a role of its own, G. A superuser
                  then puts G in pg_read_all_data and viewer in G: both rows are recorded with the superuser as grantor. */
            var byo = await MakeNonSuperuserOwnerAsync(owner, ct);
            await ExecAsync(owner, "ALTER ROLE byo SET pg_stat_statements.track_utility = off", ct);
            var first = new[] { "AdminPwGrantorR2a", "ViewerPwGrantorR2a", "McpPwGrantorR2a" };
            var created = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, first, ct);
            Assert.True(created.ExitCode == 0, $"psql exited {created.ExitCode} for the owner's first run.{Environment.NewLine}{created.Error}");
            var firstHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            await ExecAsync(byo, "CREATE ROLE g_grantor_r2 NOLOGIN", ct);
            await ExecAsync(owner, "GRANT pg_read_all_data TO g_grantor_r2; GRANT g_grantor_r2 TO viewer;", ct);
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('byo', 'g_grantor_r2', 'MEMBER WITH ADMIN OPTION')", ct),
                "the owner does not hold ADMIN OPTION on the role it created, so the scenario proves nothing.");
            Assert.Equal("darling", await OwnerScalarAsync<string>(owner,
                "SELECT b.rolname FROM pg_catalog.pg_auth_members a JOIN pg_catalog.pg_roles g ON g.oid = a.roleid JOIN pg_catalog.pg_roles m ON m.oid = a.member JOIN pg_catalog.pg_roles b ON b.oid = a.grantor WHERE g.rolname = 'g_grantor_r2' AND m.rolname = 'viewer'", ct));
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('byo', 'darling', 'USAGE')", ct));
            Assert.True(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('viewer', 'pg_read_all_data', 'MEMBER')", ct));

            /* 2. The owner cannot act as the grantor: the run stops at the guard, sends no password, and the membership stays. */
            var second = new[] { "AdminPwGrantorR2b", "ViewerPwGrantorR2b", "McpPwGrantorR2b" };
            var stopped = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, second, ct);
            Assert.True(stopped.ExitCode == 3, $"psql exited {stopped.ExitCode}, not 3: the run got past a membership it cannot revoke.{Environment.NewLine}{stopped.Error}");
            Assert.Contains("These roles are members of roles whose privileges outrank the grants below: viewer in g_grantor_r2", stopped.Error, StringComparison.Ordinal);
            Assert.Equal(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", first[1]), ct));
            Assert.Equal(1L, await OwnerScalarAsync<long>(owner, MembershipSql, ct));

            /* 3. Once the owner can act as the grantor, the guard passes, the revoke names the grantor, and no membership is left. */
            await ExecAsync(owner, "GRANT darling TO byo", ct);
            var third = new[] { "AdminPwGrantorR2c", "ViewerPwGrantorR2c", "McpPwGrantorR2c" };
            var revoked = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, third, ct);
            Assert.True(revoked.ExitCode == 0, $"psql exited {revoked.ExitCode} for an owner that can act as the grantor.{Environment.NewLine}{revoked.Error}");
            Assert.NotEqual(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Equal(0L, await OwnerScalarAsync<long>(owner, MembershipSql, ct));
            Assert.False(await OwnerScalarAsync<bool>(owner, "SELECT pg_catalog.pg_has_role('viewer', 'pg_read_all_data', 'MEMBER')", ct));
            Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", third[1]), ct));
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// #9894: the exposure probe (<see cref="DarlingStoreLogins.ProbeSurfaceLoginAsync"/>) and <c>tools/provision-roles.sql</c> both refuse a login
    /// that holds a role outranking the surface's grants, and the two lists must not drift. For every predefined role the server has, and for
    /// each kind the script's guard names that a login can join (a BYPASSRLS role, a superuser role and the database owner), the <c>viewer</c> login is put in
    /// the role, then the probe is asked about that login and the script is run by an owner that cannot revoke the membership. The script stops at its
    /// guard (exit 3) exactly where the probe says privileged, and the two agree on a harmless role too (<c>pg_monitor</c>, a plain role): both pass.
    /// Starting from the probe's own list, each name on it must also be one the script stops for, so a role added to one list only fails here.
    /// </summary>
    [Fact]
    public async Task TheLoginProbeAndTheRolesScript_RefuseTheSameMemberships_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-drift-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            Assert.SkipUnless(await OwnerScalarAsync<int>(owner, "SELECT current_setting('server_version_num')::int", ct) >= 160000,
                "The script's guard stops a membership the owner cannot revoke from PostgreSQL 16, where ADMIN OPTION decides it.");
            var database = new NpgsqlConnectionStringBuilder(owner).Database!;

            var byo = await MakeNonSuperuserOwnerAsync(owner, ct);
            await ExecAsync(owner, "ALTER ROLE byo SET pg_stat_statements.track_utility = off", ct);
            var viewerPassword = "ViewerPwDriftR4a";
            var created = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, ["AdminPwDriftR4a", viewerPassword, "McpPwDriftR4a"], ct);
            Assert.True(created.ExitCode == 0, $"psql exited {created.ExitCode} for the owner's first run.{Environment.NewLine}{created.Error}");
            await ExecAsync(owner,
                "CREATE ROLE g_drift_bypassrls NOLOGIN BYPASSRLS; CREATE ROLE g_drift_super NOLOGIN SUPERUSER;"
                + " CREATE ROLE g_drift_dbowner NOLOGIN; CREATE ROLE g_drift_plain NOLOGIN;", ct);

            var predefined = new List<string>();
            await using (var connection = await OpenAsync(owner, ct))
            await using (var command = new NpgsqlCommand("SELECT rolname FROM pg_catalog.pg_roles WHERE rolname LIKE 'pg\\_%' ORDER BY rolname", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    predefined.Add(reader.GetString(0));
                }
            }

            foreach (var name in DarlingStoreLogins.LoginProbeOutrankingRoles)
            {
                Assert.Contains(name, predefined);
            }

            /* (role the login joins, whether either list should refuse it). The owner itself (byo) is not tried: it created the four roles, so it is a member of each, and a role cannot join one that is its own member.
               The database owner is, as a group role that takes the database over for the case. */
            var cases = predefined
                .Select(name => (Role: name, Outranks: DarlingStoreLogins.LoginProbeOutrankingRoles.Contains(name, StringComparer.Ordinal)))
                .Concat(new (string Role, bool Outranks)[] { ("g_drift_bypassrls", true), ("g_drift_super", true), ("g_drift_dbowner", true), ("g_drift_plain", false) })
                .ToList();

            var run = 0;
            var refusedBoth = new List<string>();
            foreach (var (role, outranks) in cases)
            {
                var isDatabaseOwnerCase = role == "g_drift_dbowner";
                if (isDatabaseOwnerCase)
                {
                    /* byo held CONNECT as the database's owner: the store revokes it from PUBLIC, so it keeps it by a grant once it is not the owner. */
                    await ExecAsync(owner, $"ALTER DATABASE \"{database}\" OWNER TO g_drift_dbowner; GRANT CONNECT ON DATABASE \"{database}\" TO byo", ct);
                }

                try
                {
                    await ExecAsync(owner, $"GRANT \"{role}\" TO viewer", ct);
                }
                catch (PostgresException)
                {
                    /* A role that cannot have explicit members (pg_database_owner) is no membership a login can hold. */
                    continue;
                }

                try
                {
                    Assert.True(await OwnerScalarAsync<bool>(owner, $"SELECT pg_catalog.pg_has_role('viewer', '{role}', 'MEMBER')", ct),
                        $"viewer is not a member of {role}, so the verdicts below prove nothing.");

                    var probe = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
                        DarlingStoreLogins.Surface.Web,
                        new PostgresConfig { WebConnectionString = Login(owner, "viewer", viewerPassword) }, ct);
                    Assert.NotEqual(DarlingStoreLogins.LoginProbeVerdict.Failed, probe.Verdict);
                    var probeRefuses = probe.Verdict == DarlingStoreLogins.LoginProbeVerdict.Privileged;

                    run++;
                    var passwords = new[] { $"AdminPwDriftR4_{run}", $"ViewerPwDriftR4_{run}", $"McpPwDriftR4_{run}" };
                    var script = await RunFilledScriptAsync(runtimeRoot, root.FullName, byo, null, passwords, ct);
                    Assert.True(script.ExitCode is 0 or 3, $"psql exited {script.ExitCode} for a membership in {role}.{Environment.NewLine}{script.Error}");
                    var scriptStops = script.ExitCode == 3;
                    if (scriptStops)
                    {
                        Assert.Contains("These roles are members of roles whose privileges outrank the grants below", script.Error, StringComparison.Ordinal);
                    }
                    else
                    {
                        viewerPassword = passwords[1];
                    }

                    Assert.True(scriptStops == probeRefuses,
                        $"The probe says {(probeRefuses ? "refuse" : "pass")} and provision-roles.sql says {(scriptStops ? "stop" : "go on")} for a login in {role}.");
                    Assert.True(scriptStops == outranks, $"A login in {role} should {(outranks ? "be refused" : "pass")} in both, and the script {(scriptStops ? "stops" : "goes on")}.");
                    if (scriptStops)
                    {
                        refusedBoth.Add(role);
                    }
                }
                finally
                {
                    await ExecAsync(owner, $"REVOKE \"{role}\" FROM viewer", ct);
                    if (isDatabaseOwnerCase)
                    {
                        await ExecAsync(owner, $"ALTER DATABASE \"{database}\" OWNER TO byo", ct);
                    }
                }
            }

            foreach (var name in DarlingStoreLogins.LoginProbeOutrankingRoles)
            {
                Assert.Contains(name, refusedBoth);
            }

            Assert.Contains("g_drift_bypassrls", refusedBoth);
            Assert.Contains("g_drift_super", refusedBoth);
            Assert.Contains("g_drift_dbowner", refusedBoth);
            Assert.DoesNotContain("g_drift_plain", refusedBoth);
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// The other reasons a role that is not a superuser cannot change the roles, on any PostgreSQL version: it has no
    /// <c>CREATEROLE</c>, or one of the three roles is a superuser. Each used to fail at the <c>ALTER ROLE ... PASSWORD</c>
    /// lines and write the passwords to the server log while psql exited 0. Each now stops at the guard (exit 3), changes
    /// nothing and logs no password. Before PostgreSQL 16 a role that has REPLICATION stops the run the same way.
    /// </summary>
    [Fact]
    public async Task ARunnerThatCannotChangeTheRoles_StopsAtTheGuard_AndLogsNoPassword_ForEachReason_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-cannot-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            var version = await OwnerScalarAsync<int>(owner, "SELECT current_setting('server_version_num')::int", ct);
            await ExecAsync(owner, "ALTER SYSTEM SET log_min_error_statement = 'error'", ct);
            await ExecAsync(owner, "SELECT pg_reload_conf()", ct);
            const string HashSql = "SELECT coalesce(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";

            var first = new[] { "AdminPwCannotR1a", "ViewerPwCannotR1a", "McpPwCannotR1a" };
            var superuserRun = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, first, ct);
            Assert.True(superuserRun.ExitCode == 0, $"psql exited {superuserRun.ExitCode} for the superuser's first run.{Environment.NewLine}{superuserRun.Error}");
            var firstHash = await OwnerScalarAsync<string>(owner, HashSql, ct);
            var byo = await MakeNonSuperuserOwnerAsync(owner, ct);
            var database = new NpgsqlConnectionStringBuilder(owner).Database!;
            await ExecAsync(owner,
                "ALTER ROLE byo SET pg_stat_statements.track_utility = off;"
                + " CREATE ROLE plain_r1 LOGIN NOSUPERUSER PASSWORD 'PlainPwR1';"
                + " ALTER ROLE plain_r1 SET pg_stat_statements.track_utility = off;"
                + $" GRANT CONNECT ON DATABASE \"{database}\" TO plain_r1;", ct);
            var plain = Login(owner, "plain_r1", "PlainPwR1");
            var passwords = new List<string>();

            async Task AssertStopAsync(string login, string reason, string expected, string tag)
            {
                var words = new[] { $"AdminPw{tag}R1", $"ViewerPw{tag}R1", $"McpPw{tag}R1" };
                passwords.AddRange(words);
                var run = await RunFilledScriptAsync(runtimeRoot, root.FullName, login, null, words, ct);
                Assert.True(run.ExitCode == 3, $"psql exited {run.ExitCode}, not 3, for {reason}.{Environment.NewLine}{run.Error}");
                Assert.Contains(expected, run.Error, StringComparison.Ordinal);
                Assert.DoesNotContain("permission denied to alter role", run.Error, StringComparison.Ordinal);
                Assert.Equal(firstHash, await OwnerScalarAsync<string>(owner, HashSql, ct));
            }

            /* 1. No CREATEROLE. (Held over roles the owner has no ADMIN OPTION on, so no other check answers first.) */
            await AssertStopAsync(plain, "a role without CREATEROLE",
                "is not a superuser and does not have CREATEROLE", "NoCreate");

            /* 2. A role that is a superuser. The owner has CREATEROLE, so the superuser check is the one that stops it. */
            await ExecAsync(owner, "ALTER ROLE viewer SUPERUSER", ct);
            await AssertStopAsync(byo, "a role that is a superuser", "These roles are superusers: viewer", "Super");
            await ExecAsync(owner, "ALTER ROLE viewer NOSUPERUSER", ct);

            /* 3. Before PostgreSQL 16, a role that has REPLICATION. From 16 the owner may change it (with ADMIN OPTION). */
            if (version < 160000)
            {
                await ExecAsync(owner, "ALTER ROLE mcp REPLICATION", ct);
                await AssertStopAsync(byo, "a role that has REPLICATION before PostgreSQL 16", "These roles have the REPLICATION attribute: mcp", "Repl");
                await ExecAsync(owner, "ALTER ROLE mcp NOREPLICATION", ct);
            }

            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(owner, "SELECT 'LogControlCannotR1' FROM no_such_table_r1", ct));
            var log = await WaitForServerLogAsync(dataDirectory,
                new[] { "LogControlCannotR1", "is not a superuser and does not have CREATEROLE", "These roles are superusers: viewer" }, ct);
            foreach (var password in passwords)
            {
                Assert.DoesNotContain(password, log, StringComparison.Ordinal);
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
    /// A password literal reaches the server log on a run that succeeds, too, when a logging setting records statement text.
    /// For a superuser, step 0 turns each of them off for the session, so the log holds no password. Each setting is put on the
    /// login as its default, so it applies from the session's start (no reload to wait for). The control for each is a
    /// statement from a session of its own that the same setting logs, with its literal: it shows the log would have held a
    /// password too.
    /// </summary>
    [Fact]
    public async Task ASuperuserRun_WithStatementLoggingOn_LeavesNoPasswordInTheServerLog_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-logging-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            var superuser = new NpgsqlConnectionStringBuilder(owner).Username!;
            var login = $"\"{superuser.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

            var phases = new[]
            {
                (Tag: "Ddl", Settings: "SET log_statement = 'ddl'", Control: "CREATE ROLE control_ddl_r1 NOLOGIN PASSWORD 'LogControlDdlR1'", Logged: "LogControlDdlR1"),
                (Tag: "Dur", Settings: "SET log_min_duration_statement = 0", Control: "SELECT 'LogControlDurR1'", Logged: "LogControlDurR1"),
                (Tag: "Smp", Settings: "SET log_min_duration_sample = 0", Control: "SELECT 'LogControlSmpR1'", Logged: "LogControlSmpR1"),
                (Tag: "Trn", Settings: "SET log_transaction_sample_rate = 1", Control: "SELECT 'LogControlTrnR1'", Logged: "LogControlTrnR1"),
            };
            var passwords = new List<string>();
            var expected = new List<string>();
            foreach (var phase in phases)
            {
                await ExecAsync(owner, $"ALTER ROLE {login} RESET ALL", ct);
                await ExecAsync(owner, $"ALTER ROLE {login} {phase.Settings}", ct);
                if (phase.Tag == "Smp")
                {
                    await ExecAsync(owner, $"ALTER ROLE {login} SET log_statement_sample_rate = 1", ct);
                }

                var controlPath = Path.Combine(root.FullName, $"control-{phase.Tag}.sql");
                File.WriteAllText(controlPath, phase.Control + ";" + Environment.NewLine);
                var control = await RunPsqlScriptAsync(runtimeRoot, owner, null, controlPath, ct);
                Assert.True(control.ExitCode == 0, $"the {phase.Tag} control statement failed.{Environment.NewLine}{control.Error}");
                expected.Add(phase.Logged);

                var words = new[] { $"AdminPwLog{phase.Tag}R1", $"ViewerPwLog{phase.Tag}R1", $"McpPwLog{phase.Tag}R1" };
                passwords.AddRange(words);
                var run = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, words, ct);
                Assert.True(run.ExitCode == 0, $"psql exited {run.ExitCode} in the {phase.Tag} run.{Environment.NewLine}{run.Error}");
                Assert.Equal("viewer", await CurrentUserAsync(Login(owner, "viewer", words[1]), ct));
                await ExecAsync(owner, $"ALTER ROLE {login} RESET ALL", ct);
            }

            var log = await WaitForServerLogAsync(dataDirectory, expected.ToArray(), ct);
            foreach (var password in passwords)
            {
                Assert.DoesNotContain(password, log, StringComparison.Ordinal);
            }
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }
}
