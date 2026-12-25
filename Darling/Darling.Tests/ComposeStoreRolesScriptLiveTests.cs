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
/// <see cref="ComposeStoreRolesLiveTests"/>, continued: the bring-your-own <c>provision-roles.sql</c> run by psql. Its helpers stay on that class.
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
public sealed class ComposeStoreRolesScriptLiveTests(PreparedCluster prepared) : IClassFixture<PreparedCluster>
{
    [Fact]
    public async Task TheBringYourOwnScript_GivesTheSettingsLoginsExactlyTheManagedGrants_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-3914-byo-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);

            /* The shipped script, as an operator runs it, with the three placeholders filled in. Npgsql sends text to
               the server and does not understand psql's meta-commands (the \set lines that save, set and restore
               ON_ERROR_STOP around the role-collision guard, #4746), so those lines are dropped and nothing else is. */
            var script = WithoutPsqlMetaCommands(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "provision-roles.sql")))
                .Replace("CHANGE_ME_ADMIN_PASSWORD", "ScriptAdmin3914", StringComparison.Ordinal)
                .Replace("CHANGE_ME_VIEWER_PASSWORD", "ScriptViewer3914", StringComparison.Ordinal)
                .Replace("CHANGE_ME_MCP_PASSWORD", "ScriptMcp3914", StringComparison.Ordinal)
                .Replace("CHANGE_ME_WEB_PASSWORD", "ScriptWeb6991", StringComparison.Ordinal);
            await ExecAsync(owner, script, ct);

            /* The two settings through the host's own entry: a literal for the web dashboard, a file: reference for
               the MCP server, resolved when the host starts. Not in a container, so no verdict is consulted. */
            var mcpLoginFile = Path.Combine(root.FullName, "mcp-login");
            File.WriteAllText(mcpLoginFile, Login(owner, "mcp", "ScriptMcp3914") + "\n");
            var postgres = new PostgresConfig
            {
                ConnectionString = owner,
                WebConnectionString = Login(owner, "web", "ScriptWeb6991"),
                McpConnectionString = "file:" + mcpLoginFile,
            };

            var webLogin = await DarlingStoreLogins.ResolveUnmanagedAsync(DarlingStoreLogins.Surface.Web, postgres, NullLogger.Instance, ct);
            var mcpLogin = await DarlingStoreLogins.ResolveUnmanagedAsync(DarlingStoreLogins.Surface.Mcp, postgres, NullLogger.Instance, ct);
            await AssertLeastPrivilegeAsync(webLogin!, "web", ct);
            await AssertLeastPrivilegeAsync(mcpLogin!, "mcp", ct);

            /* Unset: the owner. An unreadable reference: the surface stays down, never the owner in its place. */
            Assert.Equal(owner, await DarlingStoreLogins.ResolveUnmanagedAsync(
                DarlingStoreLogins.Surface.Web, new PostgresConfig { ConnectionString = owner }, NullLogger.Instance, ct));
            var refused = new CapturingTestLogger();
            Assert.Null(await DarlingStoreLogins.ResolveUnmanagedAsync(
                DarlingStoreLogins.Surface.Mcp,
                new PostgresConfig { ConnectionString = owner, McpConnectionString = "file:" + Path.Combine(root.FullName, "missing") },
                refused, ct));
            Assert.Contains("postgres.mcpConnectionString", refused.Joined, StringComparison.Ordinal);

            /* The script IS the managed grant set: managed provisioning over the script's roles (same marker, so it
               adopts them) re-keys their passwords and changes no privilege, default privilege or role setting. The
               #3334 resolve function's EXECUTE is a function privilege, outside every snapshot below. */
            var before = await PrivilegeSnapshotAsync(owner, ct);
            await using (var ownerSource = NpgsqlDataSource.Create(owner))
            {
                await DarlingManagedRoles.EnsureProvisionedAsync(ownerSource, dataDirectory, NullLogger.Instance, ct);
            }

            var after = await PrivilegeSnapshotAsync(owner, ct);
            Assert.NotEmpty(before);
            Assert.True(
                before.SetEquals(after),
                $"managed provisioning changed what the script granted. Added: [{string.Join("; ", after.Except(before).Order())}]. "
                + $"Removed: [{string.Join("; ", before.Except(after).Order())}].");

            /* One thing managed adds that the script leaves to the operator: CONNECT on the maintenance databases. Large
               objects and TEMP are per database, so a login that can open postgres or template1 still has them there. */
            await using (var check = await OpenAsync(owner, ct))
            {
                foreach (var role in new[] { "admin", "viewer", "web", "mcp" })
                {
                    foreach (var database in new[] { "postgres", "template1" })
                    {
                        Assert.False(
                            await ScalarAsync<bool>(check, $"SELECT pg_catalog.has_database_privilege('{role}', '{database}', 'CONNECT')", ct),
                            $"{role} can still connect to {database} after managed provisioning.");
                    }
                }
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
    /// #4746 through psql itself. The Npgsql script test above drops the script's <c>\set</c> lines and would stop at
    /// the guard's <c>RAISE</c> without them, so it cannot tell whether the lines that make psql stop are there. This
    /// runs the shipped script with the runtime's own psql against a cluster that already has a <c>viewer</c> login the
    /// script did not create (no <c>darling-managed</c> marker). psql must exit 3, the guard's <c>DO</c> block must have
    /// left nothing behind (no <c>admin</c> role, which it would have created before it reached <c>viewer</c>), and
    /// <c>viewer</c>'s password hash must be the one it had: the <c>ALTER ROLE ... PASSWORD</c> lines after the guard
    /// never ran.
    /// </summary>
    [Fact]
    public async Task TheBringYourOwnScript_RunByPsql_StopsAtAnUnmarkedRole_AndChangesNothing_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-4746-psql-guard-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);

            await ExecAsync(owner, "CREATE ROLE viewer LOGIN NOSUPERUSER PASSWORD 'PlantedViewer4746'", ct);
            const string HashSql = "SELECT rolpassword FROM pg_catalog.pg_authid WHERE rolname = 'viewer'";
            var before = await OwnerScalarAsync<string>(owner, HashSql, ct);
            Assert.False(string.IsNullOrEmpty(before));
            Assert.Null(await RoleMarkerAsync(owner, "viewer", ct));

            var run = await RunPsqlScriptAsync(runtimeRoot, owner, database: null, ShippedScriptPath(), ct);

            Assert.True(run.ExitCode == 3,
                $"psql exited {run.ExitCode}, not 3: the script did not stop at the unmarked viewer role.{Environment.NewLine}{run.Error}");
            Assert.Contains("Role \"viewer\" already exists and was not created by Darling", run.Error, StringComparison.Ordinal);
            Assert.False(await RoleExistsAsync(owner, "admin", ct), "the guard's DO block left the admin role behind.");
            Assert.False(await RoleExistsAsync(owner, "mcp", ct), "the script created the mcp role after the guard refused viewer.");
            Assert.Equal(before, await OwnerScalarAsync<string>(owner, HashSql, ct));
            Assert.Null(await RoleMarkerAsync(owner, "viewer", ct));
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// A password placeholder left unchanged stops the script before any password is set, whichever of the four it is,
    /// and the stop holds under psql (exit 3) and under the runner these tests use (the meta-command lines dropped, so
    /// the check is plain SQL). The case that matters: a routine written before the web role existed fills in the admin,
    /// viewer and mcp placeholders only, which used to leave <c>web</c> with the placeholder text as its password. After
    /// the stops no role holds a password; with all four filled in the script runs and <c>web</c> logs in.
    /// </summary>
    [Fact]
    public async Task TheBringYourOwnScript_StopsBeforeAnyPassword_WhileAPasswordPlaceholderIsUnchanged_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-6991-placeholder-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            const string PasswordCountSql =
                "SELECT count(*) FROM pg_catalog.pg_authid WHERE rolname IN ('admin', 'viewer', 'web', 'mcp') AND rolpassword IS NOT NULL";

            /* The old routine: three placeholders replaced, the web one left, by psql. */
            var oldRoutine = File.ReadAllText(ShippedScriptPath())
                .Replace("CHANGE_ME_ADMIN_PASSWORD", "OldAdmin6991", StringComparison.Ordinal)
                .Replace("CHANGE_ME_VIEWER_PASSWORD", "OldViewer6991", StringComparison.Ordinal)
                .Replace("CHANGE_ME_MCP_PASSWORD", "OldMcp6991", StringComparison.Ordinal);
            var oldPath = Path.Combine(root.FullName, "old-routine.sql");
            File.WriteAllText(oldPath, oldRoutine);
            var run = await RunPsqlScriptAsync(runtimeRoot, owner, database: null, oldPath, ct);
            Assert.True(run.ExitCode == 3, $"psql exited {run.ExitCode}, not 3.{Environment.NewLine}{run.Error}");
            Assert.Contains("The password for role web is still the CHANGE_ME placeholder", run.Error, StringComparison.Ordinal);
            Assert.Equal(0L, await OwnerScalarAsync<long>(owner, PasswordCountSql, ct));

            /* Each of the four, under the runner the other tests use. */
            foreach (var unchanged in new[] { "admin", "viewer", "web", "mcp" })
            {
                var text = WithoutPsqlMetaCommands(File.ReadAllText(ShippedScriptPath()));
                foreach (var role in new[] { "admin", "viewer", "web", "mcp" }.Where(role => role != unchanged))
                {
                    text = text.Replace($"CHANGE_ME_{role.ToUpperInvariant()}_PASSWORD", "Filled6991", StringComparison.Ordinal);
                }

                var error = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(owner, text, ct));
                Assert.Contains($"The password for role {unchanged} is still the CHANGE_ME placeholder", error.MessageText, StringComparison.Ordinal);
                Assert.Equal(0L, await OwnerScalarAsync<long>(owner, PasswordCountSql, ct));
            }

            /* All four filled in: the script runs and web has its password. */
            var filled = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, new[] { "OkAdmin6991", "OkViewer6991", "OkMcp6991" }, ct);
            Assert.True(filled.ExitCode == 0, $"psql exited {filled.ExitCode}, not 0.{Environment.NewLine}{filled.Error}");
            Assert.Equal("web", await CurrentUserAsync(Login(owner, "web", "ScriptWeb6991"), ct));
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// The caller's own <c>ON_ERROR_STOP</c> survives the guard (#4746). Run against the cluster's <c>postgres</c>
    /// database, which has empty config and collect schemas and none of the store's tables, the script's grants fail one after another. Left alone, psql goes on
    /// through them and exits 0. Started with <c>-v ON_ERROR_STOP=1</c>, it must stop at the first one and exit 3:
    /// the guard puts the caller's setting back after it, instead of switching the stop off.
    /// </summary>
    [Fact]
    public async Task TheBringYourOwnScript_RunByPsql_KeepsTheCallersOnErrorStop_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-4746-psql-stop-");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = Path.Combine(root.FullName, "pg") },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);

            /* The two empty schemas get the run past the store guard (#10737), which refuses a database with neither. The
               tables are still missing, so the grants that name one fail as before. */
            await ExecAsync(
                new NpgsqlConnectionStringBuilder(owner) { Database = "postgres" }.ConnectionString,
                "CREATE SCHEMA IF NOT EXISTS config; CREATE SCHEMA IF NOT EXISTS collect", ct);

            var goesOn = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, "postgres", new[] { "OnA6991", "OnV6991", "OnM6991" }, ct);
            Assert.True(goesOn.ExitCode == 0,
                $"psql exited {goesOn.ExitCode} on a run that asked for no stop: the script's own errors are meant to be carried on past.{Environment.NewLine}{goesOn.Error}");
            Assert.Contains("ERROR:", goesOn.Error, StringComparison.Ordinal);
            Assert.True(await RoleExistsAsync(owner, "viewer", ct), "the first run did not get through the guard and create the roles.");

            var stops = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, "postgres", new[] { "StA6991", "StV6991", "StM6991" }, ct, "-v", "ON_ERROR_STOP=1");
            Assert.True(stops.ExitCode == 3,
                $"psql exited {stops.ExitCode}, not 3, with -v ON_ERROR_STOP=1: the script switched the caller's stop off.{Environment.NewLine}{stops.Error}");
        }
        finally
        {
            DarlingStoreLogins.ResetComposeStoreVerdictForTests();
            await cluster.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    /// <summary>
    /// When the guard stops the run, the server logs the failed statement, its whole text (<c>log_min_error_statement</c>
    /// defaults to error). The guard used to create the roles with their password literals, so that line held all three
    /// new passwords, and the documented remedy re-runs with the same ones. Now the guard carries none: the log has the
    /// guard's error and no password. The control below proves this log capture would have shown one: a failing
    /// statement with a literal in it lands in the same files.
    /// </summary>
    [Fact]
    public async Task TheBringYourOwnScript_WhenTheGuardStopsTheRun_LeavesNoPasswordInTheServerLog_Gated()
    {
        var runtimeRoot = RequireRuntime();
        var root = Directory.CreateTempSubdirectory("darling-roles-log-");
        var dataDirectory = Path.Combine(root.FullName, "pg");
        var cluster = new DarlingManagedPostgres(
            new PostgresConfig { Managed = true, Port = DarlingManagedPostgresTests.FindFreeTcpPort(), DataDirectory = dataDirectory },
            NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            var ct = timeout.Token;
            var owner = await prepared.BootMigratedAsync(cluster, runtimeRoot, ct);
            await ExecAsync(owner, "ALTER SYSTEM SET log_min_error_statement = 'error'", ct);
            await ExecAsync(owner, "SELECT pg_reload_conf()", ct);
            await ExecAsync(owner, "CREATE ROLE viewer LOGIN NOSUPERUSER PASSWORD 'PlantedViewerR1'", ct);

            var passwords = new[] { "AdminPwGuardR1x", "ViewerPwGuardR1x", "McpPwGuardR1x" };
            var run = await RunFilledScriptAsync(runtimeRoot, root.FullName, owner, null, passwords, ct);
            Assert.True(run.ExitCode == 3, $"psql exited {run.ExitCode}, not 3.{Environment.NewLine}{run.Error}");
            Assert.Contains("Role \"viewer\" already exists and was not created by Darling", run.Error, StringComparison.Ordinal);

            /* The control: a failing statement with a literal is written to the log with that literal. */
            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(owner, "SELECT 'LogControlR1' FROM no_such_table_r1", ct));
            var log = await WaitForServerLogAsync(dataDirectory, new[] { "LogControlR1", "already exists and was not created by Darling" }, ct);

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
