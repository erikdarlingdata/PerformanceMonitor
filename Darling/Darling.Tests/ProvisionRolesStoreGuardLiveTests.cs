/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xunit;
using static Darling.Tests.ComposeStoreRolesLiveTests;

namespace Darling.Tests;

/// <summary>
/// #10737: <c>tools/provision-roles.sql</c> run, with psql, against a database the service has never started on (no
/// <c>config</c> or <c>collect</c> schema). It must stop at one guard with one error and a non-zero exit, and change
/// nothing. Before the guard the four logins were created, about 200 grants then failed, and psql exited 0, which a
/// script or a pipeline reads as success. The other psql runs of the script are in
/// <see cref="ComposeStoreRolesScriptLiveTests"/>, which boots its own cluster per test. This one runs on a scratch
/// database of the shared rig, with <c>emptyStore: true</c> so that no migration has made the two schemas.
///
/// <para><b>#1776 own-store</b>: the scratch database is this test's own. The fixed-name <c>admin</c>, <c>viewer</c>,
/// <c>web</c> and <c>mcp</c> roles are cluster-wide, so the class is in the <c>pg-cluster-roles</c> collection and the
/// test skips when any of them already exists.</para>
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class ProvisionRolesStoreGuardLiveTests
{
    private static readonly string[] FixedRoles = ["admin", "viewer", "web", "mcp"];

    [Fact]
    public async Task TheScript_RunByPsqlOnAnUnstartedStore_StopsWithOneError_AndCreatesNoLogin()
    {
        var runtimeRoot = RequireRuntime();
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres (+TimescaleDB) connection string, owner/superuser, to run the roles script guard test.");
        var ct = TestContext.Current.CancellationToken;
        var directory = Directory.CreateTempSubdirectory("darling-10737-guard-");
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            foreach (var role in FixedRoles)
            {
                Assert.SkipWhen(await RoleExistsAsync(scratch.ConnectionString, role, ct),
                    $"A cluster-wide {role} role already exists on this rig; the script would refuse it.");
            }

            Assert.False(
                await OwnerScalarAsync<bool>(scratch.ConnectionString, "SELECT to_regnamespace('config') IS NOT NULL OR to_regnamespace('collect') IS NOT NULL", ct),
                "the scratch database already has a store schema, so the test would not reach the guard.");

            var run = await RunFilledScriptAsync(
                runtimeRoot, directory.FullName, scratch.ConnectionString, database: null, ["GuardA10737", "GuardV10737", "GuardM10737"], ct);

            Assert.True(run.ExitCode == 3, $"psql exited {run.ExitCode}, not 3.{Environment.NewLine}{run.Error}");
            Assert.Contains(
                "Start the service once so that it creates the store, then run this script again. Nothing was changed.",
                run.Error, StringComparison.Ordinal);
            var errors = run.Error.Split('\n').Count(line => line.Contains("ERROR:", StringComparison.Ordinal));
            Assert.True(errors == 1, $"the run printed {errors} errors, not one.{Environment.NewLine}{run.Error}");
            foreach (var role in FixedRoles)
            {
                Assert.False(await RoleExistsAsync(scratch.ConnectionString, role, ct), $"the guard let the script create the {role} login.");
            }

            bodySucceeded = true;
        }
        finally
        {
            try
            {
                await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
                    await new LiveCleanupBatch(cleanup).RemoveRolesAsync(FixedRoles, "_guard10737", cleanupCt));
            }
            finally
            {
                directory.Delete(recursive: true);
            }
        }
    }
}
