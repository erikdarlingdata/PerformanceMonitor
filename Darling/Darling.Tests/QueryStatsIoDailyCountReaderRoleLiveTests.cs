/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database. The fixed admin/viewer/web/mcp roles are why the class sits in the pg-cluster-roles collection. */

/// <summary>
/// #11387: the Daily Summary read renders the effective boundary from <c>timescaledb_information.jobs</c> and <c>continuous_aggregates</c>, and it runs as the
/// <c>mcp</c> and <c>viewer</c> roles. Both roles are provisioned as the managed store provisions them (<c>BuildProvisioningSql</c>), the policy is widened, and the
/// read runs on each role's own connection in both tiers: a role that could not read the job metadata would fail the statement or read the fixed boundary's
/// stored count.
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class QueryStatsIoDailyCountReaderRoleLiveTests
{
    private static readonly string[] s_cleanupRoles = ["admin", "viewer", "web", "mcp"];

    [Fact]
    public Task TheDailyRead_RunsAsTheMcpAndViewerRoles_AndTakesTheWidenedPoliciesBoundary() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await using (var exist = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('admin', 'viewer', 'web', 'mcp'))", connection))
            {
                Assert.SkipWhen(Equals(await exist.ExecuteScalarAsync(ct), true),
                    "A cluster-wide admin/viewer/web/mcp role already exists on this cluster; the grants would adopt it.");
            }

            var ownerRole = new NpgsqlConnectionStringBuilder(connection.ConnectionString).Username ?? "darling";
            await DarlingMcpTestData.ExecAsync(connection, ct, DarlingManagedRoles.BuildProvisioningSql(
                ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp,
                15, PasswordReassert.All, ProvisioningTarget.ComposeStore(ownerRole, scratch.DatabaseName)));

            var wrongDay = await QueryStatsIoDailyCountBoundaryLiveTests.SeedWidenedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            foreach (var (role, password) in new[] { ("mcp", ProvisioningTestSecrets.McpPassword), ("viewer", ProvisioningTestSecrets.ViewerPassword) })
            {
                var roleString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = role, Password = password, Pooling = false }.ConnectionString;
                await using var roleSource = NpgsqlDataSource.Create(roleString);
                await using var asRole = await roleSource.OpenConnectionAsync(ct);
                Assert.Equal(role, await CurrentUserAsync(asRole, ct));

                foreach (var tier in new[] { RetentionTier.Hourly, RetentionTier.Daily })
                {
                    try
                    {
                        await QueryStatsIoDailyCountBoundaryLiveTests.AssertWrongDayReadsLiveAsync(connection, source, asRole, tier, today, wrongDay, ct);
                    }
                    catch (PostgresException ex)
                    {
                        Assert.Fail($"{role} role, {tier} tier: the read failed with SQLSTATE {ex.SqlState}: {ex.MessageText}");
                    }
                }
            }
        },
        async (cleanup, cleanupCt) => await new LiveCleanupBatch(cleanup).RemoveRolesAsync(s_cleanupRoles, "qsiodcrole", cleanupCt));

    private static async Task<string> CurrentUserAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT current_user", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }
}
