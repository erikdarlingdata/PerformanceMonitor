/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The server definition reads on a login that holds the managed viewer role's grants. That role may not read a stored
/// secret, so a read that names one fails with 42501 and the seat sees no servers (#1416).
/// </summary>
public sealed class ViewerServerDefinitionReadsLiveTests
{
    private const string Role = "arn:aws:iam::123456789012:role/darling-monitor";

    [Fact]
    public async Task AReadOnlySeat_ReadsEveryDefinitionWithoutASecret_AndAnAdminSeatGetsThePasswordToEdit()
    {
        var ct = TestContext.Current.CancellationToken;
        var roleName = "srv_def_" + Guid.NewGuid().ToString("N")[..8];
        var (scratch, owner, ownerString) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = owner;
        var ok = false;
        try
        {
            await using var ___ = await ServerAddViewerRoleLiveTests.ProvisionAsync(owner, ownerString, roleName, null, ct);
            await using (var seed = owner.CreateCommand($"""
                INSERT INTO config_service (id) VALUES (1) ON CONFLICT DO NOTHING;
                INSERT INTO config_monitored_servers (server_id, name, host, auth, username, encrypted_password, aws_role_arn, aws_external_id, port)
                VALUES (5301, 'alpha', 'alpha.example.test', 'sql', 'monitor', 'blob-alpha', '{Role}', 'external-alpha', 0),
                       (5302, 'beta', 'beta.example.test', 'sql', 'monitor', 'blob-beta', NULL, NULL, 0);
                """))
            {
                await seed.ExecuteNonQueryAsync(ct);
            }

            var seatString = new NpgsqlConnectionStringBuilder(ownerString) { Username = roleName, Password = ServerAddViewerRoleLiveTests.RolePassword }.ConnectionString;
            await using (var seat = new ViewerDataService(seatString))
            {
                Assert.True(await seat.DetectReadOnlyAsync(ct));

                var list = await seat.GetMonitoredServersAsync(ct);
                Assert.Equal(new[] { (5301, "alpha"), (5302, "beta") }, list.Select(r => (r.ServerId, r.Name)));
                Assert.Equal(new[] { 5301, 5302 }, (await seat.GetConfigManagedServersAsync(ct))!.Select(s => s.ServerId));
                var byId = await seat.GetMonitoredServerAsync(5301, ct);
                var byAddress = await seat.GetMonitoredServerByAddressAsync("alpha.example.test", null, false, cancellationToken: ct);
                foreach (var row in new[] { list[0], byId!, byAddress! })
                {
                    Assert.Equal((5301, Role, true), (row.ServerId, row.AwsRoleArn, row.AwsExternalIdSet));
                    Assert.True(string.IsNullOrEmpty(row.EncryptedPassword));
                }

                Assert.Equal(5302, (await seat.GetMonitoredServerAsync(5302, ct))!.ServerId);
                Assert.Equal(5302, (await seat.GetMonitoredServerByAddressAsync("beta.example.test", null, false, cancellationToken: ct))!.ServerId);
            }

            await using var admin = new ViewerDataService(ownerString);
            Assert.False(await admin.DetectReadOnlyAsync(ct));
            var edited = await admin.GetMonitoredServerAsync(5301, ct);
            Assert.Equal((5301, "blob-alpha", Role, true), (edited!.ServerId, edited.EncryptedPassword, edited.AwsRoleArn, edited.AwsExternalIdSet));
            /* The external ID is write-only, for an admin seat too. */
            Assert.DoesNotContain("external-alpha", JsonSerializer.Serialize(edited), StringComparison.Ordinal);
            Assert.Equal("blob-beta", (await admin.GetMonitoredServerAsync(5302, ct))!.EncryptedPassword);
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(ok, async () =>
            {
                await using var drop = owner.CreateCommand($"DROP OWNED BY {roleName}; DROP ROLE IF EXISTS {roleName};");
                await drop.ExecuteNonQueryAsync(CancellationToken.None);
            });
        }
    }
}
