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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>
/// The desktop viewer's upsert and the external ID stored with a server's AWS role (#5452), run as the store's owner
/// against a migrated store: a save that changes the role with nothing typed leaves no external ID, a save that keeps
/// the role keeps it, and a typed or cleared box replaces it.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerAwsRoleUpsertLiveTests
{
    private const int ServerId = 7601;
    private const string Role = "arn:aws:iam::123456789012:role/darling-monitor";
    private const string OtherRole = "arn:aws:iam::123456789012:role/darling-other";
    private const string StoredExternal = "tenant-1234";
    private const string TypedExternal = "tenant-5678";

    private sealed record Rig(ScratchPostgres Scratch, NpgsqlDataSource Owner) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Owner.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task<Rig> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer AWS role upsert tests (each mints its own scratch database).");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var ownerString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using (var connection = new NpgsqlConnection(ownerString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
        }

        var owner = NpgsqlDataSource.Create(ownerString);
        await using (var command = owner.CreateCommand(@"INSERT INTO config_monitored_servers
            (server_id, name, host, auth, username, encrypt_mode, excluded_databases, is_enabled, monthly_cost_usd, aws_role_arn, aws_external_id)
            VALUES ($1, 'aws-upsert', 'aws-upsert.example.test', 'sql', 'app-user', 'Mandatory', ARRAY[]::text[], TRUE, 0, $2, $3)"))
        {
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Role);
            command.Parameters.AddWithValue(StoredExternal);
            await command.ExecuteNonQueryAsync(ct);
        }

        return new Rig(scratch, owner);
    }

    private static MonitoredServerRow Row(string? role, string? externalId, bool externalIdSent) => new()
    {
        ServerId = ServerId,
        Name = "aws-upsert",
        Host = "aws-upsert.example.test",
        Auth = "sql",
        Username = "app-user",
        EncryptMode = "Mandatory",
        AwsRoleArn = role,
        AwsExternalId = externalId,
        AwsExternalIdSent = externalIdSent,
    };

    private static async Task<string> StoredAsync(Rig rig, CancellationToken ct)
    {
        await using var command = rig.Owner.CreateCommand(
            "SELECT COALESCE(aws_role_arn, '<null>') || ' | ' || COALESCE(aws_external_id, '<null>') FROM config_monitored_servers WHERE server_id = $1");
        command.Parameters.AddWithValue(ServerId);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task ARoleChange_WithNothingTyped_LeavesNoExternalId_AndASameRoleSaveKeepsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        await viewer.UpsertMonitoredServerAsync(Row(Role, null, externalIdSent: false), ct);
        Assert.Equal(Role + " | " + StoredExternal, await StoredAsync(rig, ct));

        await viewer.UpsertMonitoredServerAsync(Row(OtherRole, null, externalIdSent: false), ct);
        Assert.Equal(OtherRole + " | <null>", await StoredAsync(rig, ct));
    }

    [Fact]
    public async Task ARoleChange_WithAnExternalIdTyped_StoresIt_AndAClearedBoxRemovesIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        await viewer.UpsertMonitoredServerAsync(Row(OtherRole, TypedExternal, externalIdSent: true), ct);
        Assert.Equal(OtherRole + " | " + TypedExternal, await StoredAsync(rig, ct));

        await viewer.UpsertMonitoredServerAsync(Row(OtherRole, null, externalIdSent: true), ct);
        Assert.Equal(OtherRole + " | <null>", await StoredAsync(rig, ct));
    }

    [Fact]
    public async Task TheUpsert_StoresTheAzureResourceId_TheReadsReturnIt_AndABlankOneClearsIt_WithoutTouchingTheRole()
    {
        const string azureId = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg1/providers/Microsoft.DBforPostgreSQL/flexibleServers/aws-upsert";
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var row = Row(Role, null, externalIdSent: false);
        row.AzureResourceId = $"  {azureId} ";
        await viewer.UpsertMonitoredServerAsync(row, ct);

        Assert.Equal(azureId, (await viewer.GetMonitoredServerAsync(ServerId, ct))!.AzureResourceId);
        Assert.Equal(azureId, (await viewer.GetMonitoredServersAsync(ct)).Single(r => r.ServerId == ServerId).AzureResourceId);

        /* The edit dialog is filled with the stored id, so a blank box is the way to clear it. The AWS role and its external ID stay. */
        await viewer.UpsertMonitoredServerAsync(Row(Role, null, externalIdSent: false), ct);
        Assert.Null((await viewer.GetMonitoredServerAsync(ServerId, ct))!.AzureResourceId);
        Assert.Equal(Role + " | " + StoredExternal, await StoredAsync(rig, ct));

        /* A malformed id never reaches the store: the row's writer gets the shared sentence first. */
        var bad = Row(Role, null, externalIdSent: false);
        bad.AzureResourceId = "not-an-id";
        var refusal = await Assert.ThrowsAsync<ArgumentException>(() => viewer.UpsertMonitoredServerAsync(bad, ct));
        Assert.Contains(AzureResourceSettings.InvalidResourceIdMessage, refusal.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheUpsert_StoresTheGoogleResourceName_TheReadsReturnIt_AndABlankOneClearsIt_WithoutTouchingTheRole()
    {
        const string name = "projects/test-project/instances/pg1";
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await OpenAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var row = Row(Role, null, externalIdSent: false);
        row.GoogleResourceName = $"  {name} ";
        await viewer.UpsertMonitoredServerAsync(row, ct);

        Assert.Equal(name, (await viewer.GetMonitoredServerAsync(ServerId, ct))!.GoogleResourceName);
        Assert.Equal(name, (await viewer.GetMonitoredServersAsync(ct)).Single(r => r.ServerId == ServerId).GoogleResourceName);

        await viewer.UpsertMonitoredServerAsync(Row(Role, null, externalIdSent: false), ct);
        Assert.Null((await viewer.GetMonitoredServerAsync(ServerId, ct))!.GoogleResourceName);
        Assert.Equal(Role + " | " + StoredExternal, await StoredAsync(rig, ct));

        var bad = Row(Role, null, externalIdSent: false);
        bad.GoogleResourceName = "projects/x";
        await Assert.ThrowsAsync<ArgumentException>(() => viewer.UpsertMonitoredServerAsync(bad, ct));
    }
}
