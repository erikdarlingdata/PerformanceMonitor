/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Azure.Identity;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12343: <see cref="AzureMonitorCpuIngestor"/> against a real Azure Database for PostgreSQL flexible server, with a real
/// <see cref="ClientSecretCredential"/> built from the variables <c>azure-pg-kit.ps1 -WithApiIdentity -Mode Env</c> prints
/// (<c>DARLING_TEST_AZURE_TENANT_ID</c>, <c>_CLIENT_ID</c>, <c>_SECRET_FILE</c>, <c>_RESOURCE_ID</c>, and <c>DARLING_TEST_AZURE_NOROLE_CLIENT_ID</c>
/// and <c>_NOROLE_SECRET_FILE</c> for an identity that holds no role). The secrets are read from the files and are never printed.
/// The target's host comes from <c>DARLING_TEST_PG_MANAGED_TARGET</c>. The rows land in a throwaway store (<c>DARLING_TEST_PG</c>, through
/// <c>ScratchPostgres</c>). Skips when a variable is not set, so no CI leg runs it.
/// </summary>
// #1776 own-store: each test mints its store through ScratchPostgres.
// The read judges the subscription allow list, a process-wide static the fake-credential ingestor tests also set (#5602).
[Collection("timing")]
public sealed class AzureMonitorCpuIngestorLiveTests : IDisposable
{
    private const int ServerId = 912392;

    private readonly AzureSubscriptionAllowlist _saved = AzureSubscriptionAllowlist.Current;

    public void Dispose() => AzureSubscriptionAllowlist.Current = _saved;

    private sealed record Target(string Tenant, string ResourceId, string Host, string BaseConnectionString);

    private static string? Env(string name)
    {
        var value = Environment.GetEnvironmentVariable(name);
        return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
    }

    private static Target? ReadTarget()
    {
        var tenant = Env("DARLING_TEST_AZURE_TENANT_ID");
        var resourceId = Env("DARLING_TEST_AZURE_RESOURCE_ID");
        var managed = Env("DARLING_TEST_PG_MANAGED_TARGET");
        var store = Env("DARLING_TEST_PG");
        if (tenant is null || resourceId is null || managed is null || store is null)
        {
            return null;
        }

        return new Target(tenant, resourceId, new NpgsqlConnectionStringBuilder(managed).Host!, store);
    }

    private static string ReadSecret(string fileVariable)
    {
        var path = Env(fileVariable);
        Assert.False(path is null, $"{fileVariable} is not set.");
        Assert.True(File.Exists(path), $"{fileVariable} names a file that does not exist.");
        return File.ReadAllText(path!).Trim();
    }

    private static void AllowSubscriptionOf(string resourceId)
    {
        // /subscriptions/<id>/resourceGroups/...: the second segment.
        var subscription = resourceId.Split('/', StringSplitOptions.RemoveEmptyEntries)[1];
        AzureSubscriptionAllowlist.Current = AzureSubscriptionAllowlist.From(new[] { subscription });
    }

    private static async Task<NpgsqlDataSource> StoreAsync(ScratchPostgres scratch, string host, CancellationToken ct)
    {
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PerformanceMonitor.Darling.Storage.PgMigrations.MigrateAsync(connection, ct);
            await using var insert = new NpgsqlCommand(
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'azure-kit', $2, TRUE)", connection);
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(host);
            await insert.ExecuteNonQueryAsync(ct);
        }

        return NpgsqlDataSource.Create(scratch.ConnectionString);
    }

    [Fact]
    public async Task TheRealRead_StoresOneMinuteCpuAndMemoryRows_ForTheKitsServer()
    {
        var target = ReadTarget();
        Assert.SkipWhen(target is null,
            "Set DARLING_TEST_AZURE_TENANT_ID, DARLING_TEST_AZURE_RESOURCE_ID, DARLING_TEST_PG_MANAGED_TARGET and DARLING_TEST_PG (azure-pg-kit.ps1 -WithApiIdentity -Mode Env).");
        Assert.SkipWhen(Env("DARLING_TEST_AZURE_CLIENT_ID") is null || Env("DARLING_TEST_AZURE_SECRET_FILE") is null,
            "Set DARLING_TEST_AZURE_CLIENT_ID and DARLING_TEST_AZURE_SECRET_FILE (azure-pg-kit.ps1 -WithApiIdentity -Mode Env).");
        var ct = TestContext.Current.CancellationToken;
        AllowSubscriptionOf(target!.ResourceId);
        var credential = new ClientSecretCredential(target.Tenant, Env("DARLING_TEST_AZURE_CLIENT_ID")!, ReadSecret("DARLING_TEST_AZURE_SECRET_FILE"));
        await using var scratch = await ScratchPostgres.CreateAsync(target.BaseConnectionString, ct);
        await using var store = await StoreAsync(scratch, target.Host, ct);
        using var http = new HttpClient();
        var ingestor = new AzureMonitorCpuIngestor(store, http, () => credential);

        // Azure Monitor shows a new server's first one-minute points a few minutes after the server is ready, and a role assignment
        // takes a few minutes to be honoured (a 403 until then). Both are Azure's latency, so the read repeats once a minute
        // until a minute is stored, and fails with the last answer when none lands within the window. TestWait.UntilAsync polls in
        // milliseconds, which would call Azure Resource Manager hundreds of times a minute, so the cadence is the metric's own.
        var deadline = DateTime.UtcNow.AddMinutes(15);
        var written = 0;
        string? lastRefusal = null;
        while (true)
        {
            try
            {
                written = (await ingestor.IngestAsync(ServerId, "azure-kit", target.Host, target.ResourceId, ct)).Rows;
                lastRefusal = null;
            }
            catch (AzureMonitorPreconditionException ex)
            {
                lastRefusal = ex.Message;
            }

            if (written > 0 || DateTime.UtcNow >= deadline)
            {
                break;
            }

            await Task.Delay(TimeSpan.FromMinutes(1), ct);
        }

        Assert.True(written > 0, $"no one-minute cpu_percent or memory_percent row landed within 15 minutes. The last read: {lastRefusal ?? "answered with no points"}");

        var rows = new System.Collections.Generic.List<(DateTime Minute, double? Cpu, double? Memory)>();
        await using (var command = store.CreateCommand(
            "SELECT sample_time, cpu_percent, memory_percent FROM collect.pg_cpu_utilization WHERE server_id = $1 ORDER BY sample_time"))
        {
            command.Parameters.AddWithValue(ServerId);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDouble(1), reader.IsDBNull(2) ? null : reader.GetDouble(2)));
            }
        }

        Assert.Equal(written, rows.Count);
        Assert.All(rows, r => Assert.Equal(0, r.Minute.Second));
        Assert.Contains(rows, r => r.Cpu is >= 0 and <= 100);
        Assert.Contains(rows, r => r.Memory is >= 0 and <= 100);
        for (var i = 1; i < rows.Count; i++)
        {
            Assert.Equal(TimeSpan.FromMinutes(1), rows[i].Minute - rows[i - 1].Minute);
        }
    }

    [Fact]
    public async Task ACredentialWithNoRole_GetsTheMonitoringReaderPrecondition_AndStoresNothing()
    {
        var target = ReadTarget();
        Assert.SkipWhen(target is null,
            "Set DARLING_TEST_AZURE_TENANT_ID, DARLING_TEST_AZURE_RESOURCE_ID, DARLING_TEST_PG_MANAGED_TARGET and DARLING_TEST_PG (azure-pg-kit.ps1 -WithApiIdentity -Mode Env).");
        Assert.SkipWhen(Env("DARLING_TEST_AZURE_NOROLE_CLIENT_ID") is null || Env("DARLING_TEST_AZURE_NOROLE_SECRET_FILE") is null,
            "Set DARLING_TEST_AZURE_NOROLE_CLIENT_ID and DARLING_TEST_AZURE_NOROLE_SECRET_FILE (azure-pg-kit.ps1 -WithApiIdentity -Mode Env).");
        var ct = TestContext.Current.CancellationToken;
        AllowSubscriptionOf(target!.ResourceId);
        var credential = new ClientSecretCredential(
            target.Tenant, Env("DARLING_TEST_AZURE_NOROLE_CLIENT_ID")!, ReadSecret("DARLING_TEST_AZURE_NOROLE_SECRET_FILE"));
        await using var scratch = await ScratchPostgres.CreateAsync(target.BaseConnectionString, ct);
        await using var store = await StoreAsync(scratch, target.Host, ct);
        using var http = new HttpClient();
        var ingestor = new AzureMonitorCpuIngestor(store, http, () => credential);

        var ex = await Assert.ThrowsAsync<AzureMonitorPreconditionException>(
            () => ingestor.IngestAsync(ServerId, "azure-kit", target.Host, target.ResourceId, ct));

        Assert.True(ex.Message.Contains("Monitoring Reader", StringComparison.Ordinal), "The precondition was: " + ex.Message);
        await using var count = store.CreateCommand("SELECT count(*) FROM collect.pg_cpu_utilization WHERE server_id = $1");
        count.Parameters.AddWithValue(ServerId);
        Assert.Equal(0L, (long)(await count.ExecuteScalarAsync(ct))!);
    }
}
