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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Live parity for <c>get_finops_inventory</c>: the tool's rows are the store readers' rows mapped through
/// <see cref="DarlingMcpFinOpsInventoryTools.InventoryRow"/>, in the tool's order, and the web read route answers
/// with the tool's own body. Three servers are seeded: alpha (enabled, CPU and size rows), beta (disabled Azure SQL
/// Database with a large stored host memory) and gamma (enabled, no CPU sample).
/// </summary>
/* #1776 own-store: each fact seeds its own scratch database, so nothing here shares rows with another test. */
public sealed class FinOpsInventoryToolParityLiveTests
{
    private const string Alpha = "darling-finops-inv-tool-alpha";
    private const string Beta = "darling-finops-inv-tool-beta";
    private const string Gamma = "darling-finops-inv-tool-gamma";

    private static string? Cs => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<ScratchPostgres> SeedAsync(string cs, bool servers, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(cs, ct);
        using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        if (!servers) return scratch;

        var idA = ServerIdHelper.GetDeterministicHashCode(Alpha);
        var idB = ServerIdHelper.GetDeterministicHashCode(Beta);
        var idG = ServerIdHelper.GetDeterministicHashCode(Gamma);
        await DarlingMcpTestData.RegisterServerAsync(c, idA, Alpha, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, idB, Beta, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, idG, Gamma, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET is_enabled = FALSE WHERE server_id = $1", idB);
        /* Web 11: Beta is stopped but still configured, so it stays in the default list. */
        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, $2, $2, FALSE)", idB, Beta);
        await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET monthly_cost_usd = 1234.5 WHERE server_id = $1", idA);

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        var cpu = new[] { 10, 20, 30, 95 };
        for (var i = 0; i < cpu.Length; i++)
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $5, $6, 1)",
                CollectionIdGenerator.Next(), now.AddHours(-1 - i), idA, Alpha, now.AddHours(-1 - i), cpu[i]);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, total_size_mb, used_size_mb) VALUES ($1, $2, $3, $4, 'UserDbBusy', 2048, 1024)",
            CollectionIdGenerator.Next(), now.AddHours(-3), idA, Alpha);
        /* A memory row with the physical memory and buffer pool the health score reads (a server with no memory row has no score). */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, buffer_pool_mb) VALUES ($1, $2, $3, $4, 65536, 40000)",
            CollectionIdGenerator.Next(), now.AddHours(-2), idA, Alpha);
        await InsertPropertiesAsync(c, idA, Alpha, now.AddHours(-5), "Enterprise Edition", "16.0.4100.1", 3, 8, 65536L, 2, 4, "Windows Server 2022", ct);
        await InsertPropertiesAsync(c, idB, Beta, now.AddHours(-6), "Azure SQL Database (Standard)", "12.0.2000.8", 5, 2, 913000L, null, null, null, ct);
        await InsertPropertiesAsync(c, idG, Gamma, now.AddHours(-7), "Standard Edition", "15.0.4000.1", 2, 4, 16384L, 1, 4, "Windows Server 2019", ct);
        return scratch;
    }

    private static Task InsertPropertiesAsync(NpgsqlConnection c, int id, string name, DateTime at, string edition, string version,
        int engineEdition, int cpuCount, long memoryMb, int? sockets, int? coresPerSocket, string? os, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, physical_memory_mb, socket_count, cores_per_socket, host_os_version) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            CollectionIdGenerator.Next(), at, id, name, edition, version, engineEdition, cpuCount, memoryMb, sockets, coresPerSocket, os);

    private static async Task<(int Status, string Body)> GetAsync(NpgsqlDataSource postgres, string pathAndQuery, CancellationToken ct)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(postgres);
        await using var app = builder.Build();
        FixedJudgeSweep.UseForNextMapAll();
        DarlingWebEndpoints.MapAll(app, postgres, new CollectorRuntimeState(), new CapturingTestLogger());
        await app.StartAsync(ct);
        using var server = app.GetTestServer();
        var path = pathAndQuery.Split('?', 2);
        var context = await server.SendAsync(request =>
        {
            request.Request.Method = "GET";
            request.Request.Path = path[0];
            request.Request.QueryString = new QueryString("?" + path[1]);
            request.Request.Headers.Host = "localhost";
        });
        using var reader = new StreamReader(context.Response.Body);
        return (context.Response.StatusCode, await reader.ReadToEndAsync(ct));
    }

    [Fact]
    public async Task Tool_ServersEqualTheReaderRows_ThroughInventoryRow_InTheToolsOrder()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
        var inventory = await DarlingFinOpsInventoryReader.GetServerInventoryAsync(postgres, 30, cancellationToken: ct);
        var metrics = await DarlingFinOpsInventoryReader.GetServerMetricsAsync(postgres, rollups, coverage, 30, cancellationToken: ct);
        var expected = inventory.Where(s => s.ServerName.StartsWith("darling-finops-inv-tool-", StringComparison.Ordinal))
            .OrderByDescending(s => s.IsEnabled).ThenBy(s => s.ServerName, StringComparer.Ordinal)
            .Select(s => JsonSerializer.SerializeToElement(
                DarlingMcpFinOpsInventoryTools.InventoryRow(s, metrics.TryGetValue(s.ServerId, out var m) ? m : default), DarlingMcpFinOpsInventoryTools.WireOptions))
            .ToList();

        var body = await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 50, cancellationToken: ct);
        using var doc = JsonDocument.Parse(body);
        var servers = doc.RootElement.GetProperty("servers");
        Assert.Equal(3, expected.Count);
        Assert.Equal(3, servers.GetArrayLength());
        for (var i = 0; i < expected.Count; i++)
            Assert.True(JsonElement.DeepEquals(expected[i], servers[i]), servers[i].GetRawText());
        Assert.Equal(new[] { Alpha, Gamma, Beta }, servers.EnumerateArray().Select(s => s.GetProperty("server").GetString()).ToArray());

        var alpha = servers[0];
        /* The inventory row's score is the Utilization view's score for the same server: p95 of the four CPU samples, 40000 of 65536 MB in the
           buffer pool, half of the 2048 MB free. */
        var alphaUtil = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(postgres, ServerIdHelper.GetDeterministicHashCode(Alpha), 30, ct);
        var alphaScore = FinOpsUtilizationFigures.HealthScoreOrNull(alphaUtil!, FinOpsUtilizationFigures.FreeSpacePct(2048m, 1024m));
        Assert.Equal(alphaScore, alpha.GetProperty("health_score").GetInt32());
        Assert.Equal(FinOpsUtilizationFigures.HealthBand(alphaScore!.Value), alpha.GetProperty("health_band").GetString());
        Assert.Equal(38.8m, alpha.GetProperty("avg_cpu_pct").GetDecimal());
        Assert.Equal(1234.5m * 12, alpha.GetProperty("annual_cost_usd").GetDecimal());

        var gamma = servers[1];
        Assert.False(gamma.TryGetProperty("avg_cpu_pct", out _));
        // No CPU sample is a dash, not a score: the property is left out rather than carrying a made-up number.
        Assert.False(gamma.TryGetProperty("health_score", out _));

        var beta = servers[2];
        Assert.Equal("stopped", beta.GetProperty("monitoring").GetString());
        Assert.False(beta.TryGetProperty("physical_memory_mb", out _));
        Assert.False(string.IsNullOrEmpty(beta.GetProperty("hardware_note").GetString()));
        Assert.False(beta.TryGetProperty("license_warning", out _));
        if (beta.GetProperty("hardware_note").GetString() == DarlingMcpFinOpsInventoryTools.HostScopedNoteCode)
            Assert.Equal(ServerHardwareScope.InventoryHardwareNote, doc.RootElement.GetProperty("hardware_note_legend").GetProperty("host_scoped").GetString());
    }

    private const string Removed = "darling-finops-inv-tool-removed";

    /* A removed server: registered, disabled by DisableOrphanedServersSql (no config row), with a properties snapshot
       and CPU history that would otherwise add to the list and to every count built from it. */
    private static async Task AddRemovedServerAsync(string connectionString, CancellationToken ct)
    {
        using var c = new NpgsqlConnection(connectionString);
        await c.OpenAsync(ct);
        var id = ServerIdHelper.GetDeterministicHashCode(Removed);
        await DarlingMcpTestData.RegisterServerAsync(c, id, Removed, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET is_enabled = FALSE WHERE server_id = $1", id);
        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        await InsertPropertiesAsync(c, id, Removed, now.AddHours(-8), "Standard Edition", "15.0.4000.1", 2, 4, 16384L, 1, 4, "Windows Server 2019", ct);
    }

    /// <summary>#14157: a name two rows share cannot tell them apart, so each carries its connection key. A stopped server counts too.</summary>
    [Fact]
    public async Task Tool_TwoServersWithOneDisplayName_AnswerTheirConnectionKeys()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "SET search_path TO collect, config, public");
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET display_name = 'Sales Reporting' WHERE server_name IN ($1, $2)", Alpha, Beta);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET display_name = 'Billing' WHERE server_name = $1", Gamma);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 50, cancellationToken: ct));
        var names = doc.RootElement.GetProperty("servers").EnumerateArray().Select(s => s.GetProperty("server").GetString()).ToArray();
        Assert.Equal(new[] { "Billing", Alpha, Beta }, names);

        /* A third server whose own name is the first one's connection key. */
        using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE collect.servers SET display_name = $1 WHERE server_name = $2", Alpha, Gamma);
        }

        using var clash = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 50, cancellationToken: ct));
        Assert.Equal(new[] { Alpha, Gamma, Beta }, clash.RootElement.GetProperty("servers").EnumerateArray().Select(s => s.GetProperty("server").GetString()));
    }

    [Fact]
    public async Task Tool_LeavesARemovedServerOutOfTheListAndTheTotal_UnlessIncludeRemoved()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await AddRemovedServerAsync(scratch.ConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        using (var doc = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 50, cancellationToken: ct)))
        {
            // Alpha, Gamma (enabled) and Beta (stopped but configured); the removed server is neither listed nor counted.
            Assert.Equal(3, doc.RootElement.GetProperty("total_servers").GetInt32());
            var names = doc.RootElement.GetProperty("servers").EnumerateArray().Select(s => s.GetProperty("server").GetString()).ToArray();
            Assert.Equal(new[] { Alpha, Gamma, Beta }, names);
        }

        using (var doc = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 50, include_removed: true, cancellationToken: ct)))
        {
            Assert.Equal(4, doc.RootElement.GetProperty("total_servers").GetInt32());
            var rows = doc.RootElement.GetProperty("servers").EnumerateArray().ToList();
            Assert.Equal(Removed, rows[3].GetProperty("server").GetString());
            Assert.Equal("stopped", rows[3].GetProperty("monitoring").GetString());
        }

        var (status, body) = await GetAsync(postgres, "/api/read/get_finops_inventory?view=server_inventory&include_removed=true", ct);
        Assert.Equal(StatusCodes.Status200OK, status);
        using var web = JsonDocument.Parse(body);
        Assert.Equal(4, web.RootElement.GetProperty("total_servers").GetInt32());
        var (defaultStatus, defaultBody) = await GetAsync(postgres, "/api/read/get_finops_inventory?view=server_inventory", ct);
        Assert.Equal(StatusCodes.Status200OK, defaultStatus);
        using var webDefault = JsonDocument.Parse(defaultBody);
        Assert.Equal(3, webDefault.RootElement.GetProperty("total_servers").GetInt32());
    }

    [Fact]
    public async Task Reader_DropsARemovedServerByDefault_AndKeepsAConfiguredStoppedOne()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await AddRemovedServerAsync(scratch.ConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var byDefault = (await DarlingFinOpsInventoryReader.GetServerInventoryAsync(postgres, 30, cancellationToken: ct)).Select(s => s.ServerName).ToList();
        Assert.DoesNotContain(Removed, byDefault);
        Assert.Contains(Beta, byDefault);
        var withRemoved = await DarlingFinOpsInventoryReader.GetServerInventoryAsync(postgres, 30, includeRemoved: true, cancellationToken: ct);
        Assert.Contains(Removed, withRemoved.Select(s => s.ServerName));
        Assert.Equal(byDefault.Count + 1, withRemoved.Count);
    }

    [Fact]
    public async Task Tool_WithLimitOne_IsTruncated()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 1, cancellationToken: ct));
        Assert.True(doc.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(1, doc.RootElement.GetProperty("servers_returned").GetInt32());
        Assert.Equal(3, doc.RootElement.GetProperty("total_servers").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("servers").GetArrayLength());
    }

    [Fact]
    public async Task WebRoute_ReturnsTheToolsBody_AndHonoursLimit()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var tool = await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 2, cancellationToken: ct);
        var (status, body) = await GetAsync(postgres, "/api/read/get_finops_inventory?view=server_inventory&limit=2", ct);

        Assert.Equal(StatusCodes.Status200OK, status);
        using var expected = JsonDocument.Parse(tool);
        using var actual = JsonDocument.Parse(body);
        Assert.True(JsonElement.DeepEquals(expected.RootElement, actual.RootElement), body);
        Assert.Equal(2, actual.RootElement.GetProperty("servers_returned").GetInt32());
        Assert.True(actual.RootElement.GetProperty("truncated").GetBoolean());
    }

    [Fact]
    public async Task WebRoute_RefusesAnUnknownView_WithTheToolsRefusal()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, true, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var tool = await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "nope", 10, cancellationToken: ct);
        var (status, body) = await GetAsync(postgres, "/api/read/get_finops_inventory?view=nope", ct);

        Assert.Equal(StatusCodes.Status400BadRequest, status);
        using var expected = JsonDocument.Parse(tool);
        using var actual = JsonDocument.Parse(body);
        Assert.True(JsonElement.DeepEquals(expected.RootElement, actual.RootElement), body);
        Assert.Equal("invalid", actual.RootElement.GetProperty("status").GetString());
        Assert.Contains("Invalid view value 'nope'", actual.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task MigratedStoreWithNoServers_AnswersEmpty()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live get_finops_inventory test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs!, false, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsInventoryTools.GetFinOpsInventory(postgres, "server_inventory", 10, cancellationToken: ct));
        Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
    }
}
