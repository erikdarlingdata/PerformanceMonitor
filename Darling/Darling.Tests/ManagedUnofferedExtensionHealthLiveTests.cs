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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test seeds its own scratch database. */
/// <summary>
/// #12551 (gated, DARLING_TEST_PG): a collector reading an extension a managed PostgreSQL service does not offer is not applicable on
/// that server in the one-server and fleet health reads, rows it logged before included, and still needs setup where the extension
/// is offered.
/// </summary>
public sealed class ManagedUnofferedExtensionHealthLiveTests
{
    private const string Collector = "pg_kernel_stats";

    private static async Task<int> RegisterAsync(NpgsqlConnection connection, string name, string kind, bool isAwsRds, CancellationToken ct)
    {
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET engine_kind = $2, sql_engine_edition = NULL, sql_major_version = NULL, is_aws_rds = $3, postgres_major_version = 17 WHERE server_id = $1",
            id, kind, isAwsRds);

        /* The rows an upgraded store still holds inside the seven-day window: the status recorded since #12298 and the one before it. */
        foreach (var (status, hours) in new[] { ("EXTENSION_MISSING", 3), ("PERMISSIONS", 2), ("PERMISSIONS", 1) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,$4,$5,0,$6,$7,0)",
                CollectionIdGenerator.Next(), id, name, Collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-hours)), status, "the source object does not exist");
        }

        return id;
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource DataSource)> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the unoffered-extension health live tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return (scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    [Fact]
    public async Task AManagedServer_ReadsNotApplicable_WithNoFailure_OnTheFleetAndOneServerReads()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, dataSource) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = dataSource;

        await RegisterAsync(connection, "un-aurora", MonitoredEngineKind.AuroraPostgres, false, ct);
        await RegisterAsync(connection, "un-azure", MonitoredEngineKind.AzurePostgres, false, ct);
        await RegisterAsync(connection, "un-rds", MonitoredEngineKind.Postgres, true, ct);

        var fleet = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(dataSource, "*", collector_name: Collector, cancellationToken: ct)).RootElement;

        Assert.Empty(fleet.GetProperty("servers").EnumerateArray());
        Assert.Equal(0, fleet.GetProperty("servers_needing_setup").GetInt32());
        Assert.Equal(0, fleet.GetProperty("servers_failing").GetInt32());
        var reasons = fleet.GetProperty("not_applicable").EnumerateArray().Select(s => s.GetProperty("reason").GetString()!).ToList();
        Assert.Equal(3, reasons.Count);
        Assert.All(reasons, r =>
        {
            Assert.Contains("does not offer the pg_stat_kcache extension", r, StringComparison.Ordinal);
            Assert.Contains("no setup step that adds it, and no grant changes it", r, StringComparison.Ordinal);
        });

        foreach (var name in new[] { "un-aurora", "un-azure", "un-rds" })
        {
            var one = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(dataSource, name, full_detail: true, cancellationToken: ct)).RootElement;
            var row = one.GetProperty("collectors").EnumerateArray().Single(c => c.GetProperty("collector").GetString() == Collector);

            Assert.Equal("not_collected", row.GetProperty("status").GetString());
            Assert.Contains("no grant changes it", row.GetProperty("message").GetString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ASelfHostedServer_StillNeedsSetup()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, dataSource) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = dataSource;

        var id = await RegisterAsync(connection, "un-self", MonitoredEngineKind.Postgres, false, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1 AND status = 'PERMISSIONS'", id);

        var fleet = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(dataSource, "*", collector_name: Collector, cancellationToken: ct)).RootElement;

        Assert.Equal("needs_setup", fleet.GetProperty("servers").EnumerateArray().Single().GetProperty("outcome").GetString());
        Assert.Equal(1, fleet.GetProperty("servers_needing_setup").GetInt32());
        Assert.Empty(fleet.GetProperty("not_applicable").EnumerateArray());
    }

    [Fact]
    public async Task TheConnectUpsert_StoresTheRdsEndpoint_AndAProbeThatReadNoVersionKeepsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, dataSource) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _d = dataSource;

        async Task<object?> StoredAfterAsync(bool rds, int major)
        {
            await DarlingObservability.UpsertServerAsync(dataSource, new ServerRuntime
            {
                Config = new MonitoredServer { Name = "un-connect", Host = "un-connect" },
                ConnectionString = "Host=un-connect",
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, IsAwsRds = rds },
                StorageName = "un-connect",
                ServerId = 12551001,
            }, null, ct);
            await using var read = new NpgsqlCommand("SELECT is_aws_rds FROM servers WHERE server_id = 12551001", connection);
            return await read.ExecuteScalarAsync(ct);
        }

        Assert.Equal(true, await StoredAfterAsync(rds: true, major: 17));
        Assert.Equal(true, await StoredAfterAsync(rds: true, major: 0));
        Assert.Equal(false, await StoredAfterAsync(rds: false, major: 17));
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public void Dispatch_DoesNotSendAManagedServerACollectorWithNoSourceThere(bool aurora, bool azure, bool rds)
    {
        var target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = aurora, IsAzurePostgres = azure, IsAwsRds = rds, PostgresMajorVersion = 17 };
        var selfHosted = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17 };

        foreach (var name in new[] { "pg_host_stats", "pg_kernel_stats", "pg_predicate_stats" })
        {
            Assert.False(CollectorCatalog.AppliesTo(name, target), name);
            Assert.True(CollectorCatalog.AppliesTo(name, selfHosted), name);
        }

        /* Declares an unoffered extension too, and reads the service's sampler without it, so it keeps running. */
        Assert.True(CollectorCatalog.AppliesTo("pg_wait_sampling", target));
    }
}
