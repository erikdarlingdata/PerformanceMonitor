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

/// <summary>
/// #12289: <c>pg_cpu_utilization</c> and <c>pg_wait_insights</c> run on plain Amazon RDS for PostgreSQL, not only on Aurora. Their gate is Aurora or an
/// RDS endpoint (the connector sets <c>IsAwsRds</c> from the host for a PostgreSQL target), so a self-hosted server stays out. The read of a stock server
/// still answers not collected, which the store alone cannot say (it keeps no RDS fact for a PostgreSQL target), so the collector's own run record decides.
/// </summary>
[Collection("live-postgres")]
public sealed class PgRdsPerformanceInsightsGateTests
{
    private const int ServerId = -122891;
    private const string ServerName = "pg-rds-pi-gate";
    private const string Collector = "pg_cpu_utilization";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static CollectorTargetInfo Postgres(bool aurora = false, bool rds = false) =>
        new() { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 16, IsAurora = aurora, IsAwsRds = rds };

    [Theory]
    [InlineData("pg_cpu_utilization")]
    [InlineData("pg_wait_insights")]
    public void PlainRds_IsScheduledAndDispatched_AuroraStillIs_AndSelfHostedStillIsNot(string collector)
    {
        Assert.True(CollectorCatalog.AppliesTo(collector, Postgres(rds: true)));
        Assert.True(CollectorCatalog.AppliesTo(collector, Postgres(aurora: true)));
        Assert.False(CollectorCatalog.AppliesTo(collector, Postgres()));

        /* The worker's sweep skips a collector with no schedule or no dispatch entry, so the plain RDS target reaches the ingestor only if both exist. */
        Assert.True(CollectorScheduleDefaults.All.ContainsKey(collector));
        Assert.Contains(collector, DarlingWorker.DispatchedCollectorNames);

        /* A PostgreSQL kind covers self-hosted and RDS alike, so the registry alone cannot decide: the readiness read asks for the endpoint. */
        var definition = CollectorCatalog.Find(collector)!;
        Assert.True(CollectorEngineCapability.NeedsAwsRdsEndpoint(definition, MonitoredEngineKind.Postgres));
        Assert.False(CollectorEngineCapability.NeedsAwsRdsEndpoint(definition, MonitoredEngineKind.AuroraPostgres));
    }

    [Fact]
    public async Task TheCpuRead_OfAStockServerIsNotCollected_AndOfAnRdsServerWithRunsIsTheAnswerAuroraGives()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Performance Insights gate test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);

            /* No run of the collector on record: the gate shut a self-hosted server out, so the read says the engine is why. */
            var stock = Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("not_collected", stock.GetProperty("status").GetString());

            /* The same kind once the collector ran for it (an RDS endpoint) with Performance Insights off: the run is the setup status the
               ingestor stores for Aurora in the same case, and the read is the answer an Aurora server gives with the same run. */
            await InsertRunAsync(connection, ct, "EXTENSION_MISSING");
            var rds = Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, ServerName, cancellationToken: ct));
            Assert.NotEqual("not_collected", rds.GetProperty("status").GetString());

            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
            var aurora = Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, ServerName, cancellationToken: ct));
            Assert.Equal(aurora.GetProperty("status").GetString(), rds.GetProperty("status").GetString());
        });
    }

    [Theory]
    [InlineData("cloudsql-postgres")]
    [InlineData("alloydb-postgres")]
    public async Task AGoogleServersCpuAndEvents_WithNoResourceName_NameGoogleOnly(string kind)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Google gate test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, kind);

            var events = Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct));
            var cpu = Parse(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, ServerName, cancellationToken: ct));
            Assert.Equal("precondition", cpu.GetProperty("status").GetString());
            Assert.Equal("not_collected", events.GetProperty("events_status").GetString());

            foreach (var message in new[] { cpu.GetProperty("message").GetString(), events.GetProperty("events_note").GetString() })
            {
                Assert.Contains("google_resource_name", message, StringComparison.Ordinal);
                Assert.Contains("Google Cloud", message, StringComparison.Ordinal);
                Assert.DoesNotContain("AWS", message, StringComparison.Ordinal);
                Assert.DoesNotContain("RDS", message, StringComparison.Ordinal);
                Assert.DoesNotContain("Azure", message, StringComparison.Ordinal);
            }
        });
    }

    /// <summary>The Viewer's Overview grid says the same fact for the collectors that have no Google source.</summary>
    [Fact]
    public void TheViewersRows_OfAGoogleServer_NameNoOtherProvider()
    {
        var names = new[] { "pg_instance_cluster", "pg_wait_insights" };
        var server = new PerformanceMonitor.Darling.Viewer.DarlingServer(1, "g", "g", true, null, engineKind: MonitoredEngineKind.CloudSqlPostgres);
        var rows = PerformanceMonitor.Darling.Viewer.ViewerDataService.BuildPostgresCollectorHealth(
            server, names.Select(n => CollectorCatalog.Find(n)!).ToList(), []);

        Assert.Equal(names.Length, rows.Count);
        Assert.All(rows, r =>
        {
            Assert.True(r.IsPermanentGap);
            Assert.Contains("Google Cloud", r.Explanation, StringComparison.Ordinal);
            Assert.DoesNotContain("AWS", r.Explanation, StringComparison.Ordinal);
            Assert.DoesNotContain("Azure", r.Explanation, StringComparison.Ordinal);
        });
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private static Task InsertRunAsync(NpgsqlConnection connection, CancellationToken ct, string status) =>
        DarlingMcpTestData.ExecAsync(
            connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
              VALUES ($1, $2, $3, $4, $5, $6, NULL)",
            CollectionIdGenerator.Next(), ServerId, ServerName, Collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), status);

    private static async Task WithStoreAsync(
        string cs, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(postgres, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
