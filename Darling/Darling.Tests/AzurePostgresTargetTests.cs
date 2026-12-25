/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12297 and #12298: Azure Database for PostgreSQL is recognised at connect, its server-log readers report a permanent gap that names Azure
/// instead of a grant that cannot be made, and a missing extension gets the advice the managed service can follow.
/// </summary>
[Collection("live-postgres")]
public sealed class AzurePostgresTargetTests
{
    private static PostgresException Missing(string relation) =>
        new($"relation \"{relation}\" does not exist", "ERROR", "ERROR", "42P01");

    private static CollectorTargetInfo Azure => new() { Engine = CollectorTargetEngine.PostgreSql, IsAzurePostgres = true };

    private static CollectorTargetInfo SelfHosted => new() { Engine = CollectorTargetEngine.PostgreSql };

    // ---- detection (#12297) ----

    /// <summary>A server that answers <c>azure.extensions</c> is Azure, one that answers NULL is not (a bare server never defines the name).</summary>
    [Fact]
    public async Task Probe_AnswersTrueOnlyWhenTheServerDefinesAzureExtensions()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.False(string.IsNullOrWhiteSpace(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the Azure probe test.");

        await using var plain = new NpgsqlConnection(admin);
        await plain.OpenAsync();
        Assert.False(await DarlingServerConnector.ProbeAzurePostgresAsync(plain, CancellationToken.None));

        await using var azure = new NpgsqlConnection(admin);
        await azure.OpenAsync();
        await using (var set = new NpgsqlCommand("SET azure.extensions = 'pg_stat_statements'", azure))
        {
            await set.ExecuteNonQueryAsync();
        }

        Assert.True(await DarlingServerConnector.ProbeAzurePostgresAsync(azure, CancellationToken.None));
    }

    /// <summary>A probe that errors reads as not Azure and never throws, so a connect is never failed by it.</summary>
    [Fact]
    public async Task Probe_ReadsAnErrorAsNotAzure()
    {
        await using var closed = new NpgsqlConnection("Host=127.0.0.1;Port=1;Timeout=1");
        Assert.False(await DarlingServerConnector.ProbeAzurePostgresAsync(closed, CancellationToken.None));
    }

    [Fact]
    public void EngineKind_CarriesAzureThroughTheStoreToken()
    {
        Assert.Equal(MonitoredEngineKind.AzurePostgres, MonitoredEngineKind.For(Azure));
        Assert.Equal(MonitoredEngineKind.Postgres, MonitoredEngineKind.For(SelfHosted));
        Assert.True(MonitoredEngineKind.IsPostgres(MonitoredEngineKind.AzurePostgres));
        Assert.Equal("Azure Database for PostgreSQL", MonitoredEngineKind.DescribeEngineKind(MonitoredEngineKind.AzurePostgres));
    }

    // ---- the log readers (#12297) ----

    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    [InlineData("pg_log_events")]
    public void LogReaders_AreAPermanentGapOnHorizonDbOnly_OfTheTwoAzureServices(string collector)
    {
        Assert.False(CollectorCatalog.AppliesTo(CollectorCatalog.Find(collector)!, Azure));
        Assert.True(CollectorCatalog.AppliesTo(CollectorCatalog.Find(collector)!, SelfHosted));
        Assert.Null(CollectorEngineCapability.NotCollectedMessage(
            "azure-pg", 0, MonitoredEngineKind.AzurePostgres, collector, AwsRdsKind.None));

        var message = CollectorEngineCapability.HorizonDbServerLogGapMessage("horizon-pg", collector);

        Assert.NotNull(message);
        Assert.Contains("HorizonDB", message, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT EXECUTE", message, StringComparison.Ordinal);
        Assert.Null(CollectorEngineCapability.HorizonDbServerLogGapMessage("horizon-pg", "pg_statement_stats"));
    }

    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_plan_capture")]
    [InlineData("pg_log_events")]
    public void LogReaders_AreUnchanged_OnSelfHosted(string collector)
    {
        Assert.Null(CollectorEngineCapability.NotCollectedMessage(
            "pg", 0, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None));
    }

    // ---- extension advice (#12298) ----

    [Fact]
    public void ExtensionAzureDoesNotOffer_IsAPermanentGapNamingAzure()
    {
        var (status, text) = DarlingWorker.PostgresFaultOutcome(
            Missing("pg_qualstats"), "pg_predicate_stats", "postgres", isAzurePostgres: true);

        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Contains("Azure Database for PostgreSQL", text);
        Assert.Contains("pg_qualstats", text);
        Assert.Contains("permanent", text);
        Assert.DoesNotContain("CREATE EXTENSION pg_qualstats;", text);
        Assert.DoesNotContain("run CREATE EXTENSION", text);
    }

    [Fact]
    public void ExtensionAzureOffersButHasNotAllowListed_NamesAzureExtensionsFirst()
    {
        var (status, text) = DarlingWorker.PostgresFaultOutcome(
            Missing("pg_stat_statements"), "pg_statement_stats", "postgres", isAzurePostgres: true);

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        var allowList = text.IndexOf("azure.extensions", StringComparison.Ordinal);
        var create = text.IndexOf("CREATE EXTENSION", StringComparison.Ordinal);
        Assert.True(allowList >= 0 && allowList < create, text);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void ExtensionRdsAndAuroraDoNotOffer_IsAPermanentGapNamingTheEngine(bool isAurora, bool isAwsRds)
    {
        var (status, text) = DarlingWorker.PostgresFaultOutcome(
            Missing("pg_wait_sampling_profile"), "pg_wait_sampling", "postgres", isAurora: isAurora, isAwsRds: isAwsRds);

        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Contains(isAurora ? "Aurora PostgreSQL" : "Amazon RDS for PostgreSQL", text);
        Assert.Contains("permanent", text);
        Assert.DoesNotContain("run CREATE EXTENSION", text);
    }

    [Fact]
    public void ExtensionOnSelfHosted_KeepsTheCreateExtensionAdvice()
    {
        var (status, text) = DarlingWorker.PostgresFaultOutcome(Missing("pg_qualstats"), "pg_predicate_stats", "postgres");

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Contains("CREATE EXTENSION pg_qualstats", text);
        Assert.DoesNotContain("azure.extensions", text);
    }

    // ---- review of #12312: Azure answers for the RDS-only and extension reads ----

    /// <summary>The collectors gated on Aurora or an RDS endpoint answer not_collected on an Azure kind (Azure is never an RDS endpoint), and stay unclaimed on a stock server, which can be RDS.</summary>
    [Theory]
    [InlineData("pg_wait_insights")]
    [InlineData("pg_instance_cluster")]
    public void RdsOnlyCollectors_AnswerNotCollectedNamingAzure_OnTheAzureKind(string collector)
    {
        var message = CollectorEngineCapability.NotCollectedMessage("az", 0, MonitoredEngineKind.AzurePostgres, collector, AwsRdsKind.None);

        Assert.NotNull(message);
        Assert.Contains("Azure Database for PostgreSQL", message);
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("pg", 0, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None));
    }

    /// <summary>A flexible server with a resource id reads Azure Monitor, so the engine answer claims nothing for these collectors.</summary>
    [Theory]
    [InlineData("pg_cpu_utilization")]
    [InlineData("pg_instance_metrics")]
    [InlineData("pg_instance_events")]
    public void AzureMonitorCollectors_AreNotAnEngineGap_OnTheAzureKind(string collector)
    {
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("az", 0, MonitoredEngineKind.AzurePostgres, collector, AwsRdsKind.None));
    }

    /// <summary>A stored extension fault on an Azure kind is a gap and not a setup step: the read answers not_collected naming Azure before it looks at the fault, and self-hosted keeps the precondition.</summary>
    [Theory]
    [InlineData("pg_host_stats", "system_stats")]
    [InlineData("pg_kernel_stats", "pg_stat_kcache")]
    [InlineData("pg_predicate_stats", "pg_qualstats")]
    public async Task ExtensionReads_AnswerNotCollected_OnAnAzureKindWithAStoredFault(string collector, string extension)
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the live store test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(admin!, ct);
        var bodySucceeded = false;
        try
        {
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            foreach (var (id, kind) in new[] { (1, "azure-postgres"), (2, "postgres") })
            {
                await ExecAsync(source,
                    $"INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date) VALUES ({id}, 'srv{id}', 'srv{id}', TRUE, '{kind}', now(), now())", ct);
                await ExecAsync(source,
                    $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message) " +
                    $"VALUES ({CollectionIdGenerator.Next()}, {id}, 'srv{id}', '{collector}', now() - interval '1 minute', 5, 'EXTENSION_MISSING', 'the extension is not installed')", ct);
            }

            /* The order every one of the three reads uses: the engine answer first, the stored fault second. */
            async Task<string?> ReadAsync(int id) =>
                await DarlingEngineCapability.NotCollectedStatusAsync(source, id, "srv" + id, collector, ct)
                ?? await DarlingRuntimePrecondition.StatusAsync(source, id, "srv" + id, collector, ct);

            using var azure = JsonDocument.Parse((await ReadAsync(1))!);
            Assert.Equal("not_collected", azure.RootElement.GetProperty("status").GetString());
            var text = azure.RootElement.GetProperty("message").GetString()!;
            Assert.Contains("Azure Database for PostgreSQL", text);
            Assert.Contains(extension, text);

            using var selfHosted = JsonDocument.Parse((await ReadAsync(2))!);
            Assert.Equal("precondition", selfHosted.RootElement.GetProperty("status").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
