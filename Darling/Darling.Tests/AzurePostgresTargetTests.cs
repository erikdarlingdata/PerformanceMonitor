/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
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
    public void LogReaders_AreAPermanentGapNamingAzure_OnAzure(string collector)
    {
        Assert.False(CollectorCatalog.AppliesTo(CollectorCatalog.Find(collector)!, Azure));
        Assert.True(CollectorCatalog.AppliesTo(CollectorCatalog.Find(collector)!, SelfHosted));

        var message = CollectorEngineCapability.NotCollectedMessage(
            "azure-pg", 0, MonitoredEngineKind.AzurePostgres, collector, AwsRdsKind.None);

        Assert.NotNull(message);
        Assert.Contains("Azure", message);
        Assert.Contains("diagnostic settings", message);
        Assert.DoesNotContain("GRANT EXECUTE", message, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_read_server_files", message, StringComparison.Ordinal);
        Assert.Contains("never will", message);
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
}
