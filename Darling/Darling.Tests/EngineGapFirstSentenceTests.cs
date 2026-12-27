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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13254: a panel shows only the first sentence of an engine gap, so that sentence names the source the server lacks.</summary>
public sealed class EngineGapFirstSentenceTests
{
    /// <summary>The longest first sentence, with a short server name, that still reads as one line in a panel.</summary>
    private const int OneLine = 160;

    /// <summary>The visible line of a Viewer or Lite panel, by the rule of <c>EmptyState.ShownText</c>.</summary>
    private static string Shown(string message) => CollectorWords.InWords(ShortText.FirstSentence(message));

    private static void AssertNames(string message, ICollectorSchemaInfo collector, params string[] orAnyOf)
    {
        var shown = Shown(message);
        var names = collector.RequiredPgExtensions.Select(r => r.ExtensionName)
            .Append(CollectorWords.InWords(collector.Name + " collector"))
            .Concat(orAnyOf);
        Assert.True(names.Any(n => shown.Contains(n, StringComparison.Ordinal)), collector.Name + ": " + shown);
        Assert.True(shown.Length <= OneLine, collector.Name + " is too long: " + shown);
    }

    [Theory]
    [InlineData("sqlserver", AwsRdsKind.None)]
    [InlineData("postgres", AwsRdsKind.None)]
    [InlineData("postgres", AwsRdsKind.Rds)]
    [InlineData("aurora-postgres", AwsRdsKind.None)]
    [InlineData("azure-postgres", AwsRdsKind.None)]
    [InlineData("cloudsql-postgres", AwsRdsKind.None)]
    [InlineData("alloydb-postgres", AwsRdsKind.None)]
    public void EveryEngineKindGap_NamesTheMissingSource(string kind, AwsRdsKind rds)
    {
        var gaps = 0;
        foreach (var collector in CollectorCatalog.All)
        {
            var message = GooglePostgresCloudGap.Message("srv", kind, collector.Name)
                ?? CollectorEngineCapability.NotCollectedMessage("srv", 0, kind, collector.Name, rds)
                ?? CollectorEngineCapability.RdsEndpointGapMessage("srv", kind, collector.Name, ranRecently: false);
            if (message is null)
            {
                continue;
            }

            gaps++;
            AssertNames(message, collector, "the server log", "Query Insights");
        }

        Assert.True(gaps > 0);
    }

    /// <summary>#13386: the sentence names the clouds that the collector's own gate takes.</summary>
    [Theory]
    [InlineData("pg_instance_events", true)]
    [InlineData("pg_wait_insights", false)]
    public void TheCloudGap_NamesEveryCloudTheCollectorRunsOn(string collector, bool everyCloud)
    {
        var message = CollectorEngineCapability.RdsEndpointGapMessage("srv", "postgres", collector, ranRecently: false)!;
        Assert.Contains("RDS", message, StringComparison.Ordinal);
        Assert.Equal((everyCloud, everyCloud), (message.Contains("Azure", StringComparison.Ordinal), message.Contains("Google", StringComparison.Ordinal)));
    }

    [Fact]
    public void EveryVersionRoleAndRdsGap_NamesTheMissingSource()
    {
        var gaps = 0;
        void Check(string? message, ICollectorSchemaInfo collector, params string[] orAnyOf)
        {
            if (message is not null)
            {
                gaps++;
                AssertNames(message, collector, orAnyOf);
            }
        }

        foreach (var collector in CollectorCatalog.All)
        {
            Check(CollectorEngineCapability.PostgresGapMessage("srv", "postgres", collector, 12, false), collector, "standby state");
            Check(CollectorEngineCapability.PostgresGapMessage("srv", "postgres", collector, 17, true), collector);
            Check(CollectorEngineCapability.VersionGapMessage("srv", 3, "sqlserver", collector, AwsRdsKind.None, 13), collector);
            Check(CollectorEngineCapability.NotCollectedMessage("srv", 2, "sqlserver", collector.Name, AwsRdsKind.Rds), collector);
            Check(CollectorEngineCapability.NotCollectedMessage("srv", 2, "sqlserver", collector.Name, AwsRdsKind.RdsWebOrExpress), collector, "Extended Events");
        }

        Assert.True(gaps > 0);
    }

    [Fact]
    public void TheServiceAndPerfCastGaps_SayWhatIsMissing()
    {
        Assert.Contains("SQL Server or edition limits", Shown(DarlingSqlLimitsReader.PostgresReason("srv", "postgres")), StringComparison.Ordinal);
        Assert.Contains("SQL Server signals", Shown(MessageOf(DarlingEngineCapability.PostgresTargetSqlServerReadStatus("srv", "postgres", "get_job_history"))), StringComparison.Ordinal);
        Assert.Contains("tempdb", Shown(MessageOf(DarlingEngineCapability.TempDbFileIoNotCollectedStatus("srv", 5))), StringComparison.Ordinal);
    }

    private static string MessageOf(string? envelope)
    {
        using var document = JsonDocument.Parse(envelope!);
        return document.RootElement.GetProperty("message").GetString()!;
    }
}
