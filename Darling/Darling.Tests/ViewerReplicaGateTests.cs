/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using ViewerHealthRow = PerformanceMonitor.Darling.Viewer.CollectorHealthRow;

namespace Darling.Tests;

/// <summary>
/// #12027: the Viewer's per-server Collection Health tab marks the four writer-only collectors of a PostgreSQL read replica as not collected, with
/// the replica sentence, whatever they logged inside the window. A writer, and a role no connect has reported, keep their logged band.
/// </summary>
public sealed class ViewerReplicaGateTests
{
    private static readonly string[] WriterOnly = { "pg_autovacuum_stats", "pg_index_bloat", "pg_index_usage_stats", "pg_table_bloat_stats" };

    private static ViewerHealthRow[] Rows() => WriterOnly.Append("pg_database_stats")
        .Select(n => new ViewerHealthRow { CollectorName = n, TotalRuns = 20, SuccessCount = 20, ErrorCount = 0, LastRunTime = DateTime.UtcNow.AddMinutes(-5) })
        .ToArray();

    private static ViewerHealthRow[] Gate(bool? inRecovery)
    {
        var rows = Rows();
        ViewerServerTab.ApplyEngineGate(
            rows.ToList(), "pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, 17, inRecovery);
        return rows;
    }

    [Fact]
    public void AReplicasWriterOnlyRows_SayNotCollectedWithTheReplicaSentence_AndAWriterOrAnUnreportedRoleKeepsTheLoggedBand()
    {
        var replica = Gate(true);
        foreach (var row in replica.Where(r => WriterOnly.Contains(r.CollectorName)))
        {
            Assert.True(row.EngineGated);
            Assert.Equal("not_collected", row.DisplayStatus);
            Assert.Equal(
                CollectorEngineCapability.NotCollectedMessage("pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, row.CollectorName, AwsRdsKind.None, null, 0, 17, true),
                row.EngineNotCollectedMessage);
            Assert.Contains("read replica", row.NoteFormatted, StringComparison.Ordinal);
        }

        Assert.False(replica.Single(r => r.CollectorName == "pg_database_stats").EngineGated);

        foreach (var role in new bool?[] { false, null })
        {
            Assert.All(Gate(role), row => Assert.False(row.EngineGated));
        }
    }

    /// <summary>
    /// #12033: the PostgreSQL Overview grid says a read replica's writer-only collectors are a permanent gap, not "No runs in this window" as a fault.
    /// A writer and a role no connect has reported keep the fault row.
    /// </summary>
    [Fact]
    public void ThePostgresOverviewGrid_ReadsAReplicasWriterOnlyCollectorsAsAPermanentGap_AndAWriterOrAnUnreportedRoleAsAFault()
    {
        var server = new DarlingServer(7, "pg-failover", "pg-failover", true, null, engineKind: MonitoredEngineKind.Postgres, postgresMajorVersion: 17);
        var collectors = ViewerPostgresTabs.PostgresCollectors().Where(c => WriterOnly.Contains(c.Name)).ToList();
        Assert.Equal(WriterOnly.Length, collectors.Count);

        var replica = ViewerDataService.BuildPostgresCollectorHealth(server, collectors, Array.Empty<ViewerDataService.PostgresCollectorLogFacts>(), null, true);
        Assert.All(replica, row =>
        {
            Assert.True(row.IsPermanentGap);
            Assert.False(row.IsFault);
            Assert.Equal(
                CollectorEngineCapability.NotCollectedMessage("pg-failover", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, row.Collector, AwsRdsKind.None, null, 0, 0, true),
                row.Explanation);
        });

        foreach (var role in new bool?[] { false, null })
        {
            var rows = ViewerDataService.BuildPostgresCollectorHealth(server, collectors, Array.Empty<ViewerDataService.PostgresCollectorLogFacts>(), null, role);
            Assert.All(rows, row =>
            {
                Assert.False(row.IsPermanentGap);
                Assert.True(row.IsFault);
            });
        }
    }
}
