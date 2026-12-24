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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12033: the fleet form of <c>get_collection_health</c> lists a PostgreSQL read replica under <c>not_applicable</c> for the four writer-only
/// collectors, so the replica is neither a <c>no_run_in_window</c> row nor counted in <c>servers_with_no_run</c>. A writer, a role no connect has
/// reported (NULL) and a server built without the PostgreSQL facts (Lite's shape) keep the plain no-run answer.
/// </summary>
public sealed class FleetLivenessReplicaGateTests
{
    private static readonly string[] WriterOnly = { "pg_autovacuum_stats", "pg_index_bloat", "pg_index_usage_stats", "pg_table_bloat_stats", "pg_subscription_stats" };
    private static readonly DateTime End = new(2026, 12, 17, 12, 0, 0, DateTimeKind.Utc);
    private const int Major = 17;

    private static CollectorFleetLiveness.ServerFacts Postgres(int id, string name, bool? inRecovery) =>
        new(id, name, null, CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None, PostgresMajorVersion: Major, IsInRecovery: inRecovery);

    private static JsonDocument Build(string collector) =>
        JsonDocument.Parse(CollectorFleetLiveness.Build(
            collector, 24, End.AddHours(-24), End,
            new[]
            {
                Postgres(1, "pg-replica", true),
                Postgres(2, "pg-writer", false),
                Postgres(3, "pg-unreported", null),
                /* The shape a caller that knows no PostgreSQL facts builds. */
                new CollectorFleetLiveness.ServerFacts(4, "pg-default", null, CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, AwsRdsKind.None),
            },
            Array.Empty<CollectorFleetLiveness.RunFacts>()));

    [Fact]
    public void AReplica_IsNotApplicableForTheFourWriterOnlyCollectors_AndOtherRolesKeepTheNoRunAnswer()
    {
        foreach (var collector in WriterOnly)
        {
            using var doc = Build(collector);
            var root = doc.RootElement;

            Assert.Equal(3, root.GetProperty("servers_with_no_run").GetInt32());
            Assert.Equal(1, root.GetProperty("servers_not_applicable").GetInt32());
            Assert.Equal(
                new[] { "pg-default", "pg-unreported", "pg-writer" },
                root.GetProperty("servers").EnumerateArray().Select(s => s.GetProperty("server_name").GetString()!).Order().ToArray());
            Assert.All(root.GetProperty("servers").EnumerateArray(), s => Assert.Equal("no_run_in_window", s.GetProperty("outcome").GetString()));

            var gap = root.GetProperty("not_applicable").EnumerateArray().Single();
            Assert.Equal("pg-replica", gap.GetProperty("server_name").GetString());
            Assert.Equal(
                CollectorEngineCapability.NotCollectedMessage("pg-replica", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.Postgres, collector, AwsRdsKind.None, null, 0, Major, true),
                gap.GetProperty("reason").GetString());
        }

        /* A collector that runs on a replica is untouched: every server with no run is a no-run row. */
        using var control = Build("pg_database_stats");
        Assert.Equal(4, control.RootElement.GetProperty("servers_with_no_run").GetInt32());
        Assert.Equal(0, control.RootElement.GetProperty("servers_not_applicable").GetInt32());
    }
}
