/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;
using Amazon.RDS.Model;
using Amazon.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: the <c>pg_instance_metrics</c> collector through the worker's own dispatch, against a fake CloudWatch client (no AWS) and the
/// live store, and its signals read back beside the events. The newest datapoint of each metric is stored once, a role without
/// <c>cloudwatch:GetMetricData</c> is stored as PERMISSIONS naming the action while the next collector still runs and the read says why
/// it holds no signal, and a stock PostgreSQL target is not served by the collector at all.
/// </summary>
[Collection("live-postgres")]
public sealed class PgInstanceMetricsLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -120563;
    private const string ServerName = "pg-instance-metrics";
    private const string Collector = "pg_instance_metrics";
    private const string OtherCollector = "pg_cpu_utilization";
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string WriterHost = "shared.cluster-abc123.us-east-1.rds.amazonaws.com";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    internal static DarlingWorker NewWorker(NpgsqlDataSource postgres) => new(
        NullLogger<DarlingWorker>.Instance,
        NullLoggerFactory.Instance,
        new McpRuntimeState(),
        new WebRuntimeState(),
        new MonitoredServerRegistryState(),
        new CollectorRuntimeState(),
        new WebTlsCertificateState(),
        new BaselineCache(),
        new ReadLatencyAccumulator())
    {
        StoreForTests = postgres,
    };

    private static ServerRuntime Runtime() => new()
    {
        Config = new MonitoredServer { Name = ServerName, Host = InstanceHost },
        /* An instance endpoint on a closed local port: the run reads only the host from it, and no connection is made. */
        ConnectionString = $"Host={InstanceHost};Port=1;Username=none;Password=none;Database=none;Timeout=3",
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAwsRds = true },
        StorageName = ServerName,
        ServerId = ServerId,
    };

    /// <summary>An RDS client the run never calls (the ownership check is off). The default factory builds a client from the process credentials and throws on a host with none (#12056).</summary>
    internal static Amazon.RDS.IAmazonRDS UncalledRds() => new Amazon.RDS.AmazonRDSClient(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1);

    private static DarlingCollectorRunner NewRunner(NpgsqlDataSource postgres, RdsCloudWatchReaderTests.FakeCloudWatch cloudWatch)
    {
        var runner = new DarlingCollectorRunner(
            postgres,
            new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(),
            installId: () => "0a1b2c3d");

        runner.UseRdsMetricsIngestorForTests(new RdsInstanceMetricsIngestor(
            postgres, cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => UncalledRds(), verifier: RdsEndpointVerifier.ForTests(enforce: false)));
        return runner;
    }

    /// <summary>One run of a collector through the worker's own dispatch. The signals collector goes to the real ingest, any other to an empty success.</summary>
    private static async Task RunAsync(DarlingWorker worker, ServerRuntime runtime, DarlingCollectorRunner runner, string collector, CancellationToken ct)
    {
        worker.DispatchOverrideForTests = (name, overrideRuntime, overrideToken) => name == Collector
            ? runner.IngestPgInstanceMetricsAsync(overrideRuntime, overrideToken)
            : Task.FromResult(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements));

        var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
        var effective = StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest);
        await worker.RunOnLoadAsync(server, runner, collector, ServerId, effective, ct);
    }

    private static AmazonServiceException AccessDenied() => new(
        "User is not authorized to perform: cloudwatch:GetMetricData", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1",
        HttpStatusCode.Forbidden);

    [Fact]
    public async Task TheNewestDatapointOfEachMetric_IsStoredOnce_AndServedBesideTheEvents()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance metrics test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-4));
            var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch();
            cloudWatch.Series["FreeLocalStorage"] = [(newest.AddMinutes(-5), 900), (newest, 400)];
            cloudWatch.Series["ReplicaLag"] = [(newest, 12)];

            var runner = NewRunner(postgres, cloudWatch);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);

            /* Only the newest datapoint of a metric is stored, and a metric CloudWatch has nothing for has no row. */
            Assert.Equal(["FreeLocalStorage=400", "ReplicaLag=12"], await StoredAsync(connection, ct));
            Assert.Equal("SUCCESS", (await ReadRunAsync(connection, Collector, ct)).Status);

            /* The instance endpoint is asked by its instance identifier. */
            Assert.All(
                cloudWatch.Requests.Single().MetricDataQueries,
                q => Assert.Equal("solo", q.MetricStat.Metric.Dimensions.Single().Value));

            /* The same datapoints again are not stored again, a newer one is. */
            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(2, (await StoredAsync(connection, ct)).Length);

            cloudWatch.Series["FreeLocalStorage"] = [(newest.AddMinutes(2), 250)];
            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(["FreeLocalStorage=400", "FreeLocalStorage=250", "ReplicaLag=12"], await StoredAsync(connection, ct));

            /* The read carries the newest value per metric as a sibling of the events, and a quiet event list is still an answer. */
            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.False(answer.TryGetProperty("status", out _));
            Assert.Equal(0, answer.GetProperty("events_returned").GetInt32());

            var signals = answer.GetProperty("instance_signals").EnumerateArray().ToList();
            Assert.Equal(["FreeLocalStorage", "ReplicaLag"], signals.Select(s => s.GetProperty("metric").GetString()).ToArray());
            Assert.Equal(250, signals[0].GetProperty("value").GetDouble());
            Assert.Equal("bytes", signals[0].GetProperty("unit").GetString());
            Assert.Equal("solo", signals[0].GetProperty("source_id").GetString());
            Assert.True(signals[0].GetProperty("age_minutes").GetInt32() >= 0);
        });
    }

    /// <summary>A CloudWatch client that answers by the dimensions asked, because a cluster's writer role, a member and a same-named instance are three different series.</summary>
    private sealed class DimensionAwareCloudWatch : AmazonCloudWatchClient
    {
        public DimensionAwareCloudWatch() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        /// <summary>The datapoint of a metric under one dimension name and value, as <c>Name=Value</c>.</summary>
        public Dictionary<(string Metric, string Dimension), (DateTime At, double Value)> Series { get; } = [];

        public List<GetMetricDataRequest> Requests { get; } = [];

        public override Task<GetMetricDataResponse> GetMetricDataAsync(GetMetricDataRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            return Task.FromResult(new GetMetricDataResponse
            {
                MetricDataResults = request.MetricDataQueries.Select(query =>
                {
                    var asked = string.Join("+", query.MetricStat.Metric.Dimensions.Select(d => $"{d.Name}={d.Value}"));
                    var found = Series.TryGetValue((query.MetricStat.Metric.MetricName, asked), out var point);

                    return new MetricDataResult
                    {
                        Id = query.Id,
                        Label = query.Label,
                        Timestamps = found ? [point.At] : [],
                        Values = found ? [point.Value] : [],
                    };
                }).ToList(),
            });
        }
    }

    /// <summary>
    /// #12119: AWS keeps cluster and instance identifiers apart, so cluster <c>shared</c> can have a member instance named <c>shared</c> too.
    /// The writer-role series and that member's would both be stored under source <c>shared</c>, and the newest-time dedupe and the signals
    /// read would mix them. The member is not asked: a run stores the writer-role point under the cluster and the other member's under its
    /// own name, a repeat adds nothing, and nothing is stored from the same-named member.
    /// </summary>
    [Fact]
    public async Task AMemberNamedLikeTheCluster_IsNotAsked_SoItsPointsNeverShareTheClustersSourceId()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance metrics test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-4));
            var cloudWatch = new DimensionAwareCloudWatch();
            cloudWatch.Series[("FreeLocalStorage", "DBClusterIdentifier=shared+Role=WRITER")] = (at, 900);
            cloudWatch.Series[("FreeLocalStorage", "DBInstanceIdentifier=shared-a")] = (at, 50);
            cloudWatch.Series[("FreeLocalStorage", "DBInstanceIdentifier=shared")] = (at, 777);

            var rds = new PgInstanceClusterLiveTests.FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members =
                [
                    new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true },
                    new DBClusterMember { DBInstanceIdentifier = "shared", IsClusterWriter = false },
                ],
            };

            var ingestor = new RdsInstanceMetricsIngestor(
                postgres,
                cloudWatchClientFactory: _ => cloudWatch,
                rdsClientFactory: _ => rds,
                verifier: RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null)));

            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);

            /* The writer-role point is the cluster's, the other member's is its own, and the same-named member is not asked or stored. */
            Assert.Equal(
                ["shared|FreeLocalStorage=900", "shared-a|FreeLocalStorage=50"],
                await StoredBySourceAsync(connection, ct));
            Assert.DoesNotContain(
                cloudWatch.Requests.SelectMany(r => r.MetricDataQueries),
                q => q.MetricStat.Metric.Dimensions.Any(d => d.Name == "DBInstanceIdentifier" && d.Value == "shared"));
            Assert.Contains(
                cloudWatch.Requests.SelectMany(r => r.MetricDataQueries),
                q => q.MetricStat.Metric.Dimensions.Any(d => d.Name == "DBInstanceIdentifier" && d.Value == "shared-a"));

            /* The same datapoints again add no row. */
            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);
            Assert.Equal(2, (await StoredBySourceAsync(connection, ct)).Length);
        });
    }

    [Fact]
    public async Task ARefusedCall_IsStoredAsPermissionsNamingTheAction_TheNextCollectorStillRuns_AndTheReadSaysWhy()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance metrics test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch { Throw = AccessDenied() };
            var runner = NewRunner(postgres, cloudWatch);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            await RunAsync(worker, runtime, runner, OtherCollector, ct);

            var (status, message) = await ReadRunAsync(connection, Collector, ct);
            Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
            Assert.Contains(RdsCloudWatchReader.GetMetricDataAction, message, StringComparison.Ordinal);

            Assert.Equal("SUCCESS", (await ReadRunAsync(connection, OtherCollector, ct)).Status);
            Assert.Empty(await StoredAsync(connection, ct));

            /* Nothing stored and nothing read: the answer names the missing grant rather than reading as a quiet instance. */
            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.Contains(RdsCloudWatchReader.GetMetricDataAction, answer.GetProperty("signals_note").GetString(), StringComparison.Ordinal);

            /* With an event stored the answer carries the events and says the same in signals_note. */
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_instance_events
                      (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
                  VALUES ($1, $2, $3, $4, $5, 'db-instance', 'solo', 'restart', 'test', 'restarted')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId, ServerName,
                DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-20)));

            var withEvent = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.Equal(1, withEvent.GetProperty("events_returned").GetInt32());
            Assert.Empty(withEvent.GetProperty("instance_signals").EnumerateArray());
            Assert.Contains(RdsCloudWatchReader.GetMetricDataAction, withEvent.GetProperty("signals_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AStockPostgresTarget_IsNotServedByTheCollector_AndAnRdsOrAuroraTargetIs()
    {
        var stock = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql };
        Assert.False(CollectorCatalog.AppliesTo(Collector, stock));
        Assert.True(CollectorCatalog.AppliesTo(Collector, new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = true }));
        Assert.True(CollectorCatalog.AppliesTo(Collector, new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAwsRds = true }));

        /* A host that is no RDS or Aurora endpoint never reaches CloudWatch, whatever dispatches it. */
        var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch();
        var ingestor = new RdsInstanceMetricsIngestor(
            NpgsqlDataSource.Create("Host=localhost;Port=1;Username=none;Password=none;Database=none"),
            cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => UncalledRds(), verifier: RdsEndpointVerifier.ForTests(enforce: false));

        var outcome = await ingestor.IngestAsync(ServerId, ServerName, "pg.internal.example", cancellationToken: TestContext.Current.CancellationToken);

        Assert.False(outcome.SourceReached);
        Assert.Empty(cloudWatch.Requests);
    }

    /// <summary>An RDS client whose describe call answers the instance with a size, so the ownership check holds and the size reaches the signals (#12274).</summary>
    private sealed class SizedRds : Amazon.RDS.AmazonRDSClient
    {
        public SizedRds(int allocatedGb, int? maxAllocatedGb)
            : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
            _allocatedGb = allocatedGb;
            _maxAllocatedGb = maxAllocatedGb;
        }

        private readonly int _allocatedGb;
        private readonly int? _maxAllocatedGb;

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(DescribeDBInstancesRequest request, CancellationToken cancellationToken = default) =>
            Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances =
                [
                    new DBInstance
                    {
                        DBInstanceIdentifier = "solo",
                        Endpoint = new Amazon.RDS.Model.Endpoint { Address = InstanceHost },
                        AllocatedStorage = _allocatedGb,
                        MaxAllocatedStorage = _maxAllocatedGb ?? 0,
                    },
                ],
            });
    }

    [Fact]
    public async Task AnInstancesAllocatedSize_IsStoredOnceBesideItsFreeSpace_AndTheAutoscalingCeilingOnlyWhenSet()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance metrics test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-4));
            var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch();
            cloudWatch.Series["FreeStorageSpace"] = [(newest, 40_000_000_000)];

            DarlingCollectorRunner RunnerFor(int allocatedGb, int? maxGb)
            {
                var runner = new DarlingCollectorRunner(
                    postgres, new CollectorDeltaCalculator(),
                    databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
                runner.UseRdsMetricsIngestorForTests(new RdsInstanceMetricsIngestor(
                    postgres, cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => new SizedRds(allocatedGb, maxGb),
                    verifier: RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null))));
                return runner;
            }

            var runtime = Runtime();
            var worker = NewWorker(postgres);
            var fixedSize = RunnerFor(500, null);

            await RunAsync(worker, runtime, fixedSize, Collector, ct);
            Assert.Equal(["AllocatedStorage=536870912000", "FreeStorageSpace=40000000000"], await StoredAsync(connection, ct));

            /* The size is the one the ownership check already holds, so another cycle stores no second copy of it. */
            await RunAsync(worker, runtime, fixedSize, Collector, ct);
            Assert.Equal(2, (await StoredAsync(connection, ct)).Length);

            /* With storage autoscaling on, the ceiling is stored too, so the alert reads the size as a ceiling and not a total. */
            await DeleteRowsAsync(connection, ct);
            await RunAsync(NewWorker(postgres), runtime, RunnerFor(500, 2000), Collector, ct);
            Assert.Equal(["AllocatedStorage=536870912000", "FreeStorageSpace=40000000000", "MaxAllocatedStorage=2147483648000"], await StoredAsync(connection, ct));
        });
    }

    /// <summary>#13384: size rows stored under the identifier as it was typed are read as the same instance as the lower-case rows.</summary>
    [Fact]
    public async Task RowsStoredUnderAnIdentifierWithCapitals_AreReadAsTheSameInstance()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance metrics test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-4));
            var older = DateTime.SpecifyKind(newest.AddHours(-1), DateTimeKind.Unspecified);
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                "INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit) "
                + "VALUES (1, $2, $1, $3, $2, 'Solo', 'AllocatedStorage', 1, 'bytes')", ServerId, older, ServerName);

            var cloudWatch = new DimensionAwareCloudWatch();
            cloudWatch.Series[("FreeStorageSpace", "DBInstanceIdentifier=solo")] = (newest, 40_000_000_000);
            var ingestor = new RdsInstanceMetricsIngestor(
                postgres, cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => new SizedRds(500, null),
                verifier: RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null)));

            await ingestor.IngestAsync(ServerId, ServerName, "Solo" + InstanceHost[4..], cancellationToken: ct);

            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
                postgres, ServerId, newest.AddHours(-2), DateTime.UtcNow.AddMinutes(1), cancellationToken: ct);
            Assert.Equal(
                [("solo", "AllocatedStorage", 536_870_912_000d), ("solo", "FreeStorageSpace", 40_000_000_000d)],
                signals.Select(s => (s.SourceId, s.MetricName, s.Value)));
        });
    }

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

    private static async Task<(string Status, string Message)> ReadRunAsync(NpgsqlConnection connection, string collector, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC LIMIT 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{collector} wrote no collection_log row");
        return (reader.GetString(0), reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
    }

    /// <summary>Each stored datapoint as <c>name=value</c>, oldest first, so a repeat or a missing row shows.</summary>
    private static async Task<string[]> StoredAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT metric_name, metric_value FROM collect.pg_instance_metrics WHERE server_id = $1 ORDER BY metric_name, metric_time", connection);
        command.Parameters.AddWithValue(ServerId);
        var stored = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            stored.Add($"{reader.GetString(0)}={reader.GetDouble(1)}");
        }

        return stored.ToArray();
    }

    /// <summary>Each stored datapoint as <c>source|name=value</c>, so a second series under one source shows.</summary>
    private static async Task<string[]> StoredBySourceAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT source_id, metric_name, metric_value FROM collect.pg_instance_metrics WHERE server_id = $1 ORDER BY source_id, metric_name, metric_time", connection);
        command.Parameters.AddWithValue(ServerId);
        var stored = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            stored.Add($"{reader.GetString(0)}|{reader.GetString(1)}={reader.GetDouble(2)}");
        }

        return stored.ToArray();
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_metrics WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_events WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
