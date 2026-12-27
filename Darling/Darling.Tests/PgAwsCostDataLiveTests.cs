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
using System.Threading;
using System.Threading.Tasks;
using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;
using Amazon.RDS;
using Amazon.RDS.Model;
using Amazon.Runtime;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>What the Aurora and RDS cost checks read: the cluster's class, storage type and capacity range, the readers' load and the
/// billed volume I/O, against fake AWS clients and a scratch store.</summary>
[Collection("live-postgres")]
public sealed class PgAwsCostDataLiveTests
{
    private const int ServerId = -124040;
    private const string ServerName = "pg-aws-cost";
    private const string WriterHost = "shared.cluster-abc123.us-east-1.rds.amazonaws.com";

    private static RdsEndpointVerifier Verifier() => RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null));

    private sealed class CostRds : AmazonRDSClient
    {
        public CostRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public Exception? InstancesThrow { get; init; }

        public int InstanceDescribes;

        public override Task<DescribeDBClustersResponse> DescribeDBClustersAsync(DescribeDBClustersRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBClustersResponse
            {
                DBClusters =
                [
                    new DBCluster
                    {
                        Endpoint = WriterHost,
                        Engine = "aurora-postgresql",
                        ServerlessV2ScalingConfiguration = new ServerlessV2ScalingConfigurationInfo { MinCapacity = 0.5, MaxCapacity = 8 },
                        DBClusterMembers =
                        [
                            new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true },
                            new DBClusterMember { DBInstanceIdentifier = "shared-b", IsClusterWriter = false },
                        ],
                    },
                ],
            });

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
        {
            InstanceDescribes++;

            if (InstancesThrow is not null)
            {
                throw InstancesThrow;
            }

            return Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances =
                [
                    new DBInstance { DBInstanceIdentifier = "shared-a", DBInstanceClass = "db.r6g.large" },
                    new DBInstance { DBInstanceIdentifier = "shared-b", DBInstanceClass = "db.serverless" },
                ],
            });
        }

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribePendingMaintenanceActionsResponse { PendingMaintenanceActions = [] });
    }

    /// <summary>Volume reads and a reader's CPU every five minutes back to the requested start.</summary>
    private sealed class SeriesCloudWatch : AmazonCloudWatchClient
    {
        public SeriesCloudWatch(DateTime now) : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) => _now = now;

        private readonly DateTime _now;

        public override Task<GetMetricDataResponse> GetMetricDataAsync(GetMetricDataRequest request, CancellationToken cancellationToken = default)
        {
            var times = Enumerable.Range(1, 400).Select(i => _now.AddMinutes(-5 * i)).Where(t => t >= request.StartTime).ToList();

            return Task.FromResult(new GetMetricDataResponse
            {
                MetricDataResults = request.MetricDataQueries.Select(query =>
                {
                    var asked = query.MetricStat.Metric.MetricName is "VolumeReadIOPs" or "FreeLocalStorage";

                    return new MetricDataResult
                    {
                        Id = query.Id,
                        Label = query.Label,
                        Timestamps = asked ? times : [],
                        Values = asked ? times.Select(_ => 7.0).ToList() : [],
                    };
                }).ToList(),
            });
        }
    }

    /// <summary>One volume point every five minutes, counted from the start asked for, as CloudWatch counts its periods.</summary>
    private sealed class PeriodCloudWatch() : AmazonCloudWatchClient(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
    {
        /// <summary>A moment whose period is not published yet.</summary>
        public DateTime? Late { get; set; }

        public override Task<GetMetricDataResponse> GetMetricDataAsync(GetMetricDataRequest request, CancellationToken cancellationToken = default)
        {
            var times = Enumerable.Range(0, 400).Select(i => request.StartTime!.Value.AddMinutes(5 * i))
                .Where(t => t.AddMinutes(5) <= request.EndTime && !(Late >= t && Late < t.AddMinutes(5))).ToList();

            return Task.FromResult(new GetMetricDataResponse
            {
                MetricDataResults = request.MetricDataQueries.Where(q => q.MetricStat.Metric.MetricName.StartsWith("Volume", StringComparison.Ordinal))
                    .Select(q => new MetricDataResult { Id = q.Id, Label = q.Label, Timestamps = times, Values = times.Select(_ => 7.0).ToList() }).ToList(),
            });
        }
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cost data tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await body(postgres, connection, ct);
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();

        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount)
                .Select(i => reader.IsDBNull(i) ? "null" : Convert.ToString(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture))));
        }

        return rows;
    }

    private const string MembersSql =
        "SELECT item_id, instance_class, storage_type, min_acu, max_acu FROM collect.pg_instance_cluster WHERE row_kind = 'member' ORDER BY item_id";

    [Fact]
    public async Task AnAuroraClusterWithNoStorageType_IsStoredAsAurora_WithItsClassesAndCapacityRange()
    {
        await WithStoreAsync(async (postgres, connection, ct) =>
        {
            var rds = new CostRds();
            var verifier = Verifier();
            var ingestor = new RdsInstanceClusterIngestor(postgres, rdsClientFactory: _ => rds, verifier: verifier);

            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);
            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);

            Assert.Equal(1, rds.InstanceDescribes);
            Assert.Equal(
                ["shared-a|db.r6g.large|aurora|0.5|8", "shared-b|db.serverless|aurora|0.5|8"],
                (await RowsAsync(connection, MembersSql, ct)).Distinct().ToList());
        });
    }

    [Fact]
    public async Task ARefusedInstanceDescribe_StoresNullClasses_AndFailsNothing()
    {
        await WithStoreAsync(async (postgres, connection, ct) =>
        {
            var rds = new CostRds { InstancesThrow = new AmazonRDSException("not authorized") };
            var ingestor = new RdsInstanceClusterIngestor(postgres, rdsClientFactory: _ => rds, verifier: Verifier());

            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);

            Assert.Equal(
                ["shared-a|null|aurora|0.5|8", "shared-b|null|aurora|0.5|8"],
                await RowsAsync(connection, MembersSql, ct));
        });
    }

    [Fact]
    public async Task ATwoHourGapInTheVolumeMetrics_IsFilledOnce_AndOtherMetricsKeepOnlyTheirNewestPoint()
    {
        await WithStoreAsync(async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
                  VALUES (1, $1, $2, $3, $1, 'shared', 'VolumeReadIOPs', 7, 'count'), (2, $1, $2, $3, $1, 'shared', 'VolumeWriteIOPs', 7, 'count')",
                DarlingMcpTestData.Naive(now.AddHours(-2)), ServerId, ServerName);

            var ingestor = new RdsInstanceMetricsIngestor(
                postgres, cloudWatchClientFactory: _ => new SeriesCloudWatch(now), rdsClientFactory: _ => new CostRds(), verifier: Verifier())
            {
                UtcNow = () => now,
            };

            const string Counts = "SELECT metric_name, count(*) FROM collect.pg_instance_metrics WHERE source_id = 'shared' GROUP BY metric_name ORDER BY metric_name";

            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);

            /* 23 points newer than the stored one, plus the stored one. */
            Assert.Equal(["FreeLocalStorage|1", "VolumeReadIOPs|24", "VolumeWriteIOPs|1"], await RowsAsync(connection, Counts, ct));

            await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);
            Assert.Equal(["FreeLocalStorage|1", "VolumeReadIOPs|24", "VolumeWriteIOPs|1"], await RowsAsync(connection, Counts, ct));
        });
    }

    /// <summary>#13409: a billed volume point that arrives late is stored, and no period is billed twice when the runs start at other minutes.</summary>
    [Fact]
    public Task AVolumePointThatArrivesAfterANewerOne_IsStoredOnce() => WithStoreAsync(async (postgres, connection, ct) =>
    {
        var now = new DateTime(2026, 12, 20, 12, 2, 30, DateTimeKind.Utc);
        var cloudWatch = new PeriodCloudWatch { Late = now.AddMinutes(-16) };
        var ingestor = new RdsInstanceMetricsIngestor(
            postgres, cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => new CostRds(), verifier: Verifier())
        {
            UtcNow = () => now,
        };
        const string Periods = "SELECT count(*), count(DISTINCT floor(extract(epoch FROM metric_time) / 300)), count(*) FILTER (WHERE metric_time > timestamp '2026-12-20 11:40' AND metric_time <= timestamp '2026-12-20 11:50') "
            + "FROM collect.pg_instance_metrics WHERE metric_name = 'VolumeReadIOPs' AND metric_time >= timestamp '2026-12-20 11:00'";

        await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);
        /* 11:00 to 11:55 is twelve periods, and the one at 11:45 is late. */
        Assert.Equal(["11|11|1"], await RowsAsync(connection, Periods, ct));

        cloudWatch.Late = null;
        now = now.AddMinutes(4);
        await ingestor.IngestAsync(ServerId, ServerName, WriterHost, cancellationToken: ct);
        Assert.Equal(["13|13|2"], await RowsAsync(connection, Periods, ct));
    });

    [Fact]
    public async Task ReaderSignals_AreAskedOfTheReadersOnly()
    {
        var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch();
        var ct = TestContext.Current.CancellationToken;

        await RdsCloudWatchReader.ReadNewestAsync(
            cloudWatch, isCluster: true, "shared", DateTime.UtcNow, ct, ["shared-a", "shared-b"], ["shared-b"]);
        await RdsCloudWatchReader.ReadNewestAsync(cloudWatch, isCluster: false, "solo", DateTime.UtcNow, ct);

        var asked = cloudWatch.Requests
            .SelectMany(r => r.MetricDataQueries)
            .Where(q => q.MetricStat.Metric.MetricName is "DatabaseConnections" or "CPUUtilization")
            .Select(q => $"{q.MetricStat.Metric.MetricName}:{q.MetricStat.Metric.Dimensions.Single().Value}")
            .ToList();

        Assert.Equal(["DatabaseConnections:shared-b", "CPUUtilization:shared-b"], asked);
    }

    [Fact]
    public async Task TheRung_AddsItsColumnsToAStoreWithRows_AndLeavesThemNull()
    {
        await WithStoreAsync(async (_, connection, ct) =>
        {
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, PgInstanceClusterCost.Version - 1, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version = $1", PgInstanceClusterCost.Version);
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_instance_cluster (collection_id, collection_time, server_id, server_name, row_kind, item_id)
                  VALUES (1, $1, $2, $3, 'member', 'old')",
                DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId, ServerName);

            await PgMigrations.MigrateAsync(connection, ct);

            Assert.Equal(["old|null|null|null|null"], await RowsAsync(connection, MembersSql, ct));
        });
    }
}
