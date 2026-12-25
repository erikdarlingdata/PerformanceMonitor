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
using Amazon.RDS;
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

/// <summary>#13242: a SQL Server on Amazon RDS through the worker's own dispatch, over scripted AWS clients (no AWS) and a live store.</summary>
// #1776 own-store: each test mints its store through ScratchPostgres.
public sealed class SqlServerRdsCloudLiveTests
{
    private const int ServerId = 913242;
    private const string ServerName = "sql-on-rds";
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private static readonly string[] s_collectors = ["instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state"];

    [Fact]
    public Task TheThreeCollectors_FillTheSqlServerTables_AndNoPostgresTable() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var period = DateTime.UtcNow.AddMinutes(-20);
        period = DateTime.SpecifyKind(period.AddTicks(-(period.Ticks % TimeSpan.FromMinutes(5).Ticks)), DateTimeKind.Utc);
        aws.CloudWatch.Series["ReadLatency"] = [(period, 0.0005), (period.AddMinutes(5), 0.002)];
        aws.CloudWatch.Series["EBSIOBalance%"] = [(period, 87)];
        aws.CloudWatch.Series["DataVolumeIOPSExceededCheck"] = [(period, 1)];
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        foreach (var collector in s_collectors.Concat(s_collectors))
        {
            await run(collector, Host, null, ct);
            Assert.Equal("SUCCESS", (await LastRunAsync(connection, collector, ct)).Status);
        }

        Assert.Equal(["low_storage|solo", "restart|solo"], await RowsAsync(connection, "SELECT event_kind || '|' || source_id FROM collect.instance_cloud_events ORDER BY 1", ct));
        Assert.Equal(
            ["AllocatedStorage=26843545600 bytes", "BaselineIOPS=100 count", "DataVolumeIOPSExceededCheck=1 count", "EBSIOBalance%=87 percent", "ReadLatency=0.5 milliseconds", "ReadLatency=2 milliseconds"],
            await RowsAsync(connection, "SELECT DISTINCT metric_name || '=' || metric_value || ' ' || unit FROM collect.instance_cloud_metrics ORDER BY 1", ct));
        Assert.Equal(
            ["maintenance|solo|system-update", "member|solo|db.t3.small|gp2|available|Single-AZ|in-sync"],
            await RowsAsync(connection, "SELECT DISTINCT concat_ws('|', row_kind, item_id, action, instance_class, storage_type, state, availability, parameter_group_status) FROM collect.instance_cloud_state ORDER BY 1", ct));
        Assert.Equal(["0"], await RowsAsync(connection,
            "SELECT ((SELECT count(*) FROM collect.pg_instance_events) + (SELECT count(*) FROM collect.pg_instance_metrics) + (SELECT count(*) FROM collect.pg_instance_cluster))::text", ct));

        /* The four checks are 0 or 1 a minute, so an average would hide a passed limit. */
        Assert.All(
            aws.CloudWatch.Requests.SelectMany(r => r.MetricDataQueries).Where(q => q.MetricStat.Metric.MetricName.EndsWith("Check", StringComparison.Ordinal)),
            q => Assert.Equal("Maximum", q.MetricStat.Stat));

        var answer = await ToolAsync(store, ct);
        Assert.Equal("AWS", answer.GetProperty("provider").GetString());
        Assert.Equal(2, answer.GetProperty("events").GetArrayLength());
    });

    [Fact]
    public Task WithNoRoleAndNoCredentials_EveryRunSaysWhatToSet_AfterOneSearch() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var searches = 0;
        var now = new DateTime(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);
        var run = Runs(store, aws, new AwsHostCredentials(
            _ => { searches++; return Task.FromException(new AmazonClientException("no credentials")); }, () => now));

        foreach (var collector in s_collectors)
        {
            await run(collector, Host, null, ct);
            Assert.Equal(("SUCCESS", SqlServerRdsRun.NoCredentialsNote), await LastRunAsync(connection, collector, ct));
        }

        Assert.Equal(1, searches);
        Assert.Equal(0, aws.Rds.Calls);

        var answer = await ToolAsync(store, ct);
        Assert.Equal("precondition", answer.GetProperty("events_status").GetString());
        Assert.All(["events_note", "signals_note", "cluster_note", "pending_note"],
            note => Assert.Contains("No AWS credentials were found", answer.GetProperty(note).GetString(), StringComparison.Ordinal));

        now += AwsHostCredentials.NoneLifetime;
        await run(s_collectors[0], Host, null, ct);
        Assert.Equal(2, searches);

        await run(s_collectors[0], "sql.example.test", null, ct);
        var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal("SUCCESS", status);
        Assert.Contains("'sql.example.test', which is not an Amazon RDS endpoint name", message, StringComparison.Ordinal);
        Assert.True(CollectorHealthClassifier.DidNotLookReason(message) is not null);
    });

    [Fact]
    public Task ARefusal_IsANoteWithoutARole_AndPermissionsWithOne() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.Rds.Fault = new AmazonServiceException(
            "User is not authorized to perform: rds:DescribeEvents", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1", HttpStatusCode.Forbidden);
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        await run(s_collectors[0], Host, null, ct);
        var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal("SUCCESS", status);
        Assert.Contains(RdsEventsReader.DescribeEventsAction, message, StringComparison.Ordinal);
        Assert.Contains(CollectorHealthClassifier.DidNotLookNoteWords, message, StringComparison.Ordinal);

        await run(s_collectors[0], Host, "arn:aws:iam::123456789012:role/monitor", ct);
        (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Contains(RdsEventsReader.DescribeEventsAction, message, StringComparison.Ordinal);
    });

    [Theory]
    [InlineData(Host, Host)]
    [InlineData("tcp:" + Host + ",1433", Host)]
    [InlineData(Host + "\\SQLEXPRESS", Host)]
    public void TheHost_IsReadFromTheDataSource(string dataSource, string expected) =>
        Assert.Equal(expected, SqlServerRdsRun.HostOf($"Data Source={dataSource};Integrated Security=true"));

    private sealed class FakeAws
    {
        public FakeRds Rds { get; } = new();

        public RdsCloudWatchReaderTests.FakeCloudWatch CloudWatch { get; } = new();
    }

    /// <summary>One gp2 instance with a restart, a full tempdb volume and a queued update.</summary>
    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public Exception? Fault { get; set; }

        public int Calls { get; private set; }

        private readonly DateTime _at = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10)), DateTimeKind.Utc);

        public override Task<DescribeEventsResponse> DescribeEventsAsync(DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            Event Ev(int minute, string message, string category) => new()
            {
                Date = _at.AddMinutes(minute), Message = message, EventCategories = [category], SourceIdentifier = "solo", SourceType = SourceType.DbInstance,
            };

            return Fault is not null
                ? throw Fault
                : Task.FromResult(new DescribeEventsResponse
                {
                    Events = new[]
                    {
                        Ev(0, "DB instance restarted", "availability"),
                        Ev(1, "Storage for tempdb data files is almost full. Shrink the tempdb files, or reboot the DB instance to reset the file size.", "notification"),
                    }.Where(e => e.Date >= request.StartTime).ToList(),
                });
        }

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            return Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances =
                [
                    new DBInstance
                    {
                        DBInstanceIdentifier = request.DBInstanceIdentifier,
                        Endpoint = new Endpoint { Address = Host },
                        DBInstanceClass = "db.t3.small",
                        DBInstanceStatus = "available",
                        AllocatedStorage = 25,
                        StorageType = "gp2",
                        MultiAZ = false,
                        DBParameterGroups = [new DBParameterGroupStatus { ParameterApplyStatus = "in-sync" }],
                    },
                ],
            });
        }

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            return Task.FromResult(new DescribePendingMaintenanceActionsResponse
            {
                PendingMaintenanceActions =
                [
                    new ResourcePendingMaintenanceActions
                    {
                        ResourceIdentifier = "arn:aws:rds:us-east-1:123456789012:db:solo",
                        PendingMaintenanceActionDetails = [new PendingMaintenanceAction { Action = "system-update", Description = "test" }],
                    },
                ],
            });
        }
    }

    /// <summary>A run of one collector through the worker, with the worker's own dispatch.</summary>
    private static Func<string, string, string?, CancellationToken, Task> Runs(NpgsqlDataSource store, FakeAws aws, AwsHostCredentials credentials)
    {
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var verifier = RdsEndpointVerifier.ForTests(loginProbe: (_, _) => Task.FromResult<string?>(null));
        runner.UseRdsEventsIngestorForTests(new RdsInstanceEventsIngestor(store, verifier: verifier, roleRdsClientFactory: (_, _) => aws.Rds));
        runner.UseRdsMetricsIngestorForTests(new RdsInstanceMetricsIngestor(store, _ => aws.CloudWatch, _ => aws.Rds, verifier: verifier));
        runner.UseRdsClusterIngestorForTests(new RdsInstanceClusterIngestor(store, _ => aws.Rds, verifier: verifier));
        runner.UseAwsHostCredentialsForTests(credentials);

        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
            new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };

        return async (collector, host, role, ct) =>
        {
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = host, AwsRoleArn = role },
                ConnectionString = $"Data Source=tcp:{host},1433;User ID=none;Password=none",
                Target = new CollectorTargetInfo { IsAwsRds = true },
                StorageName = ServerName,
                ServerId = ServerId,
            };
            await worker.RunOnLoadAsync(
                new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime }, runner, collector, ServerId,
                StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest), ct);
        };
    }

    private static async Task<(string Status, string Message)> LastRunAsync(NpgsqlConnection connection, string collector, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT status, coalesce(error_message, '') FROM collect.collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC, log_id DESC LIMIT 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{collector} wrote no collection_log row");
        return (reader.GetString(0), reader.GetString(1));
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static async Task<JsonElement> ToolAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpInstanceEventsTools.GetInstanceEvents(store, ServerName, cancellationToken: ct));
        return doc.RootElement.Clone();
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the SQL Server on RDS test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.SqlServer, 17, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_aws_rds = TRUE WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, $2, $3, TRUE)", ServerId, ServerName, Host);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, store, ct);
    }
}
