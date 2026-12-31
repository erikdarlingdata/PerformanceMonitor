/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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

/// <summary>#13272: an AWS read of a PostgreSQL server that gets no answer, through the worker's own dispatch, over a scripted AWS client (no AWS) and a live store.</summary>
// #1776 own-store: each test mints its store through ScratchPostgres.
public sealed class RdsReadLimitLiveTests
{
    private const int ServerId = 913272;
    private const string ServerName = "pg-on-rds";
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string Role = "arn:aws:iam::123456789012:role/monitor";

    private static readonly string[] s_logCollectors = ["pg_deadlocks", "pg_log_events", "pg_plan_capture"];

    private static readonly string[] s_otherCollectors =
        ["pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "pg_cpu_utilization", "pg_wait_insights"];

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AReadWithoutAnAnswer_IsAnErrorThatIsTriedLessOften_AndNeverEndsThePass(bool theRoleGetsNoAnswer)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the AWS time limit test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        var never = new TaskCompletionSource<AWSCredentials>();
        var roles = new AwsRoleCredentialCache(AwsRoleAllowlist.From([Role]), source: _ => never.Task);
        using var rds = new SilentRds { AnswersCalls = false };
        var runner = Runner(store, rds, roles);
        var runtime = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = Host, AwsRoleArn = theRoleGetsNoAnswer ? Role : null },
            ConnectionString = $"Host={Host};Port=1;Username=none;Password=none;Database=none;Timeout=1",
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAwsRds = true },
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
            new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };
        var state = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };

        foreach (var collector in (string[])[.. s_logCollectors, .. s_otherCollectors])
        {
            for (var i = 0; i <= RefusedCollectorBackoff.FreeRefusals; i++)
            {
                await worker.RunOnLoadAsync(
                    state, runner, collector, ServerId, StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest), ct);

                var (status, message) = await LastRunAsync(connection, collector, ct);
                Assert.True(status == "ERROR", $"{collector}: {status} {message}");
                Assert.Equal(theRoleGetsNoAnswer, message.Contains(Role, StringComparison.Ordinal));
            }

            /* The streak, because a collector that runs once an hour is never moved past its own next slot. */
            Assert.Equal(RefusedCollectorBackoff.FreeRefusals + 1, state.RefusedBackoff.Streak(collector));
        }

        Assert.Equal(theRoleGetsNoAnswer, rds.Calls == 0);
        never.SetException(new AmazonClientException("the test is over"));
    }

    [Fact]
    public async Task ADownloadThatRunsOutOfTime_KeepsThePosition_AndACancelledPassStaysCancelled()
    {
        var ct = TestContext.Current.CancellationToken;
        using var rds = new SilentRds();
        var log = new RdsLogSource(_ => rds, verifier: RdsEndpointVerifier.ForTests(enforce: false));
        var first = await log.ReadNewestAsync(Host, ct);
        log.CommitResume(first!.Value.Resume);

        rds.AnswersDownloads = false;
        using var cancelled = new CancellationTokenSource();
        cancelled.CancelAfter(TimeSpan.FromMilliseconds(50));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => log.ReadNewestAsync(Host, cancelled.Token));

        var limited = new RdsLogSource(_ => rds, verifier: RdsEndpointVerifier.ForTests(enforce: false)) { DownloadLimit = TimeSpan.Zero };
        limited.CommitResume(first.Value.Resume);

        for (var i = 0; i < 2; i++)
        {
            rds.LastMarker = null;
            await Assert.ThrowsAsync<RdsRunTimeoutException>(() => limited.ReadNewestAsync(Host, ct));
            Assert.Equal(SilentRds.NextMarker, rds.LastMarker);
        }

        rds.AnswersDownloads = true;
        rds.LastMarker = null;
        await log.ReadNewestAsync(Host, ct);
        Assert.Equal(SilentRds.NextMarker, rds.LastMarker);

        using var silent = new SilentRds { AnswersCalls = false };
        var listing = new RdsLogSource(_ => silent, verifier: RdsEndpointVerifier.ForTests(enforce: false)) { CallLimit = TimeSpan.Zero };
        await Assert.ThrowsAsync<RdsRunTimeoutException>(() => listing.ReadNewestAsync(Host, ct));
    }

    private static DarlingCollectorRunner Runner(NpgsqlDataSource store, SilentRds rds, AwsRoleCredentialCache roles)
    {
        var verifier = RdsEndpointVerifier.ForTests(loginProbe: (_, _) => Task.FromResult<string?>(null));
        RdsLogSource Logs() => new(verifier: verifier, roles: roles, roleClientFactory: (_, _) => rds) { CallLimit = TimeSpan.Zero };
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d", logHashKey: TestLogHashKeys.Fixed)
        {
            AwsRolesForTests = roles,
            TargetLogSettingsForTests = (TimezoneIsUtc: true, UsesCsvlog: false),
        };
        runner.UseRdsDeadlockIngestorForTests(new RdsDeadlockIngestor(store, Logs()));
        runner.UseRdsLogEventIngestorForTests(new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, Logs()));
        runner.UseRdsPlanIngestorForTests(new RdsPlanIngestor(store, Logs()));
        runner.UseRdsCpuIngestorForTests(new RdsCpuIngestor(store, verifier: verifier, roleRdsClientFactory: (_, _) => rds));
        runner.UseRdsWaitsIngestorForTests(new RdsWaitInsightsIngestor(store, verifier: verifier, roleRdsClientFactory: (_, _) => rds));
        runner.UseRdsEventsIngestorForTests(new RdsInstanceEventsIngestor(store, verifier: verifier, roleRdsClientFactory: (_, _) => rds));
        runner.UseRdsMetricsIngestorForTests(new RdsInstanceMetricsIngestor(store, rdsClientFactory: _ => rds, verifier: verifier));
        runner.UseRdsClusterIngestorForTests(new RdsInstanceClusterIngestor(store, _ => rds, verifier: verifier));
        runner.UseAwsHostCredentialsForTests(new AwsHostCredentials(_ => Task.CompletedTask) { RunLimit = TimeSpan.Zero });
        return runner;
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

    /// <summary>An RDS client that can wait like an endpoint with no route. The wait ends after 20 seconds, so a read with no limit fails the test instead of hanging it.</summary>
    private sealed class SilentRds() : AmazonRDSClient(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
    {
        internal const string NextMarker = "7:512";

        public bool AnswersCalls { get; init; } = true;

        public bool AnswersDownloads { get; set; } = true;

        public int Calls { get; private set; }

        public string? LastMarker { get; set; }

        private async Task AnswerAsync(bool answers, CancellationToken token)
        {
            Calls++;

            if (!answers)
            {
                await Task.Delay(TimeSpan.FromSeconds(20), token);
                throw new InvalidOperationException("The read had no time limit.");
            }
        }

        public override async Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
        {
            await AnswerAsync(AnswersCalls, cancellationToken);
            return new DescribeDBInstancesResponse { DBInstances = [] };
        }

        public override async Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
        {
            await AnswerAsync(AnswersCalls, cancellationToken);
            return new DescribeDBLogFilesResponse { DescribeDBLogFiles = [new DescribeDBLogFilesDetails { LogFileName = "error/postgresql.log", LastWritten = 1 }] };
        }

        public override async Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            LastMarker = request.Marker;
            await AnswerAsync(AnswersDownloads, cancellationToken);
            return new DownloadDBLogFilePortionResponse { LogFileData = "", Marker = NextMarker, AdditionalDataPending = false };
        }
    }
}
