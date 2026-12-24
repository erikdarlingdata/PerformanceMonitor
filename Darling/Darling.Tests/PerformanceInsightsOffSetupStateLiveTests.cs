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
using Amazon.PI;
using Amazon.RDS;
using Amazon.RDS.Model;
using Microsoft.Extensions.Logging;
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
using PiModel = Amazon.PI.Model;

namespace Darling.Tests;

/// <summary>
/// #11768: an RDS or Aurora target with Performance Insights turned off is a setup state, not a failure. Driven through the
/// ingestor and the worker against stub RDS and Performance Insights clients (no AWS) and the live store.
///
/// <para>The answer for an instance with it off is the Performance Insights <c>NotAuthorizedException</c> whose message names no IAM
/// action. That run is recorded under the named setup status (EXTENSION_MISSING), not ERROR and not PERMISSIONS; an IAM refusal
/// is still PERMISSIONS and a service fault is still ERROR. <c>DescribeDBInstances</c> reporting the instance off skips the
/// Performance Insights call. The service log carries one line when a server enters the state and one when a run reads again.
/// A target whose Performance Insights is turned back on reads samples on its next run, with no restart.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PerformanceInsightsOffSetupStateLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -117681;
    private const string ServerName = "pi-off-setup";
    private const string Collector = "pg_cpu_utilization";
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";

    /* What an instance with Performance Insights off answers: the not-authorized type, with no IAM action in it. */
    private const string OffAnswer = "The specified resource is not authorized for this account";

    private const string IamAnswer =
        "User: arn:aws:sts::123456789012:assumed-role/monitor/session is not authorized to perform: pi:GetResourceMetrics "
        + "on resource: arn:aws:pi:us-east-1:123456789012:metrics/rds/db-EXAMPLE because no identity-based policy allows the pi:GetResourceMetrics action";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>An RDS client that answers <c>DescribeDBInstances</c> with whatever the instance reports about Performance Insights.</summary>
    private sealed class StubRds : AmazonRDSClient
    {
        public StubRds()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        /// <summary>What the instance reports; null is a response that omits the field.</summary>
        public bool? PerformanceInsightsEnabled { get; set; } = true;

        public int DescribeCalls { get; private set; }

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
        {
            DescribeCalls++;

            return Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances = new List<DBInstance>
                {
                    new() { DbiResourceId = "db-EXAMPLE", PerformanceInsightsEnabled = PerformanceInsightsEnabled },
                },
            });
        }
    }

    /// <summary>A Performance Insights client that counts its calls and either answers with one CPU sample or raises <see cref="Fault"/>.</summary>
    private sealed class StubPi : AmazonPIClient
    {
        public StubPi()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        public Exception? Fault { get; set; }

        /// <summary>How many minutes before now the one sample is stamped.</summary>
        public int SampleMinutesAgo { get; set; } = 5;

        public int Calls { get; private set; }

        public override Task<PiModel.GetResourceMetricsResponse> GetResourceMetricsAsync(
            PiModel.GetResourceMetricsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;

            if (Fault is not null)
            {
                throw Fault;
            }

            var now = DateTime.UtcNow;
            var minute = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-SampleMinutesAgo);

            return Task.FromResult(new PiModel.GetResourceMetricsResponse
            {
                MetricList = new List<PiModel.MetricKeyDataPoints>
                {
                    new()
                    {
                        Key = new PiModel.ResponseResourceMetricKey { Metric = "os.cpuUtilization.total.avg" },
                        DataPoints = new List<PiModel.DataPoint> { new() { Timestamp = minute, Value = 12.5 } },
                    },
                },
            });
        }
    }

    /// <summary>A logger that keeps every entry's level and text, so a test counts entries by level and server and never reads their wording.</summary>
    private sealed class Lines : ILogger<DarlingWorker>
    {
        private readonly List<(LogLevel Level, string Text)> _entries = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_entries)
            {
                _entries.Add((logLevel, formatter(state, exception)));
            }
        }

        public int Count(LogLevel level, string server)
        {
            lock (_entries)
            {
                return _entries.Count(e => e.Level == level && e.Text.Contains(server, StringComparison.Ordinal));
            }
        }

        public int CountAtLevel(LogLevel level)
        {
            lock (_entries)
            {
                return _entries.Count(e => e.Level == level);
            }
        }
    }

    private static RdsCpuIngestor Ingestor(
        NpgsqlDataSource postgres, StubRds rds, StubPi pi, RdsLookupCache? lookups = null, ILogger? logger = null)
        => new(
            postgres,
            rdsClientFactory: _ => rds,
            piClientFactory: _ => pi,
            logger: logger,
            verifier: RdsEndpointVerifier.ForTests(enforce: false),
            lookups: lookups);

    private static DarlingWorker NewWorker(NpgsqlDataSource postgres, ILogger<DarlingWorker> log) => new(
        log,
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

    private static ServerRuntime Runtime()
    {
        var config = new MonitoredServer { Name = ServerName, Host = InstanceHost };
        return new ServerRuntime
        {
            Config = config,
            /* An instance endpoint on a closed local port: the CPU run reads only the host from it, and no connection is made. */
            ConnectionString = $"Host={InstanceHost};Port=1;Username=none;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
            StorageName = ServerName,
            ServerId = ServerId,
        };
    }

    /// <summary>One run of the CPU collector through the worker's own dispatch, against the stub clients.</summary>
    private static async Task RunThroughTheWorkerAsync(
        DarlingWorker worker, DarlingWorker.ServerLoopState server, DarlingCollectorRunner runner, CancellationToken ct)
    {
        worker.DispatchOverrideForTests = (_, overrideRuntime, overrideToken) => runner.IngestPgCpuAsync(overrideRuntime, overrideToken);

        var effective = StoreConfigProvider.ResolveSchedule(Collector, ServerId, worker.ScheduleOverridesForTest);
        await worker.RunOnLoadAsync(server, runner, Collector, ServerId, effective, ct);
    }

    private static DarlingCollectorRunner NewRunner(NpgsqlDataSource postgres, RdsCpuIngestor ingestor)
    {
        var runner = new DarlingCollectorRunner(
            postgres,
            new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(),
            installId: () => "0a1b2c3d");

        runner.UseRdsCpuIngestorForTests(ingestor);
        return runner;
    }

    /// <summary>
    /// Each answer lands under its own status. Performance Insights off, as the instance's Performance Insights call answers it
    /// and as <c>DescribeDBInstances</c> reports it, is the setup status. An IAM refusal is PERMISSIONS. A service fault is ERROR.
    /// The pre-check case still has a Performance Insights stub that would answer the off message, so the call count is what shows
    /// the call was skipped.
    /// </summary>
    [Theory]
    [InlineData("off answer", "EXTENSION_MISSING", 1)]
    [InlineData("iam refusal", "PERMISSIONS", 1)]
    [InlineData("service fault", "ERROR", 1)]
    [InlineData("describe reports off", "EXTENSION_MISSING", 0)]
    public async Task EachPerformanceInsightsAnswer_IsRecordedUnderItsOwnStatus(string answer, string expectedStatus, int expectedPiCalls)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Performance Insights off test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new StubRds();
            var pi = new StubPi
            {
                Fault = answer switch
                {
                    "iam refusal" => new PiModel.NotAuthorizedException(IamAnswer),
                    "service fault" => new PiModel.InternalServiceErrorException("Internal failure"),
                    _ => new PiModel.NotAuthorizedException(OffAnswer),
                },
            };

            if (answer == "describe reports off")
            {
                rds.PerformanceInsightsEnabled = false;
            }
            else if (answer == "off answer")
            {
                /* #11778: a describe that omits the field does not claim Performance Insights is on, so the call's own answer decides. */
                rds.PerformanceInsightsEnabled = null;
            }

            var runner = NewRunner(postgres, Ingestor(postgres, rds, pi));
            var runtime = Runtime();
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
            var worker = NewWorker(postgres, new Lines());

            await RunThroughTheWorkerAsync(worker, server, runner, ct);

            var (status, message) = await ReadRunAsync(connection, ct);
            Assert.Equal(expectedStatus, status);
            Assert.Equal(expectedPiCalls, pi.Calls);

            if (expectedStatus == CollectorRuntimePrecondition.ExtensionMissingStatus)
            {
                Assert.True(CollectorRuntimePrecondition.IsNamedSkip(status));
                Assert.Equal(PerformanceInsightsOffException.Sentence, message);
            }
        });
    }

    /// <summary>
    /// #11778: <c>DescribeDBInstances</c> reports Performance Insights on in this run, and Performance Insights answers
    /// <c>NotAuthorizedException</c> with a message that is no IAM refusal (a KMS key, a cross-account resource). That is not the
    /// instance-off state, so the run is not the setup status and its stored message is the AWS text, not the off sentence.
    /// </summary>
    [Fact]
    public async Task NotAuthorizedAfterDescribeReportsOn_KeepsItsAwsText_AndIsNotTheOffState()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Performance Insights off test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            const string KmsAnswer = "The KMS key used to encrypt Performance Insights data is not accessible to this account";

            var rds = new StubRds { PerformanceInsightsEnabled = true };
            var pi = new StubPi { Fault = new PiModel.NotAuthorizedException(KmsAnswer) };

            var runner = NewRunner(postgres, Ingestor(postgres, rds, pi, lookups: new RdsLookupCache()));
            var runtime = Runtime();
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
            var worker = NewWorker(postgres, new Lines());

            await RunThroughTheWorkerAsync(worker, server, runner, ct);

            var (status, message) = await ReadRunAsync(connection, ct);
            Assert.NotEqual(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
            Assert.NotEqual(PerformanceInsightsOffException.Sentence, message);
            Assert.Contains(KmsAnswer, message, StringComparison.Ordinal);
            Assert.Equal((1, 1), (rds.DescribeCalls, pi.Calls));
        });
    }

    /// <summary>
    /// Three runs with it off give one service-log line at Information for the server, and the run that reads again gives one more.
    /// The ingestor's own warning, which fired on every cycle, does not fire. Every run in the state still writes its row.
    /// </summary>
    [Fact]
    public async Task ThreeRunsWithItOff_LogOneLine_AndTheRunThatReadsAgainLogsOneMore()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Performance Insights off test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new StubRds { PerformanceInsightsEnabled = false };
            var pi = new StubPi();
            var workerLog = new Lines();
            var ingestorLog = new Lines();

            var runner = NewRunner(postgres, Ingestor(postgres, rds, pi, logger: ingestorLog));
            var runtime = Runtime();
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
            var worker = NewWorker(postgres, workerLog);

            for (var run = 0; run < 3; run++)
            {
                await RunThroughTheWorkerAsync(worker, server, runner, ct);
            }

            Assert.Equal(1, workerLog.Count(LogLevel.Information, ServerName));
            Assert.Equal(0, workerLog.Count(LogLevel.Warning, ServerName));
            Assert.Equal(0, workerLog.Count(LogLevel.Error, ServerName));
            Assert.Equal(0, ingestorLog.CountAtLevel(LogLevel.Warning));
            Assert.Equal(3, await CountRunsAsync(connection, CollectorRuntimePrecondition.ExtensionMissingStatus, ct));

            rds.PerformanceInsightsEnabled = true;

            await RunThroughTheWorkerAsync(worker, server, runner, ct);

            Assert.Equal(2, workerLog.Count(LogLevel.Information, ServerName));
            Assert.Equal(1, await CountRunsAsync(connection, "SUCCESS", ct));

            /* A second visit to the state logs its entry again, once. */
            rds.PerformanceInsightsEnabled = false;

            await RunThroughTheWorkerAsync(worker, server, runner, ct);
            await RunThroughTheWorkerAsync(worker, server, runner, ct);

            Assert.Equal(3, workerLog.Count(LogLevel.Information, ServerName));
        });
    }

    /// <summary>
    /// The cached path. With a resource id held from a run that read, Performance Insights answers the off message and the run is
    /// the setup state: the answer alone decides it, and the held id is dropped. The next run asks <c>DescribeDBInstances</c>, which
    /// reports the instance off, and skips the call. Once it is on again the next run reads samples, with no restart and no stale
    /// verdict held.
    /// </summary>
    [Fact]
    public async Task OffOnTheCachedPath_IsTheSetupState_AndTurningItBackOnReadsOnTheNextRun()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Performance Insights off test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new StubRds();
            var pi = new StubPi { SampleMinutesAgo = 6 };
            var ingestor = Ingestor(postgres, rds, pi, lookups: new RdsLookupCache());

            var read = await ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(1, read.Rows);
            Assert.Equal((1, 1), (rds.DescribeCalls, pi.Calls));

            /* Performance Insights is turned off: the held resource id skips DescribeDBInstances, and the call's own answer decides. */
            pi.Fault = new PiModel.NotAuthorizedException(OffAnswer);

            await Assert.ThrowsAsync<PerformanceInsightsOffException>(
                () => ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));

            Assert.Equal((1, 2), (rds.DescribeCalls, pi.Calls));

            /* The id was dropped, so this run asks DescribeDBInstances, which reports it off, and the call is skipped. */
            rds.PerformanceInsightsEnabled = false;

            await Assert.ThrowsAsync<PerformanceInsightsOffException>(
                () => ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));

            Assert.Equal((2, 2), (rds.DescribeCalls, pi.Calls));

            /* Turned back on: the next run reads. */
            rds.PerformanceInsightsEnabled = true;
            pi.Fault = null;
            pi.SampleMinutesAgo = 2;

            var again = await ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(1, again.Rows);
            Assert.Equal((3, 3), (rds.DescribeCalls, pi.Calls));
            Assert.Equal(2, await CountCpuRowsAsync(connection, ct));
        });
    }

    /// <summary>
    /// The decision on the answer itself, with no store. The Performance Insights not-authorized type with no IAM action in its
    /// message is the off state, whether raised directly or wrapped. The three IAM shapes, a service fault and a bad request are
    /// not, and a plain exception carrying the same words is not, because the type is what is asked first.
    /// </summary>
    [Theory]
    [InlineData("off answer", true)]
    [InlineData("off answer wrapped", true)]
    [InlineData("iam is not authorized to perform", false)]
    [InlineData("iam no identity-based policy allows", false)]
    [InlineData("iam AccessDenied", false)]
    [InlineData("service fault", false)]
    [InlineData("bad request", false)]
    [InlineData("same words, other type", false)]
    public void OnlyTheNotAuthorizedAnswerWithNoIamActionIsTheOffState(string answer, bool expectedOff)
    {
        Exception ex = answer switch
        {
            "off answer" => new PiModel.NotAuthorizedException(OffAnswer),
            "off answer wrapped" => new InvalidOperationException("wrapped", new PiModel.NotAuthorizedException(OffAnswer)),
            "iam is not authorized to perform" => new PiModel.NotAuthorizedException("User: arn:aws:iam::123456789012:user/monitor is not authorized to perform: pi:GetResourceMetrics"),
            "iam no identity-based policy allows" => new PiModel.NotAuthorizedException("The request was refused: no identity-based policy allows pi:GetResourceMetrics"),
            "iam AccessDenied" => new PiModel.NotAuthorizedException("AccessDeniedException"),
            "service fault" => new PiModel.InternalServiceErrorException("Internal failure"),
            "bad request" => new PiModel.InvalidArgumentException("The specified metric is not a known metric"),
            _ => new InvalidOperationException(OffAnswer),
        };

        Assert.Equal(expectedOff, PerformanceInsightsOffException.IsOffAnswer(ex));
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

    private static async Task<(string Status, string Message)> ReadRunAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the run wrote no collection_log row");
        var run = (reader.GetString(0), reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
        Assert.False(await reader.ReadAsync(ct), "the run wrote more than one collection_log row");
        return run;
    }

    private static async Task<long> CountRunsAsync(NpgsqlConnection connection, string status, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT COUNT(*) FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND status = $3", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Collector);
        command.Parameters.AddWithValue(status);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> CountCpuRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand("SELECT COUNT(*) FROM collect.pg_cpu_utilization WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_cpu_utilization WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
