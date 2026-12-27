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
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: the <c>pg_instance_events</c> collector through the worker's own dispatch, against a fake RDS client (no AWS) and the live
/// store. A role without <c>rds:DescribeEvents</c> is stored as PERMISSIONS naming the action while the next collector still runs, the
/// same events read twice are stored once, and a stock PostgreSQL target is not served by the collector at all.
/// </summary>
[Collection("live-postgres")]
public sealed class PgInstanceEventsLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -120561;
    private const string ServerName = "pg-instance-events";
    private const string Collector = "pg_instance_events";
    private const string OtherCollector = "pg_cpu_utilization";
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public List<Event> Events { get; init; } = [];

        public Exception? Fault { get; set; }

        /// <summary>Set: every page says that another one follows.</summary>
        public string? Marker { get; set; }

        public int Calls { get; private set; }

        /// <summary>The start of the last read's window.</summary>
        public DateTime? AskedFrom { get; private set; }

        public override Task<DescribeEventsResponse> DescribeEventsAsync(
            DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            AskedFrom = request.StartTime;

            if (Fault is not null)
            {
                throw Fault;
            }

            return Task.FromResult(new DescribeEventsResponse
            {
                Events = Events.Where(e => e.Date >= request.StartTime).ToList(),
                Marker = Marker,
            });
        }
    }

    private static Event Ev(int minutesAgo, string message, string category) => new()
    {
        /* AWS stamps events to the millisecond. A date with .NET ticks would be stored rounded to the microsecond and read back as an earlier watermark. */
        Date = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-minutesAgo)), DateTimeKind.Utc),
        Message = message,
        EventCategories = [category],
        SourceIdentifier = "solo",
        SourceType = SourceType.DbInstance,
    };

    private static DarlingWorker NewWorker(NpgsqlDataSource postgres) => new(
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

    private static DarlingCollectorRunner NewRunner(NpgsqlDataSource postgres, FakeRds rds)
    {
        var runner = new DarlingCollectorRunner(
            postgres,
            new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(),
            installId: () => "0a1b2c3d");

        runner.UseRdsEventsIngestorForTests(new RdsInstanceEventsIngestor(
            postgres, rdsClientFactory: _ => rds, verifier: RdsEndpointVerifier.ForTests(enforce: false)));
        return runner;
    }

    /// <summary>One run of a collector through the worker's own dispatch. The events collector goes to the real ingest, any other to an empty success.</summary>
    private static async Task RunAsync(DarlingWorker worker, ServerRuntime runtime, DarlingCollectorRunner runner, string collector, CancellationToken ct)
    {
        worker.DispatchOverrideForTests = (name, overrideRuntime, overrideToken) => name == Collector
            ? runner.IngestPgInstanceEventsAsync(overrideRuntime, overrideToken)
            : Task.FromResult(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements));

        var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
        var effective = StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest);
        await worker.RunOnLoadAsync(server, runner, collector, ServerId, effective, ct);
    }

    [Fact]
    public async Task ARefusedCall_IsStoredAsPermissionsNamingTheAction_AndTheNextCollectorStillRuns()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new FakeRds
            {
                Fault = new AmazonServiceException(
                    "User is not authorized to perform: rds:DescribeEvents", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1",
                    HttpStatusCode.Forbidden),
            };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            await RunAsync(worker, runtime, runner, OtherCollector, ct);

            var (status, message) = await ReadRunAsync(connection, Collector, ct);
            Assert.Contains(RdsEventsReader.DescribeEventsAction, message, StringComparison.Ordinal);
            Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);

            var (otherStatus, _) = await ReadRunAsync(connection, OtherCollector, ct);
            Assert.Equal("SUCCESS", otherStatus);
            Assert.Equal(0, await CountEventsAsync(connection, ct));
        });
    }

    /// <summary>#13326: the note names the source, with and without a new event, and the run still counts as one that looked.</summary>
    [Fact]
    public async Task AReadThatThePageLimitCut_SaysSoInItsRunNote_AndStaysAGoodRun()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new FakeRds { Events = [Ev(40, "DB instance restarted", "availability")], Marker = "more" };
            var runner = NewRunner(postgres, rds);
            var worker = NewWorker(postgres);

            /* #13386: nothing stored after a cut read is no quiet answer, and rows keep a note of it. */
            var empty = new FakeRds { Events = [], Marker = "more" };
            await RunAsync(NewWorker(postgres), Runtime(), NewRunner(postgres, empty), Collector, ct);
            async Task<System.Text.Json.Nodes.JsonNode> AskAsync() => System.Text.Json.Nodes.JsonNode.Parse(
                await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 1, cancellationToken: ct))!;
            var quiet = await AskAsync();
            Assert.Equal("unavailable", (string?)(quiet["status"] ?? quiet["events_status"]));

            foreach (var marker in new[] { "more", "more", null })
            {
                rds.Marker = marker;
                await RunAsync(worker, Runtime(), runner, Collector, ct);
                var (status, message) = await ReadRunAsync(connection, Collector, ct);
                Assert.Equal("SUCCESS", status);
                Assert.Equal(marker is not null, message.Contains("solo", StringComparison.Ordinal));
            }

            Assert.Equal(1, await CountEventsAsync(connection, ct));
            Assert.NotNull((string?)(await AskAsync())["events_note"]);
            using var good = new NpgsqlCommand(
                $"SELECT count(*) FROM collect.collection_log WHERE server_id = $1 AND collector_name = $2 AND {CollectorWatchRules.GoodRunPredicateSql}", connection);
            good.Parameters.AddWithValue(ServerId);
            good.Parameters.AddWithValue(Collector);
            Assert.Equal(4L, await good.ExecuteScalarAsync(ct));
        });
    }

    [Fact]
    public async Task TheSameEventsReadTwice_AreStoredOnce()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new FakeRds
            {
                Events = [Ev(40, "DB instance restarted", "availability"), Ev(20, "Finished applying modified parameter group", "configuration change")],
            };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(2, await CountEventsAsync(connection, ct));

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(2, await CountEventsAsync(connection, ct));

            rds.Events.Add(Ev(5, "Multi-AZ instance failover completed", "failover"));
            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(3, await CountEventsAsync(connection, ct));

            using var kinds = new NpgsqlCommand(
                "SELECT event_kind FROM collect.pg_instance_events WHERE server_id = $1 ORDER BY event_time", connection);
            kinds.Parameters.AddWithValue(ServerId);
            var stored = new List<string>();
            await using (var reader = await kinds.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    stored.Add(reader.GetString(0));
                }
            }

            Assert.Equal(["restart", "parameter_change", "failover"], stored);
        });
    }

    [Fact]
    public async Task ALatePublishedEvent_AndASecondEventInTheSameMillisecond_AreStored_AndARepeatIsNot()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var first = Ev(20, "DB instance restarted", "availability");
            var rds = new FakeRds { Events = [first] };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(1, await CountEventsAsync(connection, ct));

            /* AWS publishes one event after a newer one is stored, and stamps a second event with the same time as the first. Both sat at or
               before the watermark, which the old read dropped (#12056). */
            rds.Events.Add(Ev(40, "Backup finished late", "backup"));
            rds.Events.Add(new Event
            {
                Date = first.Date,
                Message = "Finished applying modified parameter group",
                EventCategories = ["configuration change"],
                SourceIdentifier = "solo",
                SourceType = SourceType.DbInstance,
            });

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(3, await CountEventsAsync(connection, ct));

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(3, await CountEventsAsync(connection, ct));
        });
    }

    [Fact]
    public async Task AnEventPublishedHoursAfterANewerStoredOne_IsStored_AndARepeatIsNot()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new FakeRds { Events = [Ev(20, "DB instance restarted", "availability")] };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(1, await CountEventsAsync(connection, ct));

            /* #12119: AWS publishes an event stamped five hours before the newest stored one. The one hour overlap never asked for it. */
            rds.Events.Add(Ev(320, "Backup finished late", "backup"));

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(2, await CountEventsAsync(connection, ct));

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(2, await CountEventsAsync(connection, ct));
        });
    }

    /// <summary>#13314: AWS still holds the days that it refused to show, so the first good read stores them, and the page's start says so.</summary>
    [Fact]
    public async Task AfterARefusedWeek_TheFirstGoodReadStoresTheMissedDays_StartsThePanelThere_AndRaisesNothingForThem()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            const int Day = 24 * 60;
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-7)));
            var rds = new FakeRds
            {
                Events = [Ev(10 * Day, "Backup finished", "backup"), Ev(6 * Day, "DB instance restarted", "availability"), Ev(4 * Day, "Free storage is low", "low storage"), Ev(2 * Day, "Failover completed", "failover")],
                Fault = new AmazonServiceException(
                    "User is not authorized to perform: rds:DescribeEvents", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1", HttpStatusCode.Forbidden),
            };
            var runner = NewRunner(postgres, rds);
            var runtime = Runtime();
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(0, await CountEventsAsync(connection, ct));

            rds.Fault = null;
            var granted = DateTime.UtcNow;
            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(4, await CountEventsAsync(connection, ct));
            var firstAsked = rds.AskedFrom!.Value;

            /* A window is a week at most, so the page is a week back to have the start of the read in it. */
            var asOf = granted.AddDays(-8).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            var tool = await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, hours_back: 168, as_of: asOf, cancellationToken: ct);
            using (var web = JsonDocument.Parse(await WebDataStartNote.AddAsync(postgres, "get_pg_instance_events", ServerName, 168, asOf, tool, null, ct)))
            {
                var start = web.RootElement.GetProperty("data_start_utc").GetDateTime().ToUniversalTime();
                Assert.InRange((start - firstAsked).TotalMinutes, -5, 5);
            }

            /* The storage alert reads the metrics, and the daily report the events of its own day. */
            Assert.Empty((await new DarlingPostgresAlertReadAdapter(postgres).GetStorageAsync(ServerId, ct)).Volumes);
            Assert.Empty(await new DailyHealthReportBuilder(postgres).ReadInstanceEventsAsync([ServerId], granted.AddDays(-1), granted, ct));

            await RunAsync(worker, runtime, runner, Collector, ct);
            Assert.Equal(4, await CountEventsAsync(connection, ct));
            Assert.Equal(rds.Events[^1].Date!.Value.AddDays(-1), rds.AskedFrom!.Value);
        });
    }

    [Fact]
    public async Task ARoleThatCannotBeRefreshedDuringTheEventsCall_ReachesTheWorkerAsTheRoleFault_NotAMissingGrant()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live instance events test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            var rds = new FakeRds
            {
                Fault = AwsRoleAssumeException.ForNotAllowed(new AwsRoleKey("arn:aws:iam::123456789012:role/monitoring-reader", null), "us-east-1"),
            };

            var thrown = await Record.ExceptionAsync(() => NewRunner(postgres, rds).IngestPgInstanceEventsAsync(Runtime(), ct));

            Assert.IsType<AwsRoleAssumeException>(thrown);
        });
    }

    [Fact]
    public async Task AStockPostgresTarget_IsNotServedByTheCollector_AndAnRdsOrAuroraTargetIs()
    {
        var stock = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql };
        Assert.False(CollectorCatalog.AppliesTo(Collector, stock));
        Assert.True(CollectorCatalog.AppliesTo(Collector, new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = true }));
        Assert.True(CollectorCatalog.AppliesTo(Collector, new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAwsRds = true }));

        /* A host that is no RDS or Aurora endpoint never reaches the control plane, whatever dispatches it. */
        var rds = new FakeRds();
        var ingestor = new RdsInstanceEventsIngestor(
            NpgsqlDataSource.Create("Host=localhost;Port=1;Username=none;Password=none;Database=none"),
            rdsClientFactory: _ => rds, verifier: RdsEndpointVerifier.ForTests(enforce: false));

        var outcome = await ingestor.IngestAsync(ServerId, ServerName, "pg.internal.example", cancellationToken: TestContext.Current.CancellationToken);

        Assert.False(outcome.SourceReached);
        Assert.Equal(0, rds.Calls);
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
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC, log_id DESC LIMIT 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{collector} wrote no collection_log row");
        return (reader.GetString(0), reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
    }

    private static async Task<long> CountEventsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand("SELECT COUNT(*) FROM collect.pg_instance_events WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_events WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
