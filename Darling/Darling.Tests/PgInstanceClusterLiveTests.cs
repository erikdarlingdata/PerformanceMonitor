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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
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
/// #12056: the <c>pg_instance_cluster</c> collector through the worker's own dispatch, against a fake RDS client (no AWS) and the live
/// store, and its snapshot read back by <c>get_pg_instance_events</c>. The members and roles the endpoint check already received are stored
/// as one snapshot per run, a member whose parameter group waits for a reboot is flagged, and the newest snapshot is the whole picture.
/// </summary>
[Collection("live-postgres")]
public sealed class PgInstanceClusterLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -120564;
    private const string ServerName = "pg-instance-cluster";
    private const string Collector = "pg_instance_cluster";
    private const string WriterHost = "shared.cluster-abc123.us-east-1.rds.amazonaws.com";
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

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

    private static ServerRuntime Runtime(string host) => new()
    {
        Config = new MonitoredServer { Name = ServerName, Host = host },
        /* An RDS endpoint on a closed local port: the run reads only the host from it, and no connection is made. */
        ConnectionString = $"Host={host};Port=1;Username=none;Password=none;Database=none;Timeout=3",
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAwsRds = true },
        StorageName = ServerName,
        ServerId = ServerId,
    };

    /// <summary>The ingest checks the endpoint for real (enforce: true), so the members come from the same describe answer the check holds.</summary>
    private static DarlingCollectorRunner NewRunner(NpgsqlDataSource postgres, FakeRds rds, Func<DateTime>? clock = null)
    {
        var runner = new DarlingCollectorRunner(
            postgres,
            new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(),
            installId: () => "0a1b2c3d");

        runner.UseRdsClusterIngestorForTests(new RdsInstanceClusterIngestor(
            postgres,
            rdsClientFactory: _ => rds,
            verifier: RdsEndpointVerifier.ForTests(clock, enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null))));
        return runner;
    }

    /// <summary>One run of the collector through the worker's own dispatch.</summary>
    private static async Task RunAsync(
        DarlingWorker worker, ServerRuntime runtime, DarlingCollectorRunner runner, CancellationToken ct, string collector = Collector)
    {
        worker.DispatchOverrideForTests = (name, overrideRuntime, overrideToken) => name == Collector
            ? runner.IngestPgInstanceClusterAsync(overrideRuntime, overrideToken)
            : Task.FromResult(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements));

        var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
        var effective = StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest);
        await worker.RunOnLoadAsync(server, runner, collector, ServerId, effective, ct);
    }

    [Fact]
    public async Task TheMembersAndTheirRoles_AreStoredAsASnapshot_AndAPendingRebootMemberIsFlagged()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var rds = new FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members =
                [
                    new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" },
                    new DBClusterMember { DBInstanceIdentifier = "shared-b", IsClusterWriter = false, DBClusterParameterGroupStatus = "pending-reboot" },
                ],
            };

            var now = DateTime.UtcNow;
            var runner = NewRunner(postgres, rds, () => now);
            var runtime = Runtime(WriterHost);
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, ct);

            Assert.Equal(["member:shared-a:writer:in-sync", "member:shared-b:reader:pending-reboot"], await StoredAsync(connection, ct));
            Assert.Equal("SUCCESS", (await ReadRunAsync(connection, ct)).Status);

            /* The members are what the endpoint check already held: a second run inside its hour asks AWS for nothing more. */
            await RunAsync(worker, runtime, runner, ct);
            Assert.Equal(1, rds.ClusterDescribes);
            Assert.Equal(4, (await StoredAsync(connection, ct)).Length);

            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.False(answer.TryGetProperty("status", out _));

            var members = answer.GetProperty("cluster_members").EnumerateArray().ToList();
            Assert.Equal(["shared-a", "shared-b"], members.Select(m => m.GetProperty("member_id").GetString()).ToArray());
            Assert.Equal(["writer", "reader"], members.Select(m => m.GetProperty("role").GetString()).ToArray());
            Assert.Equal([false, true], members.Select(m => m.GetProperty("pending_reboot").GetBoolean()).ToArray());
            Assert.Equal("pending-reboot", members[1].GetProperty("parameter_group_status").GetString());
            Assert.True(members[0].GetProperty("observed_age_minutes").GetInt32() >= 0);

            /* The newest snapshot is the whole picture: once AWS is asked again and a member has left, the read no longer shows it. */
            rds.Members = [new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" }];
            now = now.AddMinutes(61);
            await RunAsync(worker, runtime, runner, ct);
            Assert.Equal(2, rds.ClusterDescribes);

            var after = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.Equal(["shared-a"], after.GetProperty("cluster_members").EnumerateArray().Select(m => m.GetProperty("member_id").GetString()).ToArray());
        });
    }

    [Fact]
    public async Task AQueuedMaintenanceAction_IsStoredWithItsDates_ServedAsPendingMaintenance_AndGoesWhenAwsFinishesIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var apply = DateTime.UtcNow.AddDays(3);
            var auto = DateTime.UtcNow.AddDays(30);
            var rds = new FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members = [new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" }],
                PendingActions =
                [
                    new PendingMaintenanceAction
                    {
                        Action = "system-update",
                        Description = "New Aurora PostgreSQL release available",
                        CurrentApplyDate = apply,
                        AutoAppliedAfterDate = auto,
                        OptInStatus = "next-maintenance",
                    },
                ],
            };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime(WriterHost);
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, ct);

            /* The cluster identifier is the filter and the stored id, never the ARN AWS reports the action under. */
            /* The one member is asked too (#12056), by its instance id, and has nothing queued here. */
            Assert.Equal(["db-cluster-id", "db-instance-id"], rds.PendingRequests.Select(r => r.Filters.Single().Name).ToArray());
            var request = rds.PendingRequests[0];
            Assert.Equal("db-cluster-id", request.Filters.Single().Name);
            Assert.Equal(["shared"], request.Filters.Single().Values.ToArray());
            Assert.Equal(["maintenance:shared::", "member:shared-a:writer:in-sync"], await StoredAsync(connection, ct));

            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            var action = Assert.Single(answer.GetProperty("pending_maintenance").EnumerateArray());
            Assert.Equal("shared", action.GetProperty("source_id").GetString());
            Assert.Equal("system-update", action.GetProperty("action").GetString());
            Assert.Equal("New Aurora PostgreSQL release available", action.GetProperty("description").GetString());
            Assert.Equal("next-maintenance", action.GetProperty("opt_in_status").GetString());
            Assert.True(DateTime.Parse(action.GetProperty("current_apply_date").GetString()!).ToUniversalTime() > DateTime.UtcNow.AddDays(2));
            Assert.True(DateTime.Parse(action.GetProperty("auto_applied_after_date").GetString()!).ToUniversalTime() > DateTime.UtcNow.AddDays(29));

            /* AWS finishes the action: the next snapshot holds no maintenance row, so the read no longer shows it. */
            rds.PendingActions = [];
            await RunAsync(worker, runtime, runner, ct);

            var after = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.Empty(after.GetProperty("pending_maintenance").EnumerateArray());
            Assert.Single(after.GetProperty("cluster_members").EnumerateArray());
        });
    }

    [Fact]
    public async Task AWriterEndpoint_ReadsItsMemberInstancesEventsAndMaintenance_UnderTheirOwnIds()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var rds = new FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members =
                [
                    new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" },
                    new DBClusterMember { DBInstanceIdentifier = "shared-b", IsClusterWriter = false, DBClusterParameterGroupStatus = "in-sync" },
                ],
            };
            rds.InstancePendingActions["shared-b"] =
                [new PendingMaintenanceAction { Action = "system-update", Description = "Patch the reader", OptInStatus = "next-maintenance" }];

            var stamp = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-30)), DateTimeKind.Utc);
            rds.Events.Add(new Event { Date = stamp, Message = "Failover completed", EventCategories = ["failover"], SourceIdentifier = "shared", SourceType = SourceType.DbCluster });
            rds.Events.Add(new Event { Date = stamp.AddMinutes(5), Message = "DB instance restarted", EventCategories = ["availability"], SourceIdentifier = "shared-b", SourceType = SourceType.DbInstance });

            var runner = NewRunner(postgres, rds);
            runner.UseRdsEventsIngestorForTests(new RdsInstanceEventsIngestor(
                postgres, rdsClientFactory: _ => rds, verifier: RdsEndpointVerifier.ForTests(null, enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null))));
            var runtime = Runtime(WriterHost);
            var worker = NewWorker(postgres);

            worker.DispatchOverrideForTests = (name, overrideRuntime, overrideToken) => name switch
            {
                "pg_instance_cluster" => runner.IngestPgInstanceClusterAsync(overrideRuntime, overrideToken),
                "pg_instance_events" => runner.IngestPgInstanceEventsAsync(overrideRuntime, overrideToken),
                _ => Task.FromResult(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements)),
            };

            foreach (var collector in new[] { "pg_instance_cluster", "pg_instance_events" })
            {
                var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
                await worker.RunOnLoadAsync(server, runner, collector, ServerId, StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest), ct);
            }

            /* The cluster is asked as a cluster and each member as an instance, so a restart reported against the instance is not lost. */
            Assert.Equal(
                ["db-cluster:shared", "db-instance:shared-a", "db-instance:shared-b"],
                rds.EventRequests.Select(r => r.SourceType.Value + ":" + r.SourceIdentifier).ToArray());

            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            var events = answer.GetProperty("events").EnumerateArray()
                .Select(e => e.GetProperty("source_type").GetString() + ":" + e.GetProperty("source_id").GetString() + ":" + e.GetProperty("event_kind").GetString())
                .ToArray();
            Assert.Equal(["db-instance:shared-b:restart", "db-cluster:shared:failover"], events);

            var action = Assert.Single(answer.GetProperty("pending_maintenance").EnumerateArray());
            Assert.Equal("shared-b", action.GetProperty("source_id").GetString());
            Assert.Equal("Patch the reader", action.GetProperty("description").GetString());
        });
    }

    /// <summary>#13303: the web reply. The run that AWS refused the maintenance list stored the member, so the instances start there.</summary>
    [Fact]
    public async Task ARunThatStoredTheMembers_StartsTheInstancesPanel_AndTheMaintenanceListStartsWhenAwsGivesIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres', created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-10)));
            var rds = new FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members = [new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" }],
                PendingThrow = new Amazon.Runtime.AmazonServiceException(
                    "User is not authorized to perform: rds:DescribePendingMaintenanceActions", (Exception?)null, Amazon.Runtime.ErrorType.Sender,
                    "AccessDenied", "req-1", System.Net.HttpStatusCode.Forbidden),
            };
            var runner = NewRunner(postgres, rds);
            var runtime = Runtime(WriterHost);
            var worker = NewWorker(postgres);

            async Task<JsonElement> PanelStartsAsync()
            {
                var tool = await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct);
                using var web = JsonDocument.Parse(await WebDataStartNote.AddAsync(postgres, "get_pg_instance_events", ServerName, 24, null, tool, null, ct));
                Assert.Single(web.RootElement.GetProperty("cluster_members").EnumerateArray());
                return web.RootElement.TryGetProperty("panel_starts", out var starts) ? starts.Clone() : default;
            }

            void AssertStart(JsonElement starts, string panel, int hoursAgo)
            {
                Assert.True(starts.ValueKind == JsonValueKind.Object && starts.TryGetProperty(panel, out _), $"{panel} has no start");
                var expected = DateTime.UtcNow.AddHours(-hoursAgo);
                Assert.InRange(starts.GetProperty(panel).GetProperty("data_start_utc").GetDateTime().ToUniversalTime(), expected.AddMinutes(-6), expected.AddMinutes(6));
            }

            await RunAsync(worker, runtime, runner, ct);
            Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, (await ReadRunAsync(connection, ct)).Status);
            await CopyRunBackAsync(connection, hours: 10, ct);
            var refused = await PanelStartsAsync();
            AssertStart(refused, "cluster_members", hoursAgo: 10);
            Assert.False(refused.TryGetProperty("pending_maintenance", out _));

            rds.PendingThrow = null;
            await RunAsync(worker, runtime, runner, ct);
            Assert.Equal("SUCCESS", (await ReadRunAsync(connection, ct)).Status);
            var given = await PanelStartsAsync();
            AssertStart(given, "cluster_members", hoursAgo: 10);
            AssertStart(given, "pending_maintenance", hoursAgo: 0);
        });
    }

    [Fact]
    public async Task ARefusedPendingMaintenanceCall_IsStoredAsPermissionsNamingTheAction_TheOtherCollectorsRun_AndTheMembersAreStillStored()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);

            var rds = new FakeRds
            {
                ClusterEndpoint = WriterHost,
                Members = [new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" }],
                PendingThrow = new Amazon.Runtime.AmazonServiceException(
                    "User is not authorized to perform: rds:DescribePendingMaintenanceActions", (Exception?)null, Amazon.Runtime.ErrorType.Sender,
                    "AccessDenied", "req-1", System.Net.HttpStatusCode.Forbidden),
            };

            var runner = NewRunner(postgres, rds);
            var runtime = Runtime(WriterHost);
            var worker = NewWorker(postgres);

            await RunAsync(worker, runtime, runner, ct);
            await RunAsync(worker, runtime, runner, ct, collector: "pg_cpu_utilization");

            var (status, message) = await ReadRunAsync(connection, ct);
            Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
            Assert.Contains(RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction, message, StringComparison.Ordinal);

            using (var other = new NpgsqlCommand(
                "SELECT status FROM collection_log WHERE server_id = $1 AND collector_name = 'pg_cpu_utilization' ORDER BY collection_time DESC LIMIT 1", connection))
            {
                other.Parameters.AddWithValue(ServerId);
                Assert.Equal("SUCCESS", (string?)await other.ExecuteScalarAsync(ct));
            }

            /* The shape costs no call and the refusal is a different IAM action, so the member is stored and served. */
            Assert.Equal(["member:shared-a:writer:in-sync"], await StoredAsync(connection, ct));

            var answer = JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(postgres, ServerName, cancellationToken: ct)).RootElement;
            Assert.Single(answer.GetProperty("cluster_members").EnumerateArray());
            Assert.Empty(answer.GetProperty("pending_maintenance").EnumerateArray());

            /* An empty list under a refusal reads as unread, not as nothing queued. */
            var note = answer.GetProperty("pending_note").GetString()!;
            Assert.Contains("NOT read", note, StringComparison.Ordinal);
            Assert.Contains(RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction, note, StringComparison.Ordinal);
        });
    }

    /// <summary>#13143: the note beside a past snapshot goes by the run that stored it, whatever the newer run did.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThePendingNoteOfAPastSnapshot_GoesByTheRunThatStoredIt_NotByTheNewestRun(bool pastRunRefused)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await RunOnceAsync(postgres, connection, pastRunRefused ? Refusal() : null, ct);
            await MoveBackAsync(connection, TimeSpan.FromHours(2), ct);
            await RunOnceAsync(postgres, connection, pastRunRefused ? null : Refusal(), ct);

            var pastAnswer = await AnswerAsync(postgres, DateTime.UtcNow.AddHours(-1), ct);
            var newestAnswer = await AnswerAsync(postgres, null, ct);
            var past = pastAnswer.GetProperty("pending_note").GetString()!;
            var newest = newestAnswer.GetProperty("pending_note").GetString()!;

            /* #13208: only the snapshot whose run read the list has a read time, and it is that snapshot's own. */
            var (read, unread) = pastRunRefused ? (newestAnswer, pastAnswer) : (pastAnswer, newestAnswer);
            Assert.Equal(JsonValueKind.Null, unread.GetProperty("pending_maintenance_read_at").ValueKind);
            using var stored = new NpgsqlCommand(
                $"SELECT {(pastRunRefused ? "max" : "min")}(collection_time) FROM collect.pg_instance_cluster WHERE server_id = $1", connection);
            stored.Parameters.AddWithValue(ServerId);
            var snapshot = DateTime.SpecifyKind((DateTime)(await stored.ExecuteScalarAsync(ct))!, DateTimeKind.Utc);
            Assert.Equal(McpHelpers.FormatUtcInstant(snapshot), read.GetProperty("pending_maintenance_read_at").GetString());

            Assert.Equal(pastRunRefused, past.Contains(RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction, StringComparison.Ordinal));
            Assert.Equal(!pastRunRefused, newest.Contains(RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction, StringComparison.Ordinal));
        });
    }

    /// <summary>#13143: a throttled maintenance call ends the run in ERROR after the members are stored, and the note names the failure.</summary>
    [Fact]
    public async Task ASnapshotFromARunWhoseMaintenanceCallWasThrottled_NamesTheErrorClass()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await RunOnceAsync(postgres, connection, new Amazon.Runtime.AmazonServiceException(
                "Rate exceeded", (Exception?)null, Amazon.Runtime.ErrorType.Sender, "Throttling", "req-1", System.Net.HttpStatusCode.BadRequest), ct);

            Assert.Equal("ERROR", (await ReadRunAsync(connection, ct)).Status);
            Assert.Equal(["member:shared-a:writer:in-sync"], await StoredAsync(connection, ct));

            var note = await PendingNoteAsync(postgres, null, ct);
            Assert.Contains("ERROR", note, StringComparison.Ordinal);
            Assert.Contains("Throttling", note, StringComparison.Ordinal);
        });
    }

    /// <summary>#13143: a refused run logs the members it stored, so once they are purged the range reads as no longer held, not as refused.</summary>
    [Fact]
    public async Task ARefusedRunLogsItsStoredRows_SoPurgedMembersReadAsNoLongerHeld()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live cluster shape test.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-45)));
            await RunOnceAsync(postgres, connection, Refusal(), ct);

            using (var rows = new NpgsqlCommand("SELECT rows_collected FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'PERMISSIONS'", connection))
            {
                rows.Parameters.AddWithValue(ServerId);
                rows.Parameters.AddWithValue(Collector);
                Assert.Equal(1L, Convert.ToInt64(await rows.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
            }

            /* The control: while the members are held, the refusal is the range's answer. */
            var now = DateTime.UtcNow;
            var held = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, now.AddHours(-1), now, cancellationToken: ct);
            Assert.Equal(PerformanceMonitor.Common.WatchKind.EveryRunFailed, held.Kind);

            await MoveBackAsync(connection, TimeSpan.FromDays(40), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_cluster WHERE server_id = $1", ServerId);
            var end = now.AddDays(-40).AddHours(1);
            var purged = await CollectorWatchReader.JudgeAsync(postgres, ServerId, null, Collector, end.AddHours(-24), end, cancellationToken: ct);
            Assert.Equal(PerformanceMonitor.Common.WatchKind.NotHeld, purged.Kind);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.pg_instance_events
                      (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
                  VALUES (1, $1, $2, $3, $1, 'db-instance', 'shared-a', 'failover', 'test', 'A failover completed')",
                DarlingMcpTestData.Naive(end.AddHours(-2)), ServerId, ServerName);
            var answer = await AnswerAsync(postgres, end, ct);
            Assert.DoesNotContain(RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction, answer.GetProperty("cluster_note").GetString()!, StringComparison.Ordinal);
            Assert.Equal(purged.Sentence, answer.GetProperty("cluster_note").GetString());
        });
    }

    private static Amazon.Runtime.AmazonServiceException Refusal() => new(
        "User is not authorized to perform: rds:DescribePendingMaintenanceActions", (Exception?)null, Amazon.Runtime.ErrorType.Sender,
        "AccessDenied", "req-1", System.Net.HttpStatusCode.Forbidden);

    /// <summary>One run against a one-member cluster whose maintenance call answers an empty list, or fails with <paramref name="failure"/>.</summary>
    private static async Task RunOnceAsync(NpgsqlDataSource postgres, NpgsqlConnection connection, Exception? failure, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'aurora-postgres' WHERE server_id = $1", ServerId);
        var rds = new FakeRds
        {
            ClusterEndpoint = WriterHost,
            Members = [new DBClusterMember { DBInstanceIdentifier = "shared-a", IsClusterWriter = true, DBClusterParameterGroupStatus = "in-sync" }],
            PendingThrow = failure,
        };
        await RunAsync(NewWorker(postgres), Runtime(WriterHost), NewRunner(postgres, rds), ct);
    }

    /// <summary>Moves every stored snapshot and its logged run into the past by the same time.</summary>
    private static async Task MoveBackAsync(NpgsqlConnection connection, TimeSpan by, CancellationToken ct)
    {
        await DarlingMcpTestData.AgeRowsAsync(connection, ct, "collect.pg_instance_cluster", (int)by.TotalMinutes, $"server_id = {ServerId}");
        await DarlingMcpTestData.AgeRowsAsync(connection, ct, "collect.collection_log", (int)by.TotalMinutes, $"server_id = {ServerId}");
    }

    private static async Task<JsonElement> AnswerAsync(NpgsqlDataSource postgres, DateTime? asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(
            postgres, ServerName, as_of: asOf?.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture), cancellationToken: ct)).RootElement;

    private static async Task<string> PendingNoteAsync(NpgsqlDataSource postgres, DateTime? asOf, CancellationToken ct) =>
        (await AnswerAsync(postgres, asOf, ct)).GetProperty("pending_note").GetString()!;

    [Fact]
    public async Task AnInstancesParameterGroupStatus_AndReplicaRole_AreKept_AndAMismatchKeepsNoShape()
    {
        var parsed = RdsEndpoint.TryParse(InstanceHost)!.Value;
        var verifier = RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null));
        var rds = new FakeRds
        {
            InstanceAddress = InstanceHost,
            InstanceReplicaOf = "primary-db",
            InstanceParameterStatuses = ["pending-reboot", "in-sync"],
        };

        Assert.Null(verifier.ShapeOf(parsed, InstanceHost, ServerId));

        await verifier.EnsureAsync(rds, parsed, InstanceHost, ServerId, TestContext.Current.CancellationToken);

        var shape = verifier.ShapeOf(parsed, InstanceHost, ServerId)!;
        var member = Assert.Single(shape.Members);
        Assert.Equal("solo", member.MemberId);
        Assert.Equal("replica", member.Role);
        Assert.Equal("pending-reboot,in-sync", member.ParameterGroupStatus);

        /* A host AWS does not report keeps no shape: the check throws, and nothing about that instance is held. */
        var elsewhere = new FakeRds { InstanceAddress = "elsewhere.zzz999.us-east-1.rds.amazonaws.com" };
        var other = RdsEndpointVerifier.ForTests(enforce: true, loginProbe: (_, _) => Task.FromResult<string?>(null));
        await Assert.ThrowsAsync<RdsEndpointMismatchException>(
            () => other.EnsureAsync(elsewhere, parsed, InstanceHost, ServerId, TestContext.Current.CancellationToken));
        Assert.Null(other.ShapeOf(parsed, InstanceHost, ServerId));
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

    /// <summary>Puts a copy of the collector's last logged run <paramref name="hours"/> before it.</summary>
    private static Task CopyRunBackAsync(NpgsqlConnection connection, int hours, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, duration_ms, rows_collected, error_message)
            SELECT $1, server_id, server_name, collector_name, collection_time - make_interval(hours => $4), status, duration_ms, rows_collected, error_message
            FROM collect.collection_log WHERE server_id = $2 AND collector_name = $3 ORDER BY collection_time DESC LIMIT 1
            """, CollectionIdGenerator.Next(), ServerId, Collector, hours);

    private static async Task<(string Status, string Message)> ReadRunAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC LIMIT 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{Collector} wrote no collection_log row");
        return (reader.GetString(0), reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
    }

    /// <summary>Each stored member row as <c>kind:id:role:status</c>, oldest snapshot first, so a repeat or a missing row shows.</summary>
    private static async Task<string[]> StoredAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT row_kind, item_id, role, parameter_group_status FROM collect.pg_instance_cluster WHERE server_id = $1 ORDER BY collection_time, row_kind, item_id", connection);
        command.Parameters.AddWithValue(ServerId);
        var stored = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            stored.Add($"{reader.GetString(0)}:{reader.GetString(1)}:{(reader.IsDBNull(2) ? string.Empty : reader.GetString(2))}:{(reader.IsDBNull(3) ? string.Empty : reader.GetString(3))}");
        }

        return stored.ToArray();
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_cluster WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_instance_events WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }

    /// <summary>An RDS client that answers the endpoint check's two describe calls and counts them.</summary>
    internal sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public string? ClusterEndpoint { get; init; }

        public string? InstanceAddress { get; init; }

        public string? InstanceReplicaOf { get; init; }

        public List<string> InstanceParameterStatuses { get; init; } = [];

        public List<DBClusterMember> Members { get; set; } = [];

        public List<PendingMaintenanceAction> PendingActions { get; set; } = [];

        public Exception? PendingThrow { get; set; }

        public List<DescribePendingMaintenanceActionsRequest> PendingRequests { get; } = [];

        /// <summary>#12056: the queued actions of one member instance, answered when the request filters on that instance id.</summary>
        public Dictionary<string, List<PendingMaintenanceAction>> InstancePendingActions { get; } = new(StringComparer.Ordinal);

        /// <summary>#12056: every event AWS holds, answered by the source identifier and type the request names.</summary>
        public List<Event> Events { get; } = [];

        public List<DescribeEventsRequest> EventRequests { get; } = [];

        public int ClusterDescribes;

        public override Task<DescribeEventsResponse> DescribeEventsAsync(DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            EventRequests.Add(request);

            return Task.FromResult(new DescribeEventsResponse
            {
                Events = Events
                    .Where(e => e.SourceIdentifier == request.SourceIdentifier && e.SourceType == request.SourceType && e.Date >= request.StartTime)
                    .ToList(),
            });
        }

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
        {
            PendingRequests.Add(request);

            if (PendingThrow is not null)
            {
                throw PendingThrow;
            }

            var filter = request.Filters.Single();
            var actions = filter.Name == "db-instance-id"
                ? InstancePendingActions.GetValueOrDefault(filter.Values.Single()) ?? []
                : PendingActions;

            return Task.FromResult(new DescribePendingMaintenanceActionsResponse
            {
                PendingMaintenanceActions = actions.Count == 0
                    ? []
                    : [new ResourcePendingMaintenanceActions
                    {
                        ResourceIdentifier = "arn:aws:rds:us-east-1:111111111111:resource:" + filter.Values.Single(),
                        PendingMaintenanceActionDetails = actions,
                    }],
            });
        }

        public override Task<DescribeDBClustersResponse> DescribeDBClustersAsync(
            DescribeDBClustersRequest request, CancellationToken cancellationToken = default)
        {
            ClusterDescribes++;

            return Task.FromResult(new DescribeDBClustersResponse
            {
                DBClusters = [new DBCluster { Endpoint = ClusterEndpoint, DBClusterMembers = Members }],
            });
        }

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances =
                [
                    new DBInstance
                    {
                        DBInstanceIdentifier = request.DBInstanceIdentifier,
                        Endpoint = new Endpoint { Address = InstanceAddress },
                        ReadReplicaSourceDBInstanceIdentifier = InstanceReplicaOf,
                        DBParameterGroups = InstanceParameterStatuses.Select(s => new DBParameterGroupStatus { ParameterApplyStatus = s }).ToList(),
                    },
                ],
            });
    }
}
