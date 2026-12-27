/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#12875 on a live store: the two Patroni cluster alerts through the whole PostgreSQL alert sweep.</summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgPatroniAlertsSweepLiveTests
{
    private const string ServerName = "patroni-sweep";
    private const int ServerId = 912876;
    private const int LowerServerId = 912875;
    private const int HigherServerId = 912877;
    private const string Scope = "main";

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }
        public required DarlingWorker Worker { get; set; }
        public required Func<Task> Sweep { get; set; }

        /// <summary>The next sweeps run as after a reconnect with these addresses.</summary>
        public required Action<string?> SetAddresses { get; init; }

        /// <summary>One stored snapshot: the cluster row and a row per (name, role, state).</summary>
        public async Task SnapshotAsync(int serverId, DateTime at, params (string Name, string Role, string State)[] members)
        {
            await RowAsync(serverId, at, "cluster", null, null, null);
            foreach (var (name, role, state) in members)
            {
                await RowAsync(serverId, at, "member", name, role, state);
            }
        }

        private async Task RowAsync(int serverId, DateTime at, string kind, string? name, string? role, string? state) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collect.pg_patroni_cluster (collection_id, collection_time, server_id, server_name, scope, system_identifier, row_kind, paused, member_name, role, state)
VALUES ($1, $2, $3, 'patroni', $4, '7000000000000000001', $5, FALSE, $6, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, Scope, kind,
                (object?)name ?? DBNull.Value, (object?)role ?? DBNull.Value, (object?)state ?? DBNull.Value);

        public async Task ObserveAsync(DateTime at, params (string Name, string Role, string State)[] members)
        {
            await SnapshotAsync(ServerId, at, members);
            await Sweep();
        }

        public async Task<int> RowsAsync(string metricOrTitle)
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metricOrTitle);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }

        /// <summary>Time passing with no collector running, and every standing alert's cooldown run out.</summary>
        public async Task LetPassAsync(int minutes)
        {
            await DarlingMcpTestData.AgeRowsAsync(Connection, Ct, "pg_patroni_cluster", minutes);
            var stamps = (ConcurrentDictionary<string, DateTime>)typeof(DarlingWorker)
                .GetField("_lastPgStandingAlert", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(Worker)!;
            foreach (var key in stamps.Keys)
            {
                stamps[key] = DateTime.UtcNow.AddHours(-1);
            }
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body, string? patroniUrls = "http://member:8008")
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the connection alert sweep tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, LowerServerId, "patroni-lower", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, HigherServerId, "patroni-higher", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();

        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = endpoint.Url;
        var settings = new DarlingAlertSettings(config);
        var history = new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
        var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };
        var flags = BindingFlags.NonPublic | BindingFlags.Instance;
        typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
        typeof(DarlingWorker).GetField("_historyStore", flags)!.SetValue(worker, history);
        ServerRuntime Runtime(string? urls) => new()
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo { PatroniUrls = urls },
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var runtime = Runtime(patroniUrls);
        var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
        var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
        await body(new Harness
        {
            Source = source, Connection = connection, Endpoint = endpoint, Ct = ct, Worker = worker,
            SetAddresses = urls => runtime = Runtime(urls),
            Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
        });
    }

    private const string NoLeader = PostgresAlertEvaluator.PatroniNoLeaderMetric;
    private const string Down = PostgresAlertEvaluator.PatroniMemberDownMetric;

    private static readonly (string, string, string) Leader = ("pg1", "leader", "running");
    private static readonly (string, string, string) Replica = ("pg2", "replica", "streaming");
    private static readonly (string, string, string) Stopped = ("pg2", "replica", "stopped");

    private static DateTime Now() => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

    [Fact]
    public async Task NoLeader_PagesOnceOnTheSecondCollection()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-3), Replica);
            Assert.Equal(0, await h.RowsAsync(NoLeader));
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task StoppedMember_PagesOnTheFifthCollection()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            for (var i = 6; i > 2; i--)
            {
                await h.ObserveAsync(now.AddMinutes(-i), Leader, Stopped);
            }

            Assert.Equal(0, await h.RowsAsync(Down));
            await h.ObserveAsync(now.AddMinutes(-2), Leader, Stopped);
            Assert.Equal(1, await h.RowsAsync(Down));
            Assert.Equal(0, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task GoneMember_Pages_AndClearsOnceGoneOverADay()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.SnapshotAsync(ServerId, now.AddHours(-23), Leader, Replica);
            for (var i = 9; i > 4; i--)
            {
                await h.ObserveAsync(now.AddMinutes(-i), Leader);
            }

            Assert.Equal(1, await h.RowsAsync(Down));

            /* The snapshot that listed pg2 is now 25 hours old: it leaves the read, and two collections clear the alert. */
            await h.LetPassAsync(120);
            await h.ObserveAsync(now.AddMinutes(-2), Leader);
            await h.ObserveAsync(now.AddMinutes(-1), Leader);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.PatroniMemberDownClearedTitle));
        });
    }

    [Fact]
    public async Task StaleSnapshot_NeitherPagesAgainNorClears()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));

            await h.LetPassAsync(30);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(NoLeader));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.PatroniNoLeaderClearedTitle));
        });
    }

    [Fact]
    public async Task TwoServersOnOneCluster_OnlyTheLowerIdRaises_UntilItGoesStale()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            for (var i = 3; i > 1; i--)
            {
                await h.SnapshotAsync(LowerServerId, now.AddMinutes(-i), Replica);
                await h.ObserveAsync(now.AddMinutes(-i), Replica);
            }

            Assert.Equal(0, await h.RowsAsync(NoLeader));

            /* The lower server stops collecting: its snapshots age past the bar and this server takes over. */
            await h.LetPassAsync(30);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            await h.ObserveAsync(now, Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task OpenAlert_ClosesWhenTheLowerServerReturns_AndItsGateStartsOver()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-4), Replica);
            await h.ObserveAsync(now.AddMinutes(-3), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));

            await h.SnapshotAsync(LowerServerId, now.AddMinutes(-2), Replica);
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.PatroniNoLeaderClearedTitle));

            /* The lower server is gone again: one collection is not enough to page, two are. */
            await h.LetPassAsync(30);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));
            await h.ObserveAsync(now, Replica);
            Assert.Equal(2, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task OpenAlert_ClosesOnce_WhenAHigherServerTakesOver_AndExactlyOneServerOwnsTheCluster()
    {
        await RunAsync(async h =>
        {
            var adapter = new DarlingPostgresAlertReadAdapter(h.Source);
            async Task<(bool Own, bool Higher)> ReleasedAsync() => (
                (await adapter.GetPatroniAsync(ServerId, _ => 1, h.Ct)).RaisedElsewhere,
                (await adapter.GetPatroniAsync(HigherServerId, _ => 1, h.Ct)).RaisedElsewhere);

            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));

            await h.LetPassAsync(30);
            await h.SnapshotAsync(HigherServerId, now.AddMinutes(-1), Replica);
            Assert.Equal((true, false), await ReleasedAsync());
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.PatroniNoLeaderClearedTitle));

            /* Both are fresh again: the lower id takes the cluster back and pages after two collections. */
            await h.SnapshotAsync(HigherServerId, now, Replica);
            await h.ObserveAsync(now.AddSeconds(-30), Replica);
            await h.ObserveAsync(now, Replica);
            Assert.Equal((false, true), await ReleasedAsync());
            Assert.Equal(2, await h.RowsAsync(NoLeader));
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.PatroniNoLeaderClearedTitle));
        });
    }

    [Fact]
    public async Task OpenAlert_ClosesOnce_WhenTheAddressesAreRemoved()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));

            h.SetAddresses(null);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.PatroniNoLeaderClearedTitle));
        });
    }

    [Fact]
    public async Task StandbyClusterWithTheSameScopeAndIdentifier_RaisesItsOwnAlert()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            for (var i = 2; i > 0; i--)
            {
                await h.SnapshotAsync(LowerServerId, now.AddMinutes(-i), ("dr1", "leader", "running"));
                await h.ObserveAsync(now.AddMinutes(-i), Replica);
            }

            Assert.Equal(1, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task LowerServerSilentForThreeIntervals_NoLongerBlocksThisOne()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.SnapshotAsync(LowerServerId, now.AddMinutes(-4), Leader, Replica);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            await h.ObserveAsync(now, Replica);
            Assert.Equal(1, await h.RowsAsync(NoLeader));
        });
    }

    [Fact]
    public async Task ServerWithNoPatroniAddress_IsNotRead()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), Replica);
            await h.ObserveAsync(now.AddMinutes(-1), Replica);
            Assert.Equal(0, await h.RowsAsync(NoLeader));
        }, patroniUrls: null);
    }
}
