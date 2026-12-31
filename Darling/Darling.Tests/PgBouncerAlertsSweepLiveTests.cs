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

/// <summary>#12844 on a live store: the PgBouncer clients waiting alert through the whole PostgreSQL alert sweep.</summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgBouncerAlertsSweepLiveTests
{
    private const string ServerName = "pgbouncer-sweep";
    private const int ServerId = 912844;
    private const string First = "127.0.0.1:6432";
    private const string Second = "127.0.0.1:6433";

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CancellationToken Ct { get; init; }
        public required DarlingWorker Worker { get; set; }
        public required Func<Task> Sweep { get; set; }
        public Action<string?> SetAddresses { get; init; } = null!;

        /// <summary>One run of one address: the total row, and when it answered a pool row with this wait.</summary>
        public async Task RunOfAsync(string address, DateTime at, long? waitSeconds, bool answered = true)
        {
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collect.pg_pgbouncer_pools (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_total, console_status)
VALUES ($1, $2, $3, 'pgbouncer', $4, TRUE, $5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, address, answered ? "ok" : "error");
            if (!answered)
            {
                return;
            }

            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collect.pg_pgbouncer_pools (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_total, database_name, username, clients_waiting, max_wait_us, servers_active, servers_used, servers_tested, servers_login, pool_size, paused)
VALUES ($1, $2, $3, 'pgbouncer', $4, FALSE, 'app', 'web', $5, $6, 14, 3, 1, 2, 20, FALSE)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, address,
                waitSeconds is null ? 0L : 1L, (waitSeconds ?? 0L) * 1_000_000);
        }

        public async Task ObserveAsync(DateTime at, long? waitSeconds, bool answered = true)
        {
            await RunOfAsync(First, at, waitSeconds, answered);
            await Sweep();
        }

        public async Task<int> RowsAsync(string metricOrTitle)
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metricOrTitle);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body, string? addresses = First)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the connection alert sweep tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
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
        ServerRuntime Runtime(string? pgBouncer) => new()
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo { PgBouncerAddresses = pgBouncer },
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var runtime = Runtime(addresses);
        var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
        var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
        await body(new Harness
        {
            Source = source, Connection = connection, Ct = ct, Worker = worker,
            SetAddresses = to => runtime = Runtime(to),
            Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
        });
    }

    private const string Waiting = PostgresAlertEvaluator.PgBouncerWaitingMetric;
    private const string Cleared = PostgresAlertEvaluator.PgBouncerWaitingClearedTitle;

    private static DateTime Now() => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

    [Fact]
    public async Task TwoSamplesFireOnce_AFailedRunNeitherClosesNorFires_TwoGoodOnesClose()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-8), 20);
            Assert.Equal(0, await h.RowsAsync(Waiting));
            await h.ObserveAsync(now.AddMinutes(-7), null, answered: false);
            Assert.Equal(0, await h.RowsAsync(Waiting));
            await h.ObserveAsync(now.AddMinutes(-6), 20);
            await h.ObserveAsync(now.AddMinutes(-5), 20);
            Assert.Equal(1, await h.RowsAsync(Waiting));
            /* Active, tested and login connections count. The 3 that PgBouncer calls used are idle. */
            var read = await new DarlingPostgresAlertReadAdapter(h.Source).GetPgBouncerPoolsAsync(ServerId, 1, false, h.Ct);
            Assert.Equal((17L, false), (Assert.Single(read.Pools).ServersInUse, read.Pools[0].SharesPort));
            await DarlingMcpTestData.ExecAsync(h.Connection, h.Ct, "UPDATE collect.pg_pgbouncer_pools SET so_reuseport = TRUE WHERE is_total");
            read = await new DarlingPostgresAlertReadAdapter(h.Source).GetPgBouncerPoolsAsync(ServerId, 1, false, h.Ct);
            Assert.True(Assert.Single(read.Pools).SharesPort);

            await h.ObserveAsync(now.AddMinutes(-4), null);
            await h.ObserveAsync(now.AddMinutes(-3), null, answered: false);
            Assert.Equal(0, await h.RowsAsync(Cleared));
            await h.ObserveAsync(now.AddMinutes(-2), null);
            Assert.Equal(1, await h.RowsAsync(Cleared));
        });
    }

    [Fact]
    public async Task OneAddressFailing_DoesNotCountItsOldRunTwice()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.RunOfAsync(Second, now.AddMinutes(-3), null);
            await h.ObserveAsync(now.AddMinutes(-3), 20);
            await h.RunOfAsync(Second, now.AddMinutes(-2), null);
            await h.ObserveAsync(now.AddMinutes(-2), null, answered: false);
            Assert.Equal(0, await h.RowsAsync(Waiting));
        }, addresses: First + "," + Second);
    }

    [Fact]
    public async Task SamePoolOnTwoAddresses_GivesTwoAlerts()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            for (var i = 3; i > 1; i--)
            {
                await h.RunOfAsync(Second, now.AddMinutes(-i), 20);
                await h.ObserveAsync(now.AddMinutes(-i), 20);
            }

            Assert.Equal(2, await h.RowsAsync(Waiting));
        }, addresses: First + "," + Second);
    }

    [Fact]
    public async Task StaleSample_DoesNothing()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-31), 20);
            await h.ObserveAsync(now.AddMinutes(-30), 20);
            Assert.Equal(0, await h.RowsAsync(Waiting));
        });
    }

    [Fact]
    public async Task OpenAlert_ClosesOnce_WhenTheAddressesAreRemoved()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), 20);
            await h.ObserveAsync(now.AddMinutes(-1), 20);
            Assert.Equal(1, await h.RowsAsync(Waiting));

            h.SetAddresses(null);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(Cleared));
        });
    }

    [Fact]
    public async Task ServerWithNoPgBouncerAddress_IsNotRead()
    {
        await RunAsync(async h =>
        {
            var now = Now();
            await h.ObserveAsync(now.AddMinutes(-2), 20);
            await h.ObserveAsync(now.AddMinutes(-1), 20);
            Assert.Equal(0, await h.RowsAsync(Waiting));
        }, addresses: null);
    }
}
