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

/// <summary>
/// #12274 on a live store: the replication lag alert through the whole PostgreSQL alert sweep, reading what the collectors stored.
/// The page on bytes and age held across the newest samples, the missing standby, the cleared notice, and the freeze on a collector clock that is too old to judge.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgReplicationLagAlertsSweepLiveTests
{
    private const string ServerName = "replag-sweep";
    private const int ServerId = 912275;

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }
        public required DarlingWorker Worker { get; set; }
        public required Func<Task> Sweep { get; set; }

        /// <summary>The collector's clock: one pg_database_stats instant.</summary>
        public async Task ClockAsync(DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', 1, 1, 0, 1, 1, 0, 0, 0, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName);

        /// <summary>One stored sample of the standby replica1 on the primary.</summary>
        public async Task StandbyAsync(DateTime at, long bytesBehind, double lagMs) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state, sync_state, sync_priority,
                                  sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start)
VALUES ($1, $2, $3, $4, 'replica1', '10.0.0.2', 'streaming', 'async', 0, $5, $5, $5, $5, $6, $6, $6, $2)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, bytesBehind, lagMs);

        public async Task<int> RowsAsync(string metricOrTitle)
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metricOrTitle);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }

        public void MarkStanding(string metric, string subject)
        {
            var standing = (ConcurrentDictionary<string, bool>)typeof(DarlingWorker)
                .GetField("_pgStandingSubjects", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(Worker)!;
            standing[string.Create(CultureInfo.InvariantCulture, $"{ServerId}|{metric}|{subject}")] = true;
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body)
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
        var runtime = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo(),
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
        var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
        await body(new Harness
        {
            Source = source, Connection = connection, Endpoint = endpoint, Ct = ct, Worker = worker,
            Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
        });
    }

    private const long Gb = 1024L * 1024 * 1024;
    private const string Subject = "replica1 (10.0.0.2)";

    [Fact]
    public async Task Lag_PagesWhenBytesAndAgeHeldOnTheNewestSamples_AndClearsOnceTheyDoNot()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var minutes = 5; minutes >= 1; minutes--)
            {
                await h.ClockAsync(now.AddMinutes(-minutes));
            }

            /* Three samples, each 12 GB behind with a 400 second replay age. */
            await h.StandbyAsync(now.AddMinutes(-3), 12 * Gb, 400_000);
            await h.StandbyAsync(now.AddMinutes(-2), 12 * Gb, 400_000);
            await h.StandbyAsync(now.AddMinutes(-1), 12 * Gb, 400_000);
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* Inside the cooldown the same level pages no second time. */
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* The standby catches up: the newest of the last three has nothing behind, so the condition no longer holds on every sample. One cleared notice. */
            await h.ClockAsync(now);
            await h.StandbyAsync(now, 0, 0);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
        });
    }

    [Fact]
    public async Task Lag_OneSampleOverTheBars_AndAnIdleStandbyWithAHugeAge_PageNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.ClockAsync(now.AddMinutes(-1));
            /* Two quiet samples then one spike: the stalled rule needs the condition on all three. */
            await h.StandbyAsync(now.AddMinutes(-3), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-2), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-1), 12 * Gb, 400_000);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* An idle primary: nothing behind, a replay age of two hours, on every sample. */
            await h.StandbyAsync(now.AddMinutes(-3).AddSeconds(1), 0, 7_200_000);
            await h.StandbyAsync(now.AddMinutes(-2).AddSeconds(1), 0, 7_200_000);
            await h.StandbyAsync(now.AddSeconds(-30), 0, 7_200_000);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AStandbyMissingFromTheNewestSamples_PagesAWarning()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var minutes = 12; minutes >= 1; minutes--)
            {
                await h.ClockAsync(now.AddMinutes(-minutes));
            }

            /* The standby streamed until ten minutes ago and has no row since, while the collector kept running. */
            await h.StandbyAsync(now.AddMinutes(-12), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-11), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-10), 0, 1_000);
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_ACollectorClockTooOldToJudge_FreezesAStandingAlert()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The newest collector instant is two hours old, past the freshness window: the read has no answer, and the standby's missing rows prove nothing. */
            await h.ClockAsync(now.AddHours(-2));
            await h.StandbyAsync(now.AddHours(-2), 0, 1_000);
            h.MarkStanding(PostgresAlertEvaluator.ReplicationLagMetric, Subject);

            await h.Sweep();

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }
}
