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

        /// <summary>One collection of a server whose two collectors both ran: the pg_database_stats instant and the pg_replication_stats run.</summary>
        public async Task ClockAsync(DateTime at)
        {
            await DatabaseClockAsync(at);
            await ReplicationRunAsync(at);
        }

        /// <summary>The pg_replication_stats collector's own successful run, which stored no row (#12303: the clock the read judges on).</summary>
        public async Task ReplicationRunAsync(DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'pg_replication_stats', $4, 12, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at));

        /// <summary>One pg_database_stats instant: another collector's clock, which says nothing about whether pg_replication_stats ran.</summary>
        public async Task DatabaseClockAsync(DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', 1, 1, 0, 1, 1, 0, 0, 0, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName);

        /// <summary>One stored sample of a standby on the primary, replica1 when no name is given.</summary>
        public async Task StandbyAsync(DateTime at, long bytesBehind, double lagMs, string name = "replica1", string address = "10.0.0.2") =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state, sync_state, sync_priority,
                                  sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start)
VALUES ($1, $2, $3, $4, $7, $8, 'streaming', 'async', 0, $5, $5, $5, $5, $6, $6, $6, $2)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, bytesBehind, lagMs, name, address);

        /// <summary>One collection: the collector's clock and the standby's sample at the same instant, then one sweep.</summary>
        public async Task ObserveAsync(DateTime at, long bytesBehind, double lagMs)
        {
            await ClockAsync(at);
            await StandbyAsync(at, bytesBehind, lagMs);
            await Sweep();
        }

        /// <summary>One collection of an Aurora target with no standby row on the primary: the collector's clock, one stored CloudWatch lag point (milliseconds), then one sweep (#12303).</summary>
        public async Task ObserveCloudWatchAsync(DateTime at, string sourceId, string metricName, double milliseconds, TimeSpan? datapointAge = null)
        {
            await ClockAsync(at);
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
VALUES ($1, $2, $3, $4, $8, $5, $6, $7, 'milliseconds')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, sourceId, metricName, milliseconds,
                DarlingMcpTestData.Naive(at - (datapointAge ?? TimeSpan.Zero)));
            await Sweep();
        }

        /// <summary>Time passing with no collector running: every stored sample and run moves back by this many minutes, and every standing alert's cooldown has run out.</summary>
        public async Task LetPassAsync(int minutes)
        {
            /* #12356: aged by DELETE and INSERT, never UPDATE, so a row carried across UTC midnight lands in its own daily chunk. */
            foreach (var table in new[] { "pg_database_stats", "pg_replication_stats", "collection_log" })
            {
                await DarlingMcpTestData.AgeRowsAsync(Connection, Ct, table, minutes);
            }

            var stamps = (ConcurrentDictionary<string, DateTime>)typeof(DarlingWorker)
                .GetField("_lastPgStandingAlert", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(Worker)!;
            foreach (var key in stamps.Keys)
            {
                stamps[key] = DateTime.UtcNow.AddHours(-1);
            }
        }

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
    public async Task Lag_PagesOnTheThirdBreachingCollection_ASingleDipDoesNotClear_AndTwoDoes()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* 12 GB behind with a 400 second replay age: one and two collections page nothing, the third pages once. */
            await h.ObserveAsync(now.AddMinutes(-6), 12 * Gb, 400_000);
            await h.ObserveAsync(now.AddMinutes(-5), 12 * Gb, 400_000);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
            await h.ObserveAsync(now.AddMinutes(-4), 12 * Gb, 400_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* Sweeping the same capture again counts nothing and pages nothing. */
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* The standby catches up for one collection, then falls behind again: no cleared notice. */
            await h.ObserveAsync(now.AddMinutes(-3), 0, 0);
            await h.ObserveAsync(now.AddMinutes(-2), 12 * Gb, 400_000);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));

            /* Two collections caught up in a row: one cleared notice. */
            await h.ObserveAsync(now.AddMinutes(-1), 0, 0);
            await h.ObserveAsync(now, 0, 0);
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
            /* A spike, a return to quiet, a spike: never three in a row. */
            await h.ObserveAsync(now.AddMinutes(-9), 12 * Gb, 400_000);
            await h.ObserveAsync(now.AddMinutes(-8), 0, 1_000);
            await h.ObserveAsync(now.AddMinutes(-7), 12 * Gb, 400_000);
            await h.ObserveAsync(now.AddMinutes(-6), 0, 1_000);
            /* An idle primary: nothing behind, a replay age of two hours, on every collection. */
            await h.ObserveAsync(now.AddMinutes(-5), 0, 7_200_000);
            await h.ObserveAsync(now.AddMinutes(-4), 0, 7_200_000);
            await h.ObserveAsync(now.AddMinutes(-3), 0, 7_200_000);
            await h.ObserveAsync(now.AddMinutes(-2), 0, 7_200_000);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AnAuroraWriterWithAClusterMaximumOverThirtySeconds_PagesOnTheThirdCollection_AndHalfASecondPagesNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The writer target collects only AuroraReplicaLagMaximum (cluster dimension) and has no pg_replication_stats row for a shared-storage reader: no bytes, ever (#12303). */
            await h.ObserveCloudWatchAsync(now.AddMinutes(-9), "aurora-prod", "AuroraReplicaLagMaximum", 500);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-8), "aurora-prod", "AuroraReplicaLagMaximum", 500);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-7), "aurora-prod", "AuroraReplicaLagMaximum", 500);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            await h.ObserveCloudWatchAsync(now.AddMinutes(-6), "aurora-prod", "AuroraReplicaLagMaximum", 45_000);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-5), "aurora-prod", "AuroraReplicaLagMaximum", 45_000);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
            await h.ObserveCloudWatchAsync(now.AddMinutes(-4), "aurora-prod", "AuroraReplicaLagMaximum", 45_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AnAuroraReaderTarget_PagesOnItsOwnLagWithNoPrimaryBytes_AndAPlainRdsReplicaAgeWithNoBytesPagesNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-6), "reader-1", "AuroraReplicaLag", 45_000);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-5), "reader-1", "AuroraReplicaLag", 45_000);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-4), "reader-1", "AuroraReplicaLag", 45_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });

        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* Plain RDS ReplicaLag is a replay age in seconds, which an idle primary grows: 900 s with no bytes behind is still silent. */
            await h.ObserveCloudWatchAsync(now.AddMinutes(-6), "db-replica-1", "ReplicaLag", 900);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-5), "db-replica-1", "ReplicaLag", 900);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-4), "db-replica-1", "ReplicaLag", 900);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AStandbyMissingFromTheNewestSamples_PagesAWarning_OnTheThirdCollection_AndClearsWhenItIsBack()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The standby streamed until twelve minutes ago and has no row since, while the collector kept running. */
            await h.StandbyAsync(now.AddMinutes(-40), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-13), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-12), 0, 1_000);
            await h.ClockAsync(now.AddMinutes(-9));
            await h.Sweep();
            await h.ClockAsync(now.AddMinutes(-8));
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
            await h.ClockAsync(now.AddMinutes(-7));
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* It reconnects and stays: two collections with a row, then the cleared notice. */
            await h.ObserveAsync(now.AddMinutes(-2), 0, 1_000);
            await h.ObserveAsync(now.AddMinutes(-1), 0, 1_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
        });
    }

    /// <summary>An AlloyDB update runs a second node for about two minutes and then removes it. Its last lag is not judged as current.</summary>
    [Fact]
    public async Task Lag_AStandbySeenForTwoMinutesOnly_IsNotMissedWhenItGoes()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.StandbyAsync(now.AddMinutes(-14), 12 * Gb, 400_000);
            await h.StandbyAsync(now.AddMinutes(-13), 12 * Gb, 400_000);
            await h.StandbyAsync(now.AddMinutes(-12), 12 * Gb, 400_000);
            for (var minute = -9; minute <= -5; minute++)
            {
                await h.ClockAsync(now.AddMinutes(minute));
                await h.Sweep();
            }

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    /// <summary>
    /// Each standby is its name, the minute it joined and the minute it left (0 = still connected). An AlloyDB pool update starts a node
    /// with a new name and then removes the old one, and a replica can return under its name with another address (#13234).
    /// </summary>
    [Theory]
    [InlineData("c-pool-b5c974b0-v7v4 -60 -12, c-pool-5f7e3a97-7bcp -14 0", 0)]
    [InlineData("replica1 -60 -12, replica1 -14 0", 0)]
    [InlineData("c-pool-b5c974b0-v7v4 -60 -40, c-pool-5f7e3a97-7bcp -42 0, c-pool-b5c974b0-x2k9 -60 -26, c-pool-5f7e3a97-m4qd -28 0", 0)]
    [InlineData("c-pool-b5c974b0-v7v4 -60 -12, c-pool-b5c974b0-x2k9 -60 -12, c-pool-5f7e3a97-7bcp -14 0", 1)]
    [InlineData("c-pool-b5c974b0-v7v4 -60 -12, c-other-5f7e3a97-7bcp -14 0", 1)]
    [InlineData("replica1 -60 -40, replica1 -39 -12", 1)]
    [InlineData("c-pool-b5c974b0-v7v4 -200 -120, c-pool-5f7e3a97-7bcp -122 -60, c-pool-0a1b2c3d-m4qd -62 -12, c-pool-b5c974b0-x2k9 -90 -40", 2)]
    [InlineData("c-one-650fcd99-zhcb-rep -20 -18, c-one-eef6cd11-20jf-rep -13 -12", 0)]
    [InlineData("c-pool-b5c974b0-v7v4 -60 -14, c-pool-5f7e3a97-7bcp -13 -12", 1)]
    public async Task Lag_AGoneStandby_IsMissedOnlyWithoutAReplacementOfItsInstance(string standbys, int alerts)
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var address = 10;
            foreach (var standby in standbys.Split(", "))
            {
                var parts = standby.Split(' ');
                var (joined, left) = (int.Parse(parts[1], CultureInfo.InvariantCulture), int.Parse(parts[2], CultureInfo.InvariantCulture));
                address++;
                foreach (var minute in left == 0 ? new[] { joined, -9, -8, -7, -6, -5 } : new[] { joined, left })
                {
                    await h.StandbyAsync(now.AddMinutes(minute), 0, 1_000, parts[0], $"10.0.0.{address}");
                }
            }

            for (var minute = -9; minute <= -5; minute++)
            {
                await h.ClockAsync(now.AddMinutes(minute));
                await h.Sweep();
            }

            Assert.Equal(alerts, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_ACollectorRunWithNoStandbyRows_ClearsAStandingAlert_AndATooOldClockFreezesIt()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The collector clock is two hours old, past the freshness window: the read has no answer, and nothing clears. */
            await h.ClockAsync(now.AddHours(-2));
            h.MarkStanding(PostgresAlertEvaluator.ReplicationLagMetric, Subject);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* #12303: another collector's fresh clock is no answer. pg_database_stats keeps collecting while pg_replication_stats has no run: still frozen. */
            await h.DatabaseClockAsync(now.AddMinutes(-1));
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));

            /* A fresh run of the collector that stored no standby row at all (a table that stores nothing when nothing is wrong) is an answer: the standing alert clears. */
            await h.ReplicationRunAsync(now.AddMinutes(-1));
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
        });
    }

    [Fact]
    public async Task Lag_PgDatabaseStatsKeepsCollecting_WhilePgReplicationStatsHasNoRuns_PagesNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The standby streamed until twelve minutes ago. The other collector ticks every minute and the replication collector has stopped: the standby is not missing, nothing was read. */
            await h.StandbyAsync(now.AddMinutes(-40), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-13), 0, 1_000);
            await h.StandbyAsync(now.AddMinutes(-12), 0, 1_000);
            for (var minute = -9; minute <= -1; minute++)
            {
                await h.DatabaseClockAsync(now.AddMinutes(minute));
                await h.Sweep();
            }

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AnOpenAlertWithSamplesFrozenForTwentyMinutes_PagesOnce_NotAtEachCooldown()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.ObserveAsync(now.AddMinutes(-3), 12 * Gb, 400_000);
            await h.ObserveAsync(now.AddMinutes(-2), 12 * Gb, 400_000);
            await h.ObserveAsync(now.AddMinutes(-1), 12 * Gb, 400_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            /* Both collectors stop. Twenty minutes later (inside the 30 minute floor, over the staleness bar) the same breaching rows are the newest, and each cooldown has run out. */
            await h.LetPassAsync(20);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
        });
    }

    [Fact]
    public async Task LetPass_AgesRowsAcrossUtcMidnight_WhereTheTablesAreDailyChunks()
    {
        await RunAsync(async h =>
        {
            /* #12356: the stored rows are TimescaleDB daily chunks, and an UPDATE of collection_time never re-routes a row, so aging rows
               5 minutes past UTC midnight by 20 minutes used to be refused (23514) in the first 20 minutes of every UTC day. A fixed
               instant pins that edge at any hour the test runs. */
            var edge = new DateTime(2026, 6, 1, 0, 5, 0, DateTimeKind.Unspecified);
            await h.ClockAsync(edge);
            await h.StandbyAsync(edge, 0, 1_000);

            await h.LetPassAsync(20);

            foreach (var table in new[] { "pg_database_stats", "pg_replication_stats", "collection_log" })
            {
                await using var command = h.Source.CreateCommand($"SELECT count(*) FROM {table} WHERE server_id = $1 AND collection_time = $2");
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(edge.AddMinutes(-20));
                Assert.Equal(1L, await command.ExecuteScalarAsync(h.Ct));
            }
        });
    }

    /// <summary>#13387: the metric arrives every 5 minutes and pg_replication_stats runs every minute, so the runs between two datapoints count nothing, toward the page or the clear.</summary>
    [Fact]
    public async Task Lag_OneAuroraDatapoint_CountsOnce_TowardThePageAndTowardTheClear()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            async Task RunsAsync(params int[] minutesAgo)
            {
                foreach (var minutes in minutesAgo)
                {
                    await h.ClockAsync(now.AddMinutes(-minutes));
                    await h.Sweep();
                }
            }

            await h.ObserveCloudWatchAsync(now.AddMinutes(-9.5), "reader-1", "AuroraReplicaLag", 45_000);
            await RunsAsync(9, 8, 7);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            await h.ObserveCloudWatchAsync(now.AddMinutes(-6), "reader-1", "AuroraReplicaLag", 45_000);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-5), "reader-1", "AuroraReplicaLag", 45_000);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));

            await h.ObserveCloudWatchAsync(now.AddMinutes(-4), "reader-1", "AuroraReplicaLag", 500);
            await RunsAsync(3, 2);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
            await h.ObserveCloudWatchAsync(now.AddMinutes(-1), "reader-1", "AuroraReplicaLag", 500);
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagClearedTitle));
        });
    }

    /// <summary>#13387: a datapoint that crosses the staleness bar before the next one arrives is no standby to judge, and it keeps its own time, so the runs in the gap do not end its streak.</summary>
    [Fact]
    public async Task Lag_AStaleAuroraDatapoint_IsNotJudged_AndKeepsItsOwnTime()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-1), "reader-1", "AuroraReplicaLag", 45_000, TimeSpan.FromMinutes(11));
            var read = await new DarlingPostgresAlertReadAdapter(h.Source).GetReplicationLagAsync(ServerId, 1, h.Ct);
            Assert.Empty(read.Standbys);
            Assert.Equal(now.AddMinutes(-1), read.NewestSampleUtc);
            Assert.Equal(now.AddMinutes(-12), read.SampleOf("reader-1"));
        });
    }

    [Fact]
    public async Task Lag_AnAuroraSignalWhoseNewestDatapointIsStale_PagesNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The collectors run every collection, but the cluster stopped publishing fifteen minutes ago: its last datapoint is not a fresh breach at each new collection. */
            var stale = TimeSpan.FromMinutes(15);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-6), "aurora-prod", "AuroraReplicaLagMaximum", 45_000, stale);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-5), "aurora-prod", "AuroraReplicaLagMaximum", 45_000, stale);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-4), "aurora-prod", "AuroraReplicaLagMaximum", 45_000, stale);
            await h.ObserveCloudWatchAsync(now.AddMinutes(-3), "aurora-prod", "AuroraReplicaLagMaximum", 45_000, stale);
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ReplicationLagMetric));
        });
    }

    [Fact]
    public async Task Lag_AFailedReplicationRead_IsRecordedUnderTheReplicationLagName()
    {
        await RunAsync(async h =>
        {
            await DarlingMcpTestData.ExecAsync(h.Connection, h.Ct, "ALTER TABLE pg_replication_stats RENAME TO pg_replication_stats_gone");
            var serverKey = ServerId.ToString(CultureInfo.InvariantCulture);
            await h.Sweep();
            Assert.Equal("PostgreSQL replication lag alert read", AlertReadFailureCounter.Shared.ReadFor(serverKey).LastFailureRead);
        });
    }
}
