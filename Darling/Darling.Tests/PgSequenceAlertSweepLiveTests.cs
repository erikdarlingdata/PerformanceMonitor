/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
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
/// #12052 on a live store: the sequence exhaustion page through the whole PostgreSQL alert sweep. The sweep runs every 30 seconds and the
/// collector once a day, so a sequence page is about one capture: it goes out once, again only when a newer capture still shows the sequence,
/// and a run that commits its databases one at a time grades every database once the last one lands.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgSequenceAlertSweepLiveTests
{
    private const string ServerName = "seqcap-sweep";
    private const int ServerId = 912055;
    private const string Metric = PostgresAlertEvaluator.SequenceExhaustionMetric;

    private sealed class Sweeper
    {
        public required DarlingWorker Worker { get; init; }
        public required Func<Task> Sweep { get; init; }
        public required Func<Task<List<PostgresSequenceAlertInfo>?>> Read { get; init; }
    }

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }

        public Sweeper Start()
        {
            var config = new DarlingConfig();
            config.Webhooks.GenericUrl = Endpoint.Url;
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(Source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
                new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
            {
                StoreForTests = Source,
            };
            var flags = BindingFlags.NonPublic | BindingFlags.Instance;
            typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo(),
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            var ct = Ct;
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
            var read = typeof(DarlingWorker).GetMethod("ReadPgSequenceHeadroomIsolatedAsync", flags)!;
            var adapter = new DarlingPostgresAlertReadAdapter(Source);
            return new Sweeper
            {
                Worker = worker,
                Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })!,
                Read = () => (Task<List<PostgresSequenceAlertInfo>?>)read.Invoke(worker, new object[] { adapter, runtime, snapshot, ct })!,
            };
        }

        /// <summary>One stored capture row: a sequence on an integer key, last_value stated, in the database and at the time stated.</summary>
        public async Task InsertAsync(string database, long lastValue, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_sequence_capacity
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column,
     owner_kind, column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable)
VALUES ($1, $2, 912055, 'seqcap-sweep', $3, 'public', 'orders_id_seq', 'public', 'orders', 'id', 'serial', 'integer', 'bigint', $4, 1, 9223372036854775807, 1, false, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), database, lastValue);

        public async Task<int> SequencePagesAsync()
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }

        public async Task<string> NewestDetailAsync()
        {
            await using var command = Source.CreateCommand("SELECT detail_text FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 ORDER BY alert_time DESC LIMIT 1");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            return (string)(await command.ExecuteScalarAsync(Ct))!;
        }

        public async Task<bool> NewestMutedAsync()
        {
            await using var command = Source.CreateCommand("SELECT muted FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 ORDER BY alert_time DESC LIMIT 1");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Metric);
            return (bool)(await command.ExecuteScalarAsync(Ct))!;
        }

        /// <summary>Ends every cooldown the sweep holds, as the passing of the cooldown does, without waiting for it.</summary>
        public static void CooldownsHavePassed(DarlingWorker worker)
        {
            var stamps = (ConcurrentDictionary<string, DateTime>)typeof(DarlingWorker)
                .GetField("_lastPostgresAlert", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(worker)!;
            foreach (var key in stamps.Keys)
            {
                stamps[key] = DateTime.UtcNow.AddHours(-2);
            }
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the sequence alert sweep tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();
        await body(new Harness { Source = source, Connection = connection, Endpoint = endpoint, Ct = ct });
    }

    [Fact]
    public async Task ACriticalSequence_PagesOncePerCapture_NotAtEveryCooldownExpiry_AndAgainOnANewerCaptureThatStillShowsIt()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.InsertAsync("appdb", 2_100_000_000, now.AddMinutes(-5));
            var sweeper = h.Start();

            await sweeper.Sweep();
            Assert.Equal(1, await h.SequencePagesAsync());

            /* Two more sweeps past the cooldown, the collector having stored nothing new: the same rows come back and are not paged again. */
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Assert.Equal(1, await h.SequencePagesAsync());

            /* The next daily capture still shows the sequence critical: it pages again. */
            await h.InsertAsync("appdb", 2_110_000_000, now.AddMinutes(-1));
            Harness.CooldownsHavePassed(sweeper.Worker);
            await sweeper.Sweep();
            Assert.Equal(2, await h.SequencePagesAsync());
        });
    }

    [Theory]
    [InlineData("orders", false)]
    [InlineData("warehouse", true)]
    public async Task AMuteForOneDatabase_LeavesASequenceOfAnotherDatabaseOn_WhenTheSequenceIsNamedLikeIt(string mutedDatabase, bool muted)
    {
        await RunAsync(async h =>
        {
            await h.InsertAsync("warehouse", 2_100_000_000, DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5));
            var sweeper = h.Start();
            var rule = new MuteRule { MetricName = Metric, DatabasePattern = mutedDatabase };
            typeof(DarlingWorker).GetField("_isAlertMuted", BindingFlags.NonPublic | BindingFlags.Instance)!
                .SetValue(sweeper.Worker, (Func<AlertMuteContext, bool>)rule.Matches);

            await sweeper.Sweep();

            Assert.Equal(muted, await h.NewestMutedAsync());
        });
    }

    [Fact]
    public async Task ASweepBetweenTwoDatabaseCommitsOfOneRun_GradesTheLaterDatabaseOnceItLands()
    {
        await RunAsync(async h =>
        {
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);
            await h.InsertAsync("firstdb", 2_100_000_000, at);
            var sweeper = h.Start();

            await sweeper.Sweep();
            var partial = await sweeper.Read();
            Assert.Equal(new[] { "firstdb" }, partial!.ConvertAll(s => s.DatabaseName));
            Assert.Equal(1, await h.SequencePagesAsync());
            Assert.Contains("\n  Database: firstdb", await h.NewestDetailAsync(), StringComparison.Ordinal);

            /* The second database of the same run commits under the same collection time. */
            await h.InsertAsync("seconddb", 2_100_000_000, at);
            await sweeper.Sweep();
            var whole = await sweeper.Read();
            Assert.Equivalent(new[] { "firstdb", "seconddb" }, whole!.ConvertAll(s => s.DatabaseName));
            Assert.Equal(2, await h.SequencePagesAsync());
        });
    }
}
