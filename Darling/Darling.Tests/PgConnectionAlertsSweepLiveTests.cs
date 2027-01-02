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
/// #12274 on a live store: the connection saturation and idle in transaction alerts through the whole PostgreSQL alert sweep, each reading what the collectors stored.
/// The page, the cleared notice, and the freeze on a capture that is too old to judge.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres. */
public sealed class PgConnectionAlertsSweepLiveTests
{
    private const string ServerName = "connalerts-sweep";
    private const int ServerId = 912274;

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }
        public required DarlingWorker Worker { get; set; }
        public required Func<Task> Sweep { get; set; }

        public async Task SetSettingAsync(DateTime at, string name, string setting) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
                              source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc, database_name, role_name)
VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Connections and Authentication', 'postmaster', 'integer',
        'configuration file', $6, $6, NULL, 0, FALSE, NULL, NULL, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, name, setting);

        public async Task BackendsAsync(DateTime at, long backends) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', $5, 1, 0, 1, 1, 0, 0, 0, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, backends);

        /// <summary>One stored session capture with one session in the given state, in database appdb.</summary>
        public async Task SessionAsync(DateTime at, long idleMinutes, long horizonAge) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_session_states (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username, application_name, state,
                               xact_duration_ms, state_duration_ms, query_duration_ms, backend_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder,
                               state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
VALUES ($1, $2, $3, $4, 1, 4242, 'appdb', 'app_user', 'billing', 'idle in transaction',
        $5, $5, 1000, 7200000, $6, TRUE, $7, FALSE, 10, 2, 1, 1)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, idleMinutes * 60_000L, horizonAge, horizonAge > 0);

        /// <summary>A capture that stored a session which is not idle in a transaction, so the capture exists and nothing holds the horizon.</summary>
        public async Task QuietCaptureAsync(DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_session_states (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, state,
                               xact_duration_ms, state_duration_ms, query_duration_ms, backend_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder,
                               state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
VALUES ($1, $2, $3, $4, 2, 4243, 'appdb', 'active', 1000, 1000, 1000, 1000, -1, FALSE, FALSE, FALSE, 10, 2, 0, 1)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName);

        /// <summary>#12287: one logged SUCCESS run of the session collector that stored no row: the collector looked and found no horizon holder.</summary>
        public async Task QuietRunAsync(DateTime at) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'pg_session_states', $4, 12, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at));

        public async Task<int> RowsAsync(string metricOrTitle)
        {
            await using var command = Source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metricOrTitle);
            return (int)(long)(await command.ExecuteScalarAsync(Ct))!;
        }

        public async Task<string> DetailAsync(string metric)
        {
            await using var command = Source.CreateCommand("SELECT coalesce(detail_text, '') FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metric);
            return (string)(await command.ExecuteScalarAsync(Ct))!;
        }

        /// <summary>One stored sample of an inactive replication slot whose WAL is gone.</summary>
        public async Task LostSlotAsync(DateTime at, string slotName) =>
            await DarlingMcpTestData.ExecAsync(Connection, Ct, @"
INSERT INTO pg_replication_slot_stats
    (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin, database_name, is_active, active_pid,
     is_temporary, two_phase, wal_status, safe_wal_size_bytes, retained_wal_bytes, xmin_age, catalog_xmin_age, inactive_since, invalidation_reason, conflicting)
VALUES ($1, $2, $3, $4, $5, 'logical', 'pgoutput', 'appdb', FALSE, NULL, FALSE, FALSE, 'lost', -1, 1000, NULL, NULL, NULL, NULL, FALSE)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, slotName);

        public void MarkStanding(string metric, string subject)
        {
            var standing = Worker.PgStandingAlertsForTests.StandingForTests;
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

    [Fact]
    public async Task Connections_PageAtThreeConsecutiveCollections_EscalateToCritical_AndClearAfterTwoCollectionsUnderTheLine()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var metric = PostgresAlertEvaluator.ConnectionSaturationMetric;
            /* 100 max, 10 reserved: 90 usable. 74 backends is 74 percent of max_connections and 82 percent of what a client can use. */
            await h.SetSettingAsync(now.AddMinutes(-30), "max_connections", "100");
            await h.SetSettingAsync(now.AddMinutes(-30), "superuser_reserved_connections", "10");

            /* #12287: one breaching collection pages nothing, and a sweep that reads the same collection again counts nothing. */
            await h.BackendsAsync(now.AddMinutes(-9), 74);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(metric));

            await h.BackendsAsync(now.AddMinutes(-8), 74);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(metric));

            /* The third consecutive collection opens it. */
            await h.BackendsAsync(now.AddMinutes(-7), 74);
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(metric));

            /* Inside the cooldown the same level pages no second time. */
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(metric));

            /* A climb past 90 percent of the usable ceiling pages at once as Critical, whatever the cooldown, now the gate is open. */
            await h.BackendsAsync(now.AddMinutes(-6), 84);
            await h.Sweep();
            Assert.Equal(2, await h.RowsAsync(metric));

            /* One collection under 80 percent clears nothing, and the next breaching one re-opens nothing: no cleared notice, no page. */
            await h.BackendsAsync(now.AddMinutes(-5), 40);
            await h.Sweep();
            await h.Sweep();
            await h.BackendsAsync(now.AddMinutes(-4), 74);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
            Assert.Equal(2, await h.RowsAsync(metric));

            /* Two collections in a row under the line: a cleared notice, once. */
            await h.BackendsAsync(now.AddMinutes(-3), 40);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
            await h.BackendsAsync(now.AddMinutes(-2), 40);
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
        });
    }

    [Fact]
    public async Task Connections_BreachesBrokenByADip_NeverOpen_AndSendNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.SetSettingAsync(now.AddMinutes(-30), "max_connections", "100");
            await h.SetSettingAsync(now.AddMinutes(-30), "superuser_reserved_connections", "10");

            /* Breach, breach, dip, breach, breach: never three in a row, so no page and nothing to clear. */
            long[] backends = [74, 74, 40, 74, 74];
            for (var i = 0; i < backends.Length; i++)
            {
                await h.BackendsAsync(now.AddMinutes(-9 + i), backends[i]);
                await h.Sweep();
            }

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationMetric));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
        });
    }

    [Fact]
    public async Task Connections_ASampleTooOldToJudge_PagesNothing_AndFreezesAStandingAlert()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.SetSettingAsync(now.AddMinutes(-60), "max_connections", "100");
            await h.SetSettingAsync(now.AddMinutes(-60), "superuser_reserved_connections", "10");
            /* Three breaching collections that ended 20 minutes ago: inside the read's 30 minute floor, past the larger of two collector cycles and 10 minutes (#12287). */
            await h.BackendsAsync(now.AddMinutes(-22), 80);
            await h.BackendsAsync(now.AddMinutes(-21), 80);
            await h.BackendsAsync(now.AddMinutes(-20), 80);
            h.MarkStanding(PostgresAlertEvaluator.ConnectionSaturationMetric, "connections");

            await h.Sweep();
            await h.Sweep();

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationMetric));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
        });
    }

    [Fact]
    public async Task Connections_AStaleSample_FreezesAStandingAlert_AndPagesNothing()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await h.SetSettingAsync(now.AddHours(-1), "max_connections", "100");
            await h.SetSettingAsync(now.AddHours(-1), "superuser_reserved_connections", "3");
            /* The only sample is two hours old: past the freshness window, so the read has no answer. */
            await h.BackendsAsync(now.AddHours(-2), 10);
            h.MarkStanding(PostgresAlertEvaluator.ConnectionSaturationMetric, "connections");

            await h.Sweep();

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationClearedTitle));
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.ConnectionSaturationMetric));
        });
    }

    [Fact]
    public async Task ALostSlot_StoresItsExplanationAndItsSampleAge()
    {
        await RunAsync(async h =>
        {
            await h.LostSlotAsync(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2), "orders_cdc");
            await h.Sweep();

            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.SlotRetentionMetric));
            var detail = await h.DetailAsync(PostgresAlertEvaluator.SlotRetentionMetric);
            Assert.Contains("Newest collection sample", detail, StringComparison.Ordinal);
            Assert.Contains("orders_cdc", detail, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task IdleInTransaction_PagesOnlyForAHolder_AndClearsWhenTheCaptureShowsNone()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* Idle 20 minutes but holding nothing back (horizon age -1), and one idle 10 minutes that does hold the horizon: both silent. */
            await h.SessionAsync(now.AddMinutes(-4), idleMinutes: 20, horizonAge: -1);
            await h.SessionAsync(now.AddMinutes(-4), idleMinutes: 10, horizonAge: 5);
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionMetric));

            /* Idle 20 minutes and holding the horizon back: one Warning for the database. */
            await h.SessionAsync(now.AddMinutes(-2), idleMinutes: 20, horizonAge: 5);
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionMetric));
            var detail = await h.DetailAsync(PostgresAlertEvaluator.IdleInTransactionMetric);
            Assert.Contains("Newest collection sample", detail, StringComparison.Ordinal);
            Assert.Contains("4242", detail, StringComparison.Ordinal);
            Assert.Contains("\n  Database: appdb", detail, StringComparison.Ordinal);

            /* The cooldown holds a second page back while the holder stands. */
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionMetric));

            /* A newer capture shows no holder: one cleared notice. */
            await h.QuietCaptureAsync(now.AddMinutes(-1));
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionClearedTitle));
        });
    }

    [Fact]
    public async Task IdleInTransaction_ACollectorRunThatStoredNothing_ClearsAStandingAlert_AndSendsTheClearedNotice()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            await h.SessionAsync(now.AddMinutes(-4), idleMinutes: 20, horizonAge: 5);
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionMetric));

            /* The session commits and the server goes quiet: the collector's next run stores no row at all (the table is an exception table), and logs a SUCCESS with zero rows. */
            await h.QuietRunAsync(now.AddMinutes(-1));
            await h.Sweep();
            await h.Sweep();
            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionClearedTitle));
        });
    }

    [Fact]
    public async Task IdleInTransaction_AWindowWithNoCollectorRun_KeepsAStandingAlertStanding()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            h.MarkStanding(PostgresAlertEvaluator.IdleInTransactionMetric, "appdb");

            /* No capture and no logged run: the collector did not run, and silence is not health. */
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionClearedTitle));

            /* A quiet run 20 minutes old is inside the 30 minute floor and past the staleness bar: still no answer. */
            await h.QuietRunAsync(now.AddMinutes(-20));
            await h.Sweep();
            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionClearedTitle));
        });
    }

    [Fact]
    public async Task IdleInTransaction_ARunThatStoredTheHolder_IsNotAQuietRun()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The run that stored the holder is logged after its rows, with rows_collected above zero: the capture stands and the alert pages. */
            await h.SessionAsync(now.AddMinutes(-2), idleMinutes: 20, horizonAge: 5);
            await DarlingMcpTestData.ExecAsync(h.Connection, h.Ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'pg_session_states', $4, 12, 'SUCCESS', 1)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-2).AddSeconds(1)));

            await h.Sweep();

            Assert.Equal(1, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionMetric));
        });
    }

    [Fact]
    public async Task IdleInTransaction_ACaptureTooOldToJudge_FreezesAStandingAlert()
    {
        await RunAsync(async h =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* A capture 20 minutes old: inside the read's 30 minute floor, past the larger of two collector cycles and 10 minutes. It shows no holder, and it must not clear. */
            await h.QuietCaptureAsync(now.AddMinutes(-20));
            h.MarkStanding(PostgresAlertEvaluator.IdleInTransactionMetric, "appdb");

            await h.Sweep();

            Assert.Equal(0, await h.RowsAsync(PostgresAlertEvaluator.IdleInTransactionClearedTitle));
        });
    }
}
