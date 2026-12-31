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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13785: an open PostgreSQL alert clears only when its collector looked again after the newest reading the alert counted.
/// Each test drives the worker's own check over a store. Time passes by planting the same reading again with an older time.
/// </summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
[Collection("live-postgres")]
public sealed class PgAlertClearNeedsARunLiveTests
{
    private const string ServerName = "pg-alert-clear-needs-a-run";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly string Key = ServerId.ToString(CultureInfo.InvariantCulture);

    public enum Check
    {
        LongRunningQuery,
        Blocking,
        Deadlocks,
    }

    /* HeldMinutes is past the reach of the check's read and short of its limit. PastLimitMinutes is past both. */
    private sealed record Shape(
        string Method, string ActiveField, string ReadingField, string Collector, string Table, string ClearedTitle, int HeldMinutes, int PastLimitMinutes);

    private static Shape ShapeOf(Check check) => check switch
    {
        Check.LongRunningQuery => new Shape("EvaluatePgLongRunningQueryAsync", "_activePgLongRunningQueryAlert",
            "_newestPgLongRunningQueryReading", "pg_session_states", "pg_session_states", "Long-Running Queries Cleared", 45, 65),
        Check.Blocking => new Shape("EvaluatePgBlockingAsync", "_activePgBlockingAlert",
            "_newestPgBlockingReading", "pg_blocking", "pg_blocking_edges", OpenEngineAlerts.BlockingClearedTitle, 75, 95),
        _ => new Shape("EvaluatePgDeadlocksAsync", "_activePgDeadlockAlert",
            "_newestPgDeadlockReading", "pg_deadlocks", "pg_deadlocks", OpenEngineAlerts.DeadlocksClearedTitle, 75, 95),
    };

    [Theory]
    [InlineData(Check.LongRunningQuery)]
    [InlineData(Check.Blocking)]
    [InlineData(Check.Deadlocks)]
    public Task NoRunSince_StaysOpen_ThenResolvesOnceAtTheLimit(Check check) => RunAsync(check, async life =>
    {
        await life.AgeReadingAsync(life.Shape.HeldMinutes);
        await life.PassAsync();
        Assert.Equal(0, await life.ResolutionsAsync());
        Assert.True(life.IsActive);

        await life.AgeReadingAsync(life.Shape.PastLimitMinutes);
        await life.PassAsync();
        Assert.Equal(1, await life.ResolutionsAsync());
        Assert.False(life.IsActive);
        Assert.DoesNotContain(life.Shape.ClearedTitle, life.Posts[^1], StringComparison.Ordinal);

        await life.PassAsync();
        Assert.Equal(1, await life.ResolutionsAsync());
    });

    [Theory]
    [InlineData(Check.LongRunningQuery)]
    [InlineData(Check.Blocking)]
    [InlineData(Check.Deadlocks)]
    public Task OnlyFailedRunsSince_StaysOpen(Check check) => RunAsync(check, async life =>
    {
        await life.AgeReadingAsync(life.Shape.HeldMinutes);
        await life.LogRunAsync(minutesAgo: 20, "ERROR");
        await life.LogRunAsync(minutesAgo: 1, "ERROR");
        await life.PassAsync();
        Assert.Equal(0, await life.ResolutionsAsync());
        Assert.True(life.IsActive);
    });

    [Theory]
    [InlineData(Check.LongRunningQuery)]
    [InlineData(Check.Blocking)]
    [InlineData(Check.Deadlocks)]
    public Task ALaterGoodRunThatFoundNothing_Clears(Check check) => RunAsync(check, async life =>
    {
        await life.AgeReadingAsync(life.Shape.HeldMinutes);
        await life.LogRunAsync(minutesAgo: 1, "SUCCESS");
        await life.PassAsync();
        Assert.Equal(1, await life.ResolutionsAsync());
        Assert.False(life.IsActive);
        Assert.Contains(life.Shape.ClearedTitle, life.Posts[^1], StringComparison.Ordinal);
    });

    private static async Task RunAsync(Check check, Func<Life, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL alert clear tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "collect,config,public",
            }.ConnectionString);

            using var endpoint = new CapturingWebhookEndpoint();
            var life = new Life(ShapeOf(check), check, connection, dataSource, endpoint, ct);
            await life.AgeReadingAsync(2);
            await life.PassAsync();
            Assert.True(life.IsActive, "the reading did not open the alert");
            Assert.Equal(0, await life.ResolutionsAsync());

            await body(life);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>One life of the service with one check under test.</summary>
    private sealed class Life
    {
        private const BindingFlags Flags = BindingFlags.NonPublic | BindingFlags.Instance;
        private readonly Check _check;
        private readonly NpgsqlConnection _connection;
        private readonly CancellationToken _ct;
        private readonly CapturingWebhookEndpoint _endpoint;
        private readonly DarlingWorker _worker;
        private readonly Func<Task> _pass;

        public Life(Shape shape, Check check, NpgsqlConnection connection, NpgsqlDataSource dataSource, CapturingWebhookEndpoint endpoint, CancellationToken ct)
        {
            Shape = shape;
            _check = check;
            _connection = connection;
            _ct = ct;
            _endpoint = endpoint;

            var config = new DarlingConfig();
            config.Webhooks.GenericUrl = endpoint.Url;
            config.Webhooks.GenericSendResolutions = true;
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);

            _worker = new DarlingWorker(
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
                StoreForTests = dataSource,
            };
            typeof(DarlingWorker).GetField("_alertDeliverer", Flags)!.SetValue(_worker, deliverer);
            typeof(DarlingWorker).GetField("_historyStore", Flags)!.SetValue(_worker, history);
            var evaluate = typeof(DarlingWorker).GetMethod(shape.Method, Flags)!;
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo(),
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(Key, ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            _pass = () => (Task)evaluate.Invoke(_worker, new object[] { runtime, snapshot, config, ct })!;
        }

        public Shape Shape { get; }

        /// <summary>What the webhook received, in order: the alert, then its resolution.</summary>
        public IReadOnlyList<string> Posts => _endpoint.Bodies;

        public bool IsActive => Field<bool>(Shape.ActiveField).TryGetValue(Key, out var active) && active;

        public Task PassAsync() => _pass();

        /// <summary>The one bad reading is now <paramref name="minutes"/> old: its rows, the log row of the run that stored it, and the time the worker remembers.</summary>
        public async Task AgeReadingAsync(int minutes)
        {
            var at = DateTime.UtcNow.AddMinutes(-minutes);
            await ExecAsync($"DELETE FROM collect.{Shape.Table} WHERE server_id = $1", ServerId);
            await ExecAsync("DELETE FROM collect.collection_log WHERE server_id = $1", ServerId);
            await PlantReadingAsync(Naive(at));
            await LogRunAtAsync(at.AddSeconds(5), "SUCCESS", rows: 1);

            var remembered = Field<DateTime>(Shape.ReadingField);
            if (remembered.ContainsKey(Key))
            {
                remembered[Key] = at;
            }
        }

        public Task LogRunAsync(int minutesAgo, string status) => LogRunAtAsync(DateTime.UtcNow.AddMinutes(-minutesAgo), status, rows: 0);

        public async Task<long> ResolutionsAsync()
        {
            await using var command = new NpgsqlCommand(
                "SELECT COUNT(*) FROM config.config_alert_log WHERE server_id = $1 AND metric_name = $2", _connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(Shape.ClearedTitle);
            return (long)(await command.ExecuteScalarAsync(_ct))!;
        }

        private ConcurrentDictionary<string, T> Field<T>(string name) =>
            (ConcurrentDictionary<string, T>)(typeof(DarlingWorker).GetField(name, Flags) is { } own
                ? own.GetValue(_worker)!
                : typeof(PgDeadlockAlert).GetField(name, Flags) is { } deadlock
                    ? deadlock.GetValue(_worker.PgDeadlockAlertForTests)!
                    : typeof(PgBlockingAlert).GetField(name, Flags)!.GetValue(_worker.PgBlockingAlertForTests)!);

        private Task LogRunAtAsync(DateTime at, string status, int rows) => ExecAsync(
            """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            VALUES ($1, $2, $3, $4, $5, 10, $6, $7)
            """,
            CollectionIdGenerator.Next(), ServerId, ServerName, Shape.Collector, Naive(at), status, rows);

        private async Task PlantReadingAsync(DateTime at)
        {
            switch (_check)
            {
                case Check.LongRunningQuery:
                    await ExecAsync(
                        """
                        INSERT INTO collect.pg_session_states
                            (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username, application_name,
                             backend_type, state, command_tag, query_id,
                             state_duration_ms, xact_duration_ms, query_duration_ms, backend_duration_ms, xmin_age, xid_age, horizon_age,
                             is_idle_in_transaction, is_horizon_holder, state_is_redacted,
                             total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
                        VALUES ($1, $2, $3, $4, 1, 7001, 'appdb', 'analyst', 'psql',
                                'client backend', 'active', 'SELECT', 9000,
                                5400000, 5400000, 5400000, 5400000, -1, -1, -1,
                                false, false, false, 1, 1, 0, 1)
                        """,
                        CollectionIdGenerator.Next(), at, ServerId, ServerName);
                    break;
                case Check.Blocking:
                    /* Three roots, each with a victim over every wait bar. */
                    for (var root = 1; root <= 3; root++)
                    {
                        await ExecAsync(
                            """
                            INSERT INTO collect.pg_blocking_edges
                                (collection_id, collection_time, server_id, server_name, blocked_pid, blocking_pid,
                                 blocking_backend_id, database_name, blocked_query, blocking_query,
                                 query_text_may_be_truncated, blocking_is_idle_in_transaction, blocked_query_duration_ms)
                            VALUES ($1, $2, $3, $4, $5, $6, $7, 'appdb', 'select victim', 'update root set x = 1', false, false, 60000)
                            """,
                            CollectionIdGenerator.Next(), at, ServerId, ServerName, 52_000 + root, 51_000 + root, 900_000L + root);
                    }

                    break;
                default:
                    await ExecAsync(
                        """
                        INSERT INTO collect.pg_deadlocks
                            (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, graph_text)
                        VALUES ($1, $2, $3, $4, $2, 1001, 2, 'CLEARNEEDSARUN', 'Process 1001 waits for ShareLock on transaction 5')
                        """,
                        CollectionIdGenerator.Next(), at, ServerId, ServerName);
                    break;
            }
        }

        private async Task ExecAsync(string sql, params object[] values)
        {
            await using var command = new NpgsqlCommand(sql, _connection);
            foreach (var value in values)
            {
                command.Parameters.AddWithValue(value);
            }

            await command.ExecuteNonQueryAsync(_ct);
        }

        private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);
    }
}
